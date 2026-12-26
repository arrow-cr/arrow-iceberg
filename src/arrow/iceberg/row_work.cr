require "arrow-select"
require "./row_change"
require "./data_writer"
require "./file_schema"

module Arrow
  module Iceberg
    # What `IcebergTable#merge` does with rows of the table that match a source row.
    enum MergeAction
      # Takes over the values of the source row.
      Update
      # Deletes the row.
      Delete
      # Leaves the row alone.
      Keep
    end

    # :nodoc:
    # Finds, copies, and changes rows for one attempt of an operation.
    class RowWork
      getter change : RowChange
      getter writer : DataWriter
      getter deletes : DeleteWriter

      @fields : Array(IcebergField)
      @lineage : Bool

      def initialize(@table : IcebergTable, base : IcebergSnapshot?, @pool : Arrow::MemoryPool, options : Arrow::Parquet::WriterOptions)
        @meta = @table.metadata
        @reader = @table.file_reader
        @change = RowChange.new(@table, @meta, base, @reader, @pool)
        @lineage = @meta.format_version > 2
        @writer = DataWriter.new(@table.store, @table.table_path, @meta, @pool, options, lineage: @lineage)
        @deletes = DeleteWriter.new(@table.store, @table.table_path, @meta, @pool, options)
        # Columns of unknown type hold nothing that could be copied.
        @fields = @meta.current_schema.fields.reject { |f| f.type == "unknown" }
        @kept = [] of Arrow::RecordBatch
      end

      def writers : Array(FileWriter)
        [@writer, @deletes] of FileWriter
      end

      # Files that may hold rows matching `filter`.
      def candidates(filter : RowFilter?) : Array(DataFile)
        return @change.data if filter.nil?
        schema = @meta.current_schema
        @change.data.reject { |file| filter.excludes?(file, schema, spec_of(file)) }
      end

      # Files whose rows all match `filter`, and the matching rows of others. With `positions`,
      # rows of the former are listed as well.
      def matching(filter : RowFilter?, positions : Bool = false) : {Array(DataFile), Hash(DataFile, Array(Int64))}
        @table.check_unrestricted if filter
        whole = [] of DataFile
        partial = {} of DataFile => Array(Int64)
        schema = @meta.current_schema
        candidates(filter).each do |file|
          covered = filter.nil? || filter.covers?(file, schema, spec_of(file))
          next whole << file if covered && !positions
          deleted = @change.index.positions(file)
          rows = covered ? complement(deleted, file.record_count) : find(file, filter.not_nil!, deleted)
          next if rows.empty?
          if !positions && rows.size + (deleted.try(&.size) || 0) == file.record_count
            whole << file
          else
            partial[file] = rows
          end
        end
        {whole, partial}
      end

      # Copies of the rows of `file` other than `rows` and those deleted earlier.
      def surviving(file : DataFile, rows : Array(Int64)) : Array(Arrow::RecordBatch)
        deleted = @change.index.positions(file)
        read(file, deleted ? (deleted + rows).uniq!.sort! : rows)
      end

      # Copies of `rows` of `file` with the columns that `assign` returns replaced.
      def changed(file : DataFile, rows : Array(Int64), assign : Arrow::RecordBatch -> Arrow::RecordBatch) : Array(Arrow::RecordBatch)
        batches = read(file, complement(rows, file.record_count))
        updated = [] of Arrow::RecordBatch
        begin
          batches.each { |batch| updated << reassign(batch, assign) }
          updated
        rescue ex
          updated.each(&.release)
          raise ex
        ensure
          batches.each(&.release)
        end
      end

      private def reassign(batch : Arrow::RecordBatch, assign : Arrow::RecordBatch -> Arrow::RecordBatch) : Arrow::RecordBatch
        visible = Scalars.compact(batch, @pool)
        table_columns = visible.project((0...@fields.size).to_a)
        values = dense = nil
        begin
          values = assign.call(table_columns)
          raise Arrow::SchemaError.new("Expected #{visible.row_count} updated Iceberg rows, got #{values.row_count}") unless values.row_count == visible.row_count
          dense = Scalars.compact(values, @pool)
          combine(visible, dense, dense.schema.fields.map(&.name))
        ensure
          {dense, values, table_columns, visible}.each { |used| used.try(&.release) }
        end
      end

      # Rows of `file` that a merge removes, and the new versions of those that it updates.
      def merge(file : DataFile, source : MergeSource, action : MergeAction, delete_unmatched : Bool, update_columns : Array(String)?) : {Array(Int64), Array(Arrow::RecordBatch)}
        gone = [] of Int64
        moved = [] of Arrow::RecordBatch
        names = update_columns || source.schema.fields.map(&.name)
        found = false
        stream = open(file, @fields + lineage_fields + [MetadataColumns.field(MetadataColumns::POS)], @change.index.positions(file))
        begin
          while raw = stream.next_batch
            batch = begin
              Scalars.compact(raw, @pool)
            ensure
              raw.release
            end
            begin
              positions = batch.columns.last.as(Arrow::Int64Array)
              targets, sources = [] of UInt32, [] of UInt32
              source.match(batch) do |row, match|
                if match.nil?
                  gone << positions.values_ptr[row] if delete_unmatched
                  next
                end
                found = true
                next if action.keep?
                gone << positions.values_ptr[row]
                next if action.delete?
                targets << row.to_u32
                sources << match
              end
              next if targets.empty?
              width = @fields.size + lineage_fields.size
              narrow = batch.project((0...width).to_a)
              before = after = nil
              begin
                before = Scalars.take(narrow, targets, @pool)
                after = Scalars.take(source.batch, sources, @pool)
                moved << combine(before, after, names)
              ensure
                {after, before, narrow}.each { |used| used.try(&.release) }
              end
            ensure
              batch.release
            end
          end
        rescue ex
          moved.each(&.release)
          raise ex
        ensure
          stream.close
        end
        # A row that would be inserted if this one did not exist.
        @change.rely_on(file) if found && action.keep?
        {gone, moved}
      end

      # Stores the rows of `files` in new files of about `target` bytes.
      def compact(files : Array(DataFile), target : Int64) : Nil
        bytes = files.sum(&.file_size_in_bytes)
        rows = files.sum(&.record_count)
        # Rows per output file, assuming that they need as much space as before.
        limit = bytes <= target || rows == 0 ? Int64::MAX : Math.max(1_i64, (rows.to_f * target / bytes).ceil.to_i64)
        pending = [] of Arrow::RecordBatch
        count = 0_i64
        begin
          files.each do |file|
            stream = open(file, @fields + lineage_fields, @change.index.positions(file))
            begin
              while batch = stream.next_batch
                begin
                  start = 0
                  while start < batch.row_count
                    taken = Math.min((batch.row_count - start).to_i64, limit - count).to_i32
                    pending << batch.slice(start, taken)
                    start += taken
                    count += taken
                    next if count < limit
                    @writer.write(pending)
                    pending.each(&.release)
                    pending.clear
                    count = 0_i64
                  end
                ensure
                  batch.release
                end
              end
            ensure
              stream.close
            end
          end
          @writer.write(pending)
        ensure
          pending.each(&.release)
        end
      end

      # Writes `batches` to new data files and releases them.
      def store(batches : Array(Arrow::RecordBatch)) : Nil
        @writer.write(batches)
      ensure
        batches.each(&.release)
      end

      # Writes `batches` and the rows of `file` other than `rows`, and releases `batches`.
      def store_with_surviving(file : DataFile, rows : Array(Int64), batches : Array(Arrow::RecordBatch)) : Nil
        begin
          kept = surviving(file, rows)
        rescue ex
          batches.each(&.release)
          raise ex
        end
        store(kept + batches)
      end

      # Collects `batches` for `#store_kept`.
      def keep(batches : Array(Arrow::RecordBatch)) : Nil
        @kept.concat(batches)
      end

      def store_kept : Nil
        kept, @kept = @kept, [] of Arrow::RecordBatch
        store(kept)
      end

      # Deletes what was written and releases what was collected.
      def abandon : Nil
        @kept.each(&.release)
        @kept.clear
        writers.each(&.discard)
      end

      # Rows other than the sorted `rows` among the first `count`.
      private def complement(rows : Array(Int64)?, count : Int64) : Array(Int64)
        return (0_i64...count).to_a if rows.nil?
        others = Array(Int64).new(Math.max(count - rows.size, 0_i64))
        following = 0
        count.times do |row|
          if following < rows.size && rows[following] == row
            following += 1
          else
            others << row
          end
        end
        others
      end

      private def find(file : DataFile, filter : RowFilter, deleted : Array(Int64)?) : Array(Int64)
        found = [] of Int64
        fields = @meta.current_schema.select(filter.columns).fields
        stream = open(file, fields + [MetadataColumns.field(MetadataColumns::POS)], deleted)
        begin
          while batch = stream.next_batch
            begin
              positions = batch.columns.last.as(Arrow::Int64Array).values_ptr
              filter.matches(batch).each { |row| found << positions[row] }
            ensure
              batch.release
            end
          end
        ensure
          stream.close
        end
        found
      end

      # All rows of `file` that are not in `hidden`.
      private def read(file : DataFile, hidden : Array(Int64)?) : Array(Arrow::RecordBatch)
        batches = [] of Arrow::RecordBatch
        stream = open(file, @fields + lineage_fields, hidden)
        begin
          while batch = stream.next_batch
            batches << batch
          end
          batches
        rescue ex
          batches.each(&.release)
          raise ex
        ensure
          stream.close
        end
      end

      private def open(file : DataFile, fields : Array(IcebergField), hidden : Array(Int64)?) : Arrow::BatchStream
        @reader.open([file], fields, Arrow::Schema.new(fields.map(&.to_arrow_field)), @pool) { hidden }
      end

      private def lineage_fields : Array(IcebergField)
        return [] of IcebergField unless @lineage
        [MetadataColumns.field(MetadataColumns::ROW_ID), MetadataColumns.field(MetadataColumns::LAST_UPDATED_SEQUENCE_NUMBER)]
      end

      # `before` with the columns `names` of `after`. The commit becomes the last one that
      # changed the rows.
      private def combine(before : Arrow::RecordBatch, after : Arrow::RecordBatch, names : Array(String)) : Arrow::RecordBatch
        names.each do |name|
          raise Arrow::SchemaError.new("Column #{name.inspect} does not exist in the Iceberg table") unless before.schema.index_of?(name)
        end
        columns = [] of Arrow::ColumnArray
        begin
          before.schema.fields.each_with_index do |field, i|
            replacement = names.includes?(field.name) ? after.schema.index_of?(field.name) : nil
            columns << if replacement
              Conformer.conform(after.columns[replacement], @meta.current_schema.field_by_name(field.name).not_nil!, @pool)
            elsif @lineage && field.name == MetadataColumns::LAST_UPDATED_SEQUENCE_NUMBER
              Scalars.constant(field.data_type, nil, before.row_count, @pool)
            else
              before.columns[i].retain.as(Arrow::ColumnArray)
            end
          end
          Arrow::RecordBatch.new(before.schema, columns, before.row_count, nil)
        rescue ex
          columns.each(&.release)
          raise ex
        end
      end

      private def spec_of(file : DataFile) : IcebergPartitionSpec
        file.partition_spec_id.try { |id| @meta.partition_spec_by_id(id) } || @meta.default_partition_spec
      end
    end

    # :nodoc:
    # Rows to merge into a table, found by their key.
    class MergeSource
      private alias Key = Array(ScalarValue)

      # Number of distinct keys up to which files are pruned by each of them.
      private MAX_LISTED = 200

      getter batch : Arrow::RecordBatch
      @rows = {} of Key => UInt32

      def initialize(batches : Array(Arrow::RecordBatch), @on : Array(String), @pool : Arrow::MemoryPool)
        raise ArgumentError.new("No Iceberg rows to merge") if batches.empty?
        raise Arrow::SchemaError.new("Merged batches have different columns") unless batches.all? { |b| b.schema == batches.first.schema }
        @batch = Arrow::Parquet::Gather.concat_batches(batches, batches.first.schema, @pool)
        @repeated = Set(Key).new
        @matched = Array(Bool).new(@batch.row_count, false)
        begin
          columns = key_columns(@batch)
          @batch.row_count.times do |row|
            key = key_of(columns, row) || next
            @rows.has_key?(key) ? (@repeated << key) : (@rows[key] = row.to_u32)
          end
        rescue ex
          @batch.release
          raise ex
        end
      end

      def schema : Arrow::Schema
        @batch.schema
      end

      def release : Nil
        @batch.release
      end

      # Forgets which rows were matched.
      def reset : Nil
        @matched.fill(false)
      end

      # Raises unless the rows fit the table.
      def check(table : IcebergSchema, update_columns : Array(String)?) : Nil
        schema.fields.each do |f|
          field = table.fields.find(&.name.== f.name) || raise Arrow::SchemaError.new("Column #{f.name.inspect} does not exist in the Iceberg table")
          Conformer.check(f.data_type, field)
        end
        update_columns.try &.each { |name| schema.index_of(name) }
      end

      # Yields every row of `target` with the source row that it matches, if any.
      def match(target : Arrow::RecordBatch, & : Int32, UInt32? ->) : Nil
        columns = key_columns(target)
        target.row_count.times do |row|
          key = key_of(columns, row)
          found = key.try { |k| @rows[k]? }
          if found && key
            raise Error.new("Several source rows match the same row of the Iceberg table: #{key}") if @repeated.includes?(key)
            @matched[found] = true
          end
          yield row, found
        end
      end

      # Copies of the rows that nothing matched, or `nil` if there are none.
      def unmatched : Arrow::RecordBatch?
        rows = [] of UInt32
        @matched.each_with_index { |matched, i| rows << i.to_u32 unless matched }
        return if rows.empty?
        Scalars.take(@batch, rows, @pool)
      end

      # Filter that all matching rows of the table pass, or `nil` if there is no useful one.
      def key_range(table : IcebergSchema) : RowFilter?
        predicates = [] of Arrow::Predicate
        @on.each do |name|
          leaf = Nested.leaf(@batch, name).not_nil!
          values = (0...@batch.row_count).compact_map { |i| leaf.value(i) }
          return RowFilter.new(Arrow::Predicate.always_false, table) if values.empty?
          # NaN is outside of every range.
          next if values.any? { |v| v.is_a?(Float32 | Float64) }
          distinct = values.uniq
          if distinct.size <= MAX_LISTED
            predicates << Arrow::Predicate.in_list(name, distinct)
          else
            lowest = values.reduce { |a, b| (Arrow::Predicate.compare_values(a, b) || 0) <= 0 ? a : b }
            highest = values.reduce { |a, b| (Arrow::Predicate.compare_values(a, b) || 0) >= 0 ? a : b }
            predicates << Arrow::Predicate.gte(name, lowest).and(Arrow::Predicate.lte(name, highest))
          end
        end
        RowFilter.all(predicates, table)
      end

      private def key_columns(batch : Arrow::RecordBatch) : Array(Nested::Leaf)
        @on.map { |name| Nested.leaf(batch, name) || raise Arrow::SchemaError.new("Column #{name.inspect} not found in #{batch.schema.column_names}") }
      end

      # Key of a row, or `nil` if a part of it is null. NaN and zeros equal each other.
      private def key_of(columns : Array(Nested::Leaf), row : Int32) : Key?
        columns.map do |column|
          value = column.value(row)
          return if value.nil?
          value = 0.0 if value.is_a?(Float32 | Float64) && value == 0
          RowKeys.comparable(value).as(ScalarValue)
        end
      end
    end
  end
end
