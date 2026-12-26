require "sync"
require "arrow-array"
require "arrow-parquet"
require "arrow-dataset"
require "./errors"
require "./schema"
require "./manifest"
require "./metadata"
require "./scalars"
require "./data_formats"
require "./name_mapping"
require "./read_plan"

module Arrow
  module Iceberg
    # Columns that describe rows rather than being stored by them. Their names can be passed
    # to `IcebergTable#plan_scan` as `metadata_columns`.
    module MetadataColumns
      extend self

      # Path of the file a row is stored in.
      FILE = "_file"

      # Position of a row in its file.
      POS = "_pos"

      # Partition spec of the file a row is stored in.
      SPEC_ID = "_spec_id"

      # Id that a row keeps when it is updated or moved (format version 3).
      ROW_ID = "_row_id"

      # Sequence number of the commit that last changed a row (format version 3).
      LAST_UPDATED_SEQUENCE_NUMBER = "_last_updated_sequence_number"

      private FIELDS = {
        FILE                         => IcebergField.new(2_147_483_646, FILE, true, "string"),
        POS                          => IcebergField.new(2_147_483_645, POS, true, "long"),
        SPEC_ID                      => IcebergField.new(2_147_483_643, SPEC_ID, false, "int"),
        ROW_ID                       => IcebergField.new(2_147_483_540, ROW_ID, false, "long"),
        LAST_UPDATED_SEQUENCE_NUMBER => IcebergField.new(2_147_483_539, LAST_UPDATED_SEQUENCE_NUMBER, false, "long"),
      }

      # Field definition of the metadata column `name`.
      def field(name : String) : IcebergField
        FIELDS[name]? || raise Arrow::SchemaError.new("Unknown Iceberg metadata column #{name.inspect}")
      end

      # Whether `field` is one of these columns.
      def includes?(field : IcebergField) : Bool
        FIELDS.any? { |_, known| known.id == field.id }
      end
    end

    # :nodoc:
    # Opens data and delete files as batches of table columns, matching file columns by
    # field id and converting values written before a type promotion.
    class FileReader
      @name_mapping : NameMapping?
      getter store : ::ObjectStore
      getter locations : Locations
      getter meta_cache : Arrow::Dataset::ParquetMetaCache
      getter metadata : IcebergTableMetadata?

      def initialize(@store : ::ObjectStore, @locations : Locations, @metadata : IcebergTableMetadata?, @meta_cache : Arrow::Dataset::ParquetMetaCache, previous : FileReader? = nil)
        @columns = previous ? previous.columns : Hash({String, Int64}, Array(FileColumn)).new
        @shapes = previous ? previous.shapes : Hash(Array(FileColumn), Array(FileColumn)).new
        @lock = previous ? previous.lock : Sync::Mutex.new
        @name_mapping = @metadata.try(&.existing_name_mapping)
        @resolved = {} of {UInt64, Int32} => Array(FileColumn)
      end

      # Columns by file, shared with readers for later versions of the same table.
      protected getter columns : Hash({String, Int64}, Array(FileColumn))
      # The same list for all files that have the same columns.
      protected getter shapes : Hash(Array(FileColumn), Array(FileColumn))
      protected getter lock : Sync::Mutex

      # Field with `id` in the newest schema that has it.
      def field_by_id(id : Int32) : IcebergField?
        metadata = @metadata || return
        metadata.current_schema.field_by_id(id) || metadata.schemas.reverse_each { |s| (f = s.field_by_id(id)) && return f }
      end

      # The column that has the field `id`, with nothing in it but that, in the newest schema
      # that has it. Returns `nil` if there is none, or if rows may have several values of it.
      def path_to(id : Int32) : IcebergField?
        metadata = @metadata || return
        ([metadata.current_schema] + metadata.schemas.reverse).each do |schema|
          place = schema.place(id) || next
          return if place.repeated?
          return schema.prune(schema.fields[place.path[0]], Set{id})
        end
      end

      # Whether files are read without noticeable latency.
      def local? : Bool
        Concurrently.local?(@store)
      end

      # Fetches missing footers of `files`, concurrently if the store is remote.
      def preload(files : Array(DataFile)) : Nil
        return if local?
        Concurrently.map(@store, files.select { |f| cached_columns(f).nil? }) { |file| columns_of(file) }
      end

      # Streams `fields` of `files`. `deletes` returns the sorted deleted row positions of a file.
      def open(
        files : Array(DataFile),
        fields : Array(IcebergField),
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        parallel : Bool = false,
        cancellation : Arrow::CancellationToken? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        &deletes : DataFile -> Array(Int64)?
      ) : Arrow::BatchStream
        preload(files) unless limit
        plans = {} of UInt64 => ParquetReadPlan?
        unless fields.any? { |f| MetadataColumns.includes?(f) }
          plan_of = ->(file : DataFile) do
            if parquet?(file)
              columns, native = columns_with_ids(file, fields)
              plans.fetch(columns.object_id) { |key| plans[key] = ParquetReadPlan.build(fields, columns, native) }
            end
          end
        end
        index = 0
        remaining = limit
        FileStream.new(schema, limit) do |produced|
          left = remaining.try { |n| n - produced }
          next nil if index >= files.size || (left && left <= 0) || cancellation.try(&.cancelled?)
          plan = plan_of.try(&.call(files[index]))
          if plan.nil?
            file = files[index]
            index += 1
            next CastStream.new(assemble(file, fields, deletes.call(file), pool, metrics), schema, pool)
          end
          tasks = [] of Arrow::Dataset::ParquetFileTask
          # A limited scan resolves one file at a time so that it can stop early.
          loop do
            file = files[index]
            following = tasks.empty? ? plan : plan_of.try(&.call(file))
            break unless following && (following.same?(plan) || following.schema == plan.schema)
            tasks << task_for(file, following, deletes.call(file))
            index += 1
            break if left || index >= files.size
          end
          scan = Arrow::Dataset::ParquetScanPlan.new(
            store: @store,
            full_schema: plan.schema,
            files: tasks,
            predicates: predicates.compact_map { |p| internal_predicate(p, schema, fields, plan) },
            limit: left,
            meta_cache: @meta_cache,
            bloom_cache: bloom_cache,
            metrics: metrics,
            delete_mode: Arrow::Dataset::DeleteMode::SelectionVector,
            label: "IcebergScan",
          )
          stream = scan.open_stream(pool: pool, cancellation: cancellation, parallel: parallel, metrics: metrics, bloom_cache: bloom_cache)
          CastStream.new(stream, schema, pool)
        end
      end

      # Opens a single file whose columns are not all plain Parquet columns.
      private def assemble(file : DataFile, fields : Array(IcebergField), deleted : Array(Int64)?, pool : Arrow::MemoryPool, metrics : Arrow::Stats::ReadMetrics?) : Arrow::BatchStream
        path = @locations.resolve(file.file_path)
        columns, _ = columns_with_ids(file, fields)
        readers = fields.map do |field|
          ColumnReader.build(field, columns, parquet?(file)) { |missing| identity_partition_value(file, missing) }
        end
        stored = readers.compact_map { |reader| reader if reader.position }.uniq!(&.position).sort_by!(&.position.not_nil!)
        slots = readers.map do |reader|
          AssembledStream::Slot.new(reader, reader.position.try { |at| stored.index! { |other| other.position == at } })
        end
        rows : Int64? = nil
        inner : Arrow::BatchStream? = nil
        if parquet?(file)
          if stored.empty?
            rows = @meta_cache.get(path, file.file_size_in_bytes).try(&.metadata.num_rows) || file.record_count
          else
            file_schema = Arrow::Schema.new(stored.map { |reader| reader.column.not_nil!.field(reader.type) })
            task = Arrow::Dataset::ParquetFileTask.new(path: path, size: file.file_size_in_bytes)
            # Rows are identified by their position, so that none may be skipped or reordered.
            inner = Arrow::Dataset::ParquetScanPlan.new(store: @store, full_schema: file_schema, files: [task], meta_cache: @meta_cache, metrics: metrics, preserve_order: true, label: "IcebergScan")
              .open_stream(pool: pool, parallel: false, metrics: metrics)
          end
        elsif columns.empty?
          rows = file.record_count
        else
          projection = stored.empty? ? [0] : stored.map(&.position.not_nil!)
          inner = FileFormat.of(file.file_format, file.file_path).orc? ? OrcFiles.open(@store, path, projection, pool) : AvroFiles.open(@store, path, projection, pool)
        end
        AssembledStream.new(inner, rows, slots, file, deleted, pool)
      end

      private def parquet?(file : DataFile) : Bool
        file.file_format.compare("PARQUET", case_insensitive: true) == 0
      end

      private def task_for(file : DataFile, plan : ParquetReadPlan, deleted : Array(Int64)?) : Arrow::Dataset::ParquetFileTask
        constants : Hash(Int32, String?)? = nil
        plan.missing.each do |field|
          value = identity_partition_value(file, field) || next
          (constants ||= {} of Int32 => String?)[field.id] = Defaults.text(value[0], field)
        end
        Arrow::Dataset::ParquetFileTask.new(
          path: @locations.resolve(file.file_path),
          size: file.file_size_in_bytes,
          row_count: file.record_count > 0_i64 ? file.record_count : nil,
          deleted_positions: deleted,
          mapping: plan.mapping_with(constants),
        )
      end

      # Columns of `file` with field ids, and whether these are in the file itself.
      private def columns_with_ids(file : DataFile, fields : Array(IcebergField)) : {Array(FileColumn), Bool}
        columns = columns_of(file)
        written = writer_schema(file)
        found = @lock.synchronize do
          @resolved[{columns.object_id, written.try(&.schema_id) || -1}] ||= if columns.any?(&.ids?)
                                                                               columns
                                                                             else
                                                                               # The name mapping of the table is for files without field ids. Without one, the
                                                                               # names of the schema they were written with count.
                                                                               mappings = [@name_mapping, written.try { |schema| NameMapping.of(schema.fields) }].compact
                                                                               mappings << NameMapping.of(fields) if @metadata.nil?
                                                                               NameMapping.assign(columns, mappings)
                                                                             end
        end
        {found, found.same?(columns)}
      end

      private def writer_schema(file : DataFile) : IcebergSchema?
        metadata = @metadata || return
        snapshot = file.added_snapshot_id.try { |id| metadata.snapshot_by_id(id) }
        snapshot.try { |s| metadata.schema_by_id(s.schema_id) } || (metadata.schemas.first if metadata.schemas.size == 1)
      end

      # Value of `field` in all rows of `file` if this is partitioned by it. Files migrated
      # from Hive tables lack such columns.
      private def identity_partition_value(file : DataFile, field : IcebergField) : {ScalarValue}?
        spec = file.partition_spec_id.try { |id| @metadata.try(&.partition_spec_by_id(id)) } || return
        pf = spec.fields.find { |p| p.source_id == field.id && p.transform == "identity" } || return
        # The file is described by the fields as they are now.
        known = @metadata.try(&.all_fields.field_by_id(field.id)) || field
        {file.partition[pf.name]?.try { |text| BoundsCodec.convert(text, known, field) }.try { |text| Literals.parse(text, field.to_arrow_type) }}
      end

      private def cached_columns(file : DataFile) : Array(FileColumn)?
        @lock.synchronize { @columns[{file.file_path, file.file_size_in_bytes}]? }
      end

      private def columns_of(file : DataFile) : Array(FileColumn)
        if cached = cached_columns(file)
          return cached
        end
        path = @locations.resolve(file.file_path)
        size = file.file_size_in_bytes
        columns = case FileFormat.of(file.file_format, file.file_path)
                  in .parquet? then ParquetFooter.read_columns(@store, path, size, @meta_cache)
                  in .orc?     then OrcFiles.read_columns(@store, path)
                  in .avro?    then AvroFiles.read_columns(@store, path)
                  in .puffin?  then raise Arrow::UnsupportedError.new("Puffin file #{file.file_path} has no columns")
                  end
        @lock.synchronize { @columns[{file.file_path, file.file_size_in_bytes}] = @shapes[columns] ||= columns }
      rescue ex : ::ObjectStore::NotFoundError
        raise NotFoundError.new("Iceberg file #{file.file_path.inspect} does not exist", status_code: 404, cause: ex)
      rescue ex : ::ObjectStore::Error
        raise StoreError.new("Failed to read Iceberg file #{file.file_path.inspect}: #{ex.message}", cause: ex)
      end

      # `pred` on scanned columns, or `nil` if it involves columns whose file statistics
      # cannot be compared with the table's values.
      private def internal_predicate(pred : Arrow::Predicate, schema : Arrow::Schema, fields : Array(IcebergField), plan : ParquetReadPlan) : Arrow::Predicate?
        column = pred.column
        unless column.empty?
          i = schema.index_of?(column) || return
          return unless plan.comparable[i]
          column = ParquetReadPlan.internal_name(fields[i])
        end
        left = pred.left.try { |p| internal_predicate(p, schema, fields, plan) || return }
        right = pred.right.try { |p| internal_predicate(p, schema, fields, plan) || return }
        Arrow::Predicate.new(pred.kind, column: column, op: pred.op, value: pred.value, values: pred.values, negated: pred.negated?, left: left, right: right)
      end
    end

    # :nodoc:
    # Concatenates streams that are opened on demand.
    private class FileStream
      include Arrow::BatchStream

      getter schema : Arrow::Schema
      @current : Arrow::BatchStream?
      @produced = 0_i64
      @closed = false

      def initialize(@schema : Arrow::Schema, @limit : Int64?, &@open_next : Int64 -> Arrow::BatchStream?)
      end

      def next_batch : Arrow::RecordBatch?
        return if @closed
        Boundary.guard("data file") { next_unguarded }
      end

      private def next_unguarded : Arrow::RecordBatch?
        loop do
          stream = @current ||= @open_next.call(@produced) || return
          if batch = stream.next_batch
            if (limit = @limit) && batch.row_count > limit - @produced
              all = batch
              batch = all.slice(0, (limit - @produced).to_i32)
              all.release
            end
            @produced += batch.row_count
            return batch
          end
          stream.close
          @current = nil
        end
      rescue ex : IO::EOFError | IndexError | OverflowError | ArgumentError
        raise Error.new("Invalid Iceberg data file: #{ex.message}", cause: ex)
      end

      def close : Nil
        @closed = true
        @current.try(&.close)
        @current = nil
      end
    end

    # :nodoc:
    # Adds columns that are not stored in a file to those that are, and hides deleted rows.
    private class AssembledStream
      include Arrow::BatchStream

      # Output column, made from the inner column `position` if there is one.
      record Slot, reader : ColumnReader, position : Int32? do
        def field : IcebergField
          reader.field
        end
      end

      # Rows per batch if no column has to be read.
      private BATCH_ROWS = 65_536

      getter schema : Arrow::Schema
      @position = 0_i64

      def initialize(@inner : Arrow::BatchStream?, @rows : Int64?, @slots : Array(Slot), @file : DataFile, @deleted : Array(Int64)?, @pool : Arrow::MemoryPool)
        @schema = Arrow::Schema.new(@slots.map_with_index { |slot, i| Arrow::Field.new("#{i}", slot.field.to_arrow_type, nullable: true) })
      end

      def next_batch : Arrow::RecordBatch?
        loop do
          source = @inner.try { |stream| stream.next_batch || return }
          begin
            count = source ? source.row_count : Math.min(BATCH_ROWS.to_i64, @rows.not_nil! - @position).to_i32
            return if source.nil? && count <= 0
            batch = assemble(source, count)
          ensure
            source.try(&.release)
          end
          start = @position
          @position += count
          visible = begin
            Arrow::Dataset::PositionalDeletes.apply(batch, start, @deleted, @pool)
          rescue ex
            batch.release
            raise ex
          end
          return visible if visible
        end
      end

      def close : Nil
        @inner.try(&.close)
      end

      private def assemble(source : Arrow::RecordBatch?, count : Int32) : Arrow::RecordBatch
        columns = [] of Arrow::ColumnArray
        begin
          @slots.each do |slot|
            stored = slot.position.try { |position| source.try(&.columns[position]) }
            columns << (MetadataColumns.includes?(slot.field) ? describe(slot, stored, count) : slot.reader.read(stored, count, @pool))
          end
          Arrow::RecordBatch.new(@schema, columns, count, nil)
        rescue ex
          columns.each(&.release)
          raise ex
        end
      end

      # Rows that a commit added or changed inherit their lineage from it.
      private def inherit(field : IcebergField, stored : Arrow::ColumnArray) : Arrow::ColumnArray
        return stored.retain.as(Arrow::ColumnArray) unless stored.null_count > 0 && stored.is_a?(Arrow::Int64Array)
        values = stored.values_ptr
        items = Array(Int64?).new(stored.size) { |i| stored.null?(i) ? inherited(field, i) : values[i] }
        Arrow::Int64Array.from_nullable(items, pool: @pool)
      ensure
        Arrow.keep_alive(stored)
      end

      private def inherited(field : IcebergField, row : Int32) : Int64?
        first = @file.first_row_id || return
        field.name == MetadataColumns::ROW_ID ? first + @position + row : @file.data_sequence_number
      end

      # Values of a metadata column.
      private def describe(slot : Slot, stored : Arrow::ColumnArray?, count : Int32) : Arrow::ColumnArray
        type = slot.field.to_arrow_type
        case slot.field.name
        when MetadataColumns::FILE    then Scalars.constant(type, @file.file_path, count, @pool)
        when MetadataColumns::SPEC_ID then Scalars.constant(type, @file.partition_spec_id, count, @pool)
        when MetadataColumns::POS     then Arrow::Int64Array.from_values(Array(Int64).new(count) { |i| @position + i }, pool: @pool)
        else
          return inherit(slot.field, stored) if stored
          Arrow::Int64Array.from_nullable(Array(Int64?).new(count) { |i| inherited(slot.field, i) }, pool: @pool)
        end
      end
    end

    # :nodoc:
    # Relabels scanned batches with the table's schema and converts promoted columns.
    private class CastStream
      include Arrow::BatchStream

      getter schema : Arrow::Schema

      def initialize(@inner : Arrow::BatchStream, @schema : Arrow::Schema, @pool : Arrow::MemoryPool)
      end

      def next_batch : Arrow::RecordBatch?
        batch = @inner.next_batch || return
        columns = [] of Arrow::ColumnArray
        selection = batch.selection.try(&.retain)
        begin
          batch.columns.each_with_index { |col, i| columns << Casts.convert(col, @schema[i].data_type, @pool) }
          Arrow::RecordBatch.new(@schema, columns, batch.physical_row_count, selection)
        rescue ex
          columns.each(&.release)
          selection.try(&.release)
          raise ex
        ensure
          batch.release
        end
      end

      def close : Nil
        @inner.close
      end
    end
  end
end
