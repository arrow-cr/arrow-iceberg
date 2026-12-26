require "./table_append"
require "./row_change"

module Arrow
  module Iceberg
    class IcebergTable
      # Deletes the rows for which `predicate` is true, or all rows without one. Returns the
      # new snapshot, or `nil` if no row matched.
      #
      # ```
      # table.delete_where(Arrow::Predicate.lt("amount", 0.0), pool: pool)
      # ```
      #
      # Files that only hold matching rows are removed without being read. The property
      # `write.delete.mode`, or `mode`, decides how others are changed, except that format
      # version 1 always replaces them; the property
      # `write.delete.isolation-level`, or `isolation`, which concurrent commits are tolerated.
      # Comparisons with null and with NaN are not true, except `!=` for NaN.
      def delete_where(
        predicate : Arrow::Predicate? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        mode : WriteMode? = nil,
        isolation : IsolationLevel? = nil,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        max_retries : Int32 = 5,
        branch : String = "main",
      ) : IcebergSnapshot?
        return privately(&.delete_where(predicate, pool, mode, isolation, timestamp_ms, options, max_retries, branch)) unless private_copy?
        repeatedly(max_retries) do
          filter = predicate.try { |pred| RowFilter.new(pred, @metadata.current_schema) }
          next nil unless base = head_of(branch)
          work = RowWork.new(self, base, pool, options)
          whole, partial = work.matching(filter)
          next nil if whole.empty? && partial.empty?
          rewrite = (mode || WriteMode.of(@metadata, "delete")).copy_on_write? || @metadata.format_version == 1
          update = SnapshotUpdate.new(rewrite && !partial.empty? ? "overwrite" : "delete", branch)
          update.timestamp_ms = timestamp_ms
          begin
            work.change.drop(update, whole)
            if rewrite
              partial.each { |file, rows| work.store(work.surviving(file, rows)) }
              work.change.replace(update, partial.keys)
              update.add(work.writer.files)
            elsif !partial.empty?
              work.change.delete_rows(update, partial, work.deletes)
            end
            work.change.guard(update, isolation || IsolationLevel.of(@metadata, "delete"), filter)
          rescue ex
            work.abandon
            raise ex
          end
          commit_update(update, max_retries, work.writers, current: true)
        end
      end

      # Sets columns to the values `assignments` in the rows for which `predicate` is true, or
      # in all rows without one. Returns the new snapshot, or `nil` if no row matched.
      #
      # ```
      # table.update_where({"status" => "late"} of String => Arrow::PredicateValue, Arrow::Predicate.lt("due", "2025-01-01"))
      # ```
      #
      # See `#delete_where` for the other arguments, whose properties start with `write.update`.
      def update_where(
        assignments : Hash(String, Arrow::PredicateValue),
        predicate : Arrow::Predicate? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        mode : WriteMode? = nil,
        isolation : IsolationLevel? = nil,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        max_retries : Int32 = 5,
        branch : String = "main",
      ) : IcebergSnapshot?
        raise ArgumentError.new("No Iceberg columns to update") if assignments.empty?
        assign = ->(batch : Arrow::RecordBatch) do
          Nested.assign(batch, assignments.keys, pool) do |i, field|
            Scalars.constant(field.data_type, typed_value(assignments.values[i], field), batch.row_count, pool)
          end
        end
        update_rows(predicate, pool, mode, isolation, timestamp_ms, options, max_retries, branch, assign)
      end

      # Updates rows like the other overload, with values computed by the block. It gets
      # batches with all columns of the matching rows, and returns a new batch with the columns
      # to replace, in the same row order.
      #
      # ```
      # table.update_where(Arrow::Predicate.eq("id", 7_i64), pool: pool) { |batch| increased(batch) }
      # ```
      def update_where(
        predicate : Arrow::Predicate? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        mode : WriteMode? = nil,
        isolation : IsolationLevel? = nil,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        max_retries : Int32 = 5,
        branch : String = "main",
        &block : Arrow::RecordBatch -> Arrow::RecordBatch
      ) : IcebergSnapshot?
        update_rows(predicate, pool, mode, isolation, timestamp_ms, options, max_retries, branch, block)
      end

      protected def update_rows(
        predicate : Arrow::Predicate?,
        pool : Arrow::MemoryPool,
        mode : WriteMode?,
        isolation : IsolationLevel?,
        timestamp_ms : Int64?,
        options : Arrow::Parquet::WriterOptions,
        max_retries : Int32,
        branch : String,
        assign : Arrow::RecordBatch -> Arrow::RecordBatch,
      ) : IcebergSnapshot?
        return privately(&.update_rows(predicate, pool, mode, isolation, timestamp_ms, options, max_retries, branch, assign)) unless private_copy?
        check_unrestricted
        repeatedly(max_retries) do
          filter = predicate.try { |pred| RowFilter.new(pred, @metadata.current_schema) }
          next nil unless base = head_of(branch)
          work = RowWork.new(self, base, pool, options)
          whole, partial = work.matching(filter, positions: true)
          next nil if partial.empty? && whole.empty?
          update = SnapshotUpdate.new("overwrite", branch)
          update.timestamp_ms = timestamp_ms
          begin
            if (mode || WriteMode.of(@metadata, "update")).copy_on_write? || @metadata.format_version == 1
              partial.each do |file, rows|
                work.store_with_surviving(file, rows, work.changed(file, rows, assign))
              end
              work.change.replace(update, partial.keys)
            else
              partial.each { |file, rows| work.keep(work.changed(file, rows, assign)) }
              work.store_kept
              work.change.delete_rows(update, partial, work.deletes, copied: true)
            end
            update.add(work.writer.files)
            work.change.guard(update, isolation || IsolationLevel.of(@metadata, "update"), filter)
          rescue ex
            work.abandon
            raise ex
          end
          commit_update(update, max_retries, work.writers, current: true)
        end
      end

      # Merges the rows of `source` into this table. Rows are matched by the columns `on`; null
      # matches nothing. Returns the new snapshot, or `nil` if nothing changed.
      #
      # ```
      # table.merge([changes], on: ["id"], pool: pool)                        # update or insert
      # table.merge([gone], on: ["id"], when_matched: :delete, insert: false) # delete by key
      # ```
      #
      # Matching rows get the values of `update_columns`, by default of all columns that
      # `source` has. With `delete_unmatched`, rows of the table without a match are deleted.
      # `source` must not hold several rows that match the same row of the table. See
      # `#delete_where` for the other arguments, whose properties start with `write.merge`.
      def merge(
        source : Array(Arrow::RecordBatch),
        on : Array(String),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        when_matched : MergeAction = MergeAction::Update,
        insert : Bool = true,
        delete_unmatched : Bool = false,
        update_columns : Array(String)? = nil,
        mode : WriteMode? = nil,
        isolation : IsolationLevel? = nil,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        max_retries : Int32 = 5,
        branch : String = "main",
      ) : IcebergSnapshot?
        return privately(&.merge(source, on, pool, when_matched, insert, delete_unmatched, update_columns, mode, isolation, timestamp_ms, options, max_retries, branch)) unless private_copy?
        raise ArgumentError.new("Merging needs columns to match rows by") if on.empty?
        rows = MergeSource.new(source, on, pool)
        begin
          repeatedly(max_retries) do
            merge_rows(rows, when_matched, insert, delete_unmatched, update_columns, mode, isolation, timestamp_ms, options, max_retries, branch, pool)
          end
        ensure
          rows.release
        end
      end

      private def merge_rows(
        source : MergeSource,
        when_matched : MergeAction,
        insert : Bool,
        delete_unmatched : Bool,
        update_columns : Array(String)?,
        mode : WriteMode?,
        isolation : IsolationLevel?,
        timestamp_ms : Int64?,
        options : Arrow::Parquet::WriterOptions,
        max_retries : Int32,
        branch : String,
        pool : Arrow::MemoryPool,
      ) : IcebergSnapshot?
        check_unrestricted
        source.check(@metadata.current_schema, update_columns)
        source.reset
        work = RowWork.new(self, head_of(branch), pool, options)
        filter = delete_unmatched ? nil : source.key_range(@metadata.current_schema)
        copy = (mode || WriteMode.of(@metadata, "merge")).copy_on_write? || @metadata.format_version == 1
        update = SnapshotUpdate.new("overwrite", branch)
        update.timestamp_ms = timestamp_ms
        touched = {} of DataFile => Array(Int64)
        begin
          work.candidates(filter).each do |file|
            gone, moved = work.merge(file, source, when_matched, delete_unmatched, update_columns)
            if gone.empty?
              moved.each(&.release)
              next
            end
            touched[file] = gone
            copy ? work.store_with_surviving(file, gone, moved) : work.keep(moved)
          end
          work.store_kept
          if insert
            rest = source.unmatched
            work.store([rest]) if rest
          end
          return if touched.empty? && work.writer.files.empty?
          if copy
            work.change.replace(update, touched.keys)
          else
            work.change.delete_rows(update, touched, work.deletes, copied: true)
          end
          update.add(work.writer.files)
          work.change.guard(update, isolation || IsolationLevel.of(@metadata, "merge"), filter)
        rescue ex
          work.abandon
          raise ex
        end
        commit_update(update, max_retries, work.writers, current: true)
      end

      # Replaces the rows for which `predicate` is true, or all rows without one, by `batches`.
      #
      # ```
      # table.overwrite([batch], Arrow::Predicate.eq("day", "2025-03-01"), pool: pool)
      # ```
      def overwrite(
        batches : Array(Arrow::RecordBatch),
        predicate : Arrow::Predicate? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        isolation : IsolationLevel = IsolationLevel::Serializable,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        max_retries : Int32 = 5,
        branch : String = "main",
      ) : IcebergSnapshot
        return privately(&.overwrite(batches, predicate, pool, isolation, timestamp_ms, options, max_retries, branch)) unless private_copy?
        if predicate.nil?
          return replace_files(batches, pool, timestamp_ms, options, max_retries, branch) { true }
        end
        repeatedly(max_retries) do
          filter = RowFilter.new(predicate, @metadata.current_schema)
          work = RowWork.new(self, head_of(branch), pool, options)
          whole, partial = work.matching(filter)
          update = SnapshotUpdate.new("overwrite", branch)
          update.timestamp_ms = timestamp_ms
          begin
            work.writer.write(batches)
            partial.each { |file, rows| work.store(work.surviving(file, rows)) }
            work.change.drop(update, whole)
            work.change.replace(update, partial.keys)
            update.add(work.writer.files)
            work.change.guard(update, isolation, filter)
          rescue ex
            work.abandon
            raise ex
          end
          commit_update(update, max_retries, work.writers, current: true)
        end
      end

      # Replaces all partitions that `batches` have rows for (dynamic overwrite). Without
      # partitioning, all rows are replaced. Files written with another partition spec stay.
      def overwrite_partitions(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        max_retries : Int32 = 5,
        branch : String = "main",
      ) : IcebergSnapshot
        return privately(&.overwrite_partitions(batches, pool, timestamp_ms, options, max_retries, branch)) unless private_copy?
        replace_files(batches, pool, timestamp_ms, options, max_retries, branch) do |file, partitions|
          partitions.includes?({file.partition_spec_id || @metadata.default_spec_id, file.partition})
        end
      end

      # Writes `batches` and removes the files that exist at the time of the commit and are
      # chosen by the block, given the written partitions.
      private def replace_files(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool,
        timestamp_ms : Int64?,
        options : Arrow::Parquet::WriterOptions,
        max_retries : Int32,
        branch : String,
        &replaced : DataFile, Set({Int32, Hash(String, String)}) -> Bool
      ) : IcebergSnapshot
        refresh_for_commit
        writer = with_current_names do
          check_branch(branch)
          DataWriter.new(@store, @table_path, @metadata, pool, options).tap(&.write(batches))
        end
        update = SnapshotUpdate.new("overwrite", branch)
        update.timestamp_ms = timestamp_ms
        files = writer.files
        update.add(files)
        partitions = files.map { |file| {file.partition_spec_id || 0, file.partition} }.to_set
        update.prepare = ->(change : SnapshotUpdate, _meta : IcebergTableMetadata, parent : IcebergSnapshot?) do
          if parent
            data, deletes = load_files_for_snapshot(parent)
            gone = data.select { |file| replaced.call(file, partitions) }
            change.remove(gone)
            # Deletes are useless without any data.
            change.remove(deletes) if gone.size == data.size
          end
          nil
        end
        commit_update(update, max_retries, [writer], current: true)
      end

      # Deletes, without reading data files, all rows whose values in the columns of `keys`
      # equal those of a row in `keys`, and adds `batches` in the same snapshot. This suits
      # streams of changes; reading gets slower until `#rewrite_data_files` runs. Nulls and
      # NaNs are equal to each other.
      #
      # If `keys` have the columns that the partitions of all files are derived from, deletes
      # are limited to those partitions.
      def write_equality_deletes(
        keys : Array(Arrow::RecordBatch),
        batches : Array(Arrow::RecordBatch) = [] of Arrow::RecordBatch,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        max_retries : Int32 = 5,
        branch : String = "main",
      ) : IcebergSnapshot
        return privately(&.write_equality_deletes(keys, batches, pool, timestamp_ms, options, max_retries, branch)) unless private_copy?
        rows = keys.reject(&.empty?)
        raise ArgumentError.new("No Iceberg rows to delete") if rows.empty?
        repeatedly(max_retries) { delete_keys(rows, batches, pool, timestamp_ms, options, max_retries, branch) }
      end

      private def delete_keys(
        rows : Array(Arrow::RecordBatch),
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool,
        timestamp_ms : Int64?,
        options : Arrow::Parquet::WriterOptions,
        max_retries : Int32,
        branch : String,
      ) : IcebergSnapshot
        check_branch(branch)
        raise Arrow::UnsupportedError.new("Iceberg format version 1 has no delete files") if @metadata.format_version == 1
        schema = @metadata.current_schema
        ids = [] of Int32
        fields = rows.first.schema.fields.map do |f|
          field = schema.fields.find(&.name.== f.name) || raise Arrow::SchemaError.new("Column #{f.name.inspect} does not exist in the Iceberg table")
          key_field(field, f.data_type, f.name, ids).tap { |found| Conformer.check(f.data_type, found) }
        end
        raise Arrow::SchemaError.new("Equality deletes need a column that is not nested") if ids.empty?
        raise Arrow::SchemaError.new("Key batches have different columns") unless rows.all? { |batch| batch.schema == rows.first.schema }
        specs = key_specs(head_of(branch), ids)
        everywhere = unpartitioned_spec(max_retries) unless specs
        writer = DataWriter.new(@store, @table_path, @metadata, pool, options)
        deletes = DeleteWriter.new(@store, @table_path, @metadata, pool, options)
        begin
          deletes.write_equality(rows, fields, ids, everywhere, {} of String => String) if everywhere
          specs.try &.each do |spec|
            Partitioning.each_group(rows, schema, spec, {} of String => String, pool) { |partition, group| deletes.write_equality(group, fields, ids, spec, partition) }
          end
          writer.write(batches)
        rescue ex
          writer.discard
          deletes.discard
          raise ex
        end
        update = SnapshotUpdate.new(batches.empty? ? "delete" : "overwrite", branch)
        update.timestamp_ms = timestamp_ms
        update.add(deletes.files)
        update.add(writer.files)
        if specs
          known = specs.map(&.spec_id)
          update.validation = ->(_meta : IcebergTableMetadata, parent : IcebergSnapshot?) do
            unless used_specs(parent).all? { |id| known.includes?(id) }
              raise ValidationError.new("Files of another partition spec were added concurrently to Iceberg table #{@table_path.inspect}")
            end
          end
        end
        commit_update(update, max_retries, [writer, deletes], current: true)
      end

      # Specs with which deletes by the fields `ids` have to be written to apply to all data
      # files of `snapshot`, or `nil` if the partitions do not follow from those fields.
      private def key_specs(snapshot : IcebergSnapshot?, ids : Array(Int32)) : Array(IcebergPartitionSpec)?
        used = used_specs(snapshot)
        used << @metadata.default_spec_id if used.empty?
        specs = used.compact_map { |id| @metadata.partition_spec_by_id(id) }
        return if specs.size < used.size
        specs if specs.all? { |spec| !spec.unpartitioned? && spec.supported? && spec.fields.all? { |pf| pf.transform == "void" || ids.includes?(pf.source_id) } }
      end

      # Ids of the partition specs of the data files of `snapshot`.
      private def used_specs(snapshot : IcebergSnapshot?) : Array(Int32)
        manifests_of(snapshot).reject { |manifest| manifest.deletes? || (manifest.counted? && manifest.live_files_count == 0) }.map(&.partition_spec_id).uniq!
      end

      # The parts of `field` that a key of type `type` has, adding the ids of those that hold
      # values to `ids`.
      private def key_field(field : IcebergField, type : Arrow::DataType, path : String, ids : Array(Int32)) : IcebergField
        if field.struct? && type.struct?
          children = type.struct_fields.map do |name, inner|
            child = field.children.find(&.name.== name) || raise Arrow::SchemaError.new("Column #{"#{path}.#{name}".inspect} does not exist in the Iceberg table")
            key_field(child, inner, "#{path}.#{name}", ids)
          end
          return field.with(children: children)
        end
        if field.nested? || field.type.in?("variant", "unknown") || TypeNames.geo?(field.type)
          raise Arrow::SchemaError.new("Iceberg column #{path.inspect} of type #{field.type} cannot identify the rows to delete")
        end
        ids << field.id
        field
      end

      # Spec whose deletes apply to all partitions, added to the table if it has none.
      private def unpartitioned_spec(max_retries : Int32) : IcebergPartitionSpec
        find = -> { @metadata.partition_specs.find(&.unpartitioned?) }
        if found = find.call
          return found
        end
        commit_change(max_retries) do
          next @metadata if find.call
          id = @metadata.partition_specs.max_of(&.spec_id) + 1
          commit_next(partition_specs: @metadata.partition_specs + [IcebergPartitionSpec.unpartitioned(id)])
        end
        find.call.not_nil!
      end

      private def typed_value(value : Arrow::PredicateValue, field : Arrow::Field) : Arrow::PredicateValue
        return value unless value.is_a?(String) && !field.data_type.kind.utf8_view? && !field.data_type.kind.binary_view?
        Literals.literal(value, field.data_type) || raise Arrow::SchemaError.new("Cannot store #{value.inspect} in Iceberg column #{field.name.inspect} of type #{field.data_type}")
      end
    end
  end
end
