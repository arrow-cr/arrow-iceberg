require "./table"
require "./scalars"

module Arrow
  module Iceberg
    # The state of a table, as tables themselves.
    class IcebergTable
      # Names that `#metadata_table` accepts.
      METADATA_TABLES = %w(snapshots history refs metadata_log_entries manifests entries files data_files delete_files partitions)

      private alias Column = {String, Arrow::DataType}

      # Describes the snapshot `snapshot_id`, or the current or pinned one, or the whole table
      # (`"snapshots"`, `"history"`, `"refs"`, and `"metadata_log_entries"`), with the rows and
      # columns other implementations expose under the same `name`. Partitions are given as in
      # paths (`"day=2024-01-01/kind=a"`), and the summary of a snapshot as JSON. The caller
      # releases the batch.
      #
      # ```
      # batch = table.metadata_table("files")
      # ```
      def metadata_table(name : String, snapshot_id : Int64? = nil, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Arrow::RecordBatch
        Boundary.guard do
          case name
          when "snapshots"            then snapshots_table(pool)
          when "history"              then history_table(pool)
          when "refs"                 then refs_table(pool)
          when "metadata_log_entries" then metadata_log_table(pool)
          when "manifests"            then manifests_table(described(snapshot_id), pool)
          when "entries"              then entries_table(described(snapshot_id), pool)
          when "files"                then files_table(described(snapshot_id), pool)
          when "data_files"           then files_table(described(snapshot_id), pool, deletes: false)
          when "delete_files"         then files_table(described(snapshot_id), pool, data: false)
          when "partitions"           then partitions_table(described(snapshot_id), pool)
          else                             raise Error.new("Iceberg tables have no metadata table #{name.inspect}: use one of #{METADATA_TABLES.join(", ")}")
          end
        end
      end

      private TIME = Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, "UTC")
      private LONG = Arrow::DataType.int64
      private INT  = Arrow::DataType.int32
      private TEXT = Arrow::DataType.utf8_view
      private FLAG = Arrow::DataType.boolean

      private def described(snapshot_id : Int64?) : IcebergSnapshot?
        return @metadata.snapshot_by_id(snapshot_id) || raise NotFoundError.new("Iceberg table #{@table_path.inspect} has no snapshot #{snapshot_id}", status_code: 404) if snapshot_id
        snapshot(@pinned_snapshot_id, @pinned_as_of_timestamp_ms)
      end

      private def snapshots_table(pool : Arrow::MemoryPool) : Arrow::RecordBatch
        rows = @metadata.snapshots.map do |s|
          [s.timestamp_ms, s.snapshot_id, s.parent_snapshot_id, s.operation, s.manifest_list, s.summary.reject("operation").to_json] of ScalarValue
        end
        described_by([{"committed_at", TIME}, {"snapshot_id", LONG}, {"parent_id", LONG}, {"operation", TEXT}, {"manifest_list", TEXT}, {"summary", TEXT}], rows, pool)
      end

      private def history_table(pool : Arrow::MemoryPool) : Arrow::RecordBatch
        current = @metadata.ancestors(@metadata.current_snapshot_id).map(&.snapshot_id).to_set
        rows = @metadata.effective_snapshot_log.map do |(time, id)|
          [time, id, @metadata.snapshot_by_id(id).try(&.parent_snapshot_id), current.includes?(id)] of ScalarValue
        end
        described_by([{"made_current_at", TIME}, {"snapshot_id", LONG}, {"parent_id", LONG}, {"is_current_ancestor", FLAG}], rows, pool)
      end

      private def refs_table(pool : Arrow::MemoryPool) : Arrow::RecordBatch
        rows = @metadata.references.map do |name, ref|
          [name, ref.type.upcase, ref.snapshot_id, ref.max_ref_age_ms, ref.min_snapshots_to_keep, ref.max_snapshot_age_ms] of ScalarValue
        end
        columns = [{"name", TEXT}, {"type", TEXT}, {"snapshot_id", LONG}, {"max_reference_age_in_ms", LONG}, {"min_snapshots_to_keep", INT}, {"max_snapshot_age_in_ms", LONG}]
        described_by(columns, rows, pool)
      end

      private def metadata_log_table(pool : Arrow::MemoryPool) : Arrow::RecordBatch
        log = (@metadata.extra["metadata-log"]?.try(&.as_a?) || [] of JSON::Any).compact_map do |entry|
          path, time = entry["metadata-file"]?.try(&.as_s?), entry["timestamp-ms"]?.try(&.as_i64?)
          {time, path} if path && time
        end
        log << {@metadata.last_updated_ms, @source.try(&.metadata_location) || @metadata_path || ""}
        rows = log.map do |(time, path)|
          snapshot = @metadata.snapshot_as_of(time)
          [time, path, snapshot.try(&.snapshot_id), snapshot.try(&.schema_id), snapshot.try(&.sequence_number)] of ScalarValue
        end
        described_by([{"timestamp", TIME}, {"file", TEXT}, {"latest_snapshot_id", LONG}, {"latest_schema_id", INT}, {"latest_sequence_number", LONG}], rows, pool)
      end

      private def manifests_table(snapshot : IcebergSnapshot?, pool : Arrow::MemoryPool) : Arrow::RecordBatch
        rows = manifests_of(snapshot).map do |m|
          [m.content, m.manifest_path, m.manifest_length, m.partition_spec_id, m.sequence_number, m.min_sequence_number, m.added_snapshot_id,
           m.added_files_count, m.existing_files_count, m.deleted_files_count, m.added_rows_count, m.existing_rows_count, m.deleted_rows_count] of ScalarValue
        end
        columns = [
          {"content", INT}, {"path", TEXT}, {"length", LONG}, {"partition_spec_id", INT}, {"sequence_number", LONG}, {"min_sequence_number", LONG},
          {"added_snapshot_id", LONG}, {"added_files_count", INT}, {"existing_files_count", INT}, {"deleted_files_count", INT},
          {"added_rows_count", LONG}, {"existing_rows_count", LONG}, {"deleted_rows_count", LONG},
        ]
        described_by(columns, rows, pool)
      end

      private def entries_table(snapshot : IcebergSnapshot?, pool : Arrow::MemoryPool) : Arrow::RecordBatch
        locations, schema = self.locations, @metadata.all_fields
        manifests = manifests_of(snapshot)
        contents = Concurrently.map(@store, manifests) { |manifest| @cache.manifests.fetch(@store, locations, manifest, schema) }
        rows = contents.flat_map do |entries|
          entries.map do |entry|
            [entry.status.value, entry.snapshot_id, entry.sequence_number, entry.file_sequence_number] of ScalarValue + describe_file(entry.data_file)
          end
        end
        described_by([{"status", INT}, {"snapshot_id", LONG}, {"sequence_number", LONG}, {"file_sequence_number", LONG}] + FILE_COLUMNS, rows, pool)
      end

      private FILE_COLUMNS = [
        {"content", INT}, {"file_path", TEXT}, {"file_format", TEXT}, {"spec_id", INT}, {"partition", TEXT}, {"record_count", LONG}, {"file_size_in_bytes", LONG},
        {"sort_order_id", INT}, {"first_row_id", LONG}, {"referenced_data_file", TEXT}, {"content_offset", LONG}, {"content_size_in_bytes", LONG},
      ]

      private def describe_file(file : DataFile) : Array(ScalarValue)
        [file.content, file.file_path, file.file_format, spec_of(file).spec_id, partition_path(file), file.record_count, file.file_size_in_bytes,
         file.sort_order_id, file.first_row_id, file.referenced_data_file, file.content_offset, file.content_size_in_bytes] of ScalarValue
      end

      private def partition_path(file : DataFile) : String
        file.partition.join('/') { |name, value| "#{name}=#{value}" }
      end

      private def files_table(snapshot : IcebergSnapshot?, pool : Arrow::MemoryPool, data : Bool = true, deletes : Bool = true) : Arrow::RecordBatch
        files = [] of DataFile
        if snapshot
          data_files, delete_files = load_files_for_snapshot(snapshot)
          files.concat(data_files) if data
          files.concat(delete_files) if deletes
        end
        described_by(FILE_COLUMNS, files.map { |file| describe_file(file) }, pool)
      end

      private def partitions_table(snapshot : IcebergSnapshot?, pool : Arrow::MemoryPool) : Arrow::RecordBatch
        data, deletes = snapshot ? load_files_for_snapshot(snapshot) : {[] of DataFile, [] of DataFile}
        counts = Hash({Int32, String}, Array(Int64)).new { |hash, key| hash[key] = Array.new(7, 0_i64) }
        data.each do |file|
          sums = counts[{spec_of(file).spec_id, partition_path(file)}]
          sums[0] += file.record_count
          sums[1] += 1
          sums[2] += file.file_size_in_bytes
        end
        deletes.each do |file|
          sums = counts[{spec_of(file).spec_id, partition_path(file)}]
          at = file.content == DataFile::CONTENT_POSITION_DELETES ? 3 : 5
          sums[at] += file.record_count
          sums[at + 1] += 1
        end
        rows = counts.map { |(spec, partition), sums| [partition, spec] of ScalarValue + sums.map(&.as(ScalarValue)) }
        columns = [
          {"partition", TEXT}, {"spec_id", INT}, {"record_count", LONG}, {"file_count", LONG}, {"total_data_file_size_in_bytes", LONG},
          {"position_delete_record_count", LONG}, {"position_delete_file_count", LONG}, {"equality_delete_record_count", LONG}, {"equality_delete_file_count", LONG},
        ]
        described_by(columns, rows, pool)
      end

      private def described_by(columns : Array(Column), rows : Array(Array(ScalarValue)), pool : Arrow::MemoryPool) : Arrow::RecordBatch
        arrays = [] of Arrow::ColumnArray
        columns.each_with_index { |(_, type), i| arrays << Scalars.column(type, rows.map(&.[i]), pool) }
        Arrow::RecordBatch.new(Arrow::Schema.new(columns.map { |(name, type)| Arrow::Field.new(name, type) }), arrays, rows.size, nil)
      rescue ex
        arrays.try(&.each(&.release))
        raise ex
      end
    end
  end
end
