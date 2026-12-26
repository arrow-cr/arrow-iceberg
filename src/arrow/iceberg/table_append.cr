require "./table_commit"
require "./delete_writer"

module Arrow
  module Iceberg
    class IcebergTable
      # Appends `batches` as new data files, one per partition, and commits them as a new
      # snapshot. Concurrent commits are retried up to `max_retries` times. Does not consume
      # ownership of `batches`.
      #
      # Conforms to `Arrow::Dataset::WritableTable#append`, returning the committed
      # snapshot ID (`Int64`). Call `#append_snapshot` to obtain the full `IcebergSnapshot`.
      def append(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        partition_values : Hash(String, String) = {} of String => String,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        max_retries : Int32 = 5,
        branch : String = "main",
        staged : Bool = false,
      ) : Int64
        append_snapshot(
          batches,
          pool: pool,
          partition_values: partition_values,
          timestamp_ms: timestamp_ms,
          options: options,
          max_retries: max_retries,
          branch: branch,
          staged: staged,
        ).snapshot_id
      end

      # Appends `batches` like `#append` and returns the full committed `IcebergSnapshot`.
      #
      # Rows are added to `branch`. With `staged`, the snapshot is only recorded in the table:
      # readers do not see its rows until it is applied by `#cherry_pick`.
      def append_snapshot(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        partition_values : Hash(String, String) = {} of String => String,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        max_retries : Int32 = 5,
        branch : String = "main",
        staged : Bool = false,
      ) : IcebergSnapshot
        return privately(&.append_snapshot(batches, pool, partition_values, timestamp_ms, options, max_retries, branch, staged)) unless private_copy?
        refresh_for_commit
        writer = with_current_names do
          check_branch(branch)
          DataWriter.new(@store, @table_path, @metadata, pool, options).tap(&.write(batches, partition_values))
        end
        update = SnapshotUpdate.new("append", branch)
        update.timestamp_ms = timestamp_ms
        update.staged = staged
        update.add(writer.files)
        # The state was just refreshed; if it is stale, the commit conflicts.
        commit_update(update, max_retries, [writer], current: true)
      end

      # Adds existing files to the table without copying them. `files` have to describe them
      # correctly, including their partition, and must not be changed or deleted afterwards.
      def append_files(files : Array(DataFile), timestamp_ms : Int64? = nil, max_retries : Int32 = 5, branch : String = "main") : IcebergSnapshot
        return privately(&.append_files(files, timestamp_ms, max_retries, branch)) unless private_copy?
        raise ArgumentError.new("Expected data files (content=0)") unless files.all?(&.data?)
        update = SnapshotUpdate.new("append", branch)
        update.timestamp_ms = timestamp_ms
        update.add(files)
        commit_update(update, max_retries)
      end

      # Removes the data files `file_paths` in a new snapshot, leaving all historical
      # snapshots intact for time-travel.
      def delete_files(
        file_paths : Array(String),
        timestamp_ms : Int64? = nil,
        max_retries : Int32 = 5,
        branch : String = "main",
      ) : IcebergSnapshot
        return privately(&.delete_files(file_paths, timestamp_ms, max_retries, branch)) unless private_copy?
        targets = file_paths.to_set
        update = SnapshotUpdate.new("delete", branch)
        update.timestamp_ms = timestamp_ms
        update.prepare = ->(change : SnapshotUpdate, meta : IcebergTableMetadata, parent : IcebergSnapshot?) do
          snapshot = parent || raise Arrow::Error.new("Cannot delete files from Iceberg table #{@table_path.inspect} with no snapshots")
          matched = load_files_for_snapshot(snapshot)[0].select do |df|
            targets.includes?(df.file_path) ||
              targets.includes?(table_relative(df.file_path)) ||
              targets.includes?(resolve_path(df.file_path)) ||
              targets.includes?(::File.basename(df.file_path))
          end
          raise Arrow::Error.new("No active data files matched for deletion: #{file_paths.inspect}") if matched.empty?
          change.remove(matched)
          nil
        end
        commit_update(update, max_retries)
      end

      # Registers a position-delete or equality-delete `DataFile`, or a deletion vector, in a
      # new snapshot.
      def add_delete_file(
        delete_file : DataFile,
        timestamp_ms : Int64? = nil,
        max_retries : Int32 = 5,
        branch : String = "main",
      ) : IcebergSnapshot
        return privately(&.add_delete_file(delete_file, timestamp_ms, max_retries, branch)) unless private_copy?
        if delete_file.data?
          raise ArgumentError.new("Expected a position-delete (content=1) or equality-delete (content=2) DataFile")
        end
        update = SnapshotUpdate.new("delete", branch)
        update.timestamp_ms = timestamp_ms
        update.add([delete_file])
        update.validation = ->(meta : IcebergTableMetadata, _parent : IcebergSnapshot?) do
          case
          when meta.format_version == 1
            raise Arrow::UnsupportedError.new("Iceberg format version 1 has no delete files")
          when delete_file.position_deletes? && delete_file.deletion_vector? != (meta.format_version > 2)
            raise Error.new("Iceberg format version #{meta.format_version} tables #{meta.format_version > 2 ? "only accept" : "do not support"} deletion vectors")
          end
          nil
        end
        commit_update(update, max_retries)
      end

      # Deletes the rows at the given positions of data files:
      # `{data_file_path => [row_positions]}`. Depending on the format version, they are
      # recorded in position delete files or in deletion vectors.
      #
      # ```
      # data_path = table.active_files.first.file_path
      # table.write_position_deletes({data_path => [0_i64, 2_i64]}, pool: pool)
      # ```
      def write_position_deletes(
        deletes : Hash(String, Array(Int64)),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        max_retries : Int32 = 5,
        branch : String = "main",
      ) : IcebergSnapshot
        return privately(&.write_position_deletes(deletes, pool, timestamp_ms, options, max_retries, branch)) unless private_copy?
        repeatedly(max_retries) do
          snap = head_of(branch) || raise Error.new("Cannot delete rows from Iceberg table #{@table_path.inspect} with no snapshots")
          by_path = load_files_for_snapshot(snap)[0].to_h { |df| {resolve_path(df.file_path), df} }
          targets = {} of DataFile => Array(Int64)
          deletes.each do |path, positions|
            file = by_path[resolve_path(path)]? || raise Error.new("Cannot delete rows of #{path.inspect}: it is not an active data file")
            if beyond = positions.find { |position| position < 0 || position >= file.record_count }
              raise Error.new("Cannot delete row #{beyond} of #{path.inspect}, which has #{file.record_count} rows")
            end
            targets[file] = ((targets[file]? || [] of Int64) + positions).uniq!.sort!
          end
          update = SnapshotUpdate.new("delete", branch)
          update.timestamp_ms = timestamp_ms
          change = RowChange.new(self, @metadata, snap, file_reader, pool)
          writer = DeleteWriter.new(@store, @table_path, @metadata, pool, options)
          begin
            change.delete_rows(update, targets, writer)
          rescue ex
            writer.discard
            raise ex
          end
          change.guard(update)
          commit_update(update, max_retries, [writer], current: true)
        end
      end

      # `recorded` without the table's location, as accepted by `#delete_files`.
      private def table_relative(recorded : String) : String
        resolve_path(recorded).lchop("#{@table_path.rstrip('/')}/")
      end
    end
  end
end
