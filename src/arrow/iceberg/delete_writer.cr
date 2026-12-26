require "uuid"
require "arrow-dataset"
require "./data_writer"
require "./deletes"
require "./puffin"

module Arrow
  module Iceberg
    # :nodoc:
    # Writes the files that delete rows of existing data files.
    class DeleteWriter
      include FileWriter

      # Files written so far, for `#discard`.
      getter files : Array(DataFile) = [] of DataFile

      def initialize(@store : ::ObjectStore, @table_path : String, @meta : IcebergTableMetadata, @pool : Arrow::MemoryPool, @options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new)
        @locations = Locations.new(@store, @table_path, @meta.location)
        @output = FileOutput.new(@meta.properties, "write.delete.format.default", @pool, @options)
      end

      # Deletes the rows at the given sorted positions of data files. In format version 3 the
      # positions have to include those deleted earlier.
      def write(rows : Array({DataFile, Array(Int64)})) : Array(DataFile)
        rows = rows.reject { |(_, positions)| positions.empty? }
        return [] of DataFile if rows.empty?
        case @meta.format_version
        when 1 then raise Arrow::UnsupportedError.new("Iceberg format version 1 has no delete files")
        when 2 then write_position_deletes(rows)
        else        write_vectors(rows)
        end
      end

      # Deletes the files of this writer.
      def discard : Nil
        @files.map(&.file_path).uniq!.each { |path| IcebergTable.delete_quietly(@store, @locations.resolve(path)) }
        @files.clear
      end

      # Writes the rows of `batches`, which only have the columns `fields`, as equality deletes
      # for data files of `partition` in `spec`. Rows are compared by the fields `ids`, which
      # are columns or in structs.
      def write_equality(batches : Array(Arrow::RecordBatch), fields : Array(IcebergField), ids : Array(Int32), spec : IcebergPartitionSpec, partition : Hash(String, String)) : DataFile
        raise Arrow::UnsupportedError.new("Iceberg format version 1 has no delete files") if @meta.format_version == 1
        schema = IcebergSchema.new(@meta.current_schema_id, fields)
        conformed = [] of Arrow::RecordBatch
        begin
          batches.each { |batch| conformed << conform(batch, fields) }
          stats = StatsCollector.collect(conformed, schema)
          metrics = MetricsConfig.new(@meta.properties, @meta.current_schema)
          encoded = @output.encode(conformed, schema)
          put(encoded.data, "eq-delete-#{UUID.random}.#{@output.extension}", partition) do |path|
            file = DataFile.new(
              file_path: path,
              record_count: stats.record_count,
              file_size_in_bytes: encoded.data.size.to_i64,
              file_format: encoded.format.label,
              content: DataFile::CONTENT_EQUALITY_DELETES,
              equality_ids: ids,
              partition: partition,
              lower_bounds: metrics.bounds(stats.lower_bounds, schema, upper: false),
              upper_bounds: metrics.bounds(stats.upper_bounds, schema, upper: true),
              null_value_counts: metrics.counts(stats.null_value_counts),
              partition_spec_id: spec.spec_id,
            )
            file.value_counts = metrics.counts(stats.null_value_counts.transform_values { stats.record_count })
            file.nan_value_counts = metrics.counts(stats.nan_value_counts)
            file.column_sizes = metrics.counts(encoded.column_sizes)
            file.split_offsets = encoded.split_offsets
            file
          end
        ensure
          conformed.each(&.release)
        end
      end

      # `batch` with the types of `fields`, which may be parts of the columns of the table.
      private def conform(batch : Arrow::RecordBatch, fields : Array(IcebergField)) : Arrow::RecordBatch
        columns = Casts.parts(fields.size) { |i| Conformer.conform(batch.columns[i], fields[i], @pool) }
        begin
          Arrow::RecordBatch.new(Arrow::Schema.new(fields.map(&.to_arrow_field)), columns, batch.physical_row_count, batch.selection.try(&.retain))
        rescue ex
          columns.each(&.release)
          raise ex
        end
      end

      private def put(data : Bytes, name : String, partition : Hash(String, String), & : String -> DataFile) : DataFile
        path = "data/#{Partitioning.directory(partition)}#{name}"
        file = yield @locations.record(path)
        @files << file
        Boundary.guard("delete file #{path.inspect}") { @store.put(IcebergTable.resolve_store_path(@table_path, path), data) }
        file
      end

      private def write_position_deletes(rows : Array({DataFile, Array(Int64)})) : Array(DataFile)
        per_file = @meta.properties["write.delete.granularity"]? == "file"
        # A delete file belongs to exactly one partition.
        groups = rows.group_by { |(file, _)| {file.partition_spec_id, file.partition, per_file ? file.file_path : nil} }
        groups.map do |(spec_id, partition, _), group|
          deleted = group.to_h { |(file, positions)| {file.file_path, positions} }
          batch = positions(deleted)
          count = batch.row_count.to_i64
          encoded = begin
            @output.encode([batch], DeleteIndex::POSITION_DELETE_SCHEMA)
          ensure
            batch.release
          end
          put(encoded.data, "pos-delete-#{UUID.random}.#{@output.extension}", partition) do |path|
            file = DataFile.new(
              file_path: path,
              record_count: count,
              file_size_in_bytes: encoded.data.size.to_i64,
              file_format: encoded.format.label,
              content: DataFile::CONTENT_POSITION_DELETES,
              partition: partition,
              partition_spec_id: spec_id,
            )
            paths = deleted.keys
            file.opaque_lower_bounds = {DeleteIndex::PATH_FIELD => paths.min.to_slice}
            file.opaque_upper_bounds = {DeleteIndex::PATH_FIELD => paths.max.to_slice}
            file.referenced_data_file = paths.first if paths.size == 1
            file
          end
        end
      end

      # The sorted positions of each file, in the order of their paths.
      private def positions(deleted : Hash(String, Array(Int64))) : Arrow::RecordBatch
        paths, rows = [] of String, [] of Int64
        deleted.keys.sort!.each do |path|
          deleted[path].uniq.sort!.each do |row|
            paths << path
            rows << row
          end
        end
        columns = Casts.parts(2) { |i| (i == 0 ? Arrow::Utf8ViewArray.from_values(paths, pool: @pool) : Arrow::Int64Array.from_values(rows, pool: @pool)).as(Arrow::ColumnArray) }
        Arrow::RecordBatch.new(DeleteIndex::POSITION_DELETE_SCHEMA.to_arrow_schema, columns, rows.size)
      end

      private def write_vectors(rows : Array({DataFile, Array(Int64)})) : Array(DataFile)
        blobs = rows.map do |(file, positions)|
          properties = {"referenced-data-file" => file.file_path, "cardinality" => positions.size.to_s}
          # The position of a row is not a field of the table.
          Puffin::Blob.new(Puffin::DELETION_VECTOR, [MetadataColumns.field(MetadataColumns::POS).id], DeletionVector.encode(positions), properties)
        end
        data, entries = Puffin.write(blobs)
        name = "data/dv-#{UUID.random}.puffin"
        path = @locations.record(name)
        files = rows.map_with_index do |(file, positions), i|
          vector = DataFile.new(
            file_path: path,
            record_count: positions.size.to_i64,
            file_size_in_bytes: data.size.to_i64,
            file_format: "PUFFIN",
            content: DataFile::CONTENT_POSITION_DELETES,
            partition: file.partition,
            partition_spec_id: file.partition_spec_id,
          )
          vector.referenced_data_file = file.file_path
          vector.content_offset = entries[i].offset
          vector.content_size_in_bytes = entries[i].length
          vector
        end
        @files.concat(files)
        Boundary.guard("deletion vector file #{name.inspect}") { @store.put(IcebergTable.resolve_store_path(@table_path, name), data) }
        files
      end
    end
  end
end
