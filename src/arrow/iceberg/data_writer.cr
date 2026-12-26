require "uuid"
require "arrow-array"
require "arrow-parquet"
require "object-store"
require "./errors"
require "./schema"
require "./manifest"
require "./metadata"
require "./locations"
require "./partitioning"
require "./file_schema"
require "./sorting"
require "./file_output"
require "./nested"

module Arrow
  module Iceberg
    # :nodoc:
    # Something that writes files which are useless unless they are committed.
    module FileWriter
      # Files written so far.
      abstract def files : Array(DataFile)

      # Deletes all files of this writer.
      abstract def discard : Nil
    end

    # :nodoc:
    # Writes rows to new data files of a table, following its partition spec, sort order, and
    # column defaults.
    class DataWriter
      include FileWriter

      # Files written so far.
      getter files : Array(DataFile) = [] of DataFile

      # With `lineage`, batches may contain the row id columns of format version 3.
      def initialize(
        @store : ::ObjectStore,
        @table_path : String,
        @meta : IcebergTableMetadata,
        @pool : Arrow::MemoryPool,
        @options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        @lineage : Bool = false,
      )
        @schema = @meta.current_schema
        @spec = @meta.default_partition_spec
        @order = @meta.default_sort_order
        @locations = Locations.new(@store, @table_path, @meta.location)
        @output = FileOutput.new(@meta.properties, "write.format.default", @pool, @options)
        @metrics = MetricsConfig.new(@meta.properties, @schema)
        @stored = @schema
        if @lineage
          extra = {MetadataColumns::ROW_ID, MetadataColumns::LAST_UPDATED_SEQUENCE_NUMBER}.map { |name| MetadataColumns.field(name) }
          @stored = IcebergSchema.new(@schema.schema_id, @schema.fields + extra.to_a)
        end
      end

      # Writes `batches`, adding one file per partition to `#files`. Deletes the files of this
      # writer if that fails.
      def write(batches : Array(Arrow::RecordBatch), partition_values : Hash(String, String) = {} of String => String) : Array(DataFile)
        batches.each { |batch| check_columns(batch) }
        rows = batches.reject(&.empty?)
        return [] of DataFile if rows.empty?
        unless @spec.supported?
          raise Arrow::UnsupportedError.new("Cannot write to Iceberg tables partitioned by #{@spec.fields.map(&.transform).join(", ")}")
        end
        before = @files.size
        completed = [] of Arrow::RecordBatch
        begin
          rows.each { |batch| completed << complete(batch) }
          if @spec.unpartitioned?
            write_group(completed, partition_values)
          else
            Partitioning.each_group(completed, @schema, @spec, partition_values, @pool) { |partition, group| write_group(group, partition) }
          end
        rescue ex
          discard
          raise ex
        ensure
          completed.each(&.release)
        end
        @files[before..]
      end

      # Deletes all files of this writer.
      def discard : Nil
        @files.each { |file| IcebergTable.delete_quietly(@store, @locations.resolve(file.file_path)) }
        @files.clear
      end

      # Raises unless the table has the columns of `batch`, and that all that the table needs.
      private def check_columns(batch : Arrow::RecordBatch) : Nil
        batch.schema.fields.each do |f|
          next if lineage?(f.name)
          field = @schema.fields.find(&.name.== f.name) || raise Arrow::SchemaError.new("Column #{f.name.inspect} does not exist in the Iceberg table")
          Conformer.check(f.data_type, field)
        end
        @schema.fields.each do |field|
          next if !field.required? || field.write_default || batch.schema.index_of?(field.name)
          raise Arrow::SchemaError.new("Required Iceberg column #{field.name.inspect} is missing")
        end
      end

      private def check_nulls(batch : Arrow::RecordBatch) : Nil
        rows = nil
        batch.columns.each_with_index do |column, i|
          name = batch.schema[i].name
          next if lineage?(name)
          field = @schema.field_by_name(name).not_nil!
          next unless field.nested? || (field.required? && column.null_count > 0)
          rows ||= Scalars.rows(batch).map(&.to_i32)
          if field.required? && column.null_count > 0 && rows.any? { |row| column.null?(row) }
            raise Arrow::SchemaError.new("Required Iceberg column #{name.inspect} holds nulls")
          end
          Nested.check_required(column, field, name, rows) if field.nested?
        end
      end

      private def lineage?(name : String) : Bool
        @lineage && name.in?(MetadataColumns::ROW_ID, MetadataColumns::LAST_UPDATED_SEQUENCE_NUMBER)
      end

      # `batch` with the types of the table and the defaults of missing columns, but without
      # columns that files do not store.
      private def complete(batch : Arrow::RecordBatch) : Arrow::RecordBatch
        missing = @schema.fields.select { |f| (f.write_default || f.initial_default) && !batch.schema.index_of?(f.name) }
        stored = batch.schema.fields.each_index.reject { |i| lineage?(batch.schema[i].name) ? false : @schema.field_by_name(batch.schema[i].name).not_nil!.type == "unknown" }.to_a
        raise Arrow::SchemaError.new("Iceberg data files need a column of a known type") if stored.empty? && missing.empty?
        columns = [] of Arrow::ColumnArray
        fields = [] of Arrow::Field
        begin
          stored.each do |i|
            field = @stored.field_by_name(batch.schema[i].name).not_nil!
            columns << Conformer.conform(batch.columns[i], field, @pool)
            # Nulls in rows that are not selected do no harm, and are looked for later.
            fields << field.to_arrow_field.with_nullable(true)
          end
          missing.each do |field|
            columns << Defaults.written(field, batch.physical_row_count, @pool)
            fields << field.to_arrow_field.with_nullable(true)
          end
          completed = Arrow::RecordBatch.new(Arrow::Schema.new(fields), columns, batch.physical_row_count, batch.selection.try(&.retain))
        rescue ex
          columns.each(&.release)
          raise ex
        end
        begin
          check_nulls(completed)
          completed
        rescue ex
          completed.release
          raise ex
        end
      end

      private def write_group(batches : Array(Arrow::RecordBatch), partition : Hash(String, String)) : Nil
        return write_file(batches, partition) if @order.unsorted? || !@order.supported?
        sorted = Sorting.sort(batches, @order, @schema, @pool)
        begin
          write_file([sorted], partition)
        ensure
          sorted.release
        end
      end

      private def write_file(batches : Array(Arrow::RecordBatch), partition : Hash(String, String)) : Nil
        stats = StatsCollector.collect(batches, @schema)
        encoded = @output.encode(batches, @stored)
        path = "data/#{Partitioning.directory(partition)}part-#{UUID.random}.#{@output.extension}"
        file = DataFile.new(
          file_path: @locations.record(path),
          record_count: stats.record_count,
          file_size_in_bytes: encoded.data.size.to_i64,
          file_format: encoded.format.label,
          partition: partition,
          lower_bounds: @metrics.bounds(stats.lower_bounds, @schema, upper: false),
          upper_bounds: @metrics.bounds(stats.upper_bounds, @schema, upper: true),
          null_value_counts: @metrics.counts(encoded.null_value_counts.merge(stats.null_value_counts)),
          partition_spec_id: @spec.spec_id,
        )
        file.value_counts = @metrics.counts(encoded.value_counts.merge(stats.null_value_counts.transform_values { stats.record_count }))
        file.nan_value_counts = @metrics.counts(stats.nan_value_counts)
        file.column_sizes = @metrics.counts(encoded.column_sizes)
        file.split_offsets = encoded.split_offsets
        file.sort_order_id = @order.order_id unless @order.unsorted? || !@order.supported?
        # Even a write that fails may leave a file.
        @files << file
        Boundary.guard("data file #{path.inspect}") { @store.put(IcebergTable.resolve_store_path(@table_path, path), encoded.data) }
      end
    end
  end
end
