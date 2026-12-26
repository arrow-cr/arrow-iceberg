require "json"
require "./errors"
require "./manifest"
require "./metadata"
require "./rest_types"
require "./values"
require "./literals"

module Arrow
  module Iceberg
    # A data file to read, as planned by a catalog. See `RestClient#plan_table_scan`.
    struct FileScanTask
      # File to read.
      getter data_file : DataFile

      # Delete files that apply to `#data_file`, regardless of their sequence numbers.
      getter delete_files : Array(DataFile)

      # What is left to be checked for the rows of the file, in the JSON form of Iceberg
      # expressions, if the catalog tells.
      getter residual : JSON::Any?

      # Creates a task.
      def initialize(@data_file : DataFile, @delete_files : Array(DataFile) = [] of DataFile, @residual : JSON::Any? = nil)
      end
    end

    # Result of a scan planned by a catalog. See `RestClient#plan_table_scan`.
    struct PlannedScan
      # Files to read.
      getter tasks : Array(FileScanTask)

      # Credentials for reading them, if the catalog returned some.
      getter storage_credentials : Array(StorageCredential)

      # Creates a result.
      def initialize(@tasks : Array(FileScanTask), @storage_credentials : Array(StorageCredential) = [] of StorageCredential)
      end
    end

    # :nodoc:
    # Data and delete files in the JSON form of the REST protocol.
    struct ContentFiles
      private CONTENTS = {"data", "position-deletes", "equality-deletes"}

      def initialize(@metadata : IcebergTableMetadata)
        @fields = @metadata.all_fields
      end

      # Writes `file` with the statistics of the columns `stats`, or none.
      def write(json : JSON::Builder, file : DataFile, stats : Set(Int32)?) : Nil
        spec = spec_of(file.partition_spec_id || @metadata.default_spec_id)
        json.object do
          json.field "content", CONTENTS[file.content]
          json.field "file-path", file.file_path
          json.field "file-format", file.file_format.downcase
          json.field "spec-id", spec.spec_id
          json.field("partition") { json.array { spec.fields.each { |pf| partition_value(file.partition[pf.name]?, pf).to_json(json) } } }
          json.field "file-size-in-bytes", file.file_size_in_bytes
          json.field "record-count", file.record_count
          file.key_metadata.try { |bytes| json.field "key-metadata", bytes.hexstring }
          file.split_offsets.try { |offsets| json.field "split-offsets", offsets }
          file.sort_order_id.try { |id| json.field "sort-order-id", id }
          case
          when file.equality_deletes? then json.field "equality-ids", file.equality_ids
          when file.position_deletes?
            file.content_offset.try { |offset| json.field "content-offset", offset }
            file.content_size_in_bytes.try { |size| json.field "content-size-in-bytes", size }
            # Not part of the specification, but known to readers of deletion vectors.
            DeleteIndex.target(file).try { |path| json.field "referenced-data-file", path }
          else
            file.first_row_id.try { |id| json.field "first-row-id", id }
            write_statistics(json, file, stats) if stats
          end
        end
      end

      private def write_statistics(json : JSON::Builder, file : DataFile, wanted : Set(Int32)) : Nil
        {
          "column-sizes" => file.column_sizes, "value-counts" => file.value_counts,
          "null-value-counts" => file.null_value_counts, "nan-value-counts" => file.nan_value_counts,
        }.each do |name, counts|
          known = counts.select { |id, _| wanted.includes?(id) }
          write_map(json, name, known) unless known.empty?
        end
        { {"lower-bounds", file.lower_bounds}, {"upper-bounds", file.upper_bounds} }.each do |(name, bounds)|
          known = bounds.compact_map do |id, text|
            next unless wanted.includes?(id) && (field = @fields.field_by_id(id))
            value_of(text, field).try { |value| {id, value} }
          end
          write_map(json, name, known.to_h) unless known.empty?
        end
      end

      private def write_map(json : JSON::Builder, name : String, map) : Nil
        json.field(name) { json.object { json.field "keys", map.keys; json.field "values", map.values } }
      end

      # Reads a file of any kind.
      def read(any : JSON::Any) : DataFile
        kind = any["content"].as_s.downcase.tr("_", "-")
        content = CONTENTS.index(kind) || raise ArgumentError.new("Unknown content #{kind.inspect} of an Iceberg file")
        spec = spec_of(any["spec-id"].as_i)
        file = DataFile.new(
          file_path: any["file-path"].as_s,
          record_count: count(any["record-count"]),
          file_size_in_bytes: count(any["file-size-in-bytes"]),
          file_format: any["file-format"].as_s.upcase,
          partition: partition(any["partition"]?, spec),
          lower_bounds: bounds(any["lower-bounds"]?),
          upper_bounds: bounds(any["upper-bounds"]?),
          null_value_counts: counts(any["null-value-counts"]?) || {} of Int32 => Int64,
          content: content,
          equality_ids: any["equality-ids"]?.try(&.as_a?).try(&.map(&.as_i)) || [] of Int32,
          partition_spec_id: spec.spec_id,
        )
        file.column_sizes = counts(any["column-sizes"]?)
        file.value_counts = counts(any["value-counts"]?)
        file.nan_value_counts = counts(any["nan-value-counts"]?)
        file.key_metadata = any["key-metadata"]?.try(&.as_s?).try(&.hexbytes)
        file.split_offsets = any["split-offsets"]?.try(&.as_a?).try(&.map(&.as_i64))
        file.sort_order_id = any["sort-order-id"]?.try(&.as_i?)
        file.first_row_id = any["first-row-id"]?.try(&.as_i64?)
        file.content_offset = any["content-offset"]?.try(&.as_i64?)
        file.content_size_in_bytes = any["content-size-in-bytes"]?.try(&.as_i64?)
        file.referenced_data_file = any["referenced-data-file"]?.try(&.as_s?)
        file
      end

      private def count(any : JSON::Any) : Int64
        value = any.as_i64
        value < 0 ? raise(ArgumentError.new("Invalid count #{value} of an Iceberg file")) : value
      end

      private def spec_of(id : Int32) : IcebergPartitionSpec
        @metadata.partition_spec_by_id(id) || raise ArgumentError.new("Unknown Iceberg partition spec #{id}")
      end

      private def partition(any : JSON::Any?, spec : IcebergPartitionSpec) : Hash(String, String)
        values = {} of String => String
        return values if any.nil? || any.raw.nil?
        # Earlier versions of the reference implementation send values by the id of their field.
        by_id = any.as_h?
        list = any.as_a unless by_id
        raise ArgumentError.new("An Iceberg file has #{list.size} partition values instead of #{spec.fields.size}") if list && list.size != spec.fields.size
        spec.fields.each_with_index do |pf, i|
          value = list ? list[i] : by_id.try(&.[pf.field_id.to_s]?)
          next if value.nil? || value.raw.nil?
          partition_text(value, pf).try { |text| values[pf.name] = text }
        end
        values
      end

      # Whether the values of `pf` are numbers that are no values of its column.
      private def derived?(pf : PartitionField) : Bool
        PartitionTransform.temporal?(pf.transform) || pf.transform.starts_with?("bucket[")
      end

      private def partition_value(text : String?, pf : PartitionField) : JSON::Any
        return JSON::Any.new(nil) if text.nil?
        # The specification defines days as dates.
        return JSON::Any.new(text) if pf.transform == "day"
        return JSON::Any.new(PartitionTransform.temporal_ordinal(pf.transform, text).try(&.to_i64)) if PartitionTransform.temporal?(pf.transform)
        return JSON::Any.new(text.to_i64) if derived?(pf)
        field = @fields.field_by_id(pf.source_id)
        field.try { |found| value_of(text, found) } || JSON::Any.new(text)
      end

      private def partition_text(value : JSON::Any, pf : PartitionField) : String?
        if derived?(pf)
          return value.as_s? || PartitionTransform.temporal_label("day", value.as_i) if pf.transform == "day"
          number = value.as_i
          return PartitionTransform.temporal?(pf.transform) ? PartitionTransform.temporal_label(pf.transform, number) : number.to_s
        end
        field = @fields.field_by_id(pf.source_id) || return
        text_of(value, field)
      end

      # JSON form of the value that `text` is the string form of.
      private def value_of(text : String, field : IcebergField) : JSON::Any?
        return if field.nested?
        type = field.to_arrow_type
        value = field.type == "binary" ? text.to_slice : Literals.parse(text, type)
        # JSON has no numbers for these.
        return JSON::Any.new(text) if value.is_a?(Float32 | Float64) && !value.finite?
        value.nil? ? nil : SingleValueJson.dump(value, field.type, type)
      rescue Arrow::SchemaError
        nil
      end

      private def text_of(value : JSON::Any, field : IcebergField) : String?
        return if field.nested?
        return value.as_s if value.as_s?.try(&.in?("NaN", "Infinity", "-Infinity")) && field.type.in?("float", "double")
        type = field.to_arrow_type
        Literals.format(SingleValueJson.parse(value, field.type, type), type, field.type)
      end

      private def counts(any : JSON::Any?) : Hash(Int32, Int64)?
        pairs(any).try(&.to_h { |id, value| {id, value.as_i64} })
      end

      # Bounds in the form of the specification, or as bytes in the hexadecimal form that the
      # reference implementation sends. If it could be either, they are left out.
      private def bounds(any : JSON::Any?) : Hash(Int32, String)
        found = {} of Int32 => String
        pairs(any).try &.each do |id, value|
          field = @fields.field_by_id(id) || next
          next if field.nested?
          raw = value.as_s?
          if raw.nil? || !(bytes = raw.hexbytes?)
            text_of(value, field).try { |text| found[id] = text }
          elsif !(field.type.in?("string", "binary") || field.type.starts_with?("fixed["))
            unit = field.arrow_time_unit.try { |name| Arrow::TimeUnit.from_name?(name) }
            BoundsCodec.decode_bound(bytes, field.type, unit).try { |text| found[id] = text }
          end
        end
        found
      end

      private def pairs(any : JSON::Any?) : Array({Int32, JSON::Any})?
        return if any.nil? || any.raw.nil?
        keys, values = any["keys"].as_a, any["values"].as_a
        raise ArgumentError.new("Statistics of an Iceberg file have #{keys.size} keys for #{values.size} values") if keys.size != values.size
        keys.map_with_index { |key, i| {key.as_i, values[i]} }
      end
    end

    # :nodoc:
    # Tasks of a planned scan in the JSON form of the REST protocol.
    module ScanTasksJson
      extend self

      # Writes the fields for `tasks` into an object.
      def write(json : JSON::Builder, tasks : Array(FileScanTask), files : ContentFiles, stats : Set(Int32)?) : Nil
        positions = {} of {String, Int64?} => Int32
        deletes = [] of DataFile
        tasks.each do |task|
          task.delete_files.each do |file|
            next if positions.has_key?(file.key)
            positions[file.key] = deletes.size
            deletes << file
          end
        end
        json.field("delete-files") { json.array { deletes.each { |file| files.write(json, file, nil) } } } unless deletes.empty?
        json.field("file-scan-tasks") do
          json.array do
            tasks.each do |task|
              json.object do
                json.field("data-file") { files.write(json, task.data_file, stats) }
                json.field "delete-file-references", task.delete_files.map { |file| positions[file.key] } unless task.delete_files.empty?
                task.residual.try { |residual| json.field "residual-filter", residual }
              end
            end
          end
        end
      end

      def read(any : JSON::Any, files : ContentFiles) : Array(FileScanTask)
        deletes = (any["delete-files"]?.try(&.as_a?) || [] of JSON::Any).map do |raw|
          file = files.read(raw)
          file.data? ? raise(ArgumentError.new("Iceberg data file #{file.file_path.inspect} is among the delete files")) : file
        end
        (any["file-scan-tasks"]?.try(&.as_a?) || [] of JSON::Any).map do |raw|
          file = files.read(raw["data-file"])
          raise ArgumentError.new("Iceberg delete file #{file.file_path.inspect} is among the data files") unless file.data?
          references = raw["delete-file-references"]?.try(&.as_a?) || [] of JSON::Any
          applied = references.map do |reference|
            position = reference.as_i
            0 <= position < deletes.size ? deletes[position] : raise ArgumentError.new("An Iceberg scan task refers to delete file #{position} of #{deletes.size}")
          end
          FileScanTask.new(file, applied, raw["residual-filter"]?)
        end
      end
    end
  end
end
