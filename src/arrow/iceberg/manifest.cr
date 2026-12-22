require "json"
require "arrow-avro"
require "./schema"

module Arrow
  module Iceberg
    # Apache Iceberg v2 Appendix D single-value binary serialization for column
    # lower/upper bounds stored inside Avro manifest files, plus Avro OCF magic detection.
    module BoundsCodec
      extend self

      # Returns `true` if `data` starts with the Avro OCF magic header (`Obj\x01`).
      def ocf?(data : Bytes) : Bool
        data.size >= 4 &&
          data[0] == Arrow::Avro::OCF_MAGIC[0] &&
          data[1] == Arrow::Avro::OCF_MAGIC[1] &&
          data[2] == Arrow::Avro::OCF_MAGIC[2] &&
          data[3] == Arrow::Avro::OCF_MAGIC[3]
      end

      def encode_bound(value_str : String, iceberg_type : String) : Bytes?
        case iceberg_type.downcase
        when "boolean"
          b = value_str.downcase == "true" ? 1_u8 : 0_u8
          Bytes[b]
        when "int", "integer", "date"
          v = value_str.to_i32? || return nil
          io = IO::Memory.new(4)
          io.write_bytes(v, IO::ByteFormat::LittleEndian)
          io.to_slice.dup
        when "long", "timestamp", "timestamptz"
          v = value_str.to_i64? || return nil
          io = IO::Memory.new(8)
          io.write_bytes(v, IO::ByteFormat::LittleEndian)
          io.to_slice.dup
        when "float"
          v = value_str.to_f32? || return nil
          io = IO::Memory.new(4)
          io.write_bytes(v, IO::ByteFormat::LittleEndian)
          io.to_slice.dup
        when "double"
          v = value_str.to_f64? || return nil
          io = IO::Memory.new(8)
          io.write_bytes(v, IO::ByteFormat::LittleEndian)
          io.to_slice.dup
        when "string", "binary"
          value_str.to_slice.dup
        else
          nil
        end
      end

      def decode_bound(bytes : Bytes, iceberg_type : String) : String?
        case iceberg_type.downcase
        when "boolean"
          return nil if bytes.empty?
          bytes[0] != 0_u8 ? "true" : "false"
        when "int", "integer", "date"
          return nil if bytes.size < 4
          IO::Memory.new(bytes).read_bytes(Int32, IO::ByteFormat::LittleEndian).to_s
        when "long", "timestamp", "timestamptz"
          return nil if bytes.size < 8
          IO::Memory.new(bytes).read_bytes(Int64, IO::ByteFormat::LittleEndian).to_s
        when "float"
          return nil if bytes.size < 4
          IO::Memory.new(bytes).read_bytes(Float32, IO::ByteFormat::LittleEndian).to_s
        when "double"
          return nil if bytes.size < 8
          IO::Memory.new(bytes).read_bytes(Float64, IO::ByteFormat::LittleEndian).to_s
        when "string", "binary"
          String.new(bytes)
        else
          nil
        end
      end
    end

    # Iceberg v2 data or delete file descriptor with partition tuple and per-column min/max bounds.
    class DataFile
      CONTENT_DATA             = 0
      CONTENT_POSITION_DELETES = 1
      CONTENT_EQUALITY_DELETES = 2

      getter file_path : String
      getter file_format : String
      getter partition : Hash(String, String)
      getter record_count : Int64
      getter file_size_in_bytes : Int64
      getter lower_bounds : Hash(Int32, String)
      getter upper_bounds : Hash(Int32, String)
      getter null_value_counts : Hash(Int32, Int64)
      getter content : Int32
      getter equality_ids : Array(Int32)

      def initialize(
        @file_path : String,
        @record_count : Int64,
        @file_size_in_bytes : Int64,
        @file_format : String = "PARQUET",
        @partition : Hash(String, String) = {} of String => String,
        @lower_bounds : Hash(Int32, String) = {} of Int32 => String,
        @upper_bounds : Hash(Int32, String) = {} of Int32 => String,
        @null_value_counts : Hash(Int32, Int64) = {} of Int32 => Int64,
        @content : Int32 = CONTENT_DATA,
        @equality_ids : Array(Int32) = [] of Int32,
      )
      end

      def data? : Bool
        @content == CONTENT_DATA
      end

      def position_deletes? : Bool
        @content == CONTENT_POSITION_DELETES
      end

      def equality_deletes? : Bool
        @content == CONTENT_EQUALITY_DELETES
      end

      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "content", @content
          json.field "file-path", @file_path
          json.field "file-format", @file_format
          json.field "partition" do
            json.object do
              @partition.each { |k, v| json.field k, v }
            end
          end
          json.field "record-count", @record_count
          json.field "file-size-in-bytes", @file_size_in_bytes
          json.field "lower-bounds" do
            json.object do
              @lower_bounds.each { |k, v| json.field k.to_s, v }
            end
          end
          json.field "upper-bounds" do
            json.object do
              @upper_bounds.each { |k, v| json.field k.to_s, v }
            end
          end
          unless @null_value_counts.empty?
            json.field "null-value-counts" do
              json.object do
                @null_value_counts.each { |k, v| json.field k.to_s, v }
              end
            end
          end
          unless @equality_ids.empty?
            json.field "equality-ids" do
              json.array { @equality_ids.each { |id| json.number(id) } }
            end
          end
        end
      end

      def self.from_json_any(any : JSON::Any) : DataFile
        partition = {} of String => String
        if raw_p = any["partition"]?.try(&.as_h?)
          raw_p.each { |k, v| partition[k] = v.as_s? || v.to_json }
        end

        lower = {} of Int32 => String
        if raw_l = any["lower-bounds"]?.try(&.as_h?)
          raw_l.each do |k, v|
            if fid = k.to_i?
              lower[fid] = v.as_s? || v.to_json
            end
          end
        end

        upper = {} of Int32 => String
        if raw_u = any["upper-bounds"]?.try(&.as_h?)
          raw_u.each do |k, v|
            if fid = k.to_i?
              upper[fid] = v.as_s? || v.to_json
            end
          end
        end

        null_counts = {} of Int32 => Int64
        if raw_n = any["null-value-counts"]?.try(&.as_h?)
          raw_n.each do |k, v|
            if fid = k.to_i?
              null_counts[fid] = v.as_i64
            end
          end
        end

        eq_ids = [] of Int32
        if raw_eq = any["equality-ids"]?.try(&.as_a?)
          raw_eq.each { |e| eq_ids << e.as_i }
        end

        new(
          file_path: any["file-path"].as_s,
          record_count: any["record-count"].as_i64,
          file_size_in_bytes: any["file-size-in-bytes"].as_i64,
          file_format: any["file-format"]?.try(&.as_s?) || "PARQUET",
          partition: partition,
          lower_bounds: lower,
          upper_bounds: upper,
          null_value_counts: null_counts,
          content: any["content"]?.try(&.as_i?) || CONTENT_DATA,
          equality_ids: eq_ids,
        )
      rescue ex : KeyError | TypeCastError
        raise Arrow::Error.new("Invalid Iceberg DataFile JSON: #{ex.message}")
      end
    end

    # Status of a `ManifestEntry` per Apache Iceberg v2 specification.
    enum ManifestEntryStatus : Int32
      Existing = 0
      Added    = 1
      Deleted  = 2
    end

    # Single entry inside an Iceberg manifest file.
    class ManifestEntry
      getter status : ManifestEntryStatus
      getter snapshot_id : Int64
      getter sequence_number : Int64
      getter data_file : DataFile

      def initialize(
        @status : ManifestEntryStatus,
        @snapshot_id : Int64,
        @data_file : DataFile,
        @sequence_number : Int64 = 0_i64,
      )
      end

      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "status", @status.value
          json.field "snapshot-id", @snapshot_id
          json.field "sequence-number", @sequence_number
          json.field "data-file" do
            @data_file.to_json(json)
          end
        end
      end

      def self.from_json_any(any : JSON::Any) : ManifestEntry
        status_int = any["status"].as_i
        status = ManifestEntryStatus.from_value(status_int)
        new(
          status: status,
          snapshot_id: any["snapshot-id"].as_i64,
          data_file: DataFile.from_json_any(any["data-file"]),
          sequence_number: any["sequence-number"]?.try(&.as_i64?) || 0_i64,
        )
      rescue ex : KeyError | TypeCastError | ArgumentError
        raise Arrow::Error.new("Invalid Iceberg ManifestEntry JSON: #{ex.message}")
      end
    end

    # Manifest file descriptor (serialized into a `ManifestList`) and its Avro OCF
    # entries document (stored at `metadata/snap-<id>-m<n>.avro`), reusing `Arrow::Avro`.
    # Also retains JSON parsing support for backward compatibility.
    class ManifestFile
      CONTENT_DATA    = 0
      CONTENT_DELETES = 1

      getter manifest_path : String
      getter manifest_length : Int64
      getter partition_spec_id : Int32
      getter content : Int32
      getter sequence_number : Int64
      getter min_sequence_number : Int64
      getter added_snapshot_id : Int64
      getter added_files_count : Int32
      getter existing_files_count : Int32
      getter deleted_files_count : Int32
      getter added_rows_count : Int64
      getter existing_rows_count : Int64
      getter deleted_rows_count : Int64
      getter entries : Array(ManifestEntry)

      def initialize(
        @manifest_path : String,
        @manifest_length : Int64,
        @partition_spec_id : Int32,
        @sequence_number : Int64,
        @added_snapshot_id : Int64,
        @added_files_count : Int32 = 0,
        @existing_files_count : Int32 = 0,
        @deleted_files_count : Int32 = 0,
        @added_rows_count : Int64 = 0_i64,
        @existing_rows_count : Int64 = 0_i64,
        @deleted_rows_count : Int64 = 0_i64,
        @content : Int32 = CONTENT_DATA,
        @entries : Array(ManifestEntry) = [] of ManifestEntry,
        min_sequence_number : Int64? = nil,
      )
        @min_sequence_number = min_sequence_number || @sequence_number
      end

      def deletes? : Bool
        @content == CONTENT_DELETES
      end

      def self.build(
        manifest_path : String,
        partition_spec_id : Int32,
        sequence_number : Int64,
        snapshot_id : Int64,
        entries : Array(ManifestEntry),
        content : Int32 = CONTENT_DATA,
      ) : {ManifestFile, String}
        added_files, existing_files, deleted_files, added_rows, existing_rows, deleted_rows, min_seq =
          summarize_entries(entries, sequence_number)

        body = JSON.build do |json|
          json.object do
            json.field "format-version", 2
            json.field "content", content
            json.field "partition-spec-id", partition_spec_id
            json.field "entries" do
              json.array do
                entries.each(&.to_json(json))
              end
            end
          end
        end

        mf = new(
          manifest_path: manifest_path,
          manifest_length: body.bytesize.to_i64,
          partition_spec_id: partition_spec_id,
          sequence_number: sequence_number,
          added_snapshot_id: snapshot_id,
          added_files_count: added_files,
          existing_files_count: existing_files,
          deleted_files_count: deleted_files,
          added_rows_count: added_rows,
          existing_rows_count: existing_rows,
          deleted_rows_count: deleted_rows,
          content: content,
          entries: entries,
          min_sequence_number: min_seq,
        )
        {mf, body}
      end

      # Builds an Apache Iceberg v2 spec-compliant Avro OCF manifest file via `Arrow::Avro::OcfWriter`.
      def self.build_avro(
        manifest_path : String,
        iceberg_schema : IcebergSchema,
        partition_spec : IcebergPartitionSpec,
        sequence_number : Int64,
        snapshot_id : Int64,
        entries : Array(ManifestEntry),
        content : Int32 = CONTENT_DATA,
        codec : Arrow::Avro::OcfCodec = Arrow::Avro::OcfCodec::Null,
      ) : {ManifestFile, Bytes}
        added_files, existing_files, deleted_files, added_rows, existing_rows, deleted_rows, min_seq =
          summarize_entries(entries, sequence_number)

        part_avro_types = partition_spec.fields.map do |pf|
          {pf, partition_field_avro_type(pf, iceberg_schema)}
        end

        avro_schema_json = build_manifest_entry_avro_schema(part_avro_types)
        avro_schema = Arrow::Avro::Schema.parse(avro_schema_json)
        part_spec_json = JSON.build do |json|
          json.array do
            partition_spec.fields.each(&.to_json(json))
          end
        end

        extra_meta = Hash(String, String | Bytes).new
        extra_meta["schema"] = iceberg_schema.to_json_string
        extra_meta["schema-id"] = iceberg_schema.schema_id.to_s
        extra_meta["partition-spec"] = part_spec_json
        extra_meta["partition-spec-id"] = partition_spec.spec_id.to_s
        extra_meta["format-version"] = "2"
        extra_meta["content"] = (content == CONTENT_DATA ? "data" : "deletes")

        io = IO::Memory.new(4096)
        Arrow::Avro::OcfWriter.open(io, avro_schema, codec: codec, metadata: extra_meta) do |writer|
          entries.each do |entry|
            writer.append(encode_manifest_entry_record(entry, iceberg_schema, part_avro_types))
          end
        end
        avro_bytes = io.to_slice.dup

        mf = new(
          manifest_path: manifest_path,
          manifest_length: avro_bytes.size.to_i64,
          partition_spec_id: partition_spec.spec_id,
          sequence_number: sequence_number,
          added_snapshot_id: snapshot_id,
          added_files_count: added_files,
          existing_files_count: existing_files,
          deleted_files_count: deleted_files,
          added_rows_count: added_rows,
          existing_rows_count: existing_rows,
          deleted_rows_count: deleted_rows,
          content: content,
          entries: entries,
          min_sequence_number: min_seq,
        )
        {mf, avro_bytes}
      end

      # Parses manifest entries from either Apache Iceberg v2 Avro OCF or legacy JSON.
      def self.parse_entries(raw : Bytes, fallback_schema : IcebergSchema? = nil) : Array(ManifestEntry)
        if BoundsCodec.ocf?(raw)
          parse_entries_avro(raw, fallback_schema)
        else
          parse_entries_json(String.new(raw))
        end
      end

      def self.parse_entries_avro(raw : Bytes, fallback_schema : IcebergSchema? = nil) : Array(ManifestEntry)
        reader = Arrow::Avro::OcfReader.new(IO::Memory.new(raw, writable: false))
        schema : IcebergSchema? = if s_json = reader.metadata_string("schema")
          IcebergSchema.from_json_any(JSON.parse(s_json))
        else
          fallback_schema
        end

        entries = [] of ManifestEntry
        reader.each do |val|
          rec = val.as(Hash(String, Arrow::Avro::Value))
          status_int = rec["status"].as(Int32)
          status = ManifestEntryStatus.from_value(status_int)
          snap_id = rec["snapshot_id"]?.as?(Int64) || 0_i64
          seq_num = rec["sequence_number"]?.as?(Int64) || 0_i64
          df_rec = rec["data_file"].as(Hash(String, Arrow::Avro::Value))

          content = df_rec["content"]?.as?(Int32) || DataFile::CONTENT_DATA
          file_path = df_rec["file_path"].as(String)
          file_format = df_rec["file_format"]?.as?(String) || "PARQUET"
          record_count = df_rec["record_count"].as(Int64)
          file_size = df_rec["file_size_in_bytes"].as(Int64)

          partition = {} of String => String
          if part_rec = df_rec["partition"]?.as?(Hash(String, Arrow::Avro::Value))
            part_rec.each do |k, v|
              next if v.nil?
              partition[k] = v.is_a?(Bytes) ? String.new(v) : v.to_s
            end
          end

          null_counts = {} of Int32 => Int64
          if nc_arr = df_rec["null_value_counts"]?.as?(Array(Arrow::Avro::Value))
            nc_arr.each do |item|
              kv = item.as(Hash(String, Arrow::Avro::Value))
              null_counts[kv["key"].as(Int32)] = kv["value"].as(Int64)
            end
          end

          lower = {} of Int32 => String
          if lb_arr = df_rec["lower_bounds"]?.as?(Array(Arrow::Avro::Value))
            lb_arr.each do |item|
              kv = item.as(Hash(String, Arrow::Avro::Value))
              fid = kv["key"].as(Int32)
              raw_val = kv["value"].as(Bytes)
              if s = schema
                if f = s.field_by_id(fid)
                  if dec = BoundsCodec.decode_bound(raw_val, f.type)
                    lower[fid] = dec
                  end
                end
              end
            end
          end

          upper = {} of Int32 => String
          if ub_arr = df_rec["upper_bounds"]?.as?(Array(Arrow::Avro::Value))
            ub_arr.each do |item|
              kv = item.as(Hash(String, Arrow::Avro::Value))
              fid = kv["key"].as(Int32)
              raw_val = kv["value"].as(Bytes)
              if s = schema
                if f = s.field_by_id(fid)
                  if dec = BoundsCodec.decode_bound(raw_val, f.type)
                    upper[fid] = dec
                  end
                end
              end
            end
          end

          eq_ids = [] of Int32
          if eq_arr = df_rec["equality_ids"]?.as?(Array(Arrow::Avro::Value))
            eq_arr.each { |e| eq_ids << e.as(Int32) }
          end

          df = DataFile.new(
            file_path: file_path,
            record_count: record_count,
            file_size_in_bytes: file_size,
            file_format: file_format,
            partition: partition,
            lower_bounds: lower,
            upper_bounds: upper,
            null_value_counts: null_counts,
            content: content,
            equality_ids: eq_ids,
          )
          entries << ManifestEntry.new(status: status, snapshot_id: snap_id, data_file: df, sequence_number: seq_num)
        end
        entries
      end

      def self.parse_entries_json(raw : String) : Array(ManifestEntry)
        parsed = JSON.parse(raw)
        raw_entries = parsed["entries"]?.try(&.as_a?) || raise Arrow::Error.new("Invalid Iceberg manifest JSON: missing 'entries'")
        raw_entries.map { |e| ManifestEntry.from_json_any(e) }
      rescue ex : JSON::ParseException | KeyError | TypeCastError
        raise Arrow::Error.new("Failed to parse Iceberg manifest JSON: #{ex.message}")
      end

      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "manifest-path", @manifest_path
          json.field "manifest-length", @manifest_length
          json.field "partition-spec-id", @partition_spec_id
          json.field "content", @content
          json.field "sequence-number", @sequence_number
          json.field "added-snapshot-id", @added_snapshot_id
          json.field "added-data-files-count", @added_files_count
          json.field "existing-data-files-count", @existing_files_count
          json.field "deleted-data-files-count", @deleted_files_count
          json.field "added-rows-count", @added_rows_count
          json.field "existing-rows-count", @existing_rows_count
          json.field "deleted-rows-count", @deleted_rows_count
        end
      end

      def self.from_json_any(any : JSON::Any) : ManifestFile
        new(
          manifest_path: any["manifest-path"].as_s,
          manifest_length: any["manifest-length"].as_i64,
          partition_spec_id: any["partition-spec-id"]?.try(&.as_i?) || 0,
          sequence_number: any["sequence-number"]?.try(&.as_i64?) || 0_i64,
          added_snapshot_id: any["added-snapshot-id"]?.try(&.as_i64?) || 0_i64,
          added_files_count: any["added-data-files-count"]?.try(&.as_i?) || 0,
          existing_files_count: any["existing-data-files-count"]?.try(&.as_i?) || 0,
          deleted_files_count: any["deleted-data-files-count"]?.try(&.as_i?) || 0,
          added_rows_count: any["added-rows-count"]?.try(&.as_i64?) || 0_i64,
          existing_rows_count: any["existing-rows-count"]?.try(&.as_i64?) || 0_i64,
          deleted_rows_count: any["deleted-rows-count"]?.try(&.as_i64?) || 0_i64,
          content: any["content"]?.try(&.as_i?) || CONTENT_DATA,
        )
      rescue ex : KeyError | TypeCastError
        raise Arrow::Error.new("Invalid Iceberg ManifestFile JSON: #{ex.message}")
      end

      private def self.summarize_entries(
        entries : Array(ManifestEntry),
        default_seq : Int64,
      ) : {Int32, Int32, Int32, Int64, Int64, Int64, Int64}
        added_files = 0
        existing_files = 0
        deleted_files = 0
        added_rows = 0_i64
        existing_rows = 0_i64
        deleted_rows = 0_i64
        min_seq : Int64? = nil

        entries.each do |e|
          if ms = min_seq
            min_seq = e.sequence_number if e.sequence_number < ms
          else
            min_seq = e.sequence_number
          end
          case e.status
          when .added?
            added_files += 1
            added_rows += e.data_file.record_count
          when .existing?
            existing_files += 1
            existing_rows += e.data_file.record_count
          when .deleted?
            deleted_files += 1
            deleted_rows += e.data_file.record_count
          end
        end

        {added_files, existing_files, deleted_files, added_rows, existing_rows, deleted_rows, min_seq || default_seq}
      end

      private def self.partition_field_avro_type(pf : PartitionField, schema : IcebergSchema) : String
        if pf.transform.starts_with?("bucket[")
          return "int"
        end
        if pf.transform == "identity" || pf.transform.starts_with?("truncate[")
          if src = schema.field_by_id(pf.source_id)
            return case src.type.downcase
            when "boolean"                          then "boolean"
            when "int", "integer", "date"           then "int"
            when "long", "timestamp", "timestamptz" then "long"
            when "float"                            then "float"
            when "double"                           then "double"
            when "binary"                           then "bytes"
            else                                         "string"
            end
          end
        end
        "string"
      end

      private def self.build_manifest_entry_avro_schema(part_avro_types : Array({PartitionField, String})) : String
        JSON.build do |json|
          json.object do
            json.field "type", "record"
            json.field "name", "manifest_entry"
            json.field "fields" do
              json.array do
                avro_field(json, "status", "int", 0)
                avro_nullable_field(json, "snapshot_id", "long", 1)
                avro_nullable_field(json, "sequence_number", "long", 3)
                avro_nullable_field(json, "file_sequence_number", "long", 4)
                json.object do
                  json.field "name", "data_file"
                  json.field "field-id", 2
                  json.field "type" do
                    json.object do
                      json.field "type", "record"
                      json.field "name", "r2"
                      json.field "fields" do
                        json.array do
                          avro_field(json, "content", "int", 134)
                          avro_field(json, "file_path", "string", 100)
                          avro_field(json, "file_format", "string", 101)
                          json.object do
                            json.field "name", "partition"
                            json.field "field-id", 102
                            json.field "type" do
                              json.object do
                                json.field "type", "record"
                                json.field "name", "r102"
                                json.field "fields" do
                                  json.array do
                                    part_avro_types.each do |(pf, atype)|
                                      avro_nullable_field(json, pf.name, atype, pf.field_id)
                                    end
                                  end
                                end
                              end
                            end
                          end
                          avro_field(json, "record_count", "long", 103)
                          avro_field(json, "file_size_in_bytes", "long", 104)
                          avro_nullable_kv_map(json, "column_sizes", 108, "k117_v118", 117, "long", 118)
                          avro_nullable_kv_map(json, "value_counts", 109, "k119_v120", 119, "long", 120)
                          avro_nullable_kv_map(json, "null_value_counts", 110, "k121_v122", 121, "long", 122)
                          avro_nullable_kv_map(json, "nan_value_counts", 137, "k138_v139", 138, "long", 139)
                          avro_nullable_kv_map(json, "lower_bounds", 125, "k126_v127", 126, "bytes", 127)
                          avro_nullable_kv_map(json, "upper_bounds", 128, "k129_v130", 129, "bytes", 130)
                          avro_nullable_field(json, "key_metadata", "bytes", 131)
                          avro_nullable_array(json, "split_offsets", 132, "long", 133)
                          avro_nullable_array(json, "equality_ids", 135, "int", 136)
                          avro_nullable_field(json, "sort_order_id", "int", 140)
                        end
                      end
                    end
                  end
                end
              end
            end
          end
        end
      end

      private def self.avro_field(json : JSON::Builder, name : String, type : String, field_id : Int32) : Nil
        json.object do
          json.field "name", name
          json.field "type", type
          json.field "field-id", field_id
        end
      end

      private def self.avro_nullable_field(json : JSON::Builder, name : String, type : String, field_id : Int32) : Nil
        json.object do
          json.field "name", name
          json.field "type" do
            json.array do
              json.string "null"
              json.string type
            end
          end
          json.field "default", nil
          json.field "field-id", field_id
        end
      end

      private def self.avro_nullable_kv_map(
        json : JSON::Builder,
        name : String,
        field_id : Int32,
        rec_name : String,
        key_id : Int32,
        val_type : String,
        val_id : Int32,
      ) : Nil
        json.object do
          json.field "name", name
          json.field "type" do
            json.array do
              json.string "null"
              json.object do
                json.field "type", "array"
                json.field "logicalType", "map"
                json.field "items" do
                  json.object do
                    json.field "type", "record"
                    json.field "name", rec_name
                    json.field "fields" do
                      json.array do
                        avro_field(json, "key", "int", key_id)
                        avro_field(json, "value", val_type, val_id)
                      end
                    end
                  end
                end
              end
            end
          end
          json.field "default", nil
          json.field "field-id", field_id
        end
      end

      private def self.avro_nullable_array(
        json : JSON::Builder,
        name : String,
        field_id : Int32,
        elem_type : String,
        elem_id : Int32,
      ) : Nil
        json.object do
          json.field "name", name
          json.field "type" do
            json.array do
              json.string "null"
              json.object do
                json.field "type", "array"
                json.field "items", elem_type
                json.field "element-id", elem_id
              end
            end
          end
          json.field "default", nil
          json.field "field-id", field_id
        end
      end

      private def self.encode_manifest_entry_record(
        entry : ManifestEntry,
        schema : IcebergSchema,
        part_avro_types : Array({PartitionField, String}),
      ) : Hash(String, Arrow::Avro::Value)
        df = entry.data_file

        part_rec = Hash(String, Arrow::Avro::Value).new(initial_capacity: part_avro_types.size)
        part_avro_types.each do |(pf, atype)|
          raw_v = df.partition[pf.name]?
          if raw_v.nil?
            part_rec[pf.name] = nil
          else
            part_rec[pf.name] = case atype
                                when "boolean" then (raw_v.downcase == "true").as(Arrow::Avro::Value)
                                when "int"     then raw_v.to_i32.as(Arrow::Avro::Value)
                                when "long"    then raw_v.to_i64.as(Arrow::Avro::Value)
                                when "float"   then raw_v.to_f32.as(Arrow::Avro::Value)
                                when "double"  then raw_v.to_f64.as(Arrow::Avro::Value)
                                when "bytes"   then raw_v.to_slice.as(Arrow::Avro::Value)
                                else                raw_v.as(Arrow::Avro::Value)
                                end
          end
        end

        nc_val : Arrow::Avro::Value = if df.null_value_counts.empty?
          nil
        else
          arr = Array(Arrow::Avro::Value).new(df.null_value_counts.size)
          df.null_value_counts.each do |k, v|
            kv = Hash(String, Arrow::Avro::Value).new(initial_capacity: 2)
            kv["key"] = k
            kv["value"] = v
            arr << kv
          end
          arr
        end

        lb_arr = Array(Arrow::Avro::Value).new(df.lower_bounds.size)
        df.lower_bounds.each do |fid, val_s|
          if f = schema.field_by_id(fid)
            if b = BoundsCodec.encode_bound(val_s, f.type)
              kv = Hash(String, Arrow::Avro::Value).new(initial_capacity: 2)
              kv["key"] = fid
              kv["value"] = b
              lb_arr << kv
            end
          end
        end
        lb_val : Arrow::Avro::Value = lb_arr.empty? ? nil : lb_arr

        ub_arr = Array(Arrow::Avro::Value).new(df.upper_bounds.size)
        df.upper_bounds.each do |fid, val_s|
          if f = schema.field_by_id(fid)
            if b = BoundsCodec.encode_bound(val_s, f.type)
              kv = Hash(String, Arrow::Avro::Value).new(initial_capacity: 2)
              kv["key"] = fid
              kv["value"] = b
              ub_arr << kv
            end
          end
        end
        ub_val : Arrow::Avro::Value = ub_arr.empty? ? nil : ub_arr

        eq_val : Arrow::Avro::Value = if df.equality_ids.empty?
          nil
        else
          df.equality_ids.map { |id| id.as(Arrow::Avro::Value) }
        end

        df_rec = Hash(String, Arrow::Avro::Value).new(initial_capacity: 16)
        df_rec["content"] = df.content
        df_rec["file_path"] = df.file_path
        df_rec["file_format"] = df.file_format
        df_rec["partition"] = part_rec
        df_rec["record_count"] = df.record_count
        df_rec["file_size_in_bytes"] = df.file_size_in_bytes
        df_rec["column_sizes"] = nil
        df_rec["value_counts"] = nil
        df_rec["null_value_counts"] = nc_val
        df_rec["nan_value_counts"] = nil
        df_rec["lower_bounds"] = lb_val
        df_rec["upper_bounds"] = ub_val
        df_rec["key_metadata"] = nil
        df_rec["split_offsets"] = nil
        df_rec["equality_ids"] = eq_val
        df_rec["sort_order_id"] = nil

        rec = Hash(String, Arrow::Avro::Value).new(initial_capacity: 5)
        rec["status"] = entry.status.value
        rec["snapshot_id"] = entry.snapshot_id
        rec["sequence_number"] = entry.sequence_number
        rec["file_sequence_number"] = entry.sequence_number
        rec["data_file"] = df_rec
        rec
      end
    end

    # Snapshot manifest list stored as Apache Iceberg v2 Avro OCF at
    # `metadata/snap-<id>-manifest-list.avro` (via `Arrow::Avro`, with JSON read fallback).
    class ManifestList
      MANIFEST_LIST_AVRO_SCHEMA = <<-JSON
      {"type":"record","name":"manifest_file","fields":[{"name":"manifest_path","type":"string","field-id":500},{"name":"manifest_length","type":"long","field-id":501},{"name":"partition_spec_id","type":"int","field-id":502},{"name":"content","type":"int","field-id":517},{"name":"sequence_number","type":"long","field-id":515},{"name":"min_sequence_number","type":"long","field-id":516},{"name":"added_snapshot_id","type":"long","field-id":503},{"name":"added_files_count","type":"int","field-id":504},{"name":"existing_files_count","type":"int","field-id":505},{"name":"deleted_files_count","type":"int","field-id":506},{"name":"added_rows_count","type":"long","field-id":512},{"name":"existing_rows_count","type":"long","field-id":513},{"name":"deleted_rows_count","type":"long","field-id":514},{"name":"partitions","type":["null",{"type":"array","items":{"type":"record","name":"r508","fields":[{"name":"contains_null","type":"boolean","field-id":509},{"name":"contains_nan","type":["null","boolean"],"default":null,"field-id":518},{"name":"lower_bound","type":["null","bytes"],"default":null,"field-id":510},{"name":"upper_bound","type":["null","bytes"],"default":null,"field-id":511}]},"element-id":508}],"default":null,"field-id":507}]}
      JSON

      MANIFEST_LIST_SCHEMA = Arrow::Avro::Schema.parse(MANIFEST_LIST_AVRO_SCHEMA)

      getter manifests : Array(ManifestFile)

      def initialize(@manifests : Array(ManifestFile) = [] of ManifestFile)
      end

      def to_avro_ocf(
        snapshot_id : Int64 = 0_i64,
        parent_snapshot_id : Int64? = nil,
        sequence_number : Int64 = 0_i64,
        codec : Arrow::Avro::OcfCodec = Arrow::Avro::OcfCodec::Null,
      ) : Bytes
        extra_meta = Hash(String, String | Bytes).new
        extra_meta["snapshot-id"] = snapshot_id.to_s
        extra_meta["parent-snapshot-id"] = parent_snapshot_id ? parent_snapshot_id.to_s : "null"
        extra_meta["sequence-number"] = sequence_number.to_s
        extra_meta["format-version"] = "2"

        io = IO::Memory.new(2048)
        Arrow::Avro::OcfWriter.open(io, MANIFEST_LIST_SCHEMA, codec: codec, metadata: extra_meta) do |writer|
          @manifests.each do |mf|
            rec = Hash(String, Arrow::Avro::Value).new(initial_capacity: 14)
            rec["manifest_path"] = mf.manifest_path
            rec["manifest_length"] = mf.manifest_length
            rec["partition_spec_id"] = mf.partition_spec_id
            rec["content"] = mf.content
            rec["sequence_number"] = mf.sequence_number
            rec["min_sequence_number"] = mf.min_sequence_number
            rec["added_snapshot_id"] = mf.added_snapshot_id
            rec["added_files_count"] = mf.added_files_count
            rec["existing_files_count"] = mf.existing_files_count
            rec["deleted_files_count"] = mf.deleted_files_count
            rec["added_rows_count"] = mf.added_rows_count
            rec["existing_rows_count"] = mf.existing_rows_count
            rec["deleted_rows_count"] = mf.deleted_rows_count
            rec["partitions"] = nil
            writer.append(rec)
          end
        end
        io.to_slice.dup
      end

      def self.parse(raw : Bytes) : ManifestList
        if BoundsCodec.ocf?(raw)
          from_avro_ocf(raw)
        else
          from_json_string(String.new(raw))
        end
      end

      def self.from_avro_ocf(raw : Bytes) : ManifestList
        reader = Arrow::Avro::OcfReader.new(IO::Memory.new(raw, writable: false))
        manifests = [] of ManifestFile
        reader.each do |val|
          rec = val.as(Hash(String, Arrow::Avro::Value))
          manifests << ManifestFile.new(
            manifest_path: rec["manifest_path"].as(String),
            manifest_length: rec["manifest_length"].as(Int64),
            partition_spec_id: rec["partition_spec_id"]?.as?(Int32) || 0,
            sequence_number: rec["sequence_number"]?.as?(Int64) || 0_i64,
            min_sequence_number: rec["min_sequence_number"]?.as?(Int64),
            added_snapshot_id: rec["added_snapshot_id"]?.as?(Int64) || 0_i64,
            added_files_count: rec["added_files_count"]?.as?(Int32) || rec["added_data_files_count"]?.as?(Int32) || 0,
            existing_files_count: rec["existing_files_count"]?.as?(Int32) || rec["existing_data_files_count"]?.as?(Int32) || 0,
            deleted_files_count: rec["deleted_files_count"]?.as?(Int32) || rec["deleted_data_files_count"]?.as?(Int32) || 0,
            added_rows_count: rec["added_rows_count"]?.as?(Int64) || 0_i64,
            existing_rows_count: rec["existing_rows_count"]?.as?(Int64) || 0_i64,
            deleted_rows_count: rec["deleted_rows_count"]?.as?(Int64) || 0_i64,
            content: rec["content"]?.as?(Int32) || ManifestFile::CONTENT_DATA,
          )
        end
        new(manifests)
      end

      def to_json_string : String
        JSON.build do |json|
          json.object do
            json.field "manifests" do
              json.array do
                @manifests.each(&.to_json(json))
              end
            end
          end
        end
      end

      def self.from_json_string(raw : String) : ManifestList
        parsed = JSON.parse(raw)
        raw_manifests = parsed["manifests"]?.try(&.as_a?) || raise Arrow::Error.new("Invalid Iceberg manifest list JSON: missing 'manifests'")
        new(raw_manifests.map { |m| ManifestFile.from_json_any(m) })
      rescue ex : JSON::ParseException | KeyError | TypeCastError
        raise Arrow::Error.new("Failed to parse Iceberg manifest list JSON: #{ex.message}")
      end
    end
  end
end
