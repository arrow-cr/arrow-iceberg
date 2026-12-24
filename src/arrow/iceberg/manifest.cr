require "json"
require "sync"
require "arrow-avro"
require "./schema"

module Arrow
  module Iceberg
    # Apache Iceberg v2 Appendix D single-value binary serialization for column
    # lower/upper bounds stored inside Avro manifest files, plus Avro OCF magic detection.
    #
    # ```
    # encoded = Arrow::Iceberg::BoundsCodec.encode_bound("42", "long").not_nil!
    # Arrow::Iceberg::BoundsCodec.decode_bound(encoded, "long") # => "42"
    # ```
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

      # Encodes a string-formatted bound `value_str` into Iceberg Appendix D little-endian
      # binary bytes for the given `iceberg_type`, or `nil` if unparseable/unsupported.
      def encode_bound(value_str : String, iceberg_type : String) : Bytes?
        case iceberg_type.downcase
        when "boolean"
          b = value_str.downcase == "true" ? 1_u8 : 0_u8
          Bytes[b]
        when "int", "integer", "date"
          v = value_str.to_i32? || return nil
          buf = Bytes.new(4)
          IO::ByteFormat::LittleEndian.encode(v, buf)
          buf
        when "long", "timestamp", "timestamptz"
          v = value_str.to_i64? || return nil
          buf = Bytes.new(8)
          IO::ByteFormat::LittleEndian.encode(v, buf)
          buf
        when "float"
          v = value_str.to_f32? || return nil
          buf = Bytes.new(4)
          IO::ByteFormat::LittleEndian.encode(v, buf)
          buf
        when "double"
          v = value_str.to_f64? || return nil
          buf = Bytes.new(8)
          IO::ByteFormat::LittleEndian.encode(v, buf)
          buf
        when "string", "binary"
          value_str.to_slice.dup
        else
          nil
        end
      end

      # Decodes Iceberg Appendix D binary `bytes` for `iceberg_type` into a canonical
      # string representation, or `nil` if truncated or unsupported.
      def decode_bound(bytes : Bytes, iceberg_type : String) : String?
        case iceberg_type.downcase
        when "boolean"
          return nil if bytes.empty?
          bytes[0] != 0_u8 ? "true" : "false"
        when "int", "integer", "date"
          return nil if bytes.size < 4
          IO::ByteFormat::LittleEndian.decode(Int32, bytes).to_s
        when "long", "timestamp", "timestamptz"
          return nil if bytes.size < 8
          IO::ByteFormat::LittleEndian.decode(Int64, bytes).to_s
        when "float"
          return nil if bytes.size < 4
          IO::ByteFormat::LittleEndian.decode(Float32, bytes).to_s
        when "double"
          return nil if bytes.size < 8
          IO::ByteFormat::LittleEndian.decode(Float64, bytes).to_s
        when "string", "binary"
          String.new(bytes)
        else
          nil
        end
      end
    end

    # :nodoc:
    module AvroOcfSupport
      extend self

      @@ocf_parsed_schema_lock = Sync::RWLock.new
      @@ocf_parsed_schema_cache = Hash(String, Arrow::Avro::Schema).new

      struct OcfHeaderMeta
        getter schema_id : Bytes?
        getter iceberg_schema : Bytes?

        def initialize(@schema_id : Bytes? = nil, @iceberg_schema : Bytes? = nil)
        end

        def resolve_iceberg_schema(fallback : IcebergSchema?) : IcebergSchema?
          if fallback && (sid = @schema_id) && String.new(sid).to_i? == fallback.schema_id
            fallback
          elsif raw_s = @iceberg_schema
            IcebergSchema.from_json_any(JSON.parse(String.new(raw_s)))
          else
            fallback
          end
        end
      end

      def cached_parse_ocf_schema(schema_bytes : Bytes) : Arrow::Avro::Schema
        key = String.new(schema_bytes)
        if cached = @@ocf_parsed_schema_lock.read { @@ocf_parsed_schema_cache[key]? }
          return cached
        end
        parsed = Arrow::Avro::Schema.parse(key)
        @@ocf_parsed_schema_lock.write do
          @@ocf_parsed_schema_cache.clear if @@ocf_parsed_schema_cache.size >= 64
          @@ocf_parsed_schema_cache[key] = parsed
        end
        parsed
      end

      def each_ocf_record(
        raw : Bytes,
        & : IO, Array(Arrow::Avro::Field), OcfHeaderMeta ->
      ) : Nil
        if try_each_ocf_record_null_codec(raw) { |io, fields, meta| yield io, fields, meta }
          return
        end

        reader = Arrow::Avro::OcfReader.new(IO::Memory.new(raw, writable: false))
        meta = OcfHeaderMeta.new(
          schema_id: reader.metadata["schema-id"]?,
          iceberg_schema: reader.metadata["schema"]?,
        )
        fields = reader.schema.fields
        reader.each_block_scratch do |obj_count, payload|
          bio = IO::Memory.new(payload, writable: false)
          obj_count.times do
            yield bio, fields, meta
          end
        end
      end

      private def try_each_ocf_record_null_codec(
        raw : Bytes,
        & : IO, Array(Arrow::Avro::Field), OcfHeaderMeta ->
      ) : Bool
        return false unless BoundsCodec.ocf?(raw)
        io = IO::Memory.new(raw, writable: false)
        io.pos = 4
        dec = Arrow::Avro::BinaryDecoder

        avro_schema_bytes : Bytes? = nil
        codec_bytes : Bytes? = nil
        schema_id_bytes : Bytes? = nil
        iceberg_schema_bytes : Bytes? = nil

        loop do
          count = dec.read_zigzag_long(io)
          break if count == 0_i64
          if count < 0_i64
            count = -count
            _byte_size = dec.read_zigzag_long(io)
          end
          count.times do
            klen = dec.read_zigzag_long(io).to_i32
            kpos = io.pos
            kslice = raw[kpos, klen]
            io.pos = kpos + klen

            vlen = dec.read_zigzag_long(io).to_i32
            vpos = io.pos
            vslice = raw[vpos, vlen]
            io.pos = vpos + vlen

            if klen == 11 && kslice == "avro.schema".to_slice
              avro_schema_bytes = vslice
            elsif klen == 10 && kslice == "avro.codec".to_slice
              codec_bytes = vslice
            elsif klen == 9 && kslice == "schema-id".to_slice
              schema_id_bytes = vslice
            elsif klen == 6 && kslice == "schema".to_slice
              iceberg_schema_bytes = vslice
            end
          end
        end

        if cb = codec_bytes
          return false unless cb.empty? || cb == "null".to_slice
        end

        asb = avro_schema_bytes || return false
        return false if io.pos + Arrow::Avro::SYNC_SIZE > raw.size
        sync_pos = io.pos
        io.pos = sync_pos + Arrow::Avro::SYNC_SIZE

        avro_schema = cached_parse_ocf_schema(asb)
        fields = avro_schema.fields
        meta = OcfHeaderMeta.new(schema_id: schema_id_bytes, iceberg_schema: iceberg_schema_bytes)

        while io.pos < raw.size
          obj_count = dec.read_zigzag_long(io)
          byte_count = dec.read_zigzag_long(io).to_i32
          block_end = io.pos + byte_count
          return false if block_end + Arrow::Avro::SYNC_SIZE > raw.size

          obj_count.times do
            yield io, fields, meta
          end

          io.pos = block_end
          unless raw[io.pos, Arrow::Avro::SYNC_SIZE] == raw[sync_pos, Arrow::Avro::SYNC_SIZE]
            raise Arrow::Avro::CodecError.new("Avro OCF sync marker mismatch")
          end
          io.pos += Arrow::Avro::SYNC_SIZE
        end

        true
      end

      @[AlwaysInline]
      def unwrap_non_null_schema(io : IO, s : Arrow::Avro::Schema) : Arrow::Avro::Schema?
        if s.kind.union?
          branch_idx = Arrow::Avro::BinaryDecoder.read_zigzag_long(io).to_i32
          branch = s.branches[branch_idx]
          branch.kind.null? ? nil : branch
        else
          s.kind.null? ? nil : s
        end
      end

      @[AlwaysInline]
      def read_int_field(io : IO, s : Arrow::Avro::Schema) : Int32?
        eff = unwrap_non_null_schema(io, s)
        return nil unless eff
        Arrow::Avro::BinaryDecoder.read_zigzag_int(io)
      end

      @[AlwaysInline]
      def read_long_field(io : IO, s : Arrow::Avro::Schema) : Int64?
        eff = unwrap_non_null_schema(io, s)
        return nil unless eff
        case eff.kind
        when .int? then Arrow::Avro::BinaryDecoder.read_zigzag_int(io).to_i64
        else            Arrow::Avro::BinaryDecoder.read_zigzag_long(io)
        end
      end

      @[AlwaysInline]
      def read_string_field(io : IO, s : Arrow::Avro::Schema) : String?
        eff = unwrap_non_null_schema(io, s)
        return nil unless eff
        Arrow::Avro::BinaryDecoder.read_string(io)
      end
    end

    # Iceberg v2 data or delete file descriptor with partition tuple and per-column min/max bounds.
    #
    # ```
    # df = Arrow::Iceberg::DataFile.new(
    #   file_path: "data/part-0001.parquet",
    #   record_count: 1_000_i64,
    #   file_size_in_bytes: 32_768_i64,
    #   partition: {"region" => "us"},
    #   lower_bounds: {1 => "1"},
    #   upper_bounds: {1 => "1000"},
    # )
    # df.data? # => true
    # ```
    class DataFile
      # Content code for standard data files (`0`).
      CONTENT_DATA = 0

      # Content code for Iceberg v2 position-delete files (`1`).
      CONTENT_POSITION_DELETES = 1

      # Content code for Iceberg v2 equality-delete files (`2`).
      CONTENT_EQUALITY_DELETES = 2

      # Path of the data or delete file (relative to the table root or fully qualified).
      getter file_path : String

      # Storage file format (e.g., `"PARQUET"`).
      getter file_format : String

      # Partition field name-to-string-value tuple for this file.
      getter partition : Hash(String, String)

      # Number of rows stored in this file.
      getter record_count : Int64

      # Total size of the file in bytes.
      getter file_size_in_bytes : Int64

      # Per-field-ID minimum column values formatted as canonical strings.
      getter lower_bounds : Hash(Int32, String)

      # Per-field-ID maximum column values formatted as canonical strings.
      getter upper_bounds : Hash(Int32, String)

      # Per-field-ID count of null values in this file.
      getter null_value_counts : Hash(Int32, Int64)

      # Iceberg content type (`CONTENT_DATA`, `CONTENT_POSITION_DELETES`, or `CONTENT_EQUALITY_DELETES`).
      getter content : Int32

      # Field IDs used for equality-delete matching (empty for data and position-delete files).
      getter equality_ids : Array(Int32)

      # Creates a new `DataFile` descriptor.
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

      # Returns `true` if this file is a data file (`content == CONTENT_DATA`).
      def data? : Bool
        @content == CONTENT_DATA
      end

      # Returns `true` if this file is a position-delete file (`content == CONTENT_POSITION_DELETES`).
      def position_deletes? : Bool
        @content == CONTENT_POSITION_DELETES
      end

      # Returns `true` if this file is an equality-delete file (`content == CONTENT_EQUALITY_DELETES`).
      def equality_deletes? : Bool
        @content == CONTENT_EQUALITY_DELETES
      end

      # Serializes this data file descriptor to JSON format.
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

      # Deserializes a `DataFile` from parsed JSON.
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
      # File carried over unchanged from an earlier snapshot.
      Existing = 0

      # File added by the entry's snapshot.
      Added = 1

      # File logically removed in the entry's snapshot.
      Deleted = 2
    end

    # Single entry inside an Iceberg manifest file.
    #
    # ```
    # entry = Arrow::Iceberg::ManifestEntry.new(
    #   status: Arrow::Iceberg::ManifestEntryStatus::Added,
    #   snapshot_id: 1_i64,
    #   data_file: data_file,
    #   sequence_number: 1_i64,
    # )
    # ```
    class ManifestEntry
      # Lifecycle status of the file in this manifest (`Existing`, `Added`, or `Deleted`).
      getter status : ManifestEntryStatus

      # Snapshot ID in which this manifest entry was recorded.
      getter snapshot_id : Int64

      # Table sequence number associated with the data file.
      getter sequence_number : Int64

      # Underlying data or delete file descriptor.
      getter data_file : DataFile

      # Creates a new `ManifestEntry`.
      def initialize(
        @status : ManifestEntryStatus,
        @snapshot_id : Int64,
        @data_file : DataFile,
        @sequence_number : Int64 = 0_i64,
      )
      end

      # Serializes this manifest entry to JSON format.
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

      # Deserializes a `ManifestEntry` from parsed JSON.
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
    #
    # ```
    # mf, avro_bytes = Arrow::Iceberg::ManifestFile.build_avro(
    #   manifest_path: "metadata/snap-1-m0.avro",
    #   iceberg_schema: ischema,
    #   partition_spec: spec,
    #   sequence_number: 1_i64,
    #   snapshot_id: 1_i64,
    #   entries: [entry],
    # )
    # entries = Arrow::Iceberg::ManifestFile.parse_entries(avro_bytes, ischema)
    # ```
    class ManifestFile
      # Manifest content code for data manifests (`0`).
      CONTENT_DATA = 0

      # Manifest content code for delete manifests (`1`).
      CONTENT_DELETES = 1

      @@avro_schema_lock = Sync::RWLock.new
      @@avro_schema_cache = Hash(String, Arrow::Avro::Schema).new

      # Path of the manifest file relative to the table root (or full URI).
      getter manifest_path : String

      # Byte length of the serialized manifest file.
      getter manifest_length : Int64

      # Partition specification ID used to write entries in this manifest.
      getter partition_spec_id : Int32

      # Manifest content type (`CONTENT_DATA` or `CONTENT_DELETES`).
      getter content : Int32

      # Sequence number of the snapshot that added this manifest.
      getter sequence_number : Int64

      # Minimum sequence number across entries contained in this manifest.
      getter min_sequence_number : Int64

      # Snapshot ID that created this manifest file.
      getter added_snapshot_id : Int64

      # Count of entries with `ManifestEntryStatus::Added`.
      getter added_files_count : Int32

      # Count of entries with `ManifestEntryStatus::Existing`.
      getter existing_files_count : Int32

      # Count of entries with `ManifestEntryStatus::Deleted`.
      getter deleted_files_count : Int32

      # Total rows across entries with `ManifestEntryStatus::Added`.
      getter added_rows_count : Int64

      # Total rows across entries with `ManifestEntryStatus::Existing`.
      getter existing_rows_count : Int64

      # Total rows across entries with `ManifestEntryStatus::Deleted`.
      getter deleted_rows_count : Int64

      # In-memory manifest entries when built directly (empty when loaded from a manifest list).
      getter entries : Array(ManifestEntry)

      # Creates a new `ManifestFile` descriptor.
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

      # Returns `true` if this manifest tracks delete files (`content == CONTENT_DELETES`).
      def deletes? : Bool
        @content == CONTENT_DELETES
      end

      # Builds a legacy JSON-encoded manifest document and its `ManifestFile` summary descriptor.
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

      # Builds an Apache Iceberg v2 spec-compliant Avro OCF manifest file via `Arrow::Avro::OcfWriter`
      # using direct binary Avro encoding (zero intermediate DOM `Hash` allocations).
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

        avro_schema = cached_manifest_avro_schema(part_avro_types)
        part_spec_json = JSON.build do |json|
          json.array do
            partition_spec.fields.each(&.to_json(json))
          end
        end

        extra_meta = Hash(String, String | Bytes).new(initial_capacity: 6)
        extra_meta["schema"] = iceberg_schema.to_json_string
        extra_meta["schema-id"] = iceberg_schema.schema_id.to_s
        extra_meta["partition-spec"] = part_spec_json
        extra_meta["partition-spec-id"] = partition_spec.spec_id.to_s
        extra_meta["format-version"] = "2"
        extra_meta["content"] = (content == CONTENT_DATA ? "data" : "deletes")

        io = IO::Memory.new(4096)
        Arrow::Avro::OcfWriter.open(io, avro_schema, codec: codec, metadata: extra_meta) do |writer|
          unless entries.empty?
            block_io = IO::Memory.new(Math.max(512, entries.size * 256))
            entries.each do |entry|
              write_manifest_entry_binary(block_io, entry, iceberg_schema, part_avro_types)
            end
            writer.write_raw_block(entries.size.to_i64, block_io.to_slice)
          end
        end
        avro_bytes = io.to_slice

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

      # Direct binary Avro OCF manifest reader eliminating intermediate `Hash(String, Value)` DOM
      # allocations and caching parsed `avro.schema` JSON across manifest files while remaining
      # 100% schema-driven and compatible with any external Iceberg v2 writer.
      def self.parse_entries_avro(raw : Bytes, fallback_schema : IcebergSchema? = nil) : Array(ManifestEntry)
        entries = Array(ManifestEntry).new
        schema : IcebergSchema? = nil
        schema_resolved = false

        AvroOcfSupport.each_ocf_record(raw) do |io, entry_fields, meta|
          unless schema_resolved
            schema = meta.resolve_iceberg_schema(fallback_schema)
            schema_resolved = true
          end
          entries << read_manifest_entry_binary(io, entry_fields, schema)
        end
        entries
      end

      # Parses manifest entries from a legacy JSON manifest string.
      def self.parse_entries_json(raw : String) : Array(ManifestEntry)
        parsed = JSON.parse(raw)
        raw_entries = parsed["entries"]?.try(&.as_a?) || raise Arrow::Error.new("Invalid Iceberg manifest JSON: missing 'entries'")
        raw_entries.map { |e| ManifestEntry.from_json_any(e) }
      rescue ex : JSON::ParseException | KeyError | TypeCastError
        raise Arrow::Error.new("Failed to parse Iceberg manifest JSON: #{ex.message}")
      end

      # Serializes this manifest descriptor to JSON format.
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

      # Deserializes a `ManifestFile` descriptor from parsed JSON.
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

      private def self.cached_manifest_avro_schema(part_avro_types : Array({PartitionField, String})) : Arrow::Avro::Schema
        key = String.build do |io|
          part_avro_types.each do |(pf, atype)|
            io << pf.field_id << ':' << pf.name << ':' << atype << ';'
          end
        end
        if cached = @@avro_schema_lock.read { @@avro_schema_cache[key]? }
          return cached
        end
        parsed = Arrow::Avro::Schema.parse(build_manifest_entry_avro_schema(part_avro_types))
        @@avro_schema_lock.write { @@avro_schema_cache[key] = parsed }
        parsed
      end

      private def self.write_manifest_entry_binary(
        io : IO,
        entry : ManifestEntry,
        schema : IcebergSchema,
        part_avro_types : Array({PartitionField, String}),
      ) : Nil
        enc = Arrow::Avro::BinaryEncoder
        df = entry.data_file

        # 0: status (int)
        enc.write_zigzag_int(io, entry.status.value)
        # 1: snapshot_id (["null", "long"]) -> branch 1
        enc.write_zigzag_long(io, 1_i64)
        enc.write_zigzag_long(io, entry.snapshot_id)
        # 3: sequence_number (["null", "long"]) -> branch 1
        enc.write_zigzag_long(io, 1_i64)
        enc.write_zigzag_long(io, entry.sequence_number)
        # 4: file_sequence_number (["null", "long"]) -> branch 1
        enc.write_zigzag_long(io, 1_i64)
        enc.write_zigzag_long(io, entry.sequence_number)

        # 2: data_file (record r2)
        enc.write_zigzag_int(io, df.content)
        enc.write_string(io, df.file_path)
        enc.write_string(io, df.file_format)

        # 102: partition (record r102)
        part_avro_types.each do |(pf, atype)|
          raw_v = df.partition[pf.name]?
          if raw_v.nil?
            enc.write_zigzag_long(io, 0_i64)
          else
            enc.write_zigzag_long(io, 1_i64)
            case atype
            when "boolean" then enc.write_boolean(io, raw_v.downcase == "true")
            when "int"     then enc.write_zigzag_int(io, raw_v.to_i32)
            when "long"    then enc.write_zigzag_long(io, raw_v.to_i64)
            when "float"   then enc.write_float(io, raw_v.to_f32)
            when "double"  then enc.write_double(io, raw_v.to_f64)
            when "bytes"   then enc.write_bytes(io, raw_v.to_slice)
            else                enc.write_string(io, raw_v)
            end
          end
        end

        # 103: record_count (long), 104: file_size_in_bytes (long)
        enc.write_zigzag_long(io, df.record_count)
        enc.write_zigzag_long(io, df.file_size_in_bytes)

        # 108: column_sizes (null), 109: value_counts (null)
        enc.write_zigzag_long(io, 0_i64)
        enc.write_zigzag_long(io, 0_i64)

        # 110: null_value_counts (["null", array<{key: int, value: long}>])
        if df.null_value_counts.empty?
          enc.write_zigzag_long(io, 0_i64)
        else
          enc.write_zigzag_long(io, 1_i64)
          enc.write_zigzag_long(io, df.null_value_counts.size.to_i64)
          df.null_value_counts.each do |k, v|
            enc.write_zigzag_int(io, k)
            enc.write_zigzag_long(io, v)
          end
          enc.write_zigzag_long(io, 0_i64)
        end

        # 137: nan_value_counts (null)
        enc.write_zigzag_long(io, 0_i64)

        # 125: lower_bounds (["null", array<{key: int, value: bytes}>])
        write_bounds_map_binary(io, df.lower_bounds, schema)
        # 128: upper_bounds (["null", array<{key: int, value: bytes}>])
        write_bounds_map_binary(io, df.upper_bounds, schema)

        # 131: key_metadata (null), 132: split_offsets (null)
        enc.write_zigzag_long(io, 0_i64)
        enc.write_zigzag_long(io, 0_i64)

        # 135: equality_ids (["null", array<int>])
        if df.equality_ids.empty?
          enc.write_zigzag_long(io, 0_i64)
        else
          enc.write_zigzag_long(io, 1_i64)
          enc.write_zigzag_long(io, df.equality_ids.size.to_i64)
          df.equality_ids.each { |id| enc.write_zigzag_int(io, id) }
          enc.write_zigzag_long(io, 0_i64)
        end

        # 140: sort_order_id (null)
        enc.write_zigzag_long(io, 0_i64)
      end

      private def self.write_bounds_map_binary(
        io : IO,
        bounds : Hash(Int32, String),
        schema : IcebergSchema,
      ) : Nil
        enc = Arrow::Avro::BinaryEncoder
        if bounds.empty?
          enc.write_zigzag_long(io, 0_i64)
          return
        end

        # Count encodable entries first to avoid allocating intermediate array of hashes
        encoded = Array({Int32, Bytes}).new(bounds.size)
        bounds.each do |fid, val_s|
          if f = schema.field_by_id(fid)
            if b = BoundsCodec.encode_bound(val_s, f.type)
              encoded << {fid, b}
            end
          end
        end

        if encoded.empty?
          enc.write_zigzag_long(io, 0_i64)
          return
        end

        enc.write_zigzag_long(io, 1_i64)
        enc.write_zigzag_long(io, encoded.size.to_i64)
        encoded.each do |(fid, b)|
          enc.write_zigzag_int(io, fid)
          enc.write_bytes(io, b)
        end
        enc.write_zigzag_long(io, 0_i64)
      end

      private def self.read_manifest_entry_binary(
        io : IO,
        fields : Array(Arrow::Avro::Field),
        schema : IcebergSchema?,
      ) : ManifestEntry
        dec = Arrow::Avro::BinaryDecoder
        status_int = 0
        snap_id = 0_i64
        seq_num = 0_i64
        data_file : DataFile? = nil

        fields.each do |f|
          case f.name
          when "status"
            status_int = AvroOcfSupport.read_int_field(io, f.schema) || 0
          when "snapshot_id"
            snap_id = AvroOcfSupport.read_long_field(io, f.schema) || 0_i64
          when "sequence_number"
            seq_num = AvroOcfSupport.read_long_field(io, f.schema) || 0_i64
          when "data_file"
            df_schema = AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
            if df_schema
              data_file = read_data_file_binary(io, df_schema.fields, schema)
            end
          else
            dec.skip(io, f.schema)
          end
        end

        df = data_file || raise Arrow::Error.new("Iceberg Avro manifest_entry missing 'data_file'")
        ManifestEntry.new(
          status: ManifestEntryStatus.from_value(status_int),
          snapshot_id: snap_id,
          data_file: df,
          sequence_number: seq_num,
        )
      end

      private def self.read_data_file_binary(
        io : IO,
        fields : Array(Arrow::Avro::Field),
        schema : IcebergSchema?,
      ) : DataFile
        dec = Arrow::Avro::BinaryDecoder
        content = DataFile::CONTENT_DATA
        file_path = ""
        file_format = "PARQUET"
        record_count = 0_i64
        file_size = 0_i64
        partition = Hash(String, String).new
        null_counts = Hash(Int32, Int64).new
        lower = Hash(Int32, String).new
        upper = Hash(Int32, String).new
        eq_ids = Array(Int32).new

        fields.each do |f|
          case f.name
          when "content"
            content = AvroOcfSupport.read_int_field(io, f.schema) || DataFile::CONTENT_DATA
          when "file_path"
            file_path = AvroOcfSupport.read_string_field(io, f.schema) || ""
          when "file_format"
            file_format = AvroOcfSupport.read_string_field(io, f.schema) || "PARQUET"
          when "record_count"
            record_count = AvroOcfSupport.read_long_field(io, f.schema) || 0_i64
          when "file_size_in_bytes"
            file_size = AvroOcfSupport.read_long_field(io, f.schema) || 0_i64
          when "partition"
            if ps = AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
              ps.fields.each do |pf|
                if pv = read_partition_value_string(io, pf.schema)
                  partition[pf.name] = pv
                end
              end
            end
          when "null_value_counts"
            if arr_schema = AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
              read_int_long_kv_array(io, arr_schema, null_counts)
            end
          when "lower_bounds"
            if arr_schema = AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
              read_bounds_kv_array(io, arr_schema, schema, lower)
            end
          when "upper_bounds"
            if arr_schema = AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
              read_bounds_kv_array(io, arr_schema, schema, upper)
            end
          when "equality_ids"
            if arr_schema = AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
              read_int_array(io, arr_schema, eq_ids)
            end
          else
            dec.skip(io, f.schema)
          end
        end

        DataFile.new(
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
      end

      private def self.read_partition_value_string(io : IO, s : Arrow::Avro::Schema) : String?
        eff = AvroOcfSupport.unwrap_non_null_schema(io, s)
        return nil unless eff
        dec = Arrow::Avro::BinaryDecoder
        case eff.kind
        when .string?  then dec.read_string(io)
        when .int?     then dec.read_zigzag_int(io).to_s
        when .long?    then dec.read_zigzag_long(io).to_s
        when .boolean? then dec.read_boolean(io).to_s
        when .float?   then dec.read_float(io).to_s
        when .double?  then dec.read_double(io).to_s
        when .bytes?   then String.new(dec.read_bytes(io))
        when .fixed?   then String.new(dec.read_fixed(io, eff.fixed_size))
        else
          val = dec.read(io, eff)
          val.nil? ? nil : (val.is_a?(Bytes) ? String.new(val) : val.to_s)
        end
      end

      private def self.read_int_long_kv_array(
        io : IO,
        arr_schema : Arrow::Avro::Schema,
        out_map : Hash(Int32, Int64),
      ) : Nil
        dec = Arrow::Avro::BinaryDecoder
        item_fields = arr_schema.items.not_nil!.fields
        fast_kv = item_fields.size == 2 && item_fields[0].name == "key" && item_fields[1].name == "value" &&
                  item_fields[0].schema.kind.int? && item_fields[1].schema.kind.long?

        loop do
          count = dec.read_zigzag_long(io)
          break if count == 0_i64
          if count < 0_i64
            count = -count
            _byte_size = dec.read_zigzag_long(io)
          end
          if fast_kv
            count.times do
              k = dec.read_zigzag_int(io)
              v = dec.read_zigzag_long(io)
              out_map[k] = v
            end
          else
            count.times do
              k = 0
              v = 0_i64
              item_fields.each do |f|
                if f.name == "key"
                  k = AvroOcfSupport.read_int_field(io, f.schema) || 0
                elsif f.name == "value"
                  v = AvroOcfSupport.read_long_field(io, f.schema) || 0_i64
                else
                  dec.skip(io, f.schema)
                end
              end
              out_map[k] = v
            end
          end
        end
      end

      private def self.read_bounds_kv_array(
        io : IO,
        arr_schema : Arrow::Avro::Schema,
        schema : IcebergSchema?,
        out_map : Hash(Int32, String),
      ) : Nil
        dec = Arrow::Avro::BinaryDecoder
        item_fields = arr_schema.items.not_nil!.fields
        fast_kv = item_fields.size == 2 && item_fields[0].name == "key" && item_fields[1].name == "value" &&
                  item_fields[0].schema.kind.int? && item_fields[1].schema.kind.bytes?

        loop do
          count = dec.read_zigzag_long(io)
          break if count == 0_i64
          if count < 0_i64
            count = -count
            _byte_size = dec.read_zigzag_long(io)
          end
          if fast_kv
            count.times do
              fid = dec.read_zigzag_int(io)
              raw_val = dec.read_bytes(io)
              if s = schema
                if f = s.field_by_id(fid)
                  if decoded = BoundsCodec.decode_bound(raw_val, f.type)
                    out_map[fid] = decoded
                  end
                end
              end
            end
          else
            count.times do
              fid = 0
              raw_val = Bytes.empty
              item_fields.each do |f|
                if f.name == "key"
                  fid = AvroOcfSupport.read_int_field(io, f.schema) || 0
                elsif f.name == "value"
                  if eff = AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
                    raw_val = dec.read_bytes(io)
                  end
                else
                  dec.skip(io, f.schema)
                end
              end
              if s = schema
                if f = s.field_by_id(fid)
                  if decoded = BoundsCodec.decode_bound(raw_val, f.type)
                    out_map[fid] = decoded
                  end
                end
              end
            end
          end
        end
      end

      private def self.read_int_array(
        io : IO,
        arr_schema : Arrow::Avro::Schema,
        out_arr : Array(Int32),
      ) : Nil
        dec = Arrow::Avro::BinaryDecoder
        loop do
          count = dec.read_zigzag_long(io)
          break if count == 0_i64
          if count < 0_i64
            count = -count
            _byte_size = dec.read_zigzag_long(io)
          end
          count.times do
            out_arr << dec.read_zigzag_int(io)
          end
        end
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
    end

    # Snapshot manifest list stored as Apache Iceberg v2 Avro OCF at
    # `metadata/snap-<id>-manifest-list.avro` (via `Arrow::Avro`, with JSON read fallback).
    #
    # ```
    # mlist = Arrow::Iceberg::ManifestList.new([manifest_file])
    # avro = mlist.to_avro_ocf(snapshot_id: 1_i64, sequence_number: 1_i64)
    # parsed = Arrow::Iceberg::ManifestList.parse(avro)
    # parsed.manifests.size # => 1
    # ```
    class ManifestList
      # Apache Iceberg v2 Avro JSON schema definition for manifest list records.
      MANIFEST_LIST_AVRO_SCHEMA = <<-JSON
      {"type":"record","name":"manifest_file","fields":[{"name":"manifest_path","type":"string","field-id":500},{"name":"manifest_length","type":"long","field-id":501},{"name":"partition_spec_id","type":"int","field-id":502},{"name":"content","type":"int","field-id":517},{"name":"sequence_number","type":"long","field-id":515},{"name":"min_sequence_number","type":"long","field-id":516},{"name":"added_snapshot_id","type":"long","field-id":503},{"name":"added_files_count","type":"int","field-id":504},{"name":"existing_files_count","type":"int","field-id":505},{"name":"deleted_files_count","type":"int","field-id":506},{"name":"added_rows_count","type":"long","field-id":512},{"name":"existing_rows_count","type":"long","field-id":513},{"name":"deleted_rows_count","type":"long","field-id":514},{"name":"partitions","type":["null",{"type":"array","items":{"type":"record","name":"r508","fields":[{"name":"contains_null","type":"boolean","field-id":509},{"name":"contains_nan","type":["null","boolean"],"default":null,"field-id":518},{"name":"lower_bound","type":["null","bytes"],"default":null,"field-id":510},{"name":"upper_bound","type":["null","bytes"],"default":null,"field-id":511}]},"element-id":508}],"default":null,"field-id":507}]}
      JSON

      # Pre-parsed `Arrow::Avro::Schema` corresponding to `MANIFEST_LIST_AVRO_SCHEMA`.
      MANIFEST_LIST_SCHEMA = Arrow::Avro::Schema.parse(MANIFEST_LIST_AVRO_SCHEMA)

      # Ordered list of `ManifestFile` descriptors belonging to the snapshot.
      getter manifests : Array(ManifestFile)

      # Creates a new `ManifestList` containing `manifests`.
      def initialize(@manifests : Array(ManifestFile) = [] of ManifestFile)
      end

      # Encodes this manifest list into an Apache Iceberg v2 Avro OCF byte buffer.
      def to_avro_ocf(
        snapshot_id : Int64 = 0_i64,
        parent_snapshot_id : Int64? = nil,
        sequence_number : Int64 = 0_i64,
        codec : Arrow::Avro::OcfCodec = Arrow::Avro::OcfCodec::Null,
      ) : Bytes
        extra_meta = Hash(String, String | Bytes).new(initial_capacity: 4)
        extra_meta["snapshot-id"] = snapshot_id.to_s
        extra_meta["parent-snapshot-id"] = parent_snapshot_id ? parent_snapshot_id.to_s : "null"
        extra_meta["sequence-number"] = sequence_number.to_s
        extra_meta["format-version"] = "2"

        io = IO::Memory.new(2048)
        Arrow::Avro::OcfWriter.open(io, MANIFEST_LIST_SCHEMA, codec: codec, metadata: extra_meta) do |writer|
          unless @manifests.empty?
            enc = Arrow::Avro::BinaryEncoder
            block_io = IO::Memory.new(Math.max(256, @manifests.size * 128))
            @manifests.each do |mf|
              enc.write_string(block_io, mf.manifest_path)
              enc.write_zigzag_long(block_io, mf.manifest_length)
              enc.write_zigzag_int(block_io, mf.partition_spec_id)
              enc.write_zigzag_int(block_io, mf.content)
              enc.write_zigzag_long(block_io, mf.sequence_number)
              enc.write_zigzag_long(block_io, mf.min_sequence_number)
              enc.write_zigzag_long(block_io, mf.added_snapshot_id)
              enc.write_zigzag_int(block_io, mf.added_files_count)
              enc.write_zigzag_int(block_io, mf.existing_files_count)
              enc.write_zigzag_int(block_io, mf.deleted_files_count)
              enc.write_zigzag_long(block_io, mf.added_rows_count)
              enc.write_zigzag_long(block_io, mf.existing_rows_count)
              enc.write_zigzag_long(block_io, mf.deleted_rows_count)
              # partitions: ["null", array<...>] -> null (branch 0)
              enc.write_zigzag_long(block_io, 0_i64)
            end
            writer.write_raw_block(@manifests.size.to_i64, block_io.to_slice)
          end
        end
        io.to_slice
      end

      # Parses a `ManifestList` from either Apache Iceberg v2 Avro OCF bytes or legacy JSON.
      def self.parse(raw : Bytes) : ManifestList
        if BoundsCodec.ocf?(raw)
          from_avro_ocf(raw)
        else
          from_json_string(String.new(raw))
        end
      end

      # Parses a `ManifestList` directly from Apache Iceberg v2 Avro OCF bytes.
      def self.from_avro_ocf(raw : Bytes) : ManifestList
        manifests = Array(ManifestFile).new
        dec = Arrow::Avro::BinaryDecoder
        AvroOcfSupport.each_ocf_record(raw) do |io, fields, _meta|
          manifests << read_manifest_file_binary(io, fields, dec)
        end
        new(manifests)
      end

      private def self.read_manifest_file_binary(
        bio : IO,
        fields : Array(Arrow::Avro::Field),
        dec,
      ) : ManifestFile
        m_path = ""
        m_len = 0_i64
        spec_id = 0
        content = ManifestFile::CONTENT_DATA
        seq_num = 0_i64
        min_seq : Int64? = nil
        added_snap = 0_i64
        added_f = 0
        existing_f = 0
        deleted_f = 0
        added_r = 0_i64
        existing_r = 0_i64
        deleted_r = 0_i64

        fields.each do |f|
          case f.name
          when "manifest_path"
            m_path = AvroOcfSupport.read_string_field(bio, f.schema) || ""
          when "manifest_length"
            m_len = AvroOcfSupport.read_long_field(bio, f.schema) || 0_i64
          when "partition_spec_id"
            spec_id = AvroOcfSupport.read_int_field(bio, f.schema) || 0
          when "content"
            content = AvroOcfSupport.read_int_field(bio, f.schema) || ManifestFile::CONTENT_DATA
          when "sequence_number"
            seq_num = AvroOcfSupport.read_long_field(bio, f.schema) || 0_i64
          when "min_sequence_number"
            min_seq = AvroOcfSupport.read_long_field(bio, f.schema)
          when "added_snapshot_id"
            added_snap = AvroOcfSupport.read_long_field(bio, f.schema) || 0_i64
          when "added_files_count", "added_data_files_count"
            added_f = AvroOcfSupport.read_int_field(bio, f.schema) || 0
          when "existing_files_count", "existing_data_files_count"
            existing_f = AvroOcfSupport.read_int_field(bio, f.schema) || 0
          when "deleted_files_count", "deleted_data_files_count"
            deleted_f = AvroOcfSupport.read_int_field(bio, f.schema) || 0
          when "added_rows_count"
            added_r = AvroOcfSupport.read_long_field(bio, f.schema) || 0_i64
          when "existing_rows_count"
            existing_r = AvroOcfSupport.read_long_field(bio, f.schema) || 0_i64
          when "deleted_rows_count"
            deleted_r = AvroOcfSupport.read_long_field(bio, f.schema) || 0_i64
          else
            dec.skip(bio, f.schema)
          end
        end

        ManifestFile.new(
          manifest_path: m_path,
          manifest_length: m_len,
          partition_spec_id: spec_id,
          sequence_number: seq_num,
          min_sequence_number: min_seq,
          added_snapshot_id: added_snap,
          added_files_count: added_f,
          existing_files_count: existing_f,
          deleted_files_count: deleted_f,
          added_rows_count: added_r,
          existing_rows_count: existing_r,
          deleted_rows_count: deleted_r,
          content: content,
        )
      end

      # Serializes this manifest list to a legacy JSON string.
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

      # Parses a `ManifestList` from a legacy JSON string.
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
