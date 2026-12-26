require "uuid"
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
      #
      # Timestamps given in `time_unit` are stored in microseconds, widened outwards
      # according to `upper` when they are not representable.
      def encode_bound(value_str : String, iceberg_type : String, time_unit : Arrow::TimeUnit? = nil, upper : Bool = false) : Bytes?
        case iceberg_type.downcase
        when "boolean"
          b = value_str.downcase == "true" ? 1_u8 : 0_u8
          Bytes[b]
        when "int", "integer", "date"
          v = value_str.to_i32? || return nil
          buf = Bytes.new(4)
          IO::ByteFormat::LittleEndian.encode(v, buf)
          buf
        when "long", "time", "timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns"
          v = value_str.to_i64? || return nil
          v = TimestampUnits.to_micros(v, time_unit, ceil: upper) if TypeNames.scaled?(iceberg_type)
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
        when "uuid", .starts_with?("fixed[")
          fixed_bytes(value_str, iceberg_type)
        when .starts_with?("decimal(")
          unscaled = parse_decimal(value_str, iceberg_type) || return nil
          PartitionTransform.decimal_bytes(unscaled)
        else
          nil
        end
      rescue OverflowError
        nil
      end

      # Decodes Iceberg Appendix D binary `bytes` for `iceberg_type` into a canonical
      # string representation, or `nil` if truncated or unsupported.
      #
      # Values written before a column was promoted (`int` to `long`, `float` to `double`)
      # keep their narrower encoding.
      def decode_bound(bytes : Bytes, iceberg_type : String, time_unit : Arrow::TimeUnit? = nil, upper : Bool = false) : String?
        case iceberg_type.downcase
        when "boolean"
          return nil if bytes.empty?
          bytes[0] != 0_u8 ? "true" : "false"
        when "int", "integer", "date"
          return nil if bytes.size != 4
          IO::ByteFormat::LittleEndian.decode(Int32, bytes).to_s
        when "long", "time", "timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns"
          if bytes.size == 4 && iceberg_type != "time"
            v = IO::ByteFormat::LittleEndian.decode(Int32, bytes).to_i64
            return v.to_s if iceberg_type == "long"
            # Written as a date.
            v *= 86_400_000_000_i64
            v *= 1000 if TypeNames.nanos?(iceberg_type)
          else
            return nil if bytes.size < 8
            v = IO::ByteFormat::LittleEndian.decode(Int64, bytes)
          end
          v = TimestampUnits.from_micros(v, time_unit, ceil: upper) if TypeNames.scaled?(iceberg_type)
          v.to_s
        when "float"
          return nil if bytes.size != 4
          IO::ByteFormat::LittleEndian.decode(Float32, bytes).to_s
        when "double"
          return IO::ByteFormat::LittleEndian.decode(Float32, bytes).to_f64.to_s if bytes.size == 4
          return nil if bytes.size < 8
          IO::ByteFormat::LittleEndian.decode(Float64, bytes).to_s
        when "string", "binary"
          String.new(bytes)
        when "uuid"
          UUID.new(bytes).to_s if bytes.size == 16
        when .starts_with?("fixed[")
          String.new(bytes) if bytes.size == fixed_size(iceberg_type)
        when .starts_with?("decimal(")
          decode_decimal(bytes, iceberg_type)
        else
          nil
        end
      rescue OverflowError
        nil
      end

      # :nodoc:
      # `text`, a bound or partition value of `from`, as one of `to`, which is the same field
      # before or after its type or time unit changed. `nil` if it has none.
      def convert(text : String, from : IcebergField, to : IcebergField, upper : Bool = false) : String?
        return text if from.same_values?(to)
        case {from.type.downcase, to.type.downcase}
        when {"float", "double"} then text.to_f32?.try(&.to_f64.to_s)
        when {"double", "float"} then text.to_f64?.try(&.to_f32.to_s)
        else
          units = {from, to}.map { |field| nanos_per_unit(field) || return text }
          value = text.to_i64? || return
          nanos = value.to_i128 * units[0]
          (upper ? -(-nanos // units[1]) : nanos // units[1]).to_i64.to_s
        end
      rescue OverflowError
        nil
      end

      private def nanos_per_unit(field : IcebergField) : Int64?
        return 86_400_000_000_000_i64 if field.type.downcase == "date"
        return unless TypeNames.micros?(field.type) || TypeNames.nanos?(field.type)
        case field.to_arrow_type.time_unit
        when .try(&.second?)      then 1_000_000_000_i64
        when .try(&.millisecond?) then 1_000_000_i64
        when .try(&.microsecond?) then 1_000_i64
        else                           1_i64
        end
      end

      # :nodoc:
      # Bytes of a `uuid` or `fixed` value, whose string forms are the usual one and the bytes
      # themselves, or `nil` if it has another size.
      def fixed_bytes(value : String, iceberg_type : String) : Bytes?
        return UUID.parse?(value).try(&.bytes.to_slice.dup) if iceberg_type.downcase == "uuid"
        value.to_slice.dup if value.bytesize == fixed_size(iceberg_type)
      end

      # :nodoc:
      # Width of a `uuid` or `fixed` type.
      def fixed_size(iceberg_type : String) : Int32
        return 16 if iceberg_type.downcase == "uuid"
        iceberg_type.partition('[')[2].rstrip(']').strip.to_i? || raise Arrow::SchemaError.new("Invalid Iceberg column type: #{iceberg_type.inspect}")
      end

      # :nodoc:
      def decode_decimal(bytes : Bytes, iceberg_type : String) : String?
        return nil if bytes.empty? || bytes.size > 16
        value = bytes[0] >= 0x80 ? -1_i128 : 0_i128
        bytes.each { |b| value = (value << 8) | b }
        PartitionTransform.format_decimal(value, decimal_scale(iceberg_type))
      end

      # :nodoc:
      def parse_decimal(value : String, iceberg_type : String) : Int128?
        parsed = Arrow::Predicate.parse_partition_value(value, Arrow::DataType.decimal128(38, decimal_scale(iceberg_type)))
        parsed.as?(Int128)
      end

      private def decimal_scale(iceberg_type : String) : Int32
        iceberg_type.partition(',')[2].rstrip(')').strip.to_i? || 0
      end
    end

    # :nodoc:
    module AvroOcfSupport
      extend self

      # Manifest metadata key marking timestamps stored in microseconds.
      TIMESTAMP_UNIT_KEY = "arrow.timestamp-unit"

      # Tables have few schemas, but programs may have many tables.
      MAX_CACHED_SCHEMAS = 64

      @@ocf_parsed_schema_lock = Sync::RWLock.new
      @@ocf_parsed_schema_cache = Hash(String, Arrow::Avro::Schema).new

      struct OcfHeaderMeta
        getter schema_id : Bytes?
        getter iceberg_schema : Bytes?
        getter partition_spec : Bytes?
        # Whether timestamps are stored in microseconds as the format requires. Manifests
        # written before `TIMESTAMP_UNIT_KEY` existed hold values in the column's own unit.
        getter? micros : Bool

        def initialize(@schema_id : Bytes? = nil, @iceberg_schema : Bytes? = nil, @partition_spec : Bytes? = nil, @micros : Bool = false)
        end

        def resolve_partition_fields(fallback : IcebergPartitionSpec?) : Array(PartitionField)
          if raw = @partition_spec
            parsed = JSON.parse(String.new(raw))
            list = parsed.as_a? || parsed["fields"]?.try(&.as_a?) || [] of JSON::Any
            list.map_with_index { |f, i| PartitionField.from_json_any(f, 1000 + i) }
          else
            fallback.try(&.fields) || [] of PartitionField
          end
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
          @@ocf_parsed_schema_cache.clear if @@ocf_parsed_schema_cache.size >= MAX_CACHED_SCHEMAS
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
          partition_spec: reader.metadata["partition-spec"]?,
          micros: reader.metadata.has_key?(TIMESTAMP_UNIT_KEY),
        )
        fields = reader.schema.fields
        reader.each_block_scratch do |obj_count, payload|
          check_count(obj_count, payload.size)
          bio = IO::Memory.new(payload, writable: false)
          obj_count.times do
            yield bio, fields, meta
          end
          raise Arrow::Avro::CodecError.new("Avro OCF block size mismatch") unless bio.pos == bio.size
        end
      end

      # Reports corrupt container files as `Arrow::Error`.
      def guard(what : String, & : -> T) : T forall T
        yield
      rescue ex : IndexError | IO::Error | OverflowError | ArgumentError | KeyError | TypeCastError | JSON::ParseException | NilAssertionError | ::Snappy::Error | ::Zstd::Error
        raise Arrow::Error.new("Failed to parse Iceberg #{what}: #{ex.message}", cause: ex)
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
        partition_spec_bytes : Bytes? = nil
        micros = false

        AvroOcfSupport.each_item(io) do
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
          elsif kslice == "partition-spec".to_slice
            partition_spec_bytes = vslice
          elsif kslice == TIMESTAMP_UNIT_KEY.to_slice
            micros = true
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
        meta = OcfHeaderMeta.new(schema_id: schema_id_bytes, iceberg_schema: iceberg_schema_bytes, partition_spec: partition_spec_bytes, micros: micros)

        while io.pos < raw.size
          obj_count = dec.read_zigzag_long(io)
          byte_count = dec.read_zigzag_long(io).to_i32
          block_end = io.pos + byte_count
          if obj_count < 0 || byte_count < 0 || block_end + Arrow::Avro::SYNC_SIZE > raw.size
            raise Arrow::Avro::CodecError.new("Truncated or corrupt Avro OCF block")
          end
          check_count(obj_count, byte_count)

          obj_count.times do
            yield io, fields, meta
          end

          raise Arrow::Avro::CodecError.new("Avro OCF block size mismatch") unless io.pos == block_end
          unless raw[io.pos, Arrow::Avro::SYNC_SIZE] == raw[sync_pos, Arrow::Avro::SYNC_SIZE]
            raise Arrow::Avro::CodecError.new("Avro OCF sync marker mismatch")
          end
          io.pos += Arrow::Avro::SYNC_SIZE
        end

        true
      end

      # Yields for every item of an array or map, each of which takes space in valid files.
      def each_item(io : IO, & : ->) : Nil
        dec = Arrow::Avro::BinaryDecoder
        loop do
          count = dec.read_zigzag_long(io)
          break if count == 0
          if count < 0
            count = -count
            dec.read_zigzag_long(io)
          end
          check_count(count, io.size - io.pos) if io.is_a?(IO::Memory)
          count.times { yield }
        end
      end

      private def check_count(count : Int, bytes : Int) : Nil
        raise Arrow::Avro::CodecError.new("Avro data of #{bytes} bytes cannot hold #{count} items") if count > bytes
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
      protected setter partition

      # Number of rows stored in this file.
      getter record_count : Int64

      # Total size of the file in bytes.
      getter file_size_in_bytes : Int64

      # Per-field-ID minimum column values formatted as canonical strings.
      getter lower_bounds : Hash(Int32, String)
      protected setter lower_bounds

      # Per-field-ID maximum column values formatted as canonical strings.
      getter upper_bounds : Hash(Int32, String)
      protected setter upper_bounds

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
        @partition_spec_id : Int32? = nil,
        @data_sequence_number : Int64? = nil,
        @added_snapshot_id : Int64? = nil,
      )
      end

      # Maps from field ids to counts, which are only decoded when they are used.
      private alias Counts = Hash(Int32, Int64) | Bytes | Nil

      @column_sizes : Counts
      @value_counts : Counts
      @nan_value_counts : Counts

      {% for name in %w(column_sizes value_counts nan_value_counts) %}
        # Per-field-ID {{ name.id.gsub(/_/, " ") }}, or an empty hash if not recorded.
        def {{ name.id }} : Hash(Int32, Int64)
          case counts = @{{ name.id }}
          in Hash  then counts
          in Nil   then {} of Int32 => Int64
          in Bytes then @{{ name.id }} = DataFile.decode_counts(counts)
          end
        end

        # :nodoc:
        def {{ name.id }}=(@{{ name.id }} : Counts)
        end

        # :nodoc:
        def raw_{{ name.id }} : Counts
          @{{ name.id }}
        end
      {% end %}

      protected def self.decode_counts(raw : Bytes) : Hash(Int32, Int64)
        io = IO::Memory.new(raw, writable: false)
        counts = {} of Int32 => Int64
        while io.pos < raw.size
          key = Arrow::Avro::BinaryDecoder.read_zigzag_int(io)
          counts[key] = Arrow::Avro::BinaryDecoder.read_zigzag_long(io)
        end
        counts
      end

      # Implementation-specific key metadata for encryption.
      property key_metadata : Bytes?

      # Offsets of row groups at which the file can be split.
      property split_offsets : Array(Int64)?

      # Sort order the rows of this file follow, if recorded.
      property sort_order_id : Int32?

      # Row id of the first row, for data files of format version 3.
      property first_row_id : Int64?

      # Only data file whose rows a position delete file or deletion vector deletes.
      property referenced_data_file : String?

      # Offset of a deletion vector's blob in its Puffin file.
      property content_offset : Int64?

      # Length of a deletion vector's blob in its Puffin file.
      property content_size_in_bytes : Int64?

      # :nodoc:
      # Bounds of fields that this library cannot interpret, kept for rewritten manifests.
      property opaque_lower_bounds : Hash(Int32, Bytes)?
      # :nodoc:
      property opaque_upper_bounds : Hash(Int32, Bytes)?

      # :nodoc:
      # This file, whose bounds and partition values are those of fields as in `from`, for the
      # same fields as they are in `to`.
      def described_by(spec : IcebergPartitionSpec, from : IcebergSchema, to : IcebergSchema) : DataFile
        return self if from.same_values?(to)
        copy = dup
        copy.lower_bounds, copy.upper_bounds = { {@lower_bounds, false}, {@upper_bounds, true} }.map do |bounds, upper|
          bounds.compact_map do |id, text|
            before, after = from.field_by_id(id), to.field_by_id(id)
            text = BoundsCodec.convert(text, before, after, upper) if before && after
            {id, text} if text
          end.to_h
        end
        copy.partition = @partition.dup
        spec.fields.each do |pf|
          next unless pf.transform == "identity" && (text = @partition[pf.name]?)
          before, after = from.field_by_id(pf.source_id), to.field_by_id(pf.source_id)
          BoundsCodec.convert(text, before, after).try { |value| copy.partition[pf.name] = value } if before && after
        end
        copy
      end

      # Whether this describes a deletion vector.
      def deletion_vector? : Bool
        position_deletes? && @file_format.compare("PUFFIN", case_insensitive: true) == 0
      end

      # :nodoc:
      # Identifies the file, or the blob within it, among the files of a snapshot.
      def key : {String, Int64?}
        {@file_path, deletion_vector? ? @content_offset : nil}
      end

      # Partition spec of the manifest this file was read from, if known.
      property partition_spec_id : Int32?

      # Data sequence number of the manifest entry this file was read from, if known.
      property data_sequence_number : Int64?

      # Snapshot that added this file, if known.
      property added_snapshot_id : Int64?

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
        any = JSON::Any.new(any.as_h)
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
      rescue ex : KeyError | TypeCastError | OverflowError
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

      # Whether an added entry leaves its sequence numbers to be inherited from the manifest
      # list, so that the manifest stays valid when its commit is retried.
      getter? inherits : Bool = false

      # Underlying data or delete file descriptor.
      getter data_file : DataFile

      # Creates a new `ManifestEntry`.
      def initialize(
        @status : ManifestEntryStatus,
        @snapshot_id : Int64,
        @data_file : DataFile,
        @sequence_number : Int64 = 0_i64,
        file_sequence_number : Int64? = nil,
        @inherits : Bool = false,
        @pinned : Bool = false,
      )
        @file_sequence_number = file_sequence_number || @sequence_number
      end

      # :nodoc:
      # Whether only the file sequence number is inherited, because the rows are older.
      getter? pinned : Bool

      # :nodoc:
      # This entry as part of a later manifest that keeps or drops its file.
      def carried(status : ManifestEntryStatus, snapshot_id : Int64 = @snapshot_id) : ManifestEntry
        ManifestEntry.new(status, snapshot_id, @data_file, @sequence_number, @file_sequence_number)
      end

      # Sequence number of the snapshot that added the file.
      getter file_sequence_number : Int64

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
        any = JSON::Any.new(any.as_h)
        status_int = any["status"].as_i
        status = ManifestEntryStatus.from_value(status_int)
        new(
          status: status,
          snapshot_id: any["snapshot-id"].as_i64,
          data_file: DataFile.from_json_any(any["data-file"]),
          sequence_number: any["sequence-number"]?.try(&.as_i64?) || 0_i64,
        )
      rescue ex : KeyError | TypeCastError | OverflowError | ArgumentError
        raise Arrow::Error.new("Invalid Iceberg ManifestEntry JSON: #{ex.message}")
      end
    end

    # Range of the values of one partition field over the files of a manifest.
    struct PartitionSummary
      # Whether some file has no value for the field.
      getter? contains_null : Bool

      # Whether some file has a NaN value for the field, or `nil` if not recorded.
      getter contains_nan : Bool?

      # Smallest value in Iceberg's single-value binary form.
      getter lower_bound : Bytes?

      # Largest value in Iceberg's single-value binary form.
      getter upper_bound : Bytes?

      # Creates a partition field summary.
      def initialize(@contains_null : Bool, @contains_nan : Bool? = nil, @lower_bound : Bytes? = nil, @upper_bound : Bytes? = nil)
      end

      # :nodoc:
      # Arrow type that values of the partition field `pf` are compared as.
      def self.arrow_type(pf : PartitionField, source : IcebergField?) : Arrow::DataType?
        return Arrow::DataType.int32 if PartitionTransform.temporal?(pf.transform) || pf.transform.starts_with?("bucket[")
        source.try(&.to_arrow_type)
      rescue Arrow::UnsupportedError
        nil
      end

      # :nodoc:
      def self.parse(raw : String, pf : PartitionField, type : Arrow::DataType?) : ScalarValue
        return PartitionTransform.temporal_ordinal(pf.transform, raw) if PartitionTransform.temporal?(pf.transform)
        type.try { |t| Literals.parse(raw, t) }
      end

      # :nodoc:
      def self.encode(value : ScalarValue, raw : String, pf : PartitionField, source : IcebergField?, upper : Bool) : Bytes?
        return BoundsCodec.encode_bound(value.to_s, "int") if PartitionTransform.temporal?(pf.transform) || pf.transform.starts_with?("bucket[")
        field = source || return
        raw = value.to_s if value.is_a?(Int::Primitive) && !value.is_a?(Int128)
        BoundsCodec.encode_bound(raw, field.type, field.arrow_time_unit.try { |u| Arrow::TimeUnit.from_name?(u) }, upper)
      end

      # :nodoc:
      # String form, as used for partition values, of the bound `bytes`.
      def self.decode(bytes : Bytes, pf : PartitionField, source : IcebergField?, upper : Bool) : String?
        if PartitionTransform.temporal?(pf.transform)
          return unless bytes.size == 4
          return PartitionTransform.temporal_label(pf.transform, IO::ByteFormat::LittleEndian.decode(Int32, bytes))
        end
        return BoundsCodec.decode_bound(bytes, "int") if pf.transform.starts_with?("bucket[")
        field = source || return
        BoundsCodec.decode_bound(bytes, field.type, field.arrow_time_unit.try { |u| Arrow::TimeUnit.from_name?(u) }, upper)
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
        @partitions : Array(PartitionSummary)? = nil,
        @first_row_id : Int64? = nil,
        @key_metadata : Bytes? = nil,
      )
        @min_sequence_number = min_sequence_number || @sequence_number
      end

      # Range of partition values per field of the partition spec, if recorded.
      getter partitions : Array(PartitionSummary)?

      # Row id that the first data file without one inherits (format version 3).
      getter first_row_id : Int64?

      # Implementation-specific key metadata for encryption.
      getter key_metadata : Bytes?

      # Sequence number of manifests whose commit has not succeeded yet.
      protected class_getter unassigned_sequence : Int64 = -1_i64

      # :nodoc:
      # This manifest as listed by the snapshot with `sequence_number`.
      def assigned(sequence_number : Int64, first_row_id : Int64?) : ManifestFile
        pending = @sequence_number == ManifestFile.unassigned_sequence
        return self if !pending && first_row_id == @first_row_id
        copy = dup
        copy.assign(pending ? sequence_number : @sequence_number, @min_sequence_number == ManifestFile.unassigned_sequence ? sequence_number : @min_sequence_number, first_row_id)
        copy
      end

      protected def assign(@sequence_number : Int64, @min_sequence_number : Int64, @first_row_id : Int64?) : Nil
        @entries = [] of ManifestEntry
      end

      # :nodoc:
      # Whether the manifest list recorded how many files the manifest contains, which is
      # optional in format version 1.
      getter? counted : Bool = true

      # :nodoc:
      def uncounted! : Nil
        @counted = false
      end

      # Number of files in this manifest that belong to its snapshot.
      def live_files_count : Int32
        @added_files_count + @existing_files_count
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
      # `field_types` may define fields besides those of `iceberg_schema`, which files or
      # partition specs still refer to.
      def self.build_avro(
        manifest_path : String,
        iceberg_schema : IcebergSchema,
        partition_spec : IcebergPartitionSpec,
        sequence_number : Int64,
        snapshot_id : Int64,
        entries : Array(ManifestEntry),
        content : Int32 = CONTENT_DATA,
        codec : Arrow::Avro::OcfCodec = Arrow::Avro::OcfCodec::Null,
        format_version : Int32 = 2,
        field_types : IcebergSchema = iceberg_schema,
      ) : {ManifestFile, Bytes}
        added_files, existing_files, deleted_files, added_rows, existing_rows, deleted_rows, min_seq =
          summarize_entries(entries, sequence_number)
        if format_version == 1 && content != CONTENT_DATA
          raise Arrow::UnsupportedError.new("Iceberg format version 1 has no delete files")
        end

        part_avro_types = partition_spec.fields.map do |pf|
          raise Arrow::UnsupportedError.new("Cannot write Iceberg partition field #{pf.name.inspect} with transform #{pf.transform.inspect}") unless pf.supported?
          {pf, partition_field_avro_type(pf, field_types)}
        end

        avro_schema = cached_manifest_avro_schema(part_avro_types, format_version)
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
        extra_meta["format-version"] = format_version.to_s
        extra_meta[AvroOcfSupport::TIMESTAMP_UNIT_KEY] = "us"
        extra_meta["content"] = (content == CONTENT_DATA ? "data" : "deletes") if format_version > 1

        io = IO::Memory.new(4096)
        Arrow::Avro::OcfWriter.open(io, avro_schema, codec: codec, metadata: extra_meta) do |writer|
          unless entries.empty?
            block_io = IO::Memory.new(Math.max(512, entries.size * 256))
            entries.each do |entry|
              write_manifest_entry_binary(block_io, entry, field_types, part_avro_types, format_version)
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
          partitions: part_avro_types.map { |(pf, type)| partition_summary(pf, type, entries, field_types) },
        )
        {mf, avro_bytes}
      end

      # Range of the values that `entries` have in partition field `pf`.
      private def self.partition_summary(pf : PartitionField, avro_type : String, entries : Array(ManifestEntry), schema : IcebergSchema) : PartitionSummary
        source = schema.field_by_id(pf.source_id)
        type = PartitionSummary.arrow_type(pf, source)
        lowest : {ScalarValue, String}? = nil
        highest : {ScalarValue, String}? = nil
        nulls = nans = false
        entries.each do |entry|
          raw = entry.data_file.partition[pf.name]?
          next nulls = true if raw.nil?
          value = type ? PartitionSummary.parse(raw, pf, type) : raw
          next if value.nil?
          # Iceberg for Java used to compare both halves as signed numbers, and would skip
          # manifests whose bounds are in the order of the bytes.
          value = Literals.signed(value) if source.try(&.type) == "uuid" && pf.transform == "identity"
          next nans = true if value.is_a?(Float32 | Float64) && value.nan?
          lowest = {value, raw} if lowest.nil? || (Arrow::Predicate.compare_values(value, lowest[0]) || 0) < 0
          highest = {value, raw} if highest.nil? || (Arrow::Predicate.compare_values(value, highest[0]) || 0) > 0
        end
        encode = ->(bound : {ScalarValue, String}?, upper : Bool) do
          bound.try { |(value, raw)| PartitionSummary.encode(value, raw, pf, source, upper) }
        end
        PartitionSummary.new(nulls, nans, encode.call(lowest, false), encode.call(highest, true))
      end

      # Parses manifest entries from either Apache Iceberg v2 Avro OCF or legacy JSON.
      #
      # Entries without explicit values inherit the snapshot id and, for added files, the
      # sequence number of `manifest`.
      def self.parse_entries(raw : Bytes, fallback_schema : IcebergSchema? = nil, manifest : ManifestFile? = nil) : Array(ManifestEntry)
        if BoundsCodec.ocf?(raw)
          parse_entries_avro(raw, fallback_schema, manifest)
        else
          parse_entries_json(String.new(raw))
        end
      end

      # Direct binary Avro OCF manifest reader eliminating intermediate `Hash(String, Value)` DOM
      # allocations and caching parsed `avro.schema` JSON across manifest files while remaining
      # 100% schema-driven and compatible with any external Iceberg v2 writer.
      def self.parse_entries_avro(raw : Bytes, fallback_schema : IcebergSchema? = nil, manifest : ManifestFile? = nil) : Array(ManifestEntry)
        entries = Array(ManifestEntry).new
        context : EntryContext? = nil
        AvroOcfSupport.guard("manifest") do
          AvroOcfSupport.each_ocf_record(raw) do |io, entry_fields, meta|
            context ||= EntryContext.new(meta.resolve_iceberg_schema(fallback_schema), fallback_schema, meta.resolve_partition_fields(nil), meta.micros?, manifest)
            entries << read_manifest_entry_binary(io, entry_fields, context)
          end
        end
        if row_id = manifest.try(&.first_row_id)
          entries.each do |entry|
            file = entry.data_file
            next if entry.status.deleted? || !file.data? || file.first_row_id
            file.first_row_id = row_id
            row_id += file.record_count
          end
        end
        entries
      rescue ex : OverflowError
        raise Arrow::Error.new("Failed to parse Iceberg manifest: row ids overflow", cause: ex)
      end

      # Parses manifest entries from a legacy JSON manifest string.
      def self.parse_entries_json(raw : String) : Array(ManifestEntry)
        parsed = JSON.parse(raw)
        raw_entries = parsed.as_h["entries"]?.try(&.as_a?) || raise Arrow::Error.new("Invalid Iceberg manifest JSON: missing 'entries'")
        raw_entries.map { |e| ManifestEntry.from_json_any(e) }
      rescue ex : JSON::ParseException | KeyError | TypeCastError | OverflowError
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
        any = JSON::Any.new(any.as_h)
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
      rescue ex : KeyError | TypeCastError | OverflowError
        raise Arrow::Error.new("Invalid Iceberg ManifestFile JSON: #{ex.message}")
      end

      # :nodoc:
      # Partition spec that the header of the manifest `raw` names.
      def self.recorded_spec_id(raw : Bytes) : Int32?
        return unless BoundsCodec.ocf?(raw)
        AvroOcfSupport.guard("manifest") do
          Arrow::Avro::OcfReader.new(IO::Memory.new(raw, writable: false)).metadata["partition-spec-id"]?.try { |id| String.new(id).to_i? }
        end
      end

      # Reads the entries of this manifest from its contents `raw`.
      def read_entries(raw : Bytes, schema : IcebergSchema? = nil) : Array(ManifestEntry)
        unless @manifest_length == 0 || raw.size == @manifest_length
          raise Arrow::Error.new("Iceberg manifest #{@manifest_path.inspect} holds #{raw.size} bytes, expected #{@manifest_length}")
        end
        ManifestFile.parse_entries(raw, schema, self)
      end

      # What is needed to interpret the entries of one manifest.
      private class EntryContext
        getter partition_fields : Array(PartitionField)
        getter? micros : Bool
        getter manifest : ManifestFile?
        @fields = {} of Int32 => {String, Arrow::TimeUnit?}
        @partition_keys = {} of String => {String, PartitionField?}
        @ambiguous = Set(Int32).new

        # `schema` is that of the manifest. Values are read as those of the same fields in
        # `wanted`, whose types may have been promoted since.
        def initialize(schema : IcebergSchema?, wanted : IcebergSchema?, @partition_fields : Array(PartitionField), @micros : Bool, @manifest : ManifestFile?)
          schema.try &.each_field do |f|
            next if f.nested?
            @ambiguous << f.id if ambiguous?(*typed(f))
            field = wanted.field_by_id(f.id) if wanted && !wanted.same?(schema)
            @fields[f.id] = typed(field || f)
          end
        end

        private def typed(field : IcebergField) : {String, Arrow::TimeUnit?}
          {field.type.downcase, field.arrow_time_unit.try { |unit| Arrow::TimeUnit.from_name?(unit) }}
        end

        # Iceberg type and Arrow time unit of field `id`.
        def type_of(id : Int32) : {String, Arrow::TimeUnit?}?
          @fields[id]?
        end

        # Whether the timestamps of field `id` cannot be interpreted.
        def ambiguous?(id : Int32) : Bool
          @ambiguous.includes?(id)
        end

        private def ambiguous?(type : String, unit : Arrow::TimeUnit?) : Bool
          TypeNames.micros?(type) && !micros? && !unit.nil? && !unit.microsecond?
        end

        # Partition field described by the Avro field `f`, which may have a sanitized name.
        def partition_key(f : Arrow::Avro::Field) : {String, PartitionField?}
          @partition_keys[f.name] ||= begin
            id = f.extra_props.try(&.["field-id"]?).try(&.as_i?)
            pf = @partition_fields.find { |p| p.field_id == id } || @partition_fields.find { |p| p.name == f.name }
            {pf.try(&.name) || f.name, pf}
          end
        end
      end

      private def self.cached_manifest_avro_schema(part_avro_types : Array({PartitionField, String}), format_version : Int32) : Arrow::Avro::Schema
        key = String.build do |io|
          io << format_version << '|'
          part_avro_types.each do |(pf, atype)|
            io << pf.field_id << ':' << pf.name.bytesize << ':' << pf.name << ':' << atype << ';'
          end
        end
        if cached = @@avro_schema_lock.read { @@avro_schema_cache[key]? }
          return cached
        end
        parsed = Arrow::Avro::Schema.parse(build_manifest_entry_avro_schema(part_avro_types, format_version))
        @@avro_schema_lock.write do
          @@avro_schema_cache.clear if @@avro_schema_cache.size >= AvroOcfSupport::MAX_CACHED_SCHEMAS
          @@avro_schema_cache[key] = parsed
        end
        parsed
      end

      private def self.write_manifest_entry_binary(
        io : IO,
        entry : ManifestEntry,
        schema : IcebergSchema,
        part_avro_types : Array({PartitionField, String}),
        format_version : Int32,
      ) : Nil
        enc = Arrow::Avro::BinaryEncoder
        df = entry.data_file

        # 0: status (int)
        enc.write_zigzag_int(io, entry.status.value)
        # 1: snapshot_id (["null", "long"], or "long" in version 1)
        enc.write_zigzag_long(io, 1_i64) if format_version > 1
        enc.write_zigzag_long(io, entry.snapshot_id)
        if format_version > 1
          # 3: sequence_number, 4: file_sequence_number (["null", "long"])
          inherits = entry.inherits? && entry.status.added?
          write_optional_long(io, inherits && !entry.pinned? ? nil : entry.sequence_number)
          write_optional_long(io, inherits ? nil : entry.file_sequence_number)
          # 2: data_file (record r2)
          enc.write_zigzag_int(io, df.content)
        end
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
            when "date" then enc.write_zigzag_int(io, partition_int(pf, raw_v))
            when "micros", "micros-utc", "time"
              enc.write_zigzag_long(io, partition_micros(pf, raw_v, schema))
            when "nanos", "nanos-utc"
              nanos = Arrow::Predicate.parse_partition_value(raw_v, Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond)).as?(Int64)
              enc.write_zigzag_long(io, nanos || raise Arrow::SchemaError.new("Invalid Iceberg partition value #{raw_v.inspect} for #{pf.name.inspect}"))
            when .starts_with?("decimal(")
              unscaled = BoundsCodec.parse_decimal(raw_v, atype) || raise Arrow::SchemaError.new("Invalid Iceberg partition value #{raw_v.inspect} for #{pf.name.inspect}")
              buf = Bytes.new(16)
              IO::ByteFormat::BigEndian.encode(unscaled, buf)
              io.write(buf[(16 - decimal_width(atype))..])
            when "boolean" then enc.write_boolean(io, raw_v.downcase == "true")
            when "int"     then enc.write_zigzag_int(io, partition_int(pf, raw_v))
            when "long"    then enc.write_zigzag_long(io, raw_v.to_i64)
            when "float"   then enc.write_float(io, raw_v.to_f32)
            when "double"  then enc.write_double(io, raw_v.to_f64)
            when "bytes"   then enc.write_bytes(io, raw_v.to_slice)
            when "uuid", .starts_with?("fixed[")
              io.write(BoundsCodec.fixed_bytes(raw_v, atype) || raise Arrow::SchemaError.new("Invalid Iceberg partition value #{raw_v.inspect} for #{pf.name.inspect}"))
            else enc.write_string(io, raw_v)
            end
          end
        end

        # 103: record_count (long), 104: file_size_in_bytes (long)
        enc.write_zigzag_long(io, df.record_count)
        enc.write_zigzag_long(io, df.file_size_in_bytes)
        # 105: block_size_in_bytes, which version 1 requires and nobody reads
        enc.write_zigzag_long(io, 67_108_864_i64) if format_version == 1

        # 108: column_sizes, 109: value_counts, 110: null_value_counts, 137: nan_value_counts
        write_counts(io, df.raw_column_sizes)
        write_counts(io, df.raw_value_counts)
        write_counts(io, df.null_value_counts)
        write_counts(io, df.raw_nan_value_counts)

        # 125: lower_bounds (["null", array<{key: int, value: bytes}>])
        write_bounds_map_binary(io, df.lower_bounds, df.opaque_lower_bounds, schema, upper: false)
        # 128: upper_bounds (["null", array<{key: int, value: bytes}>])
        write_bounds_map_binary(io, df.upper_bounds, df.opaque_upper_bounds, schema, upper: true)

        # 131: key_metadata
        if key = df.key_metadata
          enc.write_zigzag_long(io, 1_i64)
          enc.write_bytes(io, key)
        else
          enc.write_zigzag_long(io, 0_i64)
        end
        # 132: split_offsets
        offsets = df.split_offsets
        if offsets.nil? || offsets.empty?
          enc.write_zigzag_long(io, 0_i64)
        else
          enc.write_zigzag_long(io, 1_i64)
          enc.write_zigzag_long(io, offsets.size.to_i64)
          offsets.each { |offset| enc.write_zigzag_long(io, offset) }
          enc.write_zigzag_long(io, 0_i64)
        end

        # 135: equality_ids (["null", array<int>])
        if df.equality_ids.empty?
          enc.write_zigzag_long(io, 0_i64)
        else
          enc.write_zigzag_long(io, 1_i64)
          enc.write_zigzag_long(io, df.equality_ids.size.to_i64)
          df.equality_ids.each { |id| enc.write_zigzag_int(io, id) }
          enc.write_zigzag_long(io, 0_i64)
        end

        # 140: sort_order_id
        write_optional_long(io, df.sort_order_id.try(&.to_i64))
        return if format_version == 1

        # 143: referenced_data_file
        if target = df.referenced_data_file
          enc.write_zigzag_long(io, 1_i64)
          enc.write_string(io, target)
        else
          enc.write_zigzag_long(io, 0_i64)
        end
        return if format_version < 3

        # 142: first_row_id, 144: content_offset, 145: content_size_in_bytes
        write_optional_long(io, entry.status.added? && entry.inherits? || !df.data? ? nil : df.first_row_id)
        write_optional_long(io, df.content_offset)
        write_optional_long(io, df.content_size_in_bytes)
      end

      private def self.write_optional_long(io : IO, value : Int64?) : Nil
        enc = Arrow::Avro::BinaryEncoder
        enc.write_zigzag_long(io, value ? 1_i64 : 0_i64)
        enc.write_zigzag_long(io, value) if value
      end

      # Writes an optional map from field ids to counts; encoded ones are copied.
      private def self.write_counts(io : IO, counts : Hash(Int32, Int64) | Bytes | Nil) : Nil
        enc = Arrow::Avro::BinaryEncoder
        return enc.write_zigzag_long(io, 0_i64) if counts.nil? || counts.empty?
        enc.write_zigzag_long(io, 1_i64)
        if counts.is_a?(Bytes)
          # Every number ends with the first byte whose high bit is clear.
          enc.write_zigzag_long(io, (counts.count(&.<(0x80_u8)) // 2).to_i64)
          io.write(counts)
        else
          enc.write_zigzag_long(io, counts.size.to_i64)
          counts.each do |k, v|
            enc.write_zigzag_int(io, k)
            enc.write_zigzag_long(io, v)
          end
        end
        enc.write_zigzag_long(io, 0_i64)
      end

      private def self.partition_int(pf : PartitionField, value : String) : Int32
        parsed = PartitionTransform.temporal?(pf.transform) ? PartitionTransform.temporal_ordinal(pf.transform, value) : value.to_i32?
        parsed ||= Arrow::Predicate.parse_partition_value(value, Arrow::DataType.date32).as?(Int32)
        parsed || raise Arrow::SchemaError.new("Invalid Iceberg partition value #{value.inspect} for #{pf.name.inspect}")
      end

      private def self.partition_micros(pf : PartitionField, value : String, schema : IcebergSchema) : Int64
        source = schema.field_by_id(pf.source_id)
        unit = source.try(&.arrow_time_unit).try { |u| Arrow::TimeUnit.from_name?(u) } || Arrow::TimeUnit::Microsecond
        if source.try(&.type) == "time"
          raw = value.to_i64? || Arrow::Predicate.parse_partition_value(value, Arrow::DataType.time(unit)).as?(Int32 | Int64).try(&.to_i64)
        else
          raw = Arrow::Predicate.parse_partition_value(value, Arrow::DataType.timestamp(unit)).as?(Int64)
        end
        raise Arrow::SchemaError.new("Invalid Iceberg partition value #{value.inspect} for #{pf.name.inspect}") unless raw
        micros = TimestampUnits.to_micros(raw, unit)
        unless TimestampUnits.from_micros(micros, unit) == raw
          raise Arrow::SchemaError.new("Iceberg partition value of #{pf.name.inspect} is not a whole number of microseconds")
        end
        micros
      end

      # Avro `fixed` size of a decimal type, as defined by the Iceberg specification.
      private def self.decimal_width(type : String) : Int32
        precision = type.lchop("decimal(").to_i(strict: false)
        limit = 10_i128 ** precision
        size = 1
        while size < 16 && (1_i128 << (8 * size - 1)) < limit
          size += 1
        end
        size
      end

      private def self.write_bounds_map_binary(
        io : IO,
        bounds : Hash(Int32, String),
        opaque : Hash(Int32, Bytes)?,
        schema : IcebergSchema,
        upper : Bool,
      ) : Nil
        enc = Arrow::Avro::BinaryEncoder
        if bounds.empty? && opaque.nil?
          enc.write_zigzag_long(io, 0_i64)
          return
        end

        # Count encodable entries first to avoid allocating intermediate array of hashes
        encoded = Array({Int32, Bytes}).new(bounds.size)
        bounds.each do |fid, val_s|
          if f = schema.field_by_id(fid)
            unit = f.arrow_time_unit.try { |u| Arrow::TimeUnit.from_name?(u) }
            if b = BoundsCodec.encode_bound(val_s, f.type, unit, upper)
              encoded << {fid, b}
            end
          end
        end

        opaque.try &.each { |fid, raw| encoded << {fid, raw} }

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
        context : EntryContext,
      ) : ManifestEntry
        dec = Arrow::Avro::BinaryDecoder
        status_int = 0
        snap_id : Int64? = nil
        seq_num : Int64? = nil
        file_seq : Int64? = nil
        data_file : DataFile? = nil

        fields.each do |f|
          case f.name
          when "status"
            status_int = AvroOcfSupport.read_int_field(io, f.schema) || 0
          when "snapshot_id"
            snap_id = AvroOcfSupport.read_long_field(io, f.schema)
          when "sequence_number"
            seq_num = AvroOcfSupport.read_long_field(io, f.schema)
          when "file_sequence_number"
            file_seq = AvroOcfSupport.read_long_field(io, f.schema)
          when "data_file"
            df_schema = AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
            if df_schema
              data_file = read_data_file_binary(io, df_schema.fields, context)
            end
          else
            dec.skip(io, f.schema)
          end
        end

        df = data_file || raise Arrow::Error.new("Iceberg Avro manifest_entry missing 'data_file'")
        status = ManifestEntryStatus.from_value(status_int)
        manifest = context.manifest
        inherited = manifest && status.added? ? manifest.sequence_number : 0_i64
        snap_id ||= manifest.try(&.added_snapshot_id) || 0_i64
        seq_num ||= inherited
        raise Arrow::Error.new("Iceberg manifest holds a file with negative size or row count") if df.record_count < 0 || df.file_size_in_bytes < 0
        df.partition_spec_id = manifest.try(&.partition_spec_id)
        df.data_sequence_number = seq_num
        df.added_snapshot_id = status.deleted? ? nil : snap_id
        ManifestEntry.new(
          status: status,
          snapshot_id: snap_id,
          data_file: df,
          sequence_number: seq_num,
          file_sequence_number: file_seq || inherited,
        )
      end

      private def self.read_data_file_binary(
        io : IO,
        fields : Array(Arrow::Avro::Field),
        context : EntryContext,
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
        opaque_lower : Hash(Int32, Bytes)? = nil
        opaque_upper : Hash(Int32, Bytes)? = nil
        eq_ids = Array(Int32).new
        extras = {column_sizes: nil.as(Bytes?), value_counts: nil.as(Bytes?), nan_value_counts: nil.as(Bytes?)}
        key_metadata : Bytes? = nil
        split_offsets : Array(Int64)? = nil
        sort_order_id : Int32? = nil
        first_row_id : Int64? = nil
        referenced : String? = nil
        content_offset : Int64? = nil
        content_size : Int64? = nil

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
                key, spec_field = context.partition_key(pf)
                if pv = read_partition_value_string(io, pf.schema, spec_field, context)
                  partition[key] = pv
                end
              end
            end
          when "null_value_counts"
            if arr_schema = AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
              read_int_long_kv_array(io, arr_schema, null_counts)
            end
          when "lower_bounds"
            if arr_schema = AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
              opaque_lower = read_bounds_kv_array(io, arr_schema, context, lower, upper: false)
            end
          when "upper_bounds"
            if arr_schema = AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
              opaque_upper = read_bounds_kv_array(io, arr_schema, context, upper, upper: true)
            end
          when "equality_ids"
            if arr_schema = AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
              read_int_array(io, arr_schema, eq_ids)
            end
          when "column_sizes"
            extras = extras.merge({column_sizes: read_counts(io, f.schema)})
          when "value_counts"
            extras = extras.merge({value_counts: read_counts(io, f.schema)})
          when "nan_value_counts"
            extras = extras.merge({nan_value_counts: read_counts(io, f.schema)})
          when "key_metadata"
            key_metadata = dec.read_bytes(io) if AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
          when "split_offsets"
            if arr_schema = AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
              split_offsets = read_long_array(io, arr_schema)
            end
          when "sort_order_id"
            sort_order_id = AvroOcfSupport.read_int_field(io, f.schema)
          when "first_row_id"
            first_row_id = AvroOcfSupport.read_long_field(io, f.schema)
          when "referenced_data_file"
            referenced = AvroOcfSupport.read_string_field(io, f.schema)
          when "content_offset"
            content_offset = AvroOcfSupport.read_long_field(io, f.schema)
          when "content_size_in_bytes"
            content_size = AvroOcfSupport.read_long_field(io, f.schema)
          else
            dec.skip(io, f.schema)
          end
        end

        file = DataFile.new(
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
        file.column_sizes = extras[:column_sizes]
        file.value_counts = extras[:value_counts]
        file.nan_value_counts = extras[:nan_value_counts]
        file.key_metadata = key_metadata
        file.split_offsets = split_offsets
        file.sort_order_id = sort_order_id
        file.first_row_id = first_row_id
        file.referenced_data_file = referenced
        file.content_offset = content_offset
        file.content_size_in_bytes = content_size
        file.opaque_lower_bounds = opaque_lower
        file.opaque_upper_bounds = opaque_upper
        file
      end

      # Reads an optional map from field ids to counts without decoding it, if possible.
      private def self.read_counts(io : IO, schema : Arrow::Avro::Schema) : Bytes?
        arr_schema = AvroOcfSupport.unwrap_non_null_schema(io, schema) || return
        dec = Arrow::Avro::BinaryDecoder
        item_fields = arr_schema.items.try(&.fields)
        unless io.is_a?(IO::Memory) && item_fields && item_fields.size == 2 && item_fields[0].name == "key" &&
               item_fields[0].schema.kind.int? && item_fields[1].schema.kind.long?
          counts = {} of Int32 => Int64
          read_int_long_kv_array(io, arr_schema, counts)
          sink = IO::Memory.new
          counts.each do |k, v|
            Arrow::Avro::BinaryEncoder.write_zigzag_int(sink, k)
            Arrow::Avro::BinaryEncoder.write_zigzag_long(sink, v)
          end
          return sink.to_slice
        end
        found : Bytes? = nil
        joined : IO::Memory? = nil
        loop do
          count = dec.read_zigzag_long(io)
          break if count == 0
          if count < 0
            count = -count
            dec.read_zigzag_long(io)
          end
          start = io.pos
          data = io.to_slice
          pos = start
          (count * 2).times do
            while data[pos] >= 0x80_u8
              pos += 1
            end
            pos += 1
          end
          io.pos = pos
          block = data[start, pos - start]
          # Writers seldom use more than one block.
          next found = block.dup unless found
          (joined ||= IO::Memory.new.tap(&.write(found))).write(block)
        end
        joined ? joined.to_slice : found
      end

      private def self.read_long_array(io : IO, arr_schema : Arrow::Avro::Schema) : Array(Int64)
        dec = Arrow::Avro::BinaryDecoder
        items = arr_schema.items.not_nil!
        values = [] of Int64
        AvroOcfSupport.each_item(io) { values << (AvroOcfSupport.read_long_field(io, items) || 0_i64) }
        values
      end

      private def self.read_partition_value_string(io : IO, s : Arrow::Avro::Schema, spec_field : PartitionField?, context : EntryContext) : String?
        eff = AvroOcfSupport.unwrap_non_null_schema(io, s)
        return nil unless eff
        type, unit = spec_field.try { |pf| context.type_of(pf.source_id) } || {"", nil}
        dec = Arrow::Avro::BinaryDecoder
        case eff.kind
        when .string? then dec.read_string(io)
        when .int?, .long?
          v = eff.kind.int? ? dec.read_zigzag_int(io).to_i64 : dec.read_zigzag_long(io)
          if spec_field && PartitionTransform.temporal?(spec_field.transform)
            PartitionTransform.temporal_label(spec_field.transform, v)
          elsif spec_field && spec_field.transform == "identity" && TypeNames.scaled?(type)
            return nil if context.ambiguous?(spec_field.source_id)
            # Dates have fewer bits.
            v *= 86_400_000_000_i64 if eff.kind.int?
            TimestampUnits.from_micros(v, unit).to_s
          elsif spec_field && spec_field.transform == "identity" && TypeNames.nanos?(type) && eff.kind.int?
            (v * 86_400_000_000_000_i64).to_s
          else
            v.to_s
          end
        when .boolean? then dec.read_boolean(io).to_s
        when .float?   then dec.read_float(io).try { |v| type == "double" ? v.to_f64.to_s : v.to_s }
        when .double?  then dec.read_double(io).to_s
        when .bytes?, .fixed?
          raw = eff.kind.bytes? ? dec.read_bytes(io) : dec.read_fixed(io, eff.fixed_size)
          if type.starts_with?("decimal(")
            BoundsCodec.decode_decimal(raw, type)
          elsif type == "uuid" && raw.size == 16
            UUID.new(raw).to_s
          else
            String.new(raw)
          end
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

        if fast_kv
          AvroOcfSupport.each_item(io) do
            k = dec.read_zigzag_int(io)
            v = dec.read_zigzag_long(io)
            out_map[k] = v
          end
        else
          AvroOcfSupport.each_item(io) do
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

      private def self.read_bounds_kv_array(
        io : IO,
        arr_schema : Arrow::Avro::Schema,
        context : EntryContext,
        out_map : Hash(Int32, String),
        upper : Bool,
      ) : Hash(Int32, Bytes)?
        dec = Arrow::Avro::BinaryDecoder
        opaque : Hash(Int32, Bytes)? = nil
        item_fields = arr_schema.items.not_nil!.fields
        fast_kv = item_fields.size == 2 && item_fields[0].name == "key" && item_fields[1].name == "value" &&
                  item_fields[0].schema.kind.int? && item_fields[1].schema.kind.bytes?

        if fast_kv
          AvroOcfSupport.each_item(io) do
            fid = dec.read_zigzag_int(io)
            raw_val = dec.read_bytes(io)
            unless store_bound(out_map, fid, raw_val, context, upper)
              (opaque ||= {} of Int32 => Bytes)[fid] = raw_val
            end
          end
        else
          AvroOcfSupport.each_item(io) do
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
            unless store_bound(out_map, fid, raw_val, context, upper)
              (opaque ||= {} of Int32 => Bytes)[fid] = raw_val
            end
          end
        end
        opaque
      end

      # Decodes a bound, returning `false` if that is not possible.
      private def self.store_bound(out_map : Hash(Int32, String), fid : Int32, raw : Bytes, context : EntryContext, upper : Bool) : Bool
        type, unit = context.type_of(fid) || return false
        return true if context.ambiguous?(fid)
        decoded = BoundsCodec.decode_bound(raw, type, unit, upper) || return false
        out_map[fid] = decoded
        true
      end

      private def self.read_int_array(
        io : IO,
        arr_schema : Arrow::Avro::Schema,
        out_arr : Array(Int32),
      ) : Nil
        dec = Arrow::Avro::BinaryDecoder
        AvroOcfSupport.each_item(io) do
          out_arr << dec.read_zigzag_int(io)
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
          # Sequence numbers that are not assigned yet are higher than all others.
          if e.sequence_number >= 0 && (min_seq.nil? || e.sequence_number < min_seq)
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
        case pf.transform
        when "year", "month", "hour"  then return "int"
        when "day"                    then return "date"
        when .starts_with?("bucket[") then return "int"
        end
        if src = schema.field_by_id(pf.source_id)
          case type = src.type.downcase
          when "int", "integer" then return "int"
          when "timestamp"      then return "micros"
          when "timestamptz"    then return "micros-utc"
          when "timestamp_ns"   then return "nanos"
          when "timestamptz_ns" then return "nanos-utc"
          when "unknown"        then return "int"
          when "binary"         then return "bytes"
          when "boolean", "date", "long", "float", "double", "time", "uuid", .starts_with?("fixed["), .starts_with?("decimal(")
            return type
          end
        elsif pf.transform == "void"
          return "int"
        end
        "string"
      end

      private def self.avro_partition_field(json : JSON::Builder, pf : PartitionField, type : String) : Nil
        json.object do
          json.field "name", sanitized_name(pf.name)
          json.field "type" do
            json.array do
              json.string "null"
              case type
              when "date"
                json.object { json.field "type", "int"; json.field "logicalType", "date" }
              when "micros", "micros-utc"
                json.object do
                  json.field "type", "long"
                  json.field "logicalType", "timestamp-micros"
                  json.field "adjust-to-utc", type == "micros-utc"
                end
              when "nanos", "nanos-utc"
                json.object do
                  json.field "type", "long"
                  json.field "logicalType", "timestamp-nanos"
                  json.field "adjust-to-utc", type == "nanos-utc"
                end
              when "time"
                json.object { json.field "type", "long"; json.field "logicalType", "time-micros" }
              when "uuid", .starts_with?("fixed[")
                json.object do
                  json.field "type", "fixed"
                  json.field "name", type == "uuid" ? "uuid_fixed_#{pf.field_id}" : "fixed_#{pf.field_id}"
                  json.field "size", BoundsCodec.fixed_size(type)
                  json.field "logicalType", "uuid" if type == "uuid"
                end
              when .starts_with?("decimal(")
                dt = IcebergField.new(0, "", false, type).to_arrow_type
                json.object do
                  json.field "type", "fixed"
                  json.field "name", "decimal_#{pf.field_id}"
                  json.field "size", decimal_width(type)
                  json.field "logicalType", "decimal"
                  json.field "precision", dt.decimal_precision
                  json.field "scale", dt.decimal_scale
                end
              else json.string type
              end
            end
          end
          json.field "default", nil
          json.field "field-id", pf.field_id
        end
      end

      # Avro names only allow `[A-Za-z0-9_]`; Iceberg writes other characters as `_xHH`.
      private def self.sanitized_name(name : String) : String
        return name if name.matches?(/\A[A-Za-z_][A-Za-z0-9_]*\z/)
        String.build do |io|
          name.each_char_with_index do |c, i|
            if c.ascii_letter? || c == '_' || (i > 0 && c.ascii_number?)
              io << c
            elsif c.ascii_number?
              io << '_' << c
            else
              io << "_x" << c.ord.to_s(16, upcase: true)
            end
          end
        end
      end

      private def self.build_manifest_entry_avro_schema(part_avro_types : Array({PartitionField, String}), format_version : Int32) : String
        JSON.build do |json|
          json.object do
            json.field "type", "record"
            json.field "name", "manifest_entry"
            json.field "fields" do
              json.array do
                avro_field(json, "status", "int", 0)
                if format_version == 1
                  avro_field(json, "snapshot_id", "long", 1)
                else
                  avro_nullable_field(json, "snapshot_id", "long", 1)
                  avro_nullable_field(json, "sequence_number", "long", 3)
                  avro_nullable_field(json, "file_sequence_number", "long", 4)
                end
                json.object do
                  json.field "name", "data_file"
                  json.field "field-id", 2
                  json.field "type" do
                    json.object do
                      json.field "type", "record"
                      json.field "name", "r2"
                      json.field "fields" do
                        json.array do
                          avro_field(json, "content", "int", 134) if format_version > 1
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
                                      avro_partition_field(json, pf, atype)
                                    end
                                  end
                                end
                              end
                            end
                          end
                          avro_field(json, "record_count", "long", 103)
                          avro_field(json, "file_size_in_bytes", "long", 104)
                          avro_field(json, "block_size_in_bytes", "long", 105) if format_version == 1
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
                          avro_nullable_field(json, "referenced_data_file", "string", 143) if format_version > 1
                          if format_version > 2
                            avro_nullable_field(json, "first_row_id", "long", 142)
                            avro_nullable_field(json, "content_offset", "long", 144)
                            avro_nullable_field(json, "content_size_in_bytes", "long", 145)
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

      private KEY_METADATA_FIELD = %({"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":519})
      private FIRST_ROW_ID_FIELD = %({"name":"first_row_id","type":["null","long"],"default":null,"field-id":520})

      # Version 2 with `key_metadata`, which only encrypted tables use.
      private KEYED_SCHEMA = Arrow::Avro::Schema.parse(MANIFEST_LIST_AVRO_SCHEMA.rchop("]}") + ",#{KEY_METADATA_FIELD}]}")
      private V3_SCHEMA    = Arrow::Avro::Schema.parse(MANIFEST_LIST_AVRO_SCHEMA.rchop("]}") + ",#{KEY_METADATA_FIELD},#{FIRST_ROW_ID_FIELD}]}")
      private V1_SCHEMA    = Arrow::Avro::Schema.parse(
        %w(content sequence_number min_sequence_number).reduce(MANIFEST_LIST_AVRO_SCHEMA) { |json, name| json.sub(/\{"name":"#{name}","type":"\w+","field-id":\d+\},/, "") }
      )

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
        format_version : Int32 = 2,
        first_row_id : Int64? = nil,
      ) : Bytes
        extra_meta = Hash(String, String | Bytes).new(initial_capacity: 5)
        extra_meta["snapshot-id"] = snapshot_id.to_s
        extra_meta["parent-snapshot-id"] = parent_snapshot_id ? parent_snapshot_id.to_s : "null"
        extra_meta["sequence-number"] = sequence_number.to_s if format_version > 1
        extra_meta["first-row-id"] = first_row_id.to_s if format_version > 2 && first_row_id
        extra_meta["format-version"] = format_version.to_s
        keyed = @manifests.any?(&.key_metadata)
        schema = case format_version
                 when 1 then V1_SCHEMA
                 when 2 then keyed ? KEYED_SCHEMA : MANIFEST_LIST_SCHEMA
                 else        V3_SCHEMA
                 end

        io = IO::Memory.new(2048)
        Arrow::Avro::OcfWriter.open(io, schema, codec: codec, metadata: extra_meta) do |writer|
          unless @manifests.empty?
            enc = Arrow::Avro::BinaryEncoder
            block_io = IO::Memory.new(Math.max(256, @manifests.size * 128))
            @manifests.each do |mf|
              enc.write_string(block_io, mf.manifest_path)
              enc.write_zigzag_long(block_io, mf.manifest_length)
              enc.write_zigzag_int(block_io, mf.partition_spec_id)
              if format_version > 1
                enc.write_zigzag_int(block_io, mf.content)
                enc.write_zigzag_long(block_io, mf.sequence_number)
                enc.write_zigzag_long(block_io, mf.min_sequence_number)
              end
              enc.write_zigzag_long(block_io, mf.added_snapshot_id)
              enc.write_zigzag_int(block_io, mf.added_files_count)
              enc.write_zigzag_int(block_io, mf.existing_files_count)
              enc.write_zigzag_int(block_io, mf.deleted_files_count)
              enc.write_zigzag_long(block_io, mf.added_rows_count)
              enc.write_zigzag_long(block_io, mf.existing_rows_count)
              enc.write_zigzag_long(block_io, mf.deleted_rows_count)
              write_partitions(block_io, mf.partitions)
              write_optional_bytes(block_io, mf.key_metadata) if format_version > 2 || (format_version == 2 && keyed)
              if format_version > 2
                row_id = mf.first_row_id
                enc.write_zigzag_long(block_io, row_id ? 1_i64 : 0_i64)
                enc.write_zigzag_long(block_io, row_id) if row_id
              end
            end
            writer.write_raw_block(@manifests.size.to_i64, block_io.to_slice)
          end
        end
        io.to_slice
      end

      private def write_partitions(io : IO, partitions : Array(PartitionSummary)?) : Nil
        enc = Arrow::Avro::BinaryEncoder
        return enc.write_zigzag_long(io, 0_i64) unless partitions
        enc.write_zigzag_long(io, 1_i64)
        unless partitions.empty?
          enc.write_zigzag_long(io, partitions.size.to_i64)
          partitions.each do |summary|
            enc.write_boolean(io, summary.contains_null?)
            nan = summary.contains_nan
            enc.write_zigzag_long(io, nan.nil? ? 0_i64 : 1_i64)
            enc.write_boolean(io, nan) unless nan.nil?
            write_optional_bytes(io, summary.lower_bound)
            write_optional_bytes(io, summary.upper_bound)
          end
        end
        enc.write_zigzag_long(io, 0_i64)
      end

      private def write_optional_bytes(io : IO, value : Bytes?) : Nil
        Arrow::Avro::BinaryEncoder.write_zigzag_long(io, value ? 1_i64 : 0_i64)
        Arrow::Avro::BinaryEncoder.write_bytes(io, value) if value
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
        AvroOcfSupport.guard("manifest list") do
          AvroOcfSupport.each_ocf_record(raw) do |io, fields, _meta|
            manifests << read_manifest_file_binary(io, fields, dec)
          end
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
        partitions : Array(PartitionSummary)? = nil
        first_row_id : Int64? = nil
        key_metadata : Bytes? = nil
        counts = 0

        fields.each do |f|
          case f.name
          when "partitions"
            if list = AvroOcfSupport.unwrap_non_null_schema(bio, f.schema)
              partitions = read_partitions(bio, list, dec)
            end
          when "first_row_id"
            first_row_id = AvroOcfSupport.read_long_field(bio, f.schema)
          when "key_metadata"
            key_metadata = dec.read_bytes(bio) if AvroOcfSupport.unwrap_non_null_schema(bio, f.schema)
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
            added_f = (AvroOcfSupport.read_int_field(bio, f.schema) || next).tap { counts += 1 }
          when "existing_files_count", "existing_data_files_count"
            existing_f = (AvroOcfSupport.read_int_field(bio, f.schema) || next).tap { counts += 1 }
          when "deleted_files_count", "deleted_data_files_count"
            deleted_f = (AvroOcfSupport.read_int_field(bio, f.schema) || next).tap { counts += 1 }
          when "added_rows_count"
            added_r = (AvroOcfSupport.read_long_field(bio, f.schema) || next).tap { counts += 1 }
          when "existing_rows_count"
            existing_r = (AvroOcfSupport.read_long_field(bio, f.schema) || next).tap { counts += 1 }
          when "deleted_rows_count"
            deleted_r = AvroOcfSupport.read_long_field(bio, f.schema) || 0_i64
          else
            dec.skip(bio, f.schema)
          end
        end

        manifest = ManifestFile.new(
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
          partitions: partitions,
          first_row_id: first_row_id,
          key_metadata: key_metadata,
        )
        manifest.uncounted! unless counts == 5
        manifest
      end

      private def self.read_partitions(io : IO, list : Arrow::Avro::Schema, dec) : Array(PartitionSummary)
        fields = list.items.not_nil!.fields
        summaries = [] of PartitionSummary
        AvroOcfSupport.each_item(io) do
          null = true
          nan : Bool? = nil
          lower : Bytes? = nil
          upper : Bytes? = nil
          fields.each do |f|
            case f.name
            when "contains_null" then null = dec.read_boolean(io) if AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
            when "contains_nan"  then nan = dec.read_boolean(io) if AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
            when "lower_bound"   then lower = dec.read_bytes(io) if AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
            when "upper_bound"   then upper = dec.read_bytes(io) if AvroOcfSupport.unwrap_non_null_schema(io, f.schema)
            else                      dec.skip(io, f.schema)
            end
          end
          summaries << PartitionSummary.new(null, nan, lower, upper)
        end
        summaries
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
        raw_manifests = parsed.as_h["manifests"]?.try(&.as_a?) || raise Arrow::Error.new("Invalid Iceberg manifest list JSON: missing 'manifests'")
        new(raw_manifests.map { |m| ManifestFile.from_json_any(m) })
      rescue ex : JSON::ParseException | KeyError | TypeCastError | OverflowError
        raise Arrow::Error.new("Failed to parse Iceberg manifest list JSON: #{ex.message}")
      end
    end
  end
end
