require "json"
require "arrow-array"
require "arrow-predicate"

module Arrow
  module Iceberg
    # Pure Arrow scalar value union used for Iceberg partition transforms and predicates.
    alias ScalarValue = Arrow::PredicateValue

    # A single column definition inside an Apache Iceberg v2 `IcebergSchema`.
    #
    # ```
    # arrow_field = Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false)
    # field = Arrow::Iceberg::IcebergField.from_arrow_field(arrow_field, id: 2)
    # field.type           # => "double"
    # field.to_arrow_field # => Arrow::Field("amount", Float64, nullable: false)
    # ```
    struct IcebergField
      # Unique immutable integer field ID within the table's schema hierarchy.
      getter id : Int32

      # Column name.
      getter name : String

      # Returns `true` if the field is non-nullable (`required: true` in Iceberg).
      getter? required : Bool

      # Canonical Iceberg primitive type string (e.g., `"long"`, `"double"`, `"string"`, `"timestamptz"`).
      getter type : String

      # Optional column documentation string.
      getter doc : String?

      # Optional narrower Arrow type hint preserved for lossless round-tripping (e.g., `"int8"`, `"uint32"`).
      getter arrow_type : String?

      # Optional Arrow time unit name for `timestamp` / `duration` types (e.g., `"nanosecond"`).
      getter arrow_time_unit : String?

      # Optional Arrow timezone string for `timestamptz` / `timestamp` types (e.g., `"UTC"`).
      getter arrow_timezone : String?

      # Creates a new `IcebergField` with explicit Iceberg type metadata and optional Arrow hints.
      def initialize(
        @id : Int32,
        @name : String,
        @required : Bool,
        @type : String,
        @doc : String? = nil,
        @arrow_type : String? = nil,
        @arrow_time_unit : String? = nil,
        @arrow_timezone : String? = nil,
      )
      end

      # Returns `true` if the column accepts null values (`!required?`).
      def nullable? : Bool
        !@required
      end

      # Converts an `Arrow::Field` into an `IcebergField` assigned the given integer `id`.
      def self.from_arrow_field(field : Arrow::Field, id : Int32) : IcebergField
        iceberg_type, a_type, a_unit, a_tz = arrow_to_iceberg_type(field.data_type)
        doc = field.metadata.try(&.["doc"]?)
        new(
          id: id,
          name: field.name,
          required: !field.nullable?,
          type: iceberg_type,
          doc: doc,
          arrow_type: a_type,
          arrow_time_unit: a_unit,
          arrow_timezone: a_tz,
        )
      end

      # Maps this field's Iceberg type (and optional Arrow hints) back to an `Arrow::DataType`.
      def to_arrow_type : Arrow::DataType
        case @arrow_type
        when "int8"   then return Arrow::DataType.int8
        when "int16"  then return Arrow::DataType.int16
        when "uint8"  then return Arrow::DataType.uint8
        when "uint16" then return Arrow::DataType.uint16
        when "uint32" then return Arrow::DataType.uint32
        when "uint64" then return Arrow::DataType.uint64
        when "duration"
          return Arrow::DataType.duration(parse_time_unit(@arrow_time_unit))
        end

        case @type.downcase
        when "boolean"        then Arrow::DataType.boolean
        when "int", "integer" then Arrow::DataType.int32
        when "long"           then Arrow::DataType.int64
        when "float"          then Arrow::DataType.float32
        when "double"         then Arrow::DataType.float64
        when "string"         then Arrow::DataType.utf8_view
        when "binary"         then Arrow::DataType.binary_view
        when "date"           then Arrow::DataType.date32
        when "timestamptz"
          tu = parse_time_unit(@arrow_time_unit)
          tz = @arrow_timezone || "UTC"
          Arrow::DataType.timestamp(tu, tz)
        when "timestamp"
          tu = parse_time_unit(@arrow_time_unit)
          Arrow::DataType.timestamp(tu, @arrow_timezone)
        else
          raise Arrow::UnsupportedError.new("Unsupported Iceberg column type: #{@type.inspect}")
        end
      end

      # Converts this Iceberg field back into an `Arrow::Field`.
      def to_arrow_field : Arrow::Field
        meta = @doc ? {"doc" => @doc.not_nil!} : nil
        Arrow::Field.new(@name, to_arrow_type, nullable: !@required, metadata: meta)
      end

      # Serializes this field to Apache Iceberg v2 JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "id", @id
          json.field "name", @name
          json.field "required", @required
          json.field "type", @type
          if d = @doc
            json.field "doc", d
          end
          if at = @arrow_type
            json.field "arrow-type", at
          end
          if au = @arrow_time_unit
            json.field "arrow-time-unit", au
          end
          if az = @arrow_timezone
            json.field "arrow-timezone", az
          end
        end
      end

      # Deserializes an `IcebergField` from parsed Iceberg v2 JSON.
      def self.from_json_any(any : JSON::Any) : IcebergField
        new(
          id: any["id"].as_i,
          name: any["name"].as_s,
          required: any["required"].as_bool,
          type: any["type"].as_s,
          doc: any["doc"]?.try(&.as_s?),
          arrow_type: any["arrow-type"]?.try(&.as_s?),
          arrow_time_unit: any["arrow-time-unit"]?.try(&.as_s?),
          arrow_timezone: any["arrow-timezone"]?.try(&.as_s?),
        )
      rescue ex : KeyError | TypeCastError
        raise Arrow::SchemaError.new("Invalid Iceberg field JSON: #{ex.message}")
      end

      private def self.arrow_to_iceberg_type(dt : Arrow::DataType) : {String, String?, String?, String?}
        case dt.kind
        when .boolean? then {"boolean", nil, nil, nil}
        when .int8?    then {"int", "int8", nil, nil}
        when .int16?   then {"int", "int16", nil, nil}
        when .int32?   then {"int", nil, nil, nil}
        when .int64?   then {"long", nil, nil, nil}
        when .uint8?   then {"int", "uint8", nil, nil}
        when .uint16?  then {"int", "uint16", nil, nil}
        when .uint32?  then {"long", "uint32", nil, nil}
        when .uint64?  then {"long", "uint64", nil, nil}
        when .float32? then {"float", nil, nil, nil}
        when .float64? then {"double", nil, nil, nil}
        when .utf8_view?
          {"string", nil, nil, nil}
        when .binary_view?
          {"binary", nil, nil, nil}
        when .date32?
          {"date", nil, nil, nil}
        when .timestamp?
          tu = dt.time_unit.try(&.to_s)
          tz = dt.timezone
          type_str = tz ? "timestamptz" : "timestamp"
          {type_str, nil, tu, tz}
        when .duration?
          tu = dt.time_unit.try(&.to_s)
          {"long", "duration", tu, nil}
        else
          raise Arrow::UnsupportedError.new("Iceberg schema does not support #{dt}")
        end
      end

      private def parse_time_unit(raw : String?) : Arrow::TimeUnit
        Arrow::TimeUnit.from_name?(raw) || Arrow::TimeUnit::Nanosecond
      end
    end

    # Apache Iceberg v2 schema with explicit integer field IDs and schema evolution support.
    #
    # ```
    # arrow_schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
    # ischema = Arrow::Iceberg::IcebergSchema.from_arrow_schema(arrow_schema)
    # evolved = ischema.add_column("tier", Arrow::DataType.utf8_view, nullable: true)
    # ```
    class IcebergSchema
      # Integer schema version identifier within table metadata.
      getter schema_id : Int32

      # Ordered list of `IcebergField` column definitions.
      getter fields : Array(IcebergField)

      # Optional list of field IDs forming the table's row identifier key.
      getter identifier_field_ids : Array(Int32)

      @by_id : Hash(Int32, IcebergField)
      @by_name : Hash(String, IcebergField)

      # Creates a new `IcebergSchema` with `schema_id`, `fields`, and optional `identifier_field_ids`.
      def initialize(
        @schema_id : Int32,
        @fields : Array(IcebergField),
        @identifier_field_ids : Array(Int32) = [] of Int32,
      )
        @by_id = Hash(Int32, IcebergField).new(initial_capacity: @fields.size)
        @by_name = Hash(String, IcebergField).new(initial_capacity: @fields.size)
        @fields.each do |f|
          @by_id[f.id] = f
          @by_name[f.name] = f
        end
      end

      # Builds an `IcebergSchema` from an `Arrow::Schema`, assigning sequential field IDs
      # starting from `starting_field_id`.
      def self.from_arrow_schema(
        schema : Arrow::Schema,
        schema_id : Int32 = 0,
        starting_field_id : Int32 = 1,
      ) : IcebergSchema
        fields = Array(IcebergField).new(schema.size)
        next_id = starting_field_id
        schema.fields.each do |f|
          fields << IcebergField.from_arrow_field(f, next_id)
          next_id += 1
        end
        new(schema_id, fields)
      end

      # Converts this Iceberg schema back into an `Arrow::Schema`.
      def to_arrow_schema : Arrow::Schema
        Arrow::Schema.new(@fields.map(&.to_arrow_field))
      end

      # Looks up an `IcebergField` by its integer `id`, returning `nil` if absent.
      def field_by_id(id : Int32) : IcebergField?
        @by_id[id]?
      end

      # Looks up an `IcebergField` by column `name`, returning `nil` if absent.
      def field_by_name(name : String) : IcebergField?
        @by_name[name]?
      end

      # Returns the highest assigned field ID in `#fields`, or `0` if empty.
      def max_field_id : Int32
        @fields.max_of?(&.id) || 0
      end

      # Returns a new `IcebergSchema` with an appended column and incremented schema/field IDs.
      def add_column(
        name : String,
        data_type : Arrow::DataType,
        nullable : Bool = true,
        doc : String? = nil,
        new_schema_id : Int32? = nil,
        field_id : Int32? = nil,
      ) : IcebergSchema
        if @by_name.has_key?(name)
          raise Arrow::SchemaError.new("Column #{name.inspect} already exists in Iceberg schema #{@schema_id}")
        end
        meta = doc ? {"doc" => doc} : nil
        afield = Arrow::Field.new(name, data_type, nullable: nullable, metadata: meta)
        add_column(afield, new_schema_id: new_schema_id, field_id: field_id)
      end

      # Returns a new `IcebergSchema` with `field` appended and incremented schema/field IDs.
      def add_column(
        field : Arrow::Field,
        new_schema_id : Int32? = nil,
        field_id : Int32? = nil,
      ) : IcebergSchema
        if @by_name.has_key?(field.name)
          raise Arrow::SchemaError.new("Column #{field.name.inspect} already exists in Iceberg schema #{@schema_id}")
        end
        assigned_id = field_id || (max_field_id + 1)
        sid = new_schema_id || (@schema_id + 1)
        new_fields = @fields.dup
        new_fields << IcebergField.from_arrow_field(field, assigned_id)
        IcebergSchema.new(sid, new_fields, @identifier_field_ids.dup)
      end

      # Evolves this schema to match `new_schema`, preserving field IDs for existing
      # columns by name and assigning monotonically increasing field IDs to new columns.
      def evolve(
        new_schema : Arrow::Schema,
        new_schema_id : Int32,
        last_column_id : Int32,
      ) : {IcebergSchema, Int32}
        next_id = Math.max(last_column_id, max_field_id)
        evolved_fields = Array(IcebergField).new(new_schema.size)
        new_schema.fields.each do |af|
          if existing = @by_name[af.name]?
            evolved_fields << IcebergField.from_arrow_field(af, existing.id)
          else
            next_id += 1
            evolved_fields << IcebergField.from_arrow_field(af, next_id)
          end
        end
        {IcebergSchema.new(new_schema_id, evolved_fields, @identifier_field_ids.dup), next_id}
      end

      # Serializes this schema to Apache Iceberg v2 JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "type", "struct"
          json.field "schema-id", @schema_id
          json.field "fields" do
            json.array do
              @fields.each(&.to_json(json))
            end
          end
          unless @identifier_field_ids.empty?
            json.field "identifier-field-ids" do
              json.array do
                @identifier_field_ids.each { |id| json.number(id) }
              end
            end
          end
        end
      end

      # Serializes this schema to a JSON string.
      def to_json_string : String
        JSON.build { |json| to_json(json) }
      end

      # Deserializes an `IcebergSchema` from parsed Iceberg v2 JSON.
      def self.from_json_any(any : JSON::Any) : IcebergSchema
        sid = any["schema-id"]?.try(&.as_i?) || 0
        raw_fields = any["fields"]?.try(&.as_a?) || raise Arrow::SchemaError.new("Iceberg schema missing 'fields'")
        fields = raw_fields.map { |f| IcebergField.from_json_any(f) }
        ident_ids = [] of Int32
        if raw_ids = any["identifier-field-ids"]?.try(&.as_a?)
          raw_ids.each { |i| ident_ids << i.as_i }
        end
        new(sid, fields, ident_ids)
      rescue ex : KeyError | TypeCastError
        raise Arrow::SchemaError.new("Invalid Iceberg schema JSON: #{ex.message}")
      end

      # Returns `true` if `other` has the same schema ID, fields, and identifier field IDs.
      def ==(other : IcebergSchema) : Bool
        @schema_id == other.schema_id && @fields == other.fields && @identifier_field_ids == other.identifier_field_ids
      end
    end

    # Iceberg v2 partition transform evaluation and validation:
    # `"identity"`, `"year"`, `"month"`, `"day"`, `"bucket[N]"`, `"truncate[N]"`, `"void"`.
    #
    # ```
    # Arrow::Iceberg::PartitionTransform.validate!("bucket[16]")
    # Arrow::Iceberg::PartitionTransform.monotonic?("day") # => true
    # Arrow::Iceberg::PartitionTransform.apply("truncate[3]", "abcdef", Arrow::DataType.utf8_view)
    # # => "abc"
    # ```
    module PartitionTransform
      extend self

      # Regular expression matching parameterized `bucket[N]` partition transforms.
      BUCKET_RE = /\Abucket\[(\d+)\]\z/

      # Regular expression matching parameterized `truncate[N]` partition transforms.
      TRUNCATE_RE = /\Atruncate\[(\d+)\]\z/

      # Validates that `transform` is a supported Iceberg v2 partition transform string.
      # Raises `ArgumentError` if unsupported or if `N <= 0` for `bucket[N]` / `truncate[N]`.
      def validate!(transform : String) : Nil
        case transform
        when "identity", "year", "month", "day", "void"
          return
        when BUCKET_RE
          n = $1.to_i
          raise ArgumentError.new("Iceberg bucket transform requires N > 0, got #{transform.inspect}") unless n > 0
        when TRUNCATE_RE
          n = $1.to_i
          raise ArgumentError.new("Iceberg truncate transform requires N > 0, got #{transform.inspect}") unless n > 0
        else
          raise ArgumentError.new("Unsupported Iceberg partition transform: #{transform.inspect}")
        end
      end

      # Returns `true` if `transform` preserves ordering for range predicate pruning
      # (`"identity"`, `"year"`, `"month"`, `"day"`, or `"truncate[N]"`).
      def monotonic?(transform : String) : Bool
        transform == "identity" ||
          transform == "year" ||
          transform == "month" ||
          transform == "day" ||
          TRUNCATE_RE.matches?(transform)
      end

      # Applies `transform` to `value` of `data_type`, returning its canonical
      # string partition value (or `nil` if null / not applicable).
      def apply(transform : String, value : ScalarValue, data_type : Arrow::DataType) : String?
        return nil if value.nil?

        case transform
        when "void"
          nil
        when "identity"
          value.is_a?(Bytes) ? String.new(value) : value.to_s
        when "year"
          t = value_to_time(value, data_type)
          t ? ("%04d" % t.year) : nil
        when "month"
          t = value_to_time(value, data_type)
          t ? ("%04d-%02d" % [t.year, t.month]) : nil
        when "day"
          t = value_to_time(value, data_type)
          t ? ("%04d-%02d-%02d" % [t.year, t.month, t.day]) : nil
        when BUCKET_RE
          n = $1.to_i
          h = hash_value_32(value)
          return nil unless h
          ((h & 0x7FFF_FFFF_u32) % n.to_u32).to_s
        when TRUNCATE_RE
          width = $1.to_i
          case value
          when String
            value.size <= width ? value : value[0, width]
          when Int8, Int16, Int32, Int64
            iv = value.to_i64
            w = width.to_i64
            (iv - (((iv % w) + w) % w)).to_s
          when UInt8, UInt16, UInt32, UInt64
            uv = value.to_u64
            w = width.to_u64
            (uv - (uv % w)).to_s
          else
            nil
          end
        else
          nil
        end
      end

      # Converts a `Date32` (days since epoch) or `Timestamp` scalar to UTC `Time`.
      private def value_to_time(value : ScalarValue, dt : Arrow::DataType) : Time?
        case dt.kind
        when .date32?
          days = value.is_a?(Int32 | Int64) ? value.to_i64 : return nil
          Time.unix(days * 86_400_i64)
        when .timestamp?
          raw = value.is_a?(Int32 | Int64) ? value.to_i64 : return nil
          case dt.time_unit || Arrow::TimeUnit::Nanosecond
          when .second?      then Time.unix(raw)
          when .millisecond? then Time.unix_ms(raw)
          when .microsecond? then Time.unix_ns(raw * 1_000_i64)
          else                    Time.unix_ns(raw)
          end
        else
          if value.is_a?(Int64)
            Time.unix_ms(value)
          else
            nil
          end
        end
      end

      # Deterministic 32-bit MurmurHash3 x86 hash (seed = 0), matching Apache Iceberg spec bucket hash.
      private def hash_value_32(value : ScalarValue) : UInt32?
        bytes = case value
                when String
                  value.to_slice
                when Bytes
                  value
                when Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64
                  io = IO::Memory.new(8)
                  io.write_bytes(value.to_i64, IO::ByteFormat::LittleEndian)
                  io.to_slice
                when Bool
                  Bytes[value ? 1_u8 : 0_u8]
                else
                  return nil
                end

        murmur3_32(bytes)
      end

      private def murmur3_32(data : Bytes, seed : UInt32 = 0_u32) : UInt32
        c1 = 0xcc9e2d51_u32
        c2 = 0x1b873593_u32
        h1 = seed
        len = data.size
        nblocks = len // 4

        nblocks.times do |i|
          off = i * 4
          k1 = data[off].to_u32 |
               (data[off + 1].to_u32 << 8) |
               (data[off + 2].to_u32 << 16) |
               (data[off + 3].to_u32 << 24)
          k1 = k1 &* c1
          k1 = (k1 << 15) | (k1 >> 17)
          k1 = k1 &* c2

          h1 ^= k1
          h1 = (h1 << 13) | (h1 >> 19)
          h1 = (h1 &* 5_u32) &+ 0xe6546b64_u32
        end

        tail = nblocks * 4
        k1 = 0_u32
        case len & 3
        when 3
          k1 ^= data[tail + 2].to_u32 << 16
          k1 ^= data[tail + 1].to_u32 << 8
          k1 ^= data[tail].to_u32
          k1 = k1 &* c1
          k1 = (k1 << 15) | (k1 >> 17)
          k1 = k1 &* c2
          h1 ^= k1
        when 2
          k1 ^= data[tail + 1].to_u32 << 8
          k1 ^= data[tail].to_u32
          k1 = k1 &* c1
          k1 = (k1 << 15) | (k1 >> 17)
          k1 = k1 &* c2
          h1 ^= k1
        when 1
          k1 ^= data[tail].to_u32
          k1 = k1 &* c1
          k1 = (k1 << 15) | (k1 >> 17)
          k1 = k1 &* c2
          h1 ^= k1
        end

        h1 ^= len.to_u32
        h1 ^= h1 >> 16
        h1 = h1 &* 0x85ebca6b_u32
        h1 ^= h1 >> 13
        h1 = h1 &* 0xc2b2ae35_u32
        h1 ^= h1 >> 16
        h1
      end
    end

    # A single partition transform field inside an `IcebergPartitionSpec`.
    #
    # ```
    # pf = Arrow::Iceberg::PartitionField.new(
    #   source_id: 1,
    #   field_id: 1000,
    #   name: "id_bucket_16",
    #   transform: "bucket[16]",
    # )
    # ```
    struct PartitionField
      # Field ID of the source column in the table's `IcebergSchema`.
      getter source_id : Int32

      # Unique partition field ID (typically starting at `1000`).
      getter field_id : Int32

      # Partition field name used in manifest tuples and Hive-style paths.
      getter name : String

      # Partition transform expression (e.g., `"identity"`, `"day"`, `"bucket[16]"`).
      getter transform : String

      # Creates a new `PartitionField` and validates `transform` via `PartitionTransform.validate!`.
      def initialize(
        @source_id : Int32,
        @field_id : Int32,
        @name : String,
        @transform : String = "identity",
      )
        PartitionTransform.validate!(@transform)
      end

      # Serializes this partition field to Apache Iceberg v2 JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "source-id", @source_id
          json.field "field-id", @field_id
          json.field "name", @name
          json.field "transform", @transform
        end
      end

      # Deserializes a `PartitionField` from parsed Iceberg v2 JSON.
      def self.from_json_any(any : JSON::Any) : PartitionField
        new(
          source_id: any["source-id"].as_i,
          field_id: any["field-id"].as_i,
          name: any["name"].as_s,
          transform: any["transform"].as_s,
        )
      rescue ex : KeyError | TypeCastError
        raise Arrow::SchemaError.new("Invalid Iceberg partition field JSON: #{ex.message}")
      end
    end

    # Alias for `PartitionField` using the `Iceberg*` naming convention.
    alias IcebergPartitionField = PartitionField

    # Apache Iceberg v2 partition specification.
    #
    # ```
    # spec = Arrow::Iceberg::IcebergPartitionSpec.from_schema(
    #   arrow_schema,
    #   [{"region", "identity"}, {"id", "bucket[16]"}],
    # )
    # ```
    class IcebergPartitionSpec
      # Integer partition specification identifier within table metadata.
      getter spec_id : Int32

      # Ordered list of `PartitionField` definitions in this specification.
      getter fields : Array(PartitionField)

      # Creates a new `IcebergPartitionSpec` with `spec_id` and `fields`.
      def initialize(@spec_id : Int32 = 0, @fields : Array(PartitionField) = [] of PartitionField)
      end

      # Returns an empty (unpartitioned) `IcebergPartitionSpec` with the given `spec_id`.
      def self.unpartitioned(spec_id : Int32 = 0) : IcebergPartitionSpec
        new(spec_id, [] of PartitionField)
      end

      # Builds an `IcebergPartitionSpec` from `{column_name, transform}` tuples against an `IcebergSchema`.
      def self.from_schema(
        schema : IcebergSchema,
        definitions : Array({String, String}),
        spec_id : Int32 = 0,
        starting_field_id : Int32 = 1000,
      ) : IcebergPartitionSpec
        fields = Array(PartitionField).new(definitions.size)
        next_fid = starting_field_id
        definitions.each do |(col_name, transform)|
          src = schema.field_by_name(col_name) || raise Arrow::SchemaError.new("Partition source column #{col_name.inspect} not found in Iceberg schema")
          part_name = transform == "identity" ? col_name : "#{col_name}_#{transform.gsub(/[\[\]]/, "_")}".rstrip('_')
          fields << PartitionField.new(src.id, next_fid, part_name, transform)
          next_fid += 1
        end
        new(spec_id, fields)
      end

      # Builds an `IcebergPartitionSpec` from `{column_name, transform}` tuples against an `Arrow::Schema`.
      def self.from_schema(
        schema : Arrow::Schema,
        definitions : Array({String, String}),
        spec_id : Int32 = 0,
        starting_field_id : Int32 = 1000,
      ) : IcebergPartitionSpec
        from_schema(IcebergSchema.from_arrow_schema(schema), definitions, spec_id, starting_field_id)
      end

      # Builds an identity-partitioned `IcebergPartitionSpec` over the listed `columns`.
      def self.identity(
        schema : IcebergSchema | Arrow::Schema,
        columns : Array(String),
        spec_id : Int32 = 0,
      ) : IcebergPartitionSpec
        from_schema(schema, columns.map { |c| {c, "identity"} }, spec_id: spec_id)
      end

      # Returns `true` if this partition specification contains no partition fields.
      def unpartitioned? : Bool
        @fields.empty?
      end

      # Returns the highest assigned partition field ID, or `999` if unpartitioned.
      def max_field_id : Int32
        @fields.max_of?(&.field_id) || 999
      end

      # Serializes this partition specification to Apache Iceberg v2 JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "spec-id", @spec_id
          json.field "fields" do
            json.array do
              @fields.each(&.to_json(json))
            end
          end
        end
      end

      # Deserializes an `IcebergPartitionSpec` from parsed Iceberg v2 JSON.
      def self.from_json_any(any : JSON::Any) : IcebergPartitionSpec
        spec_id = any["spec-id"]?.try(&.as_i?) || 0
        raw_fields = any["fields"]?.try(&.as_a?) || [] of JSON::Any
        fields = raw_fields.map { |f| PartitionField.from_json_any(f) }
        new(spec_id, fields)
      rescue ex : KeyError | TypeCastError
        raise Arrow::SchemaError.new("Invalid Iceberg partition spec JSON: #{ex.message}")
      end

      # Returns `true` if `other` has the same `spec_id` and `fields`.
      def ==(other : IcebergPartitionSpec) : Bool
        @spec_id == other.spec_id && @fields == other.fields
      end
    end

    # Short alias for `IcebergPartitionSpec`.
    alias PartitionSpec = IcebergPartitionSpec
  end
end
