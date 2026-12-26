require "json"
require "arrow-array"
require "arrow-predicate"
require "arrow-parquet"
require "arrow-dataset"

module Arrow
  module Iceberg
    # :nodoc:
    # Conversions between Arrow timestamp units and the microseconds stored by Iceberg.
    module TimestampUnits
      extend self

      # Microseconds for `raw`, rounded down (or up when `ceil`).
      def to_micros(raw : Int64, unit : Arrow::TimeUnit?, ceil : Bool = false) : Int64
        case unit
        when Arrow::TimeUnit::Second      then raw * 1_000_000
        when Arrow::TimeUnit::Millisecond then raw * 1_000
        when Arrow::TimeUnit::Nanosecond  then ceil ? -((-raw) // 1_000) : raw // 1_000
        else                                   raw
        end
      end

      # Value of `micros` in `unit`, rounded down (or up when `ceil`).
      def from_micros(micros : Int64, unit : Arrow::TimeUnit?, ceil : Bool = false) : Int64
        case unit
        when Arrow::TimeUnit::Second      then ceil ? -((-micros) // 1_000_000) : micros // 1_000_000
        when Arrow::TimeUnit::Millisecond then ceil ? -((-micros) // 1_000) : micros // 1_000
        when Arrow::TimeUnit::Nanosecond  then micros * 1_000
        else                                   micros
        end
      end
    end

    # Pure Arrow scalar value union used for Iceberg partition transforms and predicates.
    alias ScalarValue = Arrow::PredicateValue

    # :nodoc:
    # Iceberg type names that need more than a table lookup.
    module TypeNames
      extend self

      # Whether `type` counts microseconds, unlike the `_ns` types of format version 3.
      def micros?(type : String) : Bool
        type == "timestamp" || type == "timestamptz"
      end

      def nanos?(type : String) : Bool
        type == "timestamp_ns" || type == "timestamptz_ns"
      end

      # Whether values of `type` are stored in microseconds, whatever unit Arrow has them in.
      def scaled?(type : String) : Bool
        micros?(type) || type == "time"
      end

      # Whether `type` was added by format version 3.
      def v3?(type : String) : Bool
        nanos?(type) || type == "unknown" || type == "variant" || geo?(type)
      end

      def geo?(type : String) : Bool
        type.starts_with?("geometry") || type.starts_with?("geography")
      end

      def nested?(type : String) : Bool
        type.in?("struct", "list", "map")
      end

      private PLAIN = %w(boolean int long float double date time timestamp timestamptz string uuid binary)

      # Whether `type` names a primitive type of `format_version`.
      def primitive?(type : String, format_version : Int32) : Bool
        return format_version >= 3 if v3?(type)
        type.in?(PLAIN) || type.matches?(/\A(?:decimal\(\s*\d+\s*,\s*\d+\s*\)|fixed\[\d+\])\z/)
      end
    end

    # A column, or a part of a nested one, inside an Apache Iceberg `IcebergSchema`.
    #
    # ```
    # arrow_field = Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false)
    # field = Arrow::Iceberg::IcebergField.from_arrow_field(arrow_field, id: 2)
    # field.type           # => "double"
    # field.to_arrow_field # => Arrow::Field("amount", Float64, nullable: false)
    # ```
    struct IcebergField
      private DECIMAL_RE = /\Adecimal\(\s*(\d{1,3})\s*,\s*(\d{1,3})\s*\)\z/
      private FIXED_RE   = /\Afixed\[(\d{1,9})\]\z/
      private GEO_RE     = /\A(geometry|geography)(?:\(([^,()]*)(?:,([^,()]*))?\))?\z/i

      private EXTENSION_NAME     = "ARROW:extension:name"
      private EXTENSION_METADATA = "ARROW:extension:metadata"
      private UUID_EXTENSION     = "arrow.uuid"
      private VARIANT_EXTENSION  = "arrow.parquet.variant"
      private GEO_EXTENSION      = "geoarrow.wkb"
      private DEFAULT_CRS        = "OGC:CRS84"

      # Unique immutable integer field ID within the table's schema hierarchy.
      getter id : Int32

      # Column name. The parts of lists and maps are called `element`, `key`, and `value`.
      getter name : String

      # Returns `true` if the field is non-nullable (`required: true` in Iceberg).
      getter? required : Bool

      # Canonical Iceberg type string (e.g., `"long"`, `"string"`, `"timestamptz"`), or
      # `"struct"`, `"list"`, or `"map"` for a field with `#children`.
      getter type : String

      # Optional column documentation string.
      getter doc : String?

      # Optional narrower Arrow type hint preserved for lossless round-tripping (e.g., `"int8"`, `"uint32"`).
      getter arrow_type : String?

      # Optional Arrow time unit name for `timestamp`, `time`, and `duration` types (e.g., `"nanosecond"`).
      getter arrow_time_unit : String?

      # Optional Arrow timezone string for `timestamptz` / `timestamp` types (e.g., `"UTC"`).
      getter arrow_timezone : String?

      # Value, in Iceberg's JSON form, of rows in files written before the column existed.
      getter initial_default : JSON::Any?

      # Value, in Iceberg's JSON form, of the column for writers that do not supply it.
      getter write_default : JSON::Any?

      # Fields of a `struct`, the element of a `list`, or the key and the value of a `map`.
      getter children : Array(IcebergField)

      # Creates a new `IcebergField` with explicit Iceberg type metadata and optional Arrow hints.
      # The parts of nested types are given as `children`, or in Iceberg's JSON form as
      # `nested_type`.
      def initialize(
        @id : Int32,
        @name : String,
        @required : Bool,
        @type : String,
        @doc : String? = nil,
        @arrow_type : String? = nil,
        @arrow_time_unit : String? = nil,
        @arrow_timezone : String? = nil,
        @initial_default : JSON::Any? = nil,
        @write_default : JSON::Any? = nil,
        nested_type : JSON::Any? = nil,
        children : Array(IcebergField)? = nil,
      )
        @children = children || nested_type.try { |json| IcebergField.parse_children(json) } || NO_CHILDREN
      end

      private NO_CHILDREN = [] of IcebergField

      # Copy of this field with the given attributes replaced.
      def with(
        *,
        id : Int32 = @id,
        name : String = @name,
        required : Bool = @required,
        type : String = @type,
        doc : String? = @doc,
        arrow_type : String? = @arrow_type,
        arrow_time_unit : String? = @arrow_time_unit,
        arrow_timezone : String? = @arrow_timezone,
        initial_default : JSON::Any? = @initial_default,
        write_default : JSON::Any? = @write_default,
        children : Array(IcebergField) = @children,
      ) : IcebergField
        IcebergField.new(id, name, required, type, doc, arrow_type, arrow_time_unit, arrow_timezone, initial_default, write_default, children: children)
      end

      # Whether this is a `struct`, `list`, or `map`.
      def nested? : Bool
        TypeNames.nested?(@type)
      end

      # Whether this is a `struct`.
      def struct? : Bool
        @type == "struct"
      end

      # `#initial_default` as a value of `#to_arrow_type`, or `nil`. Nested types have none:
      # their defaults follow from those of their parts.
      def initial_default_value : ScalarValue
        default_value(@initial_default)
      end

      # `#write_default` as a value of `#to_arrow_type`, or `nil`.
      def write_default_value : ScalarValue
        default_value(@write_default)
      end

      private def default_value(json : JSON::Any?) : ScalarValue
        nested? || json.nil? ? nil : SingleValueJson.parse(json, @type, to_arrow_type)
      end

      # Highest field id used by this column, including nested fields.
      def max_id : Int32
        @children.reduce(@id) { |highest, child| Math.max(highest, child.max_id) }
      end

      # Yields the fields below this one, parents before their children.
      def each_nested(&block : IcebergField ->) : Nil
        @children.each do |child|
          block.call(child)
          child.each_nested(&block)
        end
      end

      # Full type definition of a `struct`, `list`, or `map` column.
      def nested_type : JSON::Any?
        JSON.parse(JSON.build { |json| type_to_json(json) }) if nested?
      end

      # :nodoc:
      # Raises `Arrow::SchemaError` unless the type is one that `format_version` defines.
      def validate_type(format_version : Int32, path : String = @name) : Nil
        unless nested?
          return if TypeNames.primitive?(@type, format_version)
          raise Arrow::SchemaError.new("Iceberg format version #{format_version} has no type #{@type.inspect}, used by column #{path.inspect}")
        end
        raise Arrow::SchemaError.new("Iceberg struct #{path.inspect} uses a field name twice") if struct? && @children.uniq(&.name).size != @children.size
        @children.each { |child| child.validate_type(format_version, "#{path}.#{child.name}") }
      end

      # Returns `true` if the column accepts null values (`!required?`).
      def nullable? : Bool
        !@required
      end

      # Converts an `Arrow::Field` into an `IcebergField` assigned the given integer `id`.
      # The parts of nested types get the ids after it.
      #
      # With `format_version` 3, nanosecond timestamps use the `timestamp_ns` types,
      # columns of Arrow type `null` become `unknown`, and those with the Arrow extension
      # types for Parquet variants and WKB geometries are `variant`, `geometry`, and
      # `geography`.
      def self.from_arrow_field(field : Arrow::Field, id : Int32, format_version : Int32 = 2) : IcebergField
        last = id
        from_arrow_field(field, id, format_version) { last += 1 }
      end

      # The same with the ids that the block returns for the parts of nested types.
      def self.from_arrow_field(field : Arrow::Field, id : Int32, format_version : Int32, &next_id : -> Int32) : IcebergField
        from_arrow(field, field.name, id, format_version, next_id)
      end

      # :nodoc:
      # Fields for `fields`, where each level gets its ids before the levels below.
      def self.from_arrow_fields(fields : Array(Arrow::Field), format_version : Int32, next_id : -> Int32) : Array(IcebergField)
        ids = fields.map { next_id.call }
        fields.map_with_index { |field, i| from_arrow(field, field.name, ids[i], format_version, next_id) }
      end

      private def self.from_arrow(field : Arrow::Field, name : String, id : Int32, format_version : Int32, next_id : -> Int32) : IcebergField
        iceberg_type, a_type, a_unit, a_tz = arrow_to_iceberg_type(field, format_version)
        dt = field.data_type
        children = case iceberg_type
                   when "struct"
                     from_arrow_fields(dt.child_fields || [] of Arrow::Field, format_version, next_id)
                   when "list"
                     from_arrow_fields([dt.child_field.with_name("element")], format_version, next_id)
                   when "map"
                     from_arrow_fields([dt.child_field(0).with_name("key").with_nullable(false), dt.child_field(1).with_name("value")], format_version, next_id)
                   end
        new(id, name, !field.nullable?, iceberg_type, field.metadata.try(&.["doc"]?), a_type, a_unit, a_tz, children: children)
      end

      # Maps this field's Iceberg type (and optional Arrow hints) back to an `Arrow::DataType`.
      def to_arrow_type : Arrow::DataType
        case @arrow_type
        when "int8"       then Arrow::DataType.int8
        when "int16"      then Arrow::DataType.int16
        when "uint8"      then Arrow::DataType.uint8
        when "uint16"     then Arrow::DataType.uint16
        when "uint32"     then Arrow::DataType.uint32
        when "uint64"     then Arrow::DataType.uint64
        when "duration"   then Arrow::DataType.duration(time_unit)
        when "time32"     then Arrow::DataType.time32(time_unit)
        when "time64"     then Arrow::DataType.time64(time_unit)
        when "decimal32"  then narrow_decimal { |precision, scale| Arrow::DataType.decimal32(precision, scale) }
        when "decimal64"  then narrow_decimal { |precision, scale| Arrow::DataType.decimal64(precision, scale) }
        when "decimal256" then narrow_decimal { |precision, scale| Arrow::DataType.decimal256(precision, scale) }
        else                   plain_type(true)
        end
      end

      # :nodoc:
      # Whether bounds and partition values of this field look the same as those of `other`.
      def same_values?(other : IcebergField) : Bool
        @type == other.type && @arrow_time_unit == other.arrow_time_unit
      end

      # :nodoc:
      # Arrow type of the values in data files, which is `#to_arrow_type` without the hints
      # that would make files say something else than the Iceberg type.
      def storage_type : Arrow::DataType
        case @arrow_type
        when "uint32", "duration", "decimal32", "decimal64", "decimal256", "time32", "time64"
          plain_type(false)
        when nil
          return plain_type(false) unless TypeNames.micros?(@type) && (unit = @arrow_time_unit)
          unit = time_unit
          # Nanoseconds are kept, as converting them would lose digits.
          Arrow::DataType.timestamp(unit.nanosecond? ? unit : Arrow::TimeUnit::Microsecond, @type == "timestamptz" ? "UTC" : nil)
        else to_arrow_type
        end
      end

      # Type without the hint in `#arrow_type`, with nested fields as `#to_arrow_field` or, unless
      # `visible`, `#storage_field` has them.
      private def plain_type(visible : Bool) : Arrow::DataType
        child = ->(field : IcebergField) { visible ? field.to_arrow_field : field.storage_field }
        case @type
        when "struct"         then return Arrow::DataType.struct_type(@children.map { |field| child.call(field) })
        when "list"           then return Arrow::DataType.list(child.call(@children[0]))
        when "map"            then return Arrow::DataType.map(child.call(@children[0]), child.call(@children[1]))
        when "timestamp"      then return Arrow::DataType.timestamp(time_unit, visible ? @arrow_timezone : nil)
        when "timestamptz"    then return Arrow::DataType.timestamp(time_unit, visible ? @arrow_timezone || "UTC" : "UTC")
        when "timestamp_ns"   then return Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, visible ? @arrow_timezone : nil)
        when "timestamptz_ns" then return Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, visible ? @arrow_timezone || "UTC" : "UTC")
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
        when "time"           then Arrow::DataType.time64(Arrow::TimeUnit::Microsecond)
        when "uuid"           then Arrow::DataType.fixed_size_binary(16)
        when FIXED_RE
          length = $1.to_i
          raise Arrow::SchemaError.new("Invalid Iceberg column type: #{@type.inspect}") if length < 1
          Arrow::DataType.fixed_size_binary(length)
        when DECIMAL_RE
          precision, scale = $1.to_i, $2.to_i
          unless 1 <= precision <= 38 && scale <= precision
            raise Arrow::SchemaError.new("Invalid Iceberg column type: #{@type.inspect}")
          end
          Arrow::DataType.decimal128(precision, scale)
        when "unknown" then Arrow::DataType.null
        when "variant"
          # Storage type of the canonical Arrow extension type for Parquet variants.
          VARIANT_STORAGE
        when .starts_with?("geometry"), .starts_with?("geography")
          Arrow::DataType.binary_view
        else
          raise Arrow::UnsupportedError.new("Unsupported Iceberg type #{@type.inspect} for column #{@name.inspect}")
        end
      end

      private VARIANT_STORAGE = Arrow::DataType.struct_type([
        Arrow::Field.new("metadata", Arrow::DataType.binary_view, nullable: false), Arrow::Field.new("value", Arrow::DataType.binary_view),
      ])

      private def narrow_decimal(& : Int32, Int32 -> Arrow::DataType) : Arrow::DataType
        type = plain_type(true)
        yield type.decimal_precision.to_i32, type.decimal_scale.to_i32
      rescue ex : ArgumentError
        raise Arrow::SchemaError.new("Invalid Arrow type #{@arrow_type} of Iceberg column #{@name.inspect}: #{ex.message}")
      end

      # Converts this Iceberg field back into an `Arrow::Field`. Columns of the types `uuid`,
      # `variant`, `geometry`, and `geography` are marked with the matching Arrow extension type.
      def to_arrow_field : Arrow::Field
        meta = extension
        if doc = @doc
          (meta ||= {} of String => String)["doc"] = doc
        end
        Arrow::Field.new(@name, to_arrow_type, nullable: !@required, metadata: meta)
      end

      # :nodoc:
      # Field to write to data files, with field ids at all levels.
      def storage_field : Arrow::Field
        meta = {Arrow::Dataset::SchemaMapping::FIELD_ID_KEY => @id.to_s}
        if TypeNames.geo?(@type)
          kind, crs, edges = geo_parts
          meta[Arrow::Parquet::SchemaElement::LOGICAL_TYPE_KEY] = kind.upcase
          meta[Arrow::Parquet::SchemaElement::CRS_KEY] = crs unless crs == DEFAULT_CRS
          meta[Arrow::Parquet::SchemaElement::EDGES_KEY] = edges.upcase if edges
        else
          extension.try { |found| meta.merge!(found) }
        end
        Arrow::Field.new(@name, storage_type, nullable: !@required, metadata: meta)
      end

      private def extension : Hash(String, String)?
        case @type
        when "uuid"    then {EXTENSION_NAME => UUID_EXTENSION, EXTENSION_METADATA => ""}
        when "variant" then {EXTENSION_NAME => VARIANT_EXTENSION, EXTENSION_METADATA => ""}
        else
          return unless TypeNames.geo?(@type)
          _, crs, edges = geo_parts
          details = {"crs" => crs}
          details["edges"] = edges if edges
          {EXTENSION_NAME => GEO_EXTENSION, EXTENSION_METADATA => details.to_json}
        end
      end

      # Kind, coordinate reference system, and edge algorithm of a geometry or geography.
      private def geo_parts : {String, String, String?}
        match = @type.match(GEO_RE) || raise Arrow::SchemaError.new("Invalid Iceberg column type: #{@type.inspect}")
        kind = match[1].downcase
        crs = match[2]?.try(&.strip).presence || DEFAULT_CRS
        {kind, crs, kind == "geography" ? match[3]?.try(&.strip.downcase).presence || "spherical" : nil}
      end

      # Serializes this field to Apache Iceberg JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "id", @id
          json.field "name", @name
          json.field "required", @required
          json.field("type") { type_to_json(json) }
          if d = @doc
            json.field "doc", d
          end
          if value = @initial_default
            json.field "initial-default", value
          end
          if value = @write_default
            json.field "write-default", value
          end
          hints_to_json(json, "")
        end
      end

      protected def type_to_json(json : JSON::Builder) : Nil
        return json.string(@type) unless nested?
        json.object do
          json.field "type", @type
          if struct?
            json.field("fields") { json.array { @children.each(&.to_json(json)) } }
          else
            @children.each do |part|
              json.field "#{part.name}-id", part.id
              json.field(part.name) { part.type_to_json(json) }
              json.field "#{part.name}-required", part.required? unless part.name == "key"
              # The parts have no object of their own for them.
              part.hints_to_json(json, "#{part.name}-")
            end
          end
        end
      end

      protected def hints_to_json(json : JSON::Builder, prefix : String) : Nil
        if at = @arrow_type
          json.field "#{prefix}arrow-type", at
        end
        if au = @arrow_time_unit
          json.field "#{prefix}arrow-time-unit", au
        end
        if az = @arrow_timezone
          json.field "#{prefix}arrow-timezone", az
        end
      end

      # Deserializes an `IcebergField` from parsed Iceberg JSON.
      def self.from_json_any(any : JSON::Any) : IcebergField
        any = JSON::Any.new(any.as_h)
        parse(any, any["id"].as_i, any["name"].as_s, any["required"].as_bool, any["type"], "")
      rescue ex : KeyError | TypeCastError | OverflowError
        raise Arrow::SchemaError.new("Invalid Iceberg field JSON: #{ex.message}")
      end

      # Field whose type is `type`, and whose Arrow hints `owner` has under names with `prefix`.
      private def self.parse(owner : JSON::Any, id : Int32, name : String, required : Bool, type : JSON::Any, prefix : String) : IcebergField
        plain = type.as_s?
        default = ->(key : String) { prefix.empty? ? owner[key]?.try { |v| v.raw.nil? ? nil : v } : nil }
        new(
          id: id,
          name: name,
          required: required,
          type: plain || type.as_h["type"].as_s,
          doc: prefix.empty? ? owner["doc"]?.try(&.as_s?) : nil,
          arrow_type: owner["#{prefix}arrow-type"]?.try(&.as_s?),
          arrow_time_unit: owner["#{prefix}arrow-time-unit"]?.try(&.as_s?),
          arrow_timezone: owner["#{prefix}arrow-timezone"]?.try(&.as_s?),
          initial_default: default.call("initial-default"),
          write_default: default.call("write-default"),
          children: plain ? nil : parse_children(type),
        )
      end

      # :nodoc:
      def self.parse_children(type : JSON::Any) : Array(IcebergField)
        type = JSON::Any.new(type.as_h)
        case kind = type["type"].as_s
        when "struct" then type["fields"].as_a.map { |field| from_json_any(field) }
        when "list"   then [part(type, "element", type["element-required"]?.try(&.as_bool) || false)]
        when "map"    then [part(type, "key", true), part(type, "value", type["value-required"]?.try(&.as_bool) || false)]
        else               raise Arrow::SchemaError.new("Unknown nested Iceberg type #{kind.inspect}")
        end
      rescue ex : KeyError | TypeCastError | OverflowError
        raise Arrow::SchemaError.new("Invalid nested Iceberg type: #{ex.message}")
      end

      private def self.part(type : JSON::Any, name : String, required : Bool) : IcebergField
        parse(type, type["#{name}-id"].as_i, name, required, type[name], "#{name}-")
      end

      private def self.arrow_to_iceberg_type(field : Arrow::Field, format_version : Int32) : {String, String?, String?, String?}
        dt = field.data_type
        extension_type(field, format_version).try { |type| return {type, nil, nil, nil} }
        if format_version >= 3
          return {"unknown", nil, nil, nil} if dt.null?
          if dt.kind.timestamp? && dt.time_unit.try(&.nanosecond?)
            tz = dt.timezone
            return {tz ? "timestamptz_ns" : "timestamp_ns", nil, nil, tz == "UTC" ? nil : tz}
          end
        end
        case dt.kind
        when .boolean?     then {"boolean", nil, nil, nil}
        when .int8?        then {"int", "int8", nil, nil}
        when .int16?       then {"int", "int16", nil, nil}
        when .int32?       then {"int", nil, nil, nil}
        when .int64?       then {"long", nil, nil, nil}
        when .uint8?       then {"int", "uint8", nil, nil}
        when .uint16?      then {"int", "uint16", nil, nil}
        when .uint32?      then {"long", "uint32", nil, nil}
        when .uint64?      then {"long", "uint64", nil, nil}
        when .float32?     then {"float", nil, nil, nil}
        when .float64?     then {"double", nil, nil, nil}
        when .utf8_view?   then {"string", nil, nil, nil}
        when .binary_view? then {"binary", nil, nil, nil}
        when .date32?      then {"date", nil, nil, nil}
        when .struct?      then {"struct", nil, nil, nil}
        when .list?, .list_view?, .fixed_size_list?
          {"list", nil, nil, nil}
        when .map? then {"map", nil, nil, nil}
        when .fixed_size_binary?
          {"fixed[#{dt.fixed_byte_width}]", nil, nil, nil}
        when .time32? then {"time", "time32", dt.time_unit.to_s, nil}
        when .time64?
          dt.time_unit.try(&.microsecond?) ? {"time", nil, nil, nil} : {"time", "time64", dt.time_unit.to_s, nil}
        when .timestamp?
          tu = dt.time_unit.try(&.to_s)
          tz = dt.timezone
          type_str = tz ? "timestamptz" : "timestamp"
          {type_str, nil, tu, tz}
        when .decimal32?, .decimal64?, .decimal128?, .decimal256?
          if dt.decimal_scale < 0 || dt.decimal_precision > 38
            raise Arrow::UnsupportedError.new("Iceberg decimals have at most 38 digits, none of them left out, unlike #{dt} of column #{field.name.inspect}")
          end
          {"decimal(#{dt.decimal_precision}, #{dt.decimal_scale})", dt.decimal128? ? nil : dt.kind.to_s.downcase, nil, nil}
        when .duration?
          tu = dt.time_unit.try(&.to_s)
          {"long", "duration", tu, nil}
        else
          raise Arrow::UnsupportedError.new("Iceberg schema does not support #{dt}")
        end
      end

      # Iceberg type of a field that carries the name of an Arrow extension type.
      private def self.extension_type(field : Arrow::Field, format_version : Int32) : String?
        metadata = field.metadata || return
        case metadata[EXTENSION_NAME]?
        when UUID_EXTENSION then "uuid" if field.data_type.fixed_size_binary? && field.data_type.fixed_byte_width == 16
        when VARIANT_EXTENSION
          raise Arrow::UnsupportedError.new("Variant column #{field.name.inspect} needs Iceberg format version 3") if format_version < 3
          "variant" if field.data_type.struct?
        when GEO_EXTENSION
          return unless format_version >= 3 && field.data_type.kind.binary_view?
          details = metadata[EXTENSION_METADATA]?.presence.try { |text| JSON.parse(text).as_h? }
          crs = details.try(&.["crs"]?).try { |value| value.as_s? || raise Arrow::UnsupportedError.new("Iceberg needs the coordinate reference system of #{field.name.inspect} as a name") } || DEFAULT_CRS
          edges = details.try(&.["edges"]?).try(&.as_s?)
          return crs == DEFAULT_CRS ? "geometry" : "geometry(#{crs})" if edges.nil? || edges == "planar"
          return edges == "spherical" ? "geography(#{crs})" : "geography(#{crs}, #{edges})" unless crs == DEFAULT_CRS && edges == "spherical"
          "geography"
        end
      rescue ex : JSON::ParseException
        raise Arrow::SchemaError.new("Invalid extension metadata of column #{field.name.inspect}: #{ex.message}")
      end

      private def time_unit : Arrow::TimeUnit
        @arrow_time_unit.try { |raw| Arrow::TimeUnit.from_name?(raw) } || Arrow::TimeUnit::Microsecond
      end
    end
  end
end
