require "json"
require "uuid"
require "arrow-array"
require "arrow-predicate"
require "./schema"

module Arrow
  module Iceberg
    # :nodoc:
    # JSON single-value serialization of the Iceberg specification (Appendix D), used for
    # column defaults.
    module SingleValueJson
      extend self

      private CLOCK_RE = /\A(\d\d):(\d\d)(?::(\d\d)(?:\.(\d{1,9}))?)?\z/
      private DATE_RE  = /\A(-?\d{4,})-(\d\d)-(\d\d)\z/
      private TIME_RE  = /\A(-?\d{4,}-\d\d-\d\d)T(\d\d):(\d\d)(?::(\d\d)(?:\.(\d{1,9}))?)?(Z|[+-]\d\d:?\d\d)?\z/

      # Value of Arrow type `data_type` for the JSON form `json` of Iceberg type `type`.
      def parse(json : JSON::Any, type : String, data_type : Arrow::DataType) : ScalarValue
        value = parse?(json, type.downcase, data_type)
        raise Arrow::SchemaError.new("Invalid default #{json.to_json} for Iceberg type #{type}") if value.nil?
        value
      rescue OverflowError
        raise Arrow::SchemaError.new("Default #{json.to_json} is out of range for Iceberg type #{type}")
      end

      # JSON form of `value`, which is of Arrow type `data_type`.
      def dump(value : ScalarValue, type : String, data_type : Arrow::DataType) : JSON::Any
        name = type.downcase
        case value
        when Bool then return JSON::Any.new(value) if name == "boolean"
        when Bytes
          return JSON::Any.new(value.hexstring) if name == "binary" || name.starts_with?("fixed")
          return JSON::Any.new(UUID.new(value).to_s) if name == "uuid" && value.size == 16
        when String then return JSON::Any.new(value) if name == "string"
        when Int128 then return JSON::Any.new(PartitionTransform.format_decimal(value, data_type.decimal_scale.to_i32)) if data_type.decimal?
        when Float32, Float64
          return JSON::Any.new(value.to_f64) if name.in?("float", "double") && value.finite?
        when Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64
          case name
          when "int", "long" then return JSON::Any.new(value.to_i64)
          when "date"        then return JSON::Any.new(PartitionTransform.temporal_label("day", value.to_i64))
          when "time"        then return JSON::Any.new(clock(value.to_i64, data_type))
          when .starts_with?("timestamp")
            return JSON::Any.new(timestamp(value.to_i64, name, data_type))
          end
        end
        raise Arrow::SchemaError.new("#{value.inspect} is not a valid default for Iceberg type #{type}")
      end

      # Default `json` of a column that changes from `from` to `to`.
      def convert(json : JSON::Any?, from : IcebergField, to : IcebergField) : JSON::Any?
        return json if json.nil? || from.type == to.type
        source, target = from.to_arrow_type, to.to_arrow_type
        value = parse(json, from.type, source)
        converted = case
                    when target.kind.int64? && value.is_a?(Int::Primitive) then value.to_i64
                    when target.kind.float64? && value.is_a?(Float32)      then value.to_f64
                    when target.kind.timestamp? && source.kind.date32? && value.is_a?(Int32)
                      TimestampUnits.from_micros(value.to_i64 * 86_400_000_000_i64, target.time_unit)
                    else value
                    end
        dump(converted, to.type, target)
      end

      private def parse?(json : JSON::Any, type : String, dt : Arrow::DataType) : ScalarValue
        case type
        when "boolean"     then json.as_bool?
        when "float"       then number(json).try(&.to_f32)
        when "double"      then number(json).try(&.to_f64)
        when "string"      then json.as_s?
        when "binary"      then json.as_s?.try(&.hexbytes?)
        when "uuid"        then json.as_s?.try { |text| UUID.parse?(text) }.try(&.bytes.to_slice.dup)
        when "time"        then json.as_s?.try { |text| parse_clock(text, dt) }
        when "int", "long" then integer(json.as_i64? || return, dt)
        when "date"        then json.as_s?.try { |s| s.matches?(DATE_RE) ? PartitionTransform.temporal_ordinal("day", s) : nil }
        when .starts_with?("fixed[")
          json.as_s?.try(&.hexbytes?).try { |bytes| bytes if bytes.size == dt.fixed_byte_width }
        when .starts_with?("decimal(")
          text = json.as_s? || json.raw.as?(Int64 | Float64).try(&.to_s) || return
          Arrow::Predicate.parse_partition_value(text, dt)
        when .starts_with?("timestamp")
          text = json.as_s? || return
          parse_timestamp(text, type, dt)
        end
      end

      private def number(json : JSON::Any) : Float64?
        json.as_f? || json.as_i64?.try(&.to_f64)
      end

      private def integer(value : Int64, dt : Arrow::DataType) : ScalarValue
        case dt.kind
        when .int8?   then value.to_i8
        when .int16?  then value.to_i16
        when .int32?  then value.to_i32
        when .uint8?  then value.to_u8
        when .uint16? then value.to_u16
        when .uint32? then value.to_u32
        when .uint64? then value.to_u64
        else               value
        end
      end

      private def per_second(dt : Arrow::DataType) : Int64
        case dt.time_unit
        when Arrow::TimeUnit::Second      then 1_i64
        when Arrow::TimeUnit::Millisecond then 1_000_i64
        when Arrow::TimeUnit::Nanosecond  then 1_000_000_000_i64
        else                                   1_000_000_i64
        end
      end

      private def parse_clock(text : String, dt : Arrow::DataType) : ScalarValue
        match = text.match(CLOCK_RE) || return
        hours, minutes, seconds = match[1].to_i64, match[2].to_i64, match[3]?.try(&.to_i64) || 0_i64
        return if hours > 23 || minutes > 59 || seconds > 59
        nanos = (match[4]? || "").ljust(9, '0').to_i64
        value = (hours * 3600 + minutes * 60 + seconds) * per_second(dt) + nanos // (1_000_000_000 // per_second(dt))
        dt.kind.time32? ? value.to_i32 : value
      end

      private def clock(value : Int64, dt : Arrow::DataType) : String
        second, rest = value.divmod(per_second(dt))
        raise Arrow::SchemaError.new("#{value} is no time of day") unless 0 <= second < 86_400
        micros = rest * 1_000_000 // per_second(dt)
        "%02d:%02d:%02d.%06d" % {second // 3600, second // 60 % 60, second % 60, micros}
      end

      private def parse_timestamp(text : String, type : String, dt : Arrow::DataType) : Int64?
        return unless text =~ TIME_RE
        zone = $~[6]?
        return if zone.nil? != !type.starts_with?("timestamptz")
        days = PartitionTransform.temporal_ordinal("day", $1) || return
        seconds = days.to_i64 * 86_400 + $2.to_i64 * 3600 + $3.to_i64 * 60 + ($~[4]?.try(&.to_i64) || 0_i64)
        if zone && zone != "Z"
          digits = zone.delete(':')
          offset = digits[1, 2].to_i64 * 3600 + digits[3, 2].to_i64 * 60
          seconds -= zone.starts_with?('-') ? -offset : offset
        end
        nanos = ($~[5]? || "").ljust(9, '0').to_i64
        case dt.time_unit
        when Arrow::TimeUnit::Second      then seconds
        when Arrow::TimeUnit::Millisecond then seconds * 1_000 + nanos // 1_000_000
        when Arrow::TimeUnit::Nanosecond  then seconds * 1_000_000_000 + nanos
        else                                   seconds * 1_000_000 + nanos // 1_000
        end
      end

      private def timestamp(value : Int64, type : String, dt : Arrow::DataType) : String
        per_second = per_second(dt)
        seconds, rest = value.divmod(per_second)
        days, second = seconds.divmod(86_400_i64)
        digits = TypeNames.nanos?(type) ? 9 : 6
        fraction = (rest * (1_000_000_000_i64 // per_second)).to_s.rjust(9, '0')[0, digits]
        "%sT%02d:%02d:%02d.%s%s" % {PartitionTransform.temporal_label("day", days), second // 3600, second // 60 % 60, second % 60, fraction, type.starts_with?("timestamptz") ? "+00:00" : ""}
      end
    end

    # Direction in which a `SortField` orders its values.
    enum SortDirection
      Ascending
      Descending

      # Name used in table metadata.
      def json_name : String
        ascending? ? "asc" : "desc"
      end
    end

    # Placement of nulls by a `SortField`.
    enum NullOrder
      First
      Last

      # Name used in table metadata.
      def json_name : String
        first? ? "nulls-first" : "nulls-last"
      end
    end

    # Column, or transform of one, that a `SortOrder` sorts by.
    struct SortField
      # Field IDs of the source columns; more than one for multi-argument transforms.
      getter source_ids : Array(Int32)

      # Transform applied before comparing, e.g. `"identity"` or `"bucket[16]"`.
      getter transform : String

      # Direction in which values are ordered.
      getter direction : SortDirection

      # Whether nulls sort before or after all other values.
      getter null_order : NullOrder

      # Creates a sort field over one or more source columns.
      def initialize(@source_ids : Array(Int32), @transform : String = "identity", @direction : SortDirection = SortDirection::Ascending, @null_order : NullOrder = NullOrder::First)
        raise ArgumentError.new("Iceberg sort field has no source") if @source_ids.empty?
      end

      # Field ID of the (first) source column.
      def source_id : Int32
        @source_ids.first
      end

      # Whether values can be ordered by this field.
      def supported? : Bool
        @source_ids.size == 1 && PartitionTransform.known?(@transform)
      end

      # Serializes this field to Iceberg JSON.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "transform", @transform
          if @source_ids.size == 1
            json.field "source-id", source_id
          else
            json.field "source-ids", @source_ids
          end
          json.field "direction", @direction.json_name
          json.field "null-order", @null_order.json_name
        end
      end

      # Parses a sort field from Iceberg JSON.
      def self.from_json_any(any : JSON::Any) : SortField
        any = JSON::Any.new(any.as_h)
        sources = any["source-ids"]?.try(&.as_a?).try(&.map(&.as_i)) || [any["source-id"].as_i]
        direction = case raw = any["direction"].as_s.downcase
                    when "asc"  then SortDirection::Ascending
                    when "desc" then SortDirection::Descending
                    else             raise Arrow::SchemaError.new("Invalid Iceberg sort direction #{raw.inspect}")
                    end
        nulls = case raw = any["null-order"].as_s.downcase
                when "nulls-first" then NullOrder::First
                when "nulls-last"  then NullOrder::Last
                else                    raise Arrow::SchemaError.new("Invalid Iceberg null order #{raw.inspect}")
                end
        new(sources, any["transform"].as_s, direction, nulls)
      rescue ex : KeyError | TypeCastError | OverflowError | ArgumentError
        raise Arrow::SchemaError.new("Invalid Iceberg sort field JSON: #{ex.message}")
      end
    end

    # Order in which rows are sorted within data files. Order `0` means unsorted.
    #
    # ```
    # table.replace_sort_order([{"id", "identity", Arrow::Iceberg::SortDirection::Descending, Arrow::Iceberg::NullOrder::Last}])
    # table.metadata.default_sort_order.fields.size # => 1
    # ```
    class SortOrder
      # Identifier of this order within the table metadata.
      getter order_id : Int32

      # Fields to sort by, the most significant first.
      getter fields : Array(SortField)

      # Creates a sort order.
      def initialize(@order_id : Int32 = 0, @fields : Array(SortField) = [] of SortField)
      end

      # Whether this order leaves rows as they are.
      def unsorted? : Bool
        @fields.empty?
      end

      # Whether rows can be sorted by all fields.
      def supported? : Bool
        @fields.all?(&.supported?)
      end

      # Serializes this order to Iceberg JSON.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "order-id", @order_id
          json.field "fields" { json.array { @fields.each(&.to_json(json)) } }
        end
      end

      # :nodoc:
      def to_json_any : JSON::Any
        JSON.parse(JSON.build { |json| to_json(json) })
      end

      # Parses a sort order from Iceberg JSON.
      def self.from_json_any(any : JSON::Any) : SortOrder
        any = JSON::Any.new(any.as_h)
        new(any["order-id"].as_i, any["fields"].as_a.map { |f| SortField.from_json_any(f) })
      rescue ex : KeyError | TypeCastError | OverflowError
        raise Arrow::SchemaError.new("Invalid Iceberg sort order JSON: #{ex.message}")
      end
    end
  end
end
