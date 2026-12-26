require "uuid"
require "arrow-predicate"
require "arrow-stats"
require "./schema"

module Arrow
  module Iceberg
    # :nodoc:
    # Values in the forms that predicates, partitions, and bounds have them in.
    module Literals
      extend self

      # Value of type `type` that `text` stands for: the string form of partition values and
      # bounds, or one of those that `Arrow::Predicate.parse_partition_value` knows.
      def parse(text : String, type : Arrow::DataType) : ScalarValue
        if type.fixed_size_binary? && type.fixed_byte_width == 16 && text.bytesize == 36
          return UUID.parse?(text).try(&.bytes.to_slice.dup)
        end
        Arrow::Predicate.parse_partition_value(text, type)
      end

      # String form of `value` of the Iceberg type `iceberg_type`, which `#parse` reads.
      def format(value : ScalarValue, type : Arrow::DataType, iceberg_type : String) : String?
        return UUID.new(value).to_s if value.is_a?(Bytes) && value.size == 16 && iceberg_type == "uuid"
        PartitionTransform.format_value(value, type)
      end

      # `predicate` with literals converted to what the columns of `schema` hold.
      def normalize(predicate : Arrow::Predicate, schema : Arrow::Schema) : Arrow::Predicate
        refine(predicate.normalize_for_schema(schema), schema)
      end

      # Handles what `Arrow::Predicate#normalize_for_schema` leaves alone: text for UUIDs and
      # other values of a fixed size, and numbers that no decimal of the column equals.
      private def refine(pred : Arrow::Predicate, schema : Arrow::Schema) : Arrow::Predicate
        left = pred.left.try { |inner| refine(inner, schema) }
        right = pred.right.try { |inner| refine(inner, schema) }
        unless left.nil? && right.nil?
          return pred if left.same?(pred.left) && right.same?(pred.right)
          return Arrow::Predicate.new(pred.kind, op: pred.op, negated: pred.negated?, left: left, right: right)
        end
        type = schema.index_of?(pred.column).try { |i| schema[i].data_type } || return pred
        return pred unless type.fixed_size_binary? || type.decimal?
        if pred.kind.compare?
          value = pred.value
          return pred unless value.is_a?(String)
          converted = literal(value, type)
          return Arrow::Predicate.new(pred.kind, column: pred.column, op: pred.op, value: converted) unless converted.nil?
          return pred unless type.decimal? && pred.op.in?(PredicateOp::Eq, PredicateOp::Neq) && number?(value)
          Arrow::Predicate.in_list(pred.column, [] of ScalarValue, negated: pred.op.neq?)
        elsif pred.kind.in_list? && (values = pred.values)
          return pred unless values.any?(String)
          kept = values.compact_map do |item|
            next {item} unless item.is_a?(String)
            converted = literal(item, type)
            next {converted.as(ScalarValue)} unless converted.nil?
            type.decimal? && number?(item) ? nil : {item}
          end
          Arrow::Predicate.in_list(pred.column, kept.map(&.[0].as(ScalarValue)), negated: pred.negated?)
        else
          pred
        end
      end

      # Value that a user means by `text`, which is hexadecimal for fixed-size columns if it is
      # twice their size.
      def literal(text : String, type : Arrow::DataType) : ScalarValue
        parse(text, type).try { |value| return value }
        text.hexbytes? if type.fixed_size_binary? && text.bytesize == type.fixed_byte_width * 2
      end

      private def number?(text : String) : Bool
        text.matches?(/\A\s*[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?\s*\z/)
      end

      # A bound of at most `width` characters for what `text` is one for, or `nil` if there is
      # none.
      def truncate(text : String, width : Int32, upper : Bool) : String?
        return text if text.size <= width
        kept = text[0, width]
        return kept unless upper
        chars = kept.chars
        while last = chars.pop?
          following = last.ord == 0xD7FF ? 0xE000 : last.ord + 1
          return String.build { |io| chars.each { |char| io << char }; io << following.unsafe_chr } if following <= Char::MAX_CODEPOINT
        end
      end

      def truncate(bytes : Bytes, width : Int32, upper : Bool) : Bytes?
        return bytes if bytes.size <= width
        kept = bytes[0, width].dup
        return kept unless upper
        last = kept.rindex { |byte| byte < 0xFF } || return
        kept[last] += 1
        kept[0..last]
      end

      # Order of a value that a column of type `type` holds and a literal, or `nil` if they
      # cannot be compared or one of them is NaN.
      def compare(value : ScalarValue, literal : ScalarValue, type : Arrow::DataType) : Int32?
        if value.is_a?(Int128) && literal.is_a?(Float32 | Float64) && type.decimal?
          return decimal_to_f64(value, type.decimal_scale.to_i32) <=> literal.to_f64
        end
        Arrow::Predicate.compare_values(value, literal)
      end

      # The nearest floating-point number, which is what engines compare with one.
      private def decimal_to_f64(unscaled : Int128, scale : Int32) : Float64
        if unscaled.abs < (1_i64 << 53) && 0 <= scale <= 22
          # Both numbers are exact, so that the quotient is rounded once.
          return unscaled.to_f64 / POWERS[scale]
        end
        PartitionTransform.format_decimal(unscaled, scale).to_f64
      end

      private POWERS = Array(Float64).new(23) { |i| "1e#{i}".to_f64 }

      # Whether no value from `lower` to `upper` of a column satisfies the comparison with
      # `literal`. Missing bounds are unknown.
      def excluded?(
        op : PredicateOp, literal : ScalarValue, lower : ScalarValue, upper : ScalarValue,
        type : Arrow::DataType, iceberg_type : String, null_count : Int64 = 0_i64, row_count : Int64 = 1_i64,
      ) : Bool
        if type.decimal? && literal.is_a?(Float32 | Float64)
          stats = {"" => Arrow::Stats::ColumnStats.new(null_count: null_count, min: lower, max: upper)}
          pred = Arrow::Predicate.new(Arrow::Predicate::Kind::Compare, column: "", op: op, value: literal)
          return Arrow::Stats::Pruner.can_prune?(pred, row_count, stats, schema: Arrow::Schema.new([Arrow::Field.new("", type)]))
        end
        return outside?(op, literal, lower, upper, null_count, row_count) unless iceberg_type == "uuid"
        # Iceberg for Java used to order UUIDs by their halves as signed numbers. Who wrote
        # these bounds is not known, so all orders that they are possible in have to agree.
        orders = [{literal, lower, upper}, {signed(literal), signed(lower), signed(upper)}]
        possible = orders.reject { |(_, from, to)| Arrow::Predicate.compare_values(from, to).try(&.> 0) }
        !possible.empty? && possible.all? { |(value, from, to)| outside?(op, value, from, to, null_count, row_count) }
      end

      private def outside?(op : PredicateOp, literal : ScalarValue, lower : ScalarValue, upper : ScalarValue, null_count : Int64, row_count : Int64) : Bool
        Arrow::Stats::Pruner.can_prune_bounds?(op, literal, lower, upper, null_count: null_count, row_count: row_count)
      end

      # Bytes whose order is that of the halves of a UUID as signed numbers.
      def signed(value : ScalarValue) : ScalarValue
        return value unless value.is_a?(Bytes) && value.size == 16
        copy = value.dup
        copy[0] ^= 0x80
        copy[8] ^= 0x80
        copy
      end
    end
  end
end
