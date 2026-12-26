require "./expressions"
require "./nested"

module Arrow
  module Iceberg
    module Expressions
      # :nodoc:
      # Expression evaluated for the rows of batches exactly as the specification defines it:
      # it is true or false, also for null, and NaN is above all other numbers.
      class RowCondition
        private enum Kind
          Constant
          Not
          And
          Or
          Test
        end

        # Paths of the fields that the expression is about.
        getter columns : Array(String)

        protected def initialize(@kind : Kind, @left : RowCondition? = nil, @right : RowCondition? = nil, @value : Bool = false, @test : Test? = nil)
          own = @test.try(&.columns) || [] of String
          @columns = (own + (@left.try(&.columns) || own) + (@right.try(&.columns) || own)).uniq!
        end

        # Raises `Arrow::Error`, `ArgumentError`, `KeyError`, or `TypeCastError` if `json` is
        # invalid or cannot be evaluated for rows of `schema`.
        def self.parse(json : JSON::Any, schema : IcebergSchema) : RowCondition
          parse(json, schema, Parser.new(schema, true, true), 0)
        end

        private def self.parse(json : JSON::Any, schema : IcebergSchema, parser : Parser, depth : Int32) : RowCondition
          raise ArgumentError.new("Iceberg expression is nested too deeply") if depth > MAX_DEPTH
          constant = json.as_bool?
          return new(Kind::Constant, value: constant) unless constant.nil?
          case type = json["type"].as_s.downcase.tr("_", "-")
          when "true", "false" then new(Kind::Constant, value: type == "true")
          when "literal"       then new(Kind::Constant, value: json["value"].as_bool)
          when "not"           then new(Kind::Not, parse(json["child"], schema, parser, depth + 1))
          when "and", "or"
            new(type == "and" ? Kind::And : Kind::Or, parse(json["left"], schema, parser, depth + 1), parse(json["right"], schema, parser, depth + 1))
          else new(Kind::Test, test: Test.new(type, json, parser))
          end
        end

        # The result if it is the same for all rows without looking at any.
        def constant? : Bool?
          case @kind
          in .constant? then @value
          in .test?     then nil
          in .not?      then @left.not_nil!.constant?.try { |value| !value }
          in .and?, .or?
            left, right = @left.not_nil!.constant?, @right.not_nil!.constant?
            decisive = @kind.or?
            return decisive if left == decisive || right == decisive
            left.nil? || right.nil? ? nil : !decisive
          end
        end

        # One byte per physical row of `batch`: `1` where the expression is true.
        def evaluate(batch : Arrow::RecordBatch) : Bytes
          case @kind
          in .constant? then Bytes.new(batch.physical_row_count, @value ? 1_u8 : 0_u8)
          in .test?     then @test.not_nil!.evaluate(batch)
          in .not?
            mask = @left.not_nil!.evaluate(batch)
            mask.map!(&.^ 1_u8)
          in .and?, .or?
            left, right = @left.not_nil!.evaluate(batch), @right.not_nil!.evaluate(batch)
            if @kind.and?
              left.size.times { |i| left[i] &= right[i] }
            else
              left.size.times { |i| left[i] |= right[i] }
            end
            left
          end
        end

        # A value of each row, or the same one for all.
        private class Operand
          # `nil` for a literal.
          getter field : IcebergField?
          getter column : String?

          def initialize(@field : IcebergField? = nil, @column : String? = nil, @transform : String? = nil, @literal : ScalarValue = nil)
          end

          def read(batch : Arrow::RecordBatch) : Int32 -> ScalarValue
            unless (name = @column) && (field = @field)
              literal = @literal
              return ->(_row : Int32) { literal }
            end
            leaf = Nested.leaf(batch, name) || raise Arrow::SchemaError.new("Column #{name.inspect} does not exist in the Iceberg table")
            transform = @transform
            # All that is asked of these is whether they are null.
            return ->(row : Int32) { leaf.null?(row) ? nil : true.as(ScalarValue) } if field.nested? || field.type == "variant"
            return ->(row : Int32) { leaf.value(row) } if transform.nil? || transform == "identity"
            ->(row : Int32) { transformed(leaf.value(row), field, transform) }
          end

          # Literals to compare with are of this field.
          def result : IcebergField?
            field = @field || return
            case transform = @transform
            when nil, "identity", "void", .starts_with?("truncate") then field
            when "day"                                              then IcebergField.new(field.id, field.name, false, "date")
            else                                                         IcebergField.new(field.id, field.name, false, "int")
            end
          end

          private def transformed(value : ScalarValue, field : IcebergField, transform : String) : ScalarValue
            type = field.to_arrow_type
            return if value.nil?
            return Literals.truncate(value, transform[/\d+/].to_i, false) if transform.starts_with?("truncate") && value.is_a?(String | Bytes)
            label = PartitionTransform.apply(transform, value, type, field.type) || return
            case transform
            when "year", "month", "day", "hour" then PartitionTransform.temporal_ordinal(transform, label)
            when .starts_with?("bucket")        then label.to_i
            else                                     Literals.parse(label, type)
            end
          end
        end

        # A condition for a value, or two.
        private class Test
          @left : Operand
          @right : Operand? = nil
          @values = [] of ScalarValue

          def initialize(@type : String, json : JSON::Any, parser : Parser)
            unary = @type.in?("is-null", "not-null", "is-nan", "not-nan")
            set = @type.in?("in", "not-in")
            prefix = @type.in?("starts-with", "not-starts-with")
            raise ArgumentError.new("Unknown Iceberg expression #{@type.inspect}") unless unary || set || prefix || COMPARISONS.has_key?(@type)
            # Only in this deprecated form, text is a name.
            term = json["term"]?.try { |value| value.as_s? ? JSON::Any.new({"type" => JSON::Any.new("reference"), "name" => value}) : value }
            left = term || json["child"]? || json["left"]? || raise ArgumentError.new("Iceberg expression #{@type.inspect} lacks its operand")
            if unary || set
              @left = operand(left, parser, nil) || raise InexpressibleError.new("Iceberg conditions for literals are not supported")
              @values = literals(json["values"], parser) if set
              if @type.ends_with?("nan") && !@left.result.not_nil!.type.in?("float", "double")
                raise ArgumentError.new("Only floating-point numbers can be NaN")
              end
              return
            end
            right = json["value"]? || json["right"]? || raise ArgumentError.new("Iceberg expression #{@type.inspect} lacks its value")
            # Literals have the type of what they are compared with.
            first, second = operand(left, parser, nil), operand(right, parser, nil)
            field = first.try(&.result) || second.try(&.result) || raise InexpressibleError.new("Iceberg comparisons of literals are not supported")
            @left = first || operand(left, parser, field).not_nil!
            @right = second || operand(right, parser, field).not_nil!
            if first && second
              types = {first, second}.map(&.result.not_nil!.to_arrow_type)
              raise InexpressibleError.new("Iceberg comparisons of #{types[0]} with #{types[1]} are not supported") if types[0] != types[1] || types[0].nested?
            end
            raise ArgumentError.new("Only text can start with something") if prefix && field.type != "string"
          end

          def columns : Array(String)
            [@left.column, @right.try(&.column)].compact
          end

          # `nil` for a literal, unless the `field` that it is compared with is given.
          private def operand(json : JSON::Any, parser : Parser, field : IcebergField?) : Operand?
            kind = json["type"]?.try(&.as_s?) if json.as_h?
            if kind == "transform"
              source, name = parser.column(json["term"])
              transform = json["transform"].as_s
              PartitionTransform.validate!(transform)
              PartitionTransform.validate_source!(transform, name, source.to_arrow_type)
              return Operand.new(source, name, transform)
            end
            return field ? Operand.new(literal: parser.value(json, field)) : nil if kind.nil? || kind == "literal"
            Operand.new(*parser.column(json))
          end

          private def literals(json : JSON::Any, parser : Parser) : Array(ScalarValue)
            field = @left.result.not_nil!
            list = json.as_h? ? json["values"] : json
            list.as_a.map { |item| parser.value(item, field).as(ScalarValue) }
          end

          def evaluate(batch : Arrow::RecordBatch) : Bytes
            left = @left.read(batch)
            right = @right.try(&.read(batch))
            type = @left.result.try(&.to_arrow_type) || @right.try(&.result).not_nil!.to_arrow_type
            Bytes.new(batch.physical_row_count) do |row|
              holds?(left.call(row), right.try(&.call(row)), type) ? 1_u8 : 0_u8
            end
          end

          private def holds?(value : ScalarValue, other : ScalarValue, type : Arrow::DataType) : Bool
            case @type
            when "is-null"         then value.nil?
            when "not-null"        then !value.nil?
            when "is-nan"          then nan?(value)
            when "not-nan"         then !nan?(value)
            when "in"              then among?(value, type)
            when "not-in"          then !among?(value, type)
            when "starts-with"     then starts?(value, other)
            when "not-starts-with" then !starts?(value, other)
            else
              op = COMPARISONS[@type]
              # Null equals itself only, and is neither above nor below anything.
              return op.neq? ? !(value.nil? && other.nil?) : op.eq? && value.nil? && other.nil? if value.nil? || other.nil?
              order = order(value, other, type)
              case op
              in .eq?  then order == 0
              in .neq? then order != 0
              in .lt?  then order < 0
              in .lte? then order <= 0
              in .gt?  then order > 0
              in .gte? then order >= 0
              end
            end
          end

          private def among?(value : ScalarValue, type : Arrow::DataType) : Bool
            !value.nil? && @values.any? { |candidate| order(value, candidate, type) == 0 }
          end

          private def starts?(value : ScalarValue, prefix : ScalarValue) : Bool
            value.is_a?(String) && prefix.is_a?(String) && value.starts_with?(prefix)
          end

          private def nan?(value : ScalarValue) : Bool
            value.is_a?(Float) && value.nan?
          end

          private def order(value : ScalarValue, other : ScalarValue, type : Arrow::DataType) : Int32
            if value.is_a?(Float) && other.is_a?(Float) && (value.nan? || other.nan?)
              return (value.nan? ? 1 : 0) - (other.nan? ? 1 : 0)
            end
            Literals.compare(value, other, type) || raise Arrow::Error.new("Cannot compare #{value.inspect} with #{other.inspect} in an Iceberg expression")
          end
        end
      end
    end
  end
end
