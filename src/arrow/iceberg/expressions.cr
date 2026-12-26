require "json"
require "arrow-predicate"
require "./errors"
require "./schema"
require "./values"
require "./literals"

module Arrow
  module Iceberg
    # :nodoc:
    # Predicates in the JSON form that catalogs exchange.
    module Expressions
      extend self

      # Depth of the nesting of an expression that is accepted.
      private MAX_DEPTH = 200

      private COMPARISONS = {
        "eq" => PredicateOp::Eq, "not-eq" => PredicateOp::Neq, "lt" => PredicateOp::Lt,
        "lt-eq" => PredicateOp::Lte, "gt" => PredicateOp::Gt, "gt-eq" => PredicateOp::Gte,
      }

      # Expression that holds for all rows for which all of `predicates` do, but possibly for
      # more: conditions that cannot be expressed are left out. Returns `nil` if nothing remains.
      def dump(predicates : Enumerable(Arrow::Predicate), schema : IcebergSchema) : JSON::Any?
        predicates.compact_map { |predicate| condition(predicate, false, schema) }.reduce? { |a, b| node("and", {"left" => a, "right" => b}) }
      end

      private def node(type : String, fields) : JSON::Any
        JSON::Any.new({"type" => JSON::Any.new(type)}.merge(fields))
      end

      # Condition for `pred`, or its negation, or `nil` for one that is always true. Negations
      # are resolved, as they turn what selects more rows into what selects fewer.
      private def condition(pred : Arrow::Predicate, negated : Bool, schema : IcebergSchema) : JSON::Any?
        case pred.kind
        in .always_false? then negated ? nil : JSON::Any.new(false)
        in .not?          then pred.left.try { |inner| condition(inner, !negated, schema) }
        in .and?, .or?
          left = pred.left.try { |inner| condition(inner, negated, schema) }
          right = pred.right.try { |inner| condition(inner, negated, schema) }
          all = pred.kind.and? != negated
          return node(all ? "and" : "or", {"left" => left, "right" => right}) if left && right
          all ? left || right : nil
        in .is_null?, .is_not_null?
          term(pred.kind.is_null? != negated ? "is-null" : "not-null", pred.column, schema)
        in .compare?
          value = literal(pred.value, pred.column, schema) || return
          term(COMPARISONS.key_for(negated ? pred.op.negate : pred.op), pred.column, schema, {"value" => value})
        in .in_list?
          excluded = pred.negated? != negated
          # A null among the values matches nothing.
          values = (pred.values || [] of ScalarValue).reject(&.nil?).map { |item| literal(item, pred.column, schema) || return }
          return excluded ? nil : JSON::Any.new(false) if values.empty?
          term(excluded ? "not-in" : "in", pred.column, schema, {"values" => JSON::Any.new(values)})
        end
      end

      # In the deprecated form, which the specification still allows and all servers know.
      private def term(type : String, column : String, schema : IcebergSchema, fields = {} of String => JSON::Any) : JSON::Any?
        node(type, {"term" => JSON::Any.new(column)}.merge(fields)) if schema.field_by_name(column)
      end

      private def literal(value : ScalarValue, column : String, schema : IcebergSchema) : JSON::Any?
        field = schema.field_by_name(column) || return
        return if field.nested? || value.nil?
        type = field.to_arrow_type
        value = value.to_f64 if (type.kind.float32? || type.kind.float64?) && value.is_a?(Int)
        # Rounding the literal could exclude rows.
        return if type.kind.float32? && value.is_a?(Float64) && value.to_f32!.to_f64 != value
        return if field.type == "int" && value.is_a?(Int) && !(Int32::MIN <= value <= Int32::MAX)
        SingleValueJson.dump(value, field.type, type)
      rescue Arrow::SchemaError | OverflowError
        nil
      end

      # Columns that engines add to those of a table.
      private RESERVED = {"_file", "_pos", "_deleted", "_spec_id", "_partition", "_row_id", "_last_updated_sequence_number"}

      # Whether `name` is one of these, or a part of it.
      def reserved?(name : String) : Bool
        RESERVED.includes?(name.partition('.')[0])
      end

      # Raised for expressions that have no equal `Arrow::Predicate`.
      class InexpressibleError < Error
      end

      # Predicate that is true for all rows of `schema` for which the expression `json` is, but
      # possibly for more, unless `strict`: then it raises `InexpressibleError` instead. Returns
      # `nil` if that would be all rows. Raises `Arrow::SchemaError` or `ArgumentError` if the
      # expression is invalid.
      def parse(json : JSON::Any, schema : IcebergSchema, case_sensitive : Bool = true, strict : Bool = false) : Arrow::Predicate?
        result = Parser.new(schema, case_sensitive, strict).parse(json, false, 0)
        result.is_a?(Bool) ? (result ? nil : Arrow::Predicate.always_false) : result
      end

      # Resolves negations, because null satisfies those of comparisons, unlike in an
      # `Arrow::Predicate`.
      private class Parser
        def initialize(@schema : IcebergSchema, @case_sensitive : Bool, @strict : Bool)
        end

        # The predicate for `json`, or its negation, or whether it is always true.
        def parse(json : JSON::Any, negated : Bool, depth : Int32) : Arrow::Predicate | Bool
          raise ArgumentError.new("Iceberg expression is nested too deeply") if depth > MAX_DEPTH
          constant = json.as_bool?
          return constant != negated unless constant.nil?
          case type = json["type"].as_s.downcase.tr("_", "-")
          when "true"      then !negated
          when "false"     then negated
          when "literal"   then json["value"].as_bool != negated
          when "not"       then parse(json["child"], !negated, depth + 1)
          when "and", "or" then combine((type == "and") != negated, parse(json["left"], negated, depth + 1), parse(json["right"], negated, depth + 1))
          else
            begin
              leaf(json, type, negated)
            rescue ex : InexpressibleError
              raise ex if @strict
              true
            end
          end
        end

        private def combine(all : Bool, a : Arrow::Predicate | Bool, b : Arrow::Predicate | Bool) : Arrow::Predicate | Bool
          return a == all ? b : a if a.is_a?(Bool)
          return b == all ? a : b if b.is_a?(Bool)
          all ? a.and(b) : a.or(b)
        end

        private def leaf(json : JSON::Any, type : String, negated : Bool) : Arrow::Predicate | Bool
          known = COMPARISONS.has_key?(type) || type.in?("is-null", "not-null", "is-nan", "not-nan", "in", "not-in", "starts-with", "not-starts-with")
          raise ArgumentError.new("Unknown Iceberg expression #{type.inspect}") unless known
          operand = json["term"]? || json["child"]? || json["left"]? || raise ArgumentError.new("Iceberg expression #{type.inspect} lacks its operand")
          other = json["value"]? || json["right"]?
          if other && !json["term"]? && literal?(operand) && !literal?(other) && (op = COMPARISONS[type]?)
            operand, other = other, operand
            type = COMPARISONS.key_for(MIRRORED[op]? || op)
          end
          field, name = column(operand)
          case type
          when "is-null", "not-null"
            return (type == "is-null") != negated ? Arrow::Predicate.is_null(name) : Arrow::Predicate.is_not_null(name)
          when "is-nan", "not-nan" then raise InexpressibleError.new("Iceberg expression #{type.inspect} is not supported")
          when "in", "not-in"
            raw = json["values"]
            raw = raw["values"] if raw.as_h?
            values = raw.as_a.map { |item| value(item, field) }
            excluded = (type == "not-in") != negated
            return excluded if values.empty?
            return excluded ? or_null(Arrow::Predicate.not_in_list(name, values), name) : Arrow::Predicate.in_list(name, values)
          end
          literal = value(other || raise(ArgumentError.new("Iceberg expression #{type.inspect} lacks its value")), field)
          return prefix(name, literal, (type == "starts-with") != negated) if type.ends_with?("starts-with")
          op = COMPARISONS[type]
          # Null is no value, so that it differs from all, but is neither above nor below any.
          null_matches = op.neq? != negated
          compared = Arrow::Predicate.new(Arrow::Predicate::Kind::Compare, column: name, op: negated ? op.negate : op, value: literal)
          null_matches ? or_null(compared, name) : compared
        end

        # What the operators are when their operands change places.
        private MIRRORED = {PredicateOp::Lt => PredicateOp::Gt, PredicateOp::Gt => PredicateOp::Lt, PredicateOp::Lte => PredicateOp::Gte, PredicateOp::Gte => PredicateOp::Lte}

        private def literal?(json : JSON::Any) : Bool
          kind = json["type"]?.try(&.as_s?) if json.as_h?
          kind.nil? || kind == "literal"
        end

        private def or_null(predicate : Arrow::Predicate, name : String) : Arrow::Predicate
          predicate.or(Arrow::Predicate.is_null(name))
        end

        private def prefix(name : String, text : ScalarValue, wanted : Bool) : Arrow::Predicate
          raise ArgumentError.new("Only text can start with something") unless text.is_a?(String)
          return wanted ? Arrow::Predicate.is_not_null(name) : Arrow::Predicate.is_null(name) if text.empty?
          # The first text after all those with the prefix.
          following = Literals.truncate("#{text}\0", text.size, true)
          if wanted
            from = Arrow::Predicate.gte(name, text)
            return following ? from.and(Arrow::Predicate.lt(name, following)) : from
          end
          others = or_null(Arrow::Predicate.lt(name, text), name)
          following ? others.or(Arrow::Predicate.gte(name, following)) : others
        end

        # Column that `json` refers to by name or id.
        def column(json : JSON::Any) : {IcebergField, String}
          name = json.as_s?
          unless name
            raise InexpressibleError.new("Iceberg conditions for literals are not supported") unless json.as_h?
            case type = json["type"].as_s
            when "reference"
              if id = json["id"]?.try(&.as_i)
                name = @schema.name_of(id) || raise Arrow::SchemaError.new("Iceberg expression refers to unknown field #{id}")
              else
                name = (json["name"]? || json["term"]).as_s
              end
            when "transform", "apply" then raise InexpressibleError.new("Iceberg expressions with functions are not supported")
            when "literal"            then raise InexpressibleError.new("Iceberg comparisons of literals are not supported")
            else                           raise ArgumentError.new("Invalid operand #{type.inspect} of an Iceberg expression")
            end
          end
          field = @schema.field_by_name(name)
          raise InexpressibleError.new("Iceberg expressions on #{name.inspect} are not supported") if field.nil? && Expressions.reserved?(name)
          if field.nil? && !@case_sensitive
            name = Expressions.resolve_name(name, @schema, false)
            field = @schema.field_by_name(name)
          end
          raise Arrow::SchemaError.new("Iceberg expression refers to unknown column #{name.inspect}") unless field
          place = @schema.place(field.id)
          raise Arrow::SchemaError.new("Iceberg expression refers to #{name.inspect}, which is in a list or map") if place.try(&.repeated?)
          {field, name}
        end

        # Value of the literal `json` for comparison with those of `field`.
        def value(json : JSON::Any, field : IcebergField) : ScalarValue
          if json.as_h?
            raise InexpressibleError.new("Iceberg comparisons of columns are not supported") unless json["type"].as_s == "literal"
            json = json["value"]
          end
          raise ArgumentError.new("Cannot compare the nested column #{field.name.inspect}") if field.nested?
          type = field.to_arrow_type
          number = json.as_i64?
          # The reference implementation sends days and microseconds.
          return number.to_i32 if number && type.kind.date32?
          return SingleValueJson.parse(json, field.type, type) unless type.kind.timestamp? || type.time?
          return number if number && TypeNames.nanos?(field.type)
          return SingleValueJson.parse(json, field.type, type) if TypeNames.nanos?(field.type)
          number ||= SingleValueJson.parse(json, field.type, type.time? ? Arrow::DataType.time(Arrow::TimeUnit::Microsecond) : Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)).as(Int64)
          value = TimestampUnits.from_micros(number, type.time_unit)
          exact = TimestampUnits.to_micros(value, type.time_unit) == number && !json.as_s?.try(&.matches?(/\.\d{6}\d*[1-9]/))
          # Rounding could exclude rows.
          raise InexpressibleError.new("The Iceberg column #{field.name.inspect} is not precise enough for #{json.to_json}") unless exact
          type.kind.time32? ? value.to_i32 : value
        rescue ex : Arrow::SchemaError
          raise ArgumentError.new("Invalid value #{json.to_json} for the Iceberg column #{field.name.inspect} of type #{field.type}: #{ex.message}")
        end
      end

      # Full name of the field that `name` refers to. Raises `Arrow::SchemaError` if there is
      # none, or several that only differ in their case.
      def resolve_name(name : String, schema : IcebergSchema, case_sensitive : Bool) : String
        return name if schema.field_by_name(name)
        unless case_sensitive
          found = [] of String
          schema.each_field { |field| schema.name_of(field.id).try { |full| found << full if full.compare(name, case_insensitive: true) == 0 } }
          return found[0] if found.size == 1
          raise Arrow::SchemaError.new("Iceberg column name #{name.inspect} is ambiguous") unless found.empty?
        end
        raise Arrow::SchemaError.new("Iceberg table has no column #{name.inspect}")
      end
    end
  end
end
