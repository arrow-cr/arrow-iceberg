require "arrow-array"
require "arrow-predicate"
require "./errors"
require "./schema"
require "./pruning"
require "./manifest"
require "./literals"
require "./nested"

module Arrow
  module Iceberg
    # :nodoc:
    # Selects the rows for which a predicate is true. As in SQL, comparisons with null are
    # neither true nor false. NaN only satisfies `!=`, which is what pruning by the bounds
    # of a file assumes.
    class RowFilter
      getter predicate : Arrow::Predicate
      # Columns and fields of structs that it is about.
      getter columns : Array(String)

      # Checks `predicate` against `schema`, raising `Arrow::SchemaError` for unknown columns
      # and for values that cannot be compared with their column.
      def initialize(predicate : Arrow::Predicate, table : IcebergSchema)
        schema = table.filter_schema
        @predicate = Literals.normalize(predicate, schema)
        @columns = @predicate.referenced_columns.to_a
        check(@predicate, schema)
      end

      # Combines `predicates`, all of which have to hold. Returns `nil` if there are none.
      def self.all(predicates : Enumerable(Arrow::Predicate), schema : IcebergSchema) : RowFilter?
        list = predicates.to_a
        new(list.reduce { |a, b| a.and(b) }, schema) unless list.empty?
      end

      # Whether `file` cannot hold a matching row.
      def excludes?(file : DataFile, schema : IcebergSchema, spec : IcebergPartitionSpec) : Bool
        FilePruner.can_prune?(file, schema, spec, [@predicate])
      end

      # Whether all rows of `file` are known to match.
      def covers?(file : DataFile, schema : IcebergSchema, spec : IcebergPartitionSpec) : Bool
        return false if null_listed?(@predicate)
        settled = @columns.all? do |name|
          field = schema.field_by_name(name) || next false
          # NaN and null satisfy neither a comparison nor its negation.
          next false if field.type.in?("float", "double")
          known = spec.fields.any? { |pf| pf.source_id == field.id && pf.transform == "identity" && file.partition.has_key?(pf.name) }
          known || file.null_value_counts[field.id]? == 0 || null_checked_only?(@predicate, name)
        end
        settled && FilePruner.can_prune?(file, schema, spec, [@predicate.not])
      end

      # Physical positions of the matching rows of `batch`, which has to contain `#columns`.
      def matches(batch : Arrow::RecordBatch) : Array(UInt32)
        mask = evaluate(@predicate, false, batch)
        Scalars.rows(batch).select { |row| mask[row] == 1 }
      end

      # Whether `pred` contains `x IN (..., NULL)`, which is null for the other values.
      private def null_listed?(pred : Arrow::Predicate) : Bool
        pred.values.try(&.any?(&.nil?)) || {pred.left, pred.right}.any? { |inner| inner && null_listed?(inner) }
      end

      private def null_checked_only?(pred : Arrow::Predicate, name : String) : Bool
        case pred.kind
        when .is_null?, .is_not_null? then true
        when .compare?, .in_list?     then pred.column != name
        else
          {pred.left, pred.right}.all? { |inner| inner.nil? || null_checked_only?(inner, name) }
        end
      end

      private def check(pred : Arrow::Predicate, schema : Arrow::Schema) : Nil
        unless pred.column.empty?
          index = schema.index_of?(pred.column) || raise Arrow::SchemaError.new("Column #{pred.column.inspect} does not exist in the Iceberg table")
          type = schema[index].data_type
          check_literal(pred.value, type, pred.column) if pred.kind.compare?
          pred.values.try(&.each { |value| check_literal(value, type, pred.column) })
        end
        pred.left.try { |inner| check(inner, schema) }
        pred.right.try { |inner| check(inner, schema) }
      end

      private def check_literal(value : ScalarValue, type : Arrow::DataType, column : String) : Nil
        kind = type.kind
        ok = case value
             when Nil        then true
             when Bool       then kind.boolean?
             when String     then kind.utf8_view? || kind.binary_view? || ((kind.timestamp? || type.time?) && !Literals.parse(value, type).nil?)
             when Bytes      then kind.utf8_view? || kind.binary_view? || (kind.fixed_size_binary? && value.size == type.fixed_byte_width)
             when Int, Float then numeric?(type)
             else                 false
             end
        return if ok
        raise Arrow::SchemaError.new("Cannot compare Iceberg column #{column.inspect} of type #{type} with #{value.inspect}")
      end

      private def numeric?(type : Arrow::DataType) : Bool
        kind = type.kind
        !(type.nested? || kind.boolean? || kind.utf8_view? || kind.binary_view? || kind.fixed_size_binary? || kind.null?)
      end

      private def column(batch : Arrow::RecordBatch, name : String) : Nested::Leaf
        Nested.leaf(batch, name) || raise Arrow::SchemaError.new("Column #{name.inspect} does not exist in the Iceberg table")
      end

      # One byte per physical row: `1` if `pred`, or its negation, is true.
      private def evaluate(pred : Arrow::Predicate, negated : Bool, batch : Arrow::RecordBatch) : Bytes
        rows = batch.physical_row_count
        case pred.kind
        in .always_false? then Bytes.new(rows, negated ? 1_u8 : 0_u8)
        in .not?
          inner = pred.left || raise ArgumentError.new("NOT without operand")
          evaluate(inner, !negated, batch)
        in .and?, .or?
          left = evaluate(pred.left.not_nil!, negated, batch)
          right = evaluate(pred.right.not_nil!, negated, batch)
          if pred.kind.and? != negated
            rows.times { |i| left[i] &= right[i] }
          else
            rows.times { |i| left[i] |= right[i] }
          end
          left
        in .is_null?, .is_not_null?
          column = column(batch, pred.column)
          wanted = pred.kind.is_null? != negated
          mask(rows) { |i| column.null?(i) == wanted }
        in .in_list? then in_list(column(batch, pred.column), pred.values || [] of ScalarValue, pred.negated? != negated, rows)
        in .compare? then compare(column(batch, pred.column), negated ? pred.op.negate : pred.op, pred.value, rows)
        end
      end

      private def mask(rows : Int32, & : Int32 -> Bool) : Bytes
        Bytes.new(rows) { |i| (yield i) ? 1_u8 : 0_u8 }
      end

      private def in_list(leaf : Nested::Leaf, values : Array(ScalarValue), negated : Bool, rows : Int32) : Bytes
        # `x NOT IN (..., NULL)` is never true.
        return Bytes.new(rows, 0_u8) if negated && values.any?(&.nil?)
        type = leaf.column.data_type
        mask(rows) do |i|
          value = leaf.value(i)
          next false if value.nil?
          values.any? { |candidate| Literals.compare(value, candidate, type) == 0 } != negated
        end
      end

      private def compare(leaf : Nested::Leaf, op : PredicateOp, literal : ScalarValue, rows : Int32) : Bytes
        return Bytes.new(rows, 0_u8) if literal.nil?
        column = leaf.column
        type = column.data_type
        case column
        when Arrow::Int64Array, Arrow::Int32Array
          if literal.is_a?(Int32 | Int64) && !type.decimal?
            values, limit = column.values_ptr, literal.to_i64
            return mask(rows) { |i| !leaf.null?(i) && holds?(values[i].to_i64 <=> limit, op) }
          end
        when Arrow::Float64Array
          if literal.is_a?(Float64)
            values = column.values_ptr
            return mask(rows) { |i| !leaf.null?(i) && holds?(values[i] <=> literal, op) }
          end
        end
        mask(rows) do |i|
          value = leaf.value(i)
          !value.nil? && holds?(Literals.compare(value, literal, type), op)
        end
      ensure
        Arrow.keep_alive(leaf)
      end

      private def holds?(order : Int32?, op : PredicateOp) : Bool
        return op.neq? if order.nil?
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
  end
end
