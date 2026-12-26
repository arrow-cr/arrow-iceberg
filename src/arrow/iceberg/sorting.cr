require "arrow-array"
require "arrow-select"
require "./schema"
require "./values"
require "./scalars"
require "./nested"

module Arrow
  module Iceberg
    # :nodoc:
    # Orders rows by the sort order of a table.
    module Sorting
      extend self

      private record Column, values : Array(ScalarValue), descending : Bool, nulls_first : Bool

      # All rows of `batches` in one batch, sorted by `order`.
      def sort(batches : Array(Arrow::RecordBatch), order : SortOrder, schema : IcebergSchema, pool : Arrow::MemoryPool) : Arrow::RecordBatch
        merged = Arrow::Parquet::Gather.concat_batches(batches, batches.first.schema, pool)
        begin
          columns = order.fields.map do |field|
            source = schema.field_by_id(field.source_id) || raise Arrow::SchemaError.new("Iceberg sort order refers to unknown field #{field.source_id}")
            type = source.to_arrow_type
            leaf = Nested.leaf(merged, schema.name_of(source.id).not_nil!)
            values = Array(ScalarValue).new(merged.row_count) do |i|
              raw = leaf.try(&.value(i))
              sort_key(field.transform, raw, type).as(ScalarValue)
            end
            Column.new(values, field.direction.descending?, field.null_order.first?)
          end
          rows = Array(UInt32).new(merged.row_count, &.to_u32)
          rows.sort! { |a, b| compare(columns, a, b) }
          Scalars.take(merged, rows, pool)
        ensure
          merged.release
        end
      end

      private def compare(columns : Array(Column), a : UInt32, b : UInt32) : Int32
        columns.each do |column|
          left, right = column.values[a], column.values[b]
          next if left.nil? && right.nil?
          return column.nulls_first ? -1 : 1 if left.nil?
          return column.nulls_first ? 1 : -1 if right.nil?
          order = order_of(left, right)
          next if order == 0
          return column.descending ? -order : order
        end
        # Rows that compare equal keep their order.
        a <=> b
      end

      # NaN sorts after all other values, and `-0.0` before `0.0`.
      private def order_of(left : ScalarValue, right : ScalarValue) : Int32
        if left.is_a?(Float32 | Float64) && right.is_a?(Float32 | Float64)
          return (left.nan? ? 1 : 0) <=> (right.nan? ? 1 : 0) if left.nan? || right.nan?
          return (left.sign_bit == -1 ? 0 : 1) <=> (right.sign_bit == -1 ? 0 : 1) if left == 0 && right == 0
        end
        Arrow::Predicate.compare_values(left, right) || 0
      end

      private def sort_key(transform : String, value : ScalarValue, type : Arrow::DataType) : ScalarValue
        return value if transform == "identity" || value.nil?
        label = PartitionTransform.apply(transform, value, type) || return
        case
        when PartitionTransform.temporal?(transform) then PartitionTransform.temporal_ordinal(transform, label)
        when transform.starts_with?("bucket[")       then label.to_i
        else                                              Literals.parse(label, type)
        end
      end
    end
  end
end
