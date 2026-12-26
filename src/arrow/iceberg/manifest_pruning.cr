require "arrow-predicate"
require "./schema"
require "./manifest"
require "./literals"

module Arrow
  module Iceberg
    # :nodoc:
    # Skips whole manifests by the range of partition values that manifest lists record.
    module ManifestPruner
      extend self

      # Partition field derived from a predicate's column, with its range in the manifest.
      private record Range, field : PartitionField, summary : PartitionSummary, type : Arrow::DataType?, lower : ScalarValue, upper : ScalarValue do
        # Whether every file has the partition value null.
        def null? : Bool
          summary.lower_bound.nil? && summary.upper_bound.nil? && summary.contains_null? && summary.contains_nan == false
        end
      end

      # Whether no file of `manifest` can hold rows matching all `predicates`, whose columns
      # are named as in `schema`. `types` has the fields of all partition specs.
      def can_prune?(manifest : ManifestFile, spec : IcebergPartitionSpec, types : IcebergSchema, schema : IcebergSchema, predicates : Array(Arrow::Predicate)) : Bool
        summaries = manifest.partitions
        return false unless summaries && !summaries.empty? && summaries.size == spec.fields.size
        ranges = [] of Range
        spec.fields.each_with_index do |field, i|
          next if !field.supported? || field.transform == "void"
          source = schema.field_by_id(field.source_id) || types.field_by_id(field.source_id)
          type = PartitionSummary.arrow_type(field, source)
          lower, upper = {summaries[i].lower_bound, summaries[i].upper_bound}.map_with_index do |bytes, side|
            text = bytes.try { |b| PartitionSummary.decode(b, field, source, side == 1) }
            text.try { |raw| PartitionSummary.parse(raw, field, type) }
          end
          ranges << Range.new(field, summaries[i], type, lower, upper)
        end
        predicates.any? { |pred| prunes?(pred, false, ranges, schema) }
      rescue Arrow::CastError | ArgumentError
        false
      end

      private def prunes?(pred : Arrow::Predicate, negated : Bool, ranges : Array(Range), schema : IcebergSchema) : Bool
        case pred.kind
        in .always_false? then !negated
        in .not?          then pred.left.try { |inner| prunes?(inner, !negated, ranges, schema) } || false
        in .and?, .or?
          left, right = pred.left, pred.right
          return false unless left && right
          a, b = prunes?(left, negated, ranges, schema), prunes?(right, negated, ranges, schema)
          pred.kind.and? != negated ? a || b : a && b
        in .is_null?, .is_not_null?
          found = of_column(pred.column, ranges, schema)
          if pred.kind.is_null? != negated
            found.any? { |range| range.field.transform == "identity" && !range.summary.contains_null? }
          else
            found.any?(&.null?)
          end
        in .in_list?
          values = pred.values || [] of ScalarValue
          if pred.negated? != negated
            values.any? { |value| !value.nil? && compare_prunes?(pred.column, PredicateOp::Neq, value, ranges, schema) }
          else
            values.all? { |value| value.nil? || compare_prunes?(pred.column, PredicateOp::Eq, value, ranges, schema) }
          end
        in .compare?
          compare_prunes?(pred.column, negated ? pred.op.negate : pred.op, pred.value, ranges, schema)
        end
      end

      private def of_column(name : String, ranges : Array(Range), schema : IcebergSchema) : Array(Range)
        field = schema.field_by_name(name) || return [] of Range
        ranges.select { |range| range.field.source_id == field.id }
      end

      private def compare_prunes?(name : String, op : PredicateOp, literal : ScalarValue, ranges : Array(Range), schema : IcebergSchema) : Bool
        return false if literal.nil?
        of_column(name, ranges, schema).any? do |range|
          next true if range.null?
          transform = range.field.transform
          source = schema.field_by_name(name).not_nil!
          source_type = source.to_arrow_type
          uuid = source.type == "uuid" && transform == "identity"
          value = if transform == "identity"
                    literal
                  else
                    next false unless op.eq? || PartitionTransform.monotonic?(transform)
                    PartitionTransform.apply(transform, literal, source_type).try { |raw| PartitionSummary.parse(raw, range.field, range.type) }
                  end
          next false if value.nil?
          next out_of_range?(op, value, range, source_type) unless uuid
          # The order that the writer compared them in is not known.
          out_of_range?(op, value, range, source_type) && out_of_range?(op, Literals.signed(value), range, source_type, signed: true)
        end
      end

      private def out_of_range?(op : PredicateOp, value : ScalarValue, range : Range, source_type : Arrow::DataType, signed : Bool = false) : Bool
        lower, upper = range.lower, range.upper
        lower, upper = Literals.signed(lower), Literals.signed(upper) if signed
        type = range.type || source_type
        # `nil` if a bound is unknown.
        below = Literals.compare(lower, value, type).try { |order| -order } unless lower.nil?
        above = Literals.compare(upper, value, type).try { |order| -order } unless upper.nil?
        case op
        in .eq?        then (below || 0) < 0 || (above || 0) > 0
        in .neq?       then range.field.transform == "identity" && below == 0 && above == 0 && range.summary.contains_nan == false
        in .lt?, .lte? then (below || 0) < 0
        in .gt?, .gte? then (above || 0) > 0
        end
      end
    end
  end
end
