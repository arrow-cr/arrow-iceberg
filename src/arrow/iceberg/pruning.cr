require "arrow-array"
require "arrow-predicate"
require "arrow-stats"
require "arrow-parquet"
require "./schema"
require "./manifest"

module Arrow
  module Iceberg
    # Comparison operators supported by `FilePredicate` for Iceberg partition and
    # min/max column-bounds pruning.
    alias PredicateOp = Arrow::PredicateOp

    # Pure Arrow/Iceberg file pruning predicate supporting comparisons (`=`, `!=`,
    # `<`, `<=`, `>`, `>=`), `IN` / `NOT IN` lists, `IS NULL` / `IS NOT NULL`,
    # and `AND` / `OR` / `NOT` combinators (alias of canonical `Arrow::Predicate`).
    alias FilePredicate = Arrow::Predicate

    # Computes per-column Iceberg `lower_bounds`, `upper_bounds`, `null_value_counts`,
    # and `record_count` across columnar `Arrow::RecordBatch`es by delegating to
    # `Arrow::Stats::Collector` and formatting bounds for Iceberg `BoundsCodec`.
    #
    # ```
    # stats = Arrow::Iceberg::StatsCollector.collect([batch], iceberg_schema)
    # stats.record_count      # => 2_i64
    # stats.lower_bounds      # => {1 => "1", 2 => "10.0"}
    # stats.upper_bounds      # => {1 => "2", 2 => "50.0"}
    # stats.null_value_counts # => {1 => 0_i64, 2 => 0_i64}
    # ```
    module StatsCollector
      extend self

      # Aggregated row count and per-field Iceberg column statistics collected
      # across one or more `Arrow::RecordBatch`es.
      struct CollectedStats
        # Total number of rows across the inspected batches.
        getter record_count : Int64

        # Per-field-ID string-formatted minimum values.
        getter lower_bounds : Hash(Int32, String)

        # Per-field-ID string-formatted maximum values.
        getter upper_bounds : Hash(Int32, String)

        # Per-field-ID count of null values.
        getter null_value_counts : Hash(Int32, Int64)

        # Creates a new `CollectedStats` result.
        def initialize(
          @record_count : Int64,
          @lower_bounds : Hash(Int32, String),
          @upper_bounds : Hash(Int32, String),
          @null_value_counts : Hash(Int32, Int64),
        )
        end
      end

      # Collects row counts, per-field lower/upper bounds, and null counts across
      # `batches` mapped to Iceberg field IDs from `schema`.
      def collect(batches : Array(Arrow::RecordBatch), schema : IcebergSchema) : CollectedStats
        arrow_schema = schema.to_arrow_schema
        table_stats = Arrow::Stats::Collector.collect(arrow_schema, batches)

        lower = {} of Int32 => String
        upper = {} of Int32 => String
        nulls = {} of Int32 => Int64

        if table_stats.row_count > 0_i64
          schema.fields.each do |ifield|
            st = table_stats[ifield.name]?
            next unless st
            next unless st.null_count > 0_i64 || st.has_bounds? ||
                        batches.any? { |b| b.row_count > 0 && !b.schema.index_of?(ifield.name).nil? }

            fid = ifield.id
            nulls[fid] = st.null_count
            if (mn = format_bound(st.min)) && (mx = format_bound(st.max))
              lower[fid] = mn
              upper[fid] = mx
            end
          end
        end

        CollectedStats.new(table_stats.row_count, lower, upper, nulls)
      end

      # Extracts a scalar value from row `row_idx` of `col` (used to auto-derive partition values).
      def extract_value(col : Arrow::ColumnArray, row_idx : Int32) : ScalarValue
        return nil if col.null?(row_idx)
        case col
        when Arrow::Int8Array       then col.values_ptr[row_idx]
        when Arrow::Int16Array      then col.values_ptr[row_idx]
        when Arrow::Int32Array      then col.values_ptr[row_idx]
        when Arrow::Int64Array      then col.values_ptr[row_idx]
        when Arrow::UInt8Array      then col.values_ptr[row_idx]
        when Arrow::UInt16Array     then col.values_ptr[row_idx]
        when Arrow::UInt32Array     then col.values_ptr[row_idx]
        when Arrow::UInt64Array     then col.values_ptr[row_idx]
        when Arrow::Float32Array    then col.values_ptr[row_idx]
        when Arrow::Float64Array    then col.values_ptr[row_idx]
        when Arrow::BooleanArray    then col.raw_value(row_idx)
        when Arrow::Utf8ViewArray   then String.new(col.raw_bytes(row_idx))
        when Arrow::BinaryViewArray then col.raw_bytes(row_idx).dup
        else                             nil
        end
      end

      private def format_bound(val : Arrow::PredicateValue) : String?
        case val
        when Nil    then nil
        when String then val
        when Bytes  then String.new(val)
        else             val.to_s
        end
      end
    end

    # Evaluates `Arrow::Predicate` (`FilePredicate`) trees against Iceberg
    # `DataFile` partition transforms (`identity`, `year`, `month`, `day`,
    # `bucket[N]`, `truncate[N]`) and per-column min/max/null bounds
    # (delegated to `Arrow::Stats::Pruner`) to skip irrelevant Parquet files before I/O.
    #
    # ```
    # preds = [Arrow::Predicate.gt("amount", 100.0)]
    # skipped = Arrow::Iceberg::FilePruner.can_prune?(data_file, iceberg_schema, spec, preds)
    # ```
    module FilePruner
      extend self

      # Returns `true` if `data_file` can be provably skipped for `predicates`.
      def can_prune?(
        data_file : DataFile,
        schema : IcebergSchema,
        partition_spec : IcebergPartitionSpec,
        predicates : Enumerable(FilePredicate),
      ) : Bool
        predicates.any? do |pred|
          predicate_prunes_file?(data_file, schema, partition_spec, pred)
        end
      end

      private def predicate_prunes_file?(
        data_file : DataFile,
        schema : IcebergSchema,
        partition_spec : IcebergPartitionSpec,
        pred : FilePredicate,
      ) : Bool
        case pred.kind
        when .always_false?
          true
        when .is_null?
          is_null_prunes_file?(data_file, schema, partition_spec, pred.column)
        when .is_not_null?
          is_not_null_prunes_file?(data_file, schema, partition_spec, pred.column)
        when .and?
          l = pred.left
          r = pred.right
          (l ? predicate_prunes_file?(data_file, schema, partition_spec, l) : false) ||
            (r ? predicate_prunes_file?(data_file, schema, partition_spec, r) : false)
        when .or?
          l = pred.left
          r = pred.right
          return false unless l && r
          predicate_prunes_file?(data_file, schema, partition_spec, l) &&
            predicate_prunes_file?(data_file, schema, partition_spec, r)
        when .not?
          inner = pred.left || return false
          predicate_not_prunes_file?(data_file, schema, partition_spec, inner)
        when .in_list?
          in_list_prunes_file?(data_file, schema, partition_spec, pred.column, pred.values, pred.negated?)
        when .compare?
          compare_prunes_file?(data_file, schema, partition_spec, pred.column, pred.op, pred.value)
        else
          false
        end
      end

      private def predicate_not_prunes_file?(
        data_file : DataFile,
        schema : IcebergSchema,
        partition_spec : IcebergPartitionSpec,
        inner : FilePredicate,
      ) : Bool
        case inner.kind
        when .always_false?
          false
        when .not?
          inner_left = inner.left || return false
          predicate_prunes_file?(data_file, schema, partition_spec, inner_left)
        when .is_null?
          is_not_null_prunes_file?(data_file, schema, partition_spec, inner.column)
        when .is_not_null?
          is_null_prunes_file?(data_file, schema, partition_spec, inner.column)
        when .compare?
          compare_prunes_file?(data_file, schema, partition_spec, inner.column, inner.op.negate, inner.value)
        when .in_list?
          in_list_prunes_file?(data_file, schema, partition_spec, inner.column, inner.values, !inner.negated?)
        when .and?
          l = inner.left
          r = inner.right
          return false unless l && r
          predicate_not_prunes_file?(data_file, schema, partition_spec, l) &&
            predicate_not_prunes_file?(data_file, schema, partition_spec, r)
        when .or?
          l = inner.left
          r = inner.right
          (l ? predicate_not_prunes_file?(data_file, schema, partition_spec, l) : false) ||
            (r ? predicate_not_prunes_file?(data_file, schema, partition_spec, r) : false)
        else
          false
        end
      end

      private def in_list_prunes_file?(
        data_file : DataFile,
        schema : IcebergSchema,
        partition_spec : IcebergPartitionSpec,
        col_name : String,
        vals : Array(ScalarValue)?,
        negated : Bool,
      ) : Bool
        if negated
          return false if vals.nil? || vals.empty?
          vals.any? do |v|
            !v.nil? && compare_prunes_file?(data_file, schema, partition_spec, col_name, PredicateOp::Neq, v)
          end
        else
          return true if vals.nil? || vals.empty?
          vals.all? do |v|
            v.nil? || compare_prunes_file?(data_file, schema, partition_spec, col_name, PredicateOp::Eq, v)
          end
        end
      end

      private def is_null_prunes_file?(
        data_file : DataFile,
        schema : IcebergSchema,
        partition_spec : IcebergPartitionSpec,
        col_name : String,
      ) : Bool
        field = schema.field_by_name(col_name)
        return false unless field

        partition_spec.fields.each do |pf|
          next unless pf.transform == "identity" && (pf.source_id == field.id || pf.name == field.name)
          return true if data_file.partition.has_key?(pf.name)
        end

        if nc = data_file.null_value_counts[field.id]?
          return !Arrow::Stats::ColumnStats.new(null_count: nc).has_nulls?
        end
        false
      end

      private def is_not_null_prunes_file?(
        data_file : DataFile,
        schema : IcebergSchema,
        partition_spec : IcebergPartitionSpec,
        col_name : String,
      ) : Bool
        field = schema.field_by_name(col_name)
        return false unless field

        if nc = data_file.null_value_counts[field.id]?
          return Arrow::Stats::ColumnStats.new(null_count: nc).all_null?(data_file.record_count)
        end
        false
      end

      private def compare_prunes_file?(
        data_file : DataFile,
        schema : IcebergSchema,
        partition_spec : IcebergPartitionSpec,
        col_name : String,
        op : PredicateOp,
        lit : ScalarValue,
      ) : Bool
        return false if lit.nil?

        field = schema.field_by_name(col_name)
        return false unless field
        dt = field.to_arrow_type

        # 1. Iceberg partition-transform pruning
        if pruned_by_partition?(data_file, field, dt, partition_spec, op, lit)
          return true
        end

        # 2. All-null & min/max column bounds pruning via Arrow::Stats::Pruner
        nc = data_file.null_value_counts[field.id]? || 0_i64
        min_val = data_file.lower_bounds[field.id]?.try { |s| Arrow::Predicate.parse_partition_value(s, dt) }
        max_val = data_file.upper_bounds[field.id]?.try { |s| Arrow::Predicate.parse_partition_value(s, dt) }
        Arrow::Stats::Pruner.can_prune_bounds?(
          op,
          lit,
          min_val,
          max_val,
          null_count: nc,
          row_count: data_file.record_count,
        )
      rescue Arrow::CastError | ArgumentError
        false
      end

      private def pruned_by_partition?(
        data_file : DataFile,
        field : IcebergField,
        dt : Arrow::DataType,
        partition_spec : IcebergPartitionSpec,
        op : PredicateOp,
        lit : ScalarValue,
      ) : Bool
        partition_spec.fields.each do |pf|
          next unless pf.source_id == field.id || pf.name == field.name
          part_val = data_file.partition[pf.name]?
          next unless part_val

          if pf.transform == "identity"
            return true if prune_identity_partition?(part_val, dt, op, lit)
          elsif pf.transform.starts_with?("bucket[")
            next unless op.eq?
            transformed = PartitionTransform.apply(pf.transform, lit, dt)
            return true if transformed && part_val != transformed
          elsif PartitionTransform.monotonic?(pf.transform)
            transformed = PartitionTransform.apply(pf.transform, lit, dt)
            next unless transformed
            return true if prune_monotonic_partition?(part_val, transformed, pf.transform, dt, op)
          end
        end

        # Fallback: direct partition key match even if spec was unpartitioned/custom
        if part_val = data_file.partition[field.name]?
          if partition_spec.fields.none? { |pf| pf.name == field.name }
            return true if prune_identity_partition?(part_val, dt, op, lit)
          end
        end

        false
      end

      private def prune_identity_partition?(
        part_val : String,
        dt : Arrow::DataType,
        op : PredicateOp,
        lit : ScalarValue,
      ) : Bool
        parsed = Arrow::Predicate.parse_partition_value(part_val, dt)
        return false if parsed.nil?
        Arrow::Stats::Pruner.can_prune_bounds?(op, lit, parsed, parsed, null_count: 0_i64, row_count: 1_i64)
      end

      private def prune_monotonic_partition?(
        part_val : String,
        lit_transformed : String,
        transform : String,
        dt : Arrow::DataType,
        op : PredicateOp,
      ) : Bool
        if transform.starts_with?("truncate[") && (dt.signed_int? || dt.unsigned_int?)
          pv = part_val.to_i64? || return false
          lv = lit_transformed.to_i64? || return false
          case op
          when .eq?        then pv != lv
          when .lt?, .lte? then pv > lv
          when .gt?, .gte? then pv < lv
          else                  false
          end
        else
          case op
          when .eq?        then part_val != lit_transformed
          when .lt?, .lte? then part_val > lit_transformed
          when .gt?, .gte? then part_val < lit_transformed
          else                  false
          end
        end
      end
    end
  end
end
