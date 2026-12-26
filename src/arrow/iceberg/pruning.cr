require "arrow-array"
require "arrow-predicate"
require "arrow-stats"
require "arrow-parquet"
require "./schema"
require "./manifest"
require "./literals"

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

        # Per-field-ID count of NaN values in floating-point columns.
        getter nan_value_counts : Hash(Int32, Int64)

        # Creates a new `CollectedStats` result.
        def initialize(
          @record_count : Int64,
          @lower_bounds : Hash(Int32, String),
          @upper_bounds : Hash(Int32, String),
          @null_value_counts : Hash(Int32, Int64),
          @nan_value_counts : Hash(Int32, Int64) = {} of Int32 => Int64,
        )
        end
      end

      # Collects row counts, per-field lower/upper bounds, and null counts across
      # `batches` mapped to Iceberg field IDs from `schema`. The fields of structs are
      # described like columns, but not what is in lists and maps, of which a row may have
      # several.
      def collect(batches : Array(Arrow::RecordBatch), schema : IcebergSchema) : CollectedStats
        rows = 0_i64
        found = {} of Int32 => Arrow::Stats::ColumnStats
        uuids = {} of Int32 => Set({Bool, Bool})
        batches.each do |batch|
          count = batch.row_count.to_i64
          next if count == 0
          schema.fields.each do |field|
            at = batch.schema.index_of?(field.name) || next
            add_stats(batch.columns[at], field, batch.selection, rows, count, found, uuids)
          end
          rows += count
        end

        lower = {} of Int32 => String
        upper = {} of Int32 => String
        nulls = {} of Int32 => Int64
        nans = {} of Int32 => Int64
        schema.each_field do |field|
          stats = found[field.id]? || next
          nulls[field.id] = stats.null_count
          nans[field.id] = stats.nan_count if field.type.in?("float", "double") && stats.nan_count_known?
          # Bounds of UUIDs are only written if they are right in either order that
          # implementations compare them in.
          next if uuids[field.id]?.try(&.size.> 1)
          type = field.to_arrow_type
          if (mn = Literals.format(stats.min, type, field.type)) && (mx = Literals.format(stats.max, type, field.type))
            lower[field.id] = mn
            upper[field.id] = mx
          end
        end
        CollectedStats.new(rows, lower, upper, nulls, nans)
      end

      private def add_stats(
        column : Arrow::ColumnArray, field : IcebergField, selection : Arrow::SelectionVector?, before : Int64, count : Int64,
        found : Hash(Int32, Arrow::Stats::ColumnStats), uuids : Hash(Int32, Set({Bool, Bool})), outside : Int64 = 0_i64,
      ) : Nil
        if field.struct? && column.is_a?(Arrow::StructArray)
          add_struct(column, field, selection, before, count, found, uuids, outside)
          return
        end
        stats = Arrow::Stats::Collector.collect_column(column, selection)
        # Bounds of a variant or a geometry are not those of its bytes.
        stats = stats.without_bounds if field.type == "variant" || TypeNames.geo?(field.type) || field.nested?
        if outside > 0
          stats = Arrow::Stats::ColumnStats.new(
            null_count: stats.null_count + outside, min: stats.min, max: stats.max, nan_count: stats.nan_count_known? ? stats.nan_count : nil)
        end
        if field.type == "uuid" && column.is_a?(Arrow::FixedSizeBinaryArray)
          signs = uuids[field.id] ||= Set({Bool, Bool}).new
          (selection ? selection.length : column.length).times do |i|
            row = selection ? selection[i].to_i32 : i
            next if column.null?(row)
            id = column.raw_bytes(row)
            signs << {id[0] >= 0x80, id[8] >= 0x80}
          end
        end
        known = found[field.id]?
        found[field.id] = known ? known.merge(stats, before, count) : stats
      ensure
        Arrow.keep_alive(column)
      end

      # Fields of a struct are null where that is, whatever they hold there.
      private def add_struct(
        column : Arrow::StructArray, field : IcebergField, selection : Arrow::SelectionVector?, before : Int64, count : Int64,
        found : Hash(Int32, Arrow::Stats::ColumnStats), uuids : Hash(Int32, Set({Bool, Bool})), outside : Int64,
      ) : Nil
        present = nil
        if column.null_count > 0
          rows = [] of UInt32
          (selection ? selection.length : column.length).times do |i|
            row = selection ? selection[i] : i.to_u32
            rows << row unless column.null?(row.to_i32)
          end
          present = Arrow::SelectionVector.from_indices(rows)
          outside = count - rows.size
        end
        field.children.each do |child|
          at = column.field_names.index(child.name) || next
          add_stats(column.child(at), child, present || selection, before, count, found, uuids, outside)
        end
      ensure
        present.try(&.release)
      end

      # Extracts a scalar value from row `row_idx` of `col` (used to auto-derive partition values).
      def extract_value(col : Arrow::ColumnArray, row_idx : Int32) : ScalarValue
        return nil if col.null?(row_idx)
        case col
        when Arrow::Int8Array            then col.values_ptr[row_idx]
        when Arrow::Int16Array           then col.values_ptr[row_idx]
        when Arrow::Int32Array           then unscaled(col.values_ptr[row_idx], col.data_type)
        when Arrow::Int64Array           then unscaled(col.values_ptr[row_idx], col.data_type)
        when Arrow::UInt8Array           then col.values_ptr[row_idx]
        when Arrow::UInt16Array          then col.values_ptr[row_idx]
        when Arrow::UInt32Array          then col.values_ptr[row_idx]
        when Arrow::UInt64Array          then col.values_ptr[row_idx]
        when Arrow::Float32Array         then col.values_ptr[row_idx]
        when Arrow::Float64Array         then col.values_ptr[row_idx]
        when Arrow::BooleanArray         then col.raw_value(row_idx)
        when Arrow::Utf8ViewArray        then String.new(col.raw_bytes(row_idx))
        when Arrow::BinaryViewArray      then col.raw_bytes(row_idx).dup
        when Arrow::Decimal128Array      then col.values_ptr[row_idx]
        when Arrow::FixedSizeBinaryArray then col.raw_bytes(row_idx).dup
        when Arrow::Int256Array
          wide = col.values_ptr[row_idx]
          narrow = wide.to_i128!
          raise Arrow::SchemaError.new("Value of #{col.data_type} has more digits than Iceberg supports") unless Arrow::Int256.new(narrow) == wide
          narrow
        when Arrow::ConstantArray   then extract_value(col.value, 0)
        when Arrow::NullColumnArray then nil
        else                             raise Arrow::UnsupportedError.new("Cannot take values of type #{col.data_type} from an Iceberg column")
        end
      ensure
        Arrow.keep_alive(col)
      end

      # Decimals are compared as `Int128`, however wide their column is.
      @[AlwaysInline]
      private def unscaled(value : Int32 | Int64, type : Arrow::DataType) : ScalarValue
        type.decimal? ? value.to_i128 : value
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

      # Returns `true` if `data_file` can be provably skipped for `predicates`. Its bounds are
      # those of the fields in `types`, by default `schema`.
      def can_prune?(
        data_file : DataFile,
        schema : IcebergSchema,
        partition_spec : IcebergPartitionSpec,
        predicates : Enumerable(FilePredicate),
        types : IcebergSchema? = nil,
      ) : Bool
        return false if predicates.empty?
        data_file = data_file.described_by(partition_spec, types, schema) if types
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
          next unless pf.transform == "identity" && pf.source_id == field.id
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
        # Bounds do not cover NaN, which differs from every value.
        return false if op.neq? && (dt.kind.float32? || dt.kind.float64?)

        nc = data_file.null_value_counts[field.id]? || 0_i64
        min_val = data_file.lower_bounds[field.id]?.try { |s| Literals.parse(s, dt) }
        max_val = data_file.upper_bounds[field.id]?.try { |s| Literals.parse(s, dt) }
        Literals.excluded?(op, lit, min_val, max_val, dt, field.type, null_count: nc, row_count: data_file.record_count)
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
          next unless pf.source_id == field.id
          part_val = data_file.partition[pf.name]?
          next unless part_val

          if pf.transform == "identity"
            return true if prune_identity_partition?(part_val, dt, field.type, op, lit)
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

        false
      end

      private def prune_identity_partition?(
        part_val : String,
        dt : Arrow::DataType,
        iceberg_type : String,
        op : PredicateOp,
        lit : ScalarValue,
      ) : Bool
        parsed = Literals.parse(part_val, dt)
        return false if parsed.nil? || (parsed.is_a?(Float32 | Float64) && parsed.nan?)
        Literals.excluded?(op, lit, parsed, parsed, dt, iceberg_type)
      end

      private def wrapped?(value : ScalarValue, transform : String) : Bool
        width = transform[/\d+/]?.try(&.to_i64?) || return false
        case value
        when Int32 then value.to_i64 > Int32::MAX.to_i64 - width
        when Int64 then value > Int64::MAX - width
        else            false
        end
      end

      private def prune_monotonic_partition?(
        part_val : String,
        lit_transformed : String,
        transform : String,
        dt : Arrow::DataType,
        op : PredicateOp,
      ) : Bool
        order = if PartitionTransform.temporal?(transform)
                  pv = PartitionTransform.temporal_ordinal(transform, part_val)
                  lv = PartitionTransform.temporal_ordinal(transform, lit_transformed)
                  pv && lv ? pv <=> lv : nil
                else
                  pv = Literals.parse(part_val, dt)
                  lv = Literals.parse(lit_transformed, dt)
                  # Values that truncation wrapped around are out of order.
                  return false if wrapped?(pv, transform) || wrapped?(lv, transform)
                  pv.nil? || lv.nil? ? nil : Arrow::Predicate.compare_values(pv, lv)
                end
        return false unless order
        case op
        when .eq?        then order != 0
        when .lt?, .lte? then order > 0
        when .gt?, .gte? then order < 0
        else                  false
        end
      end
    end
  end
end
