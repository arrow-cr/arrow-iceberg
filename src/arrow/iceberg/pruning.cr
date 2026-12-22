require "arrow-array"
require "arrow-parquet"
require "./schema"
require "./manifest"

module Arrow
  module Iceberg
    # Comparison operators supported by `FilePredicate` for Iceberg partition and
    # min/max column-bounds pruning.
    enum PredicateOp : UInt8
      Eq
      Neq
      Lt
      Lte
      Gt
      Gte
    end

    # Pure Arrow/Iceberg file pruning predicate supporting comparisons (`=`, `!=`,
    # `<`, `<=`, `>`, `>=`), `IN` lists, `AND`/`OR` combinators, and seamless
    # interop with `Arrow::Parquet::RowGroupPredicate`.
    class FilePredicate
      enum Kind : UInt8
        Compare
        InList
        And
        Or
      end

      getter kind : Kind
      getter column : String
      getter op : PredicateOp
      getter value : ScalarValue
      getter values : Array(ScalarValue)?
      getter left : FilePredicate?
      getter right : FilePredicate?

      def initialize(
        @kind : Kind,
        @column : String = "",
        @op : PredicateOp = PredicateOp::Eq,
        @value : ScalarValue = nil,
        @values : Array(ScalarValue)? = nil,
        @left : FilePredicate? = nil,
        @right : FilePredicate? = nil,
      )
      end

      def self.eq(column : String, value : ScalarValue) : FilePredicate
        new(Kind::Compare, column: column, op: PredicateOp::Eq, value: value)
      end

      def self.neq(column : String, value : ScalarValue) : FilePredicate
        new(Kind::Compare, column: column, op: PredicateOp::Neq, value: value)
      end

      def self.lt(column : String, value : ScalarValue) : FilePredicate
        new(Kind::Compare, column: column, op: PredicateOp::Lt, value: value)
      end

      def self.lte(column : String, value : ScalarValue) : FilePredicate
        new(Kind::Compare, column: column, op: PredicateOp::Lte, value: value)
      end

      def self.gt(column : String, value : ScalarValue) : FilePredicate
        new(Kind::Compare, column: column, op: PredicateOp::Gt, value: value)
      end

      def self.gte(column : String, value : ScalarValue) : FilePredicate
        new(Kind::Compare, column: column, op: PredicateOp::Gte, value: value)
      end

      def self.in_list(column : String, values : Enumerable(ScalarValue)) : FilePredicate
        list = Array(ScalarValue).new
        values.each { |v| list << v }
        new(Kind::InList, column: column, values: list)
      end

      def self.and(left : FilePredicate, right : FilePredicate) : FilePredicate
        new(Kind::And, left: left, right: right)
      end

      def self.or(left : FilePredicate, right : FilePredicate) : FilePredicate
        new(Kind::Or, left: left, right: right)
      end

      def and(other : FilePredicate) : FilePredicate
        FilePredicate.and(self, other)
      end

      def or(other : FilePredicate) : FilePredicate
        FilePredicate.or(self, other)
      end

      # Converts an `Arrow::Parquet::RowGroupPredicate` into an Iceberg `FilePredicate`.
      def self.from_parquet(pred : Arrow::Parquet::RowGroupPredicate) : FilePredicate
        case pred.kind
        when .compare?
          op = case pred.op
               when .eq?  then PredicateOp::Eq
               when .lt?  then PredicateOp::Lt
               when .lte? then PredicateOp::Lte
               when .gt?  then PredicateOp::Gt
               when .gte? then PredicateOp::Gte
               else            PredicateOp::Eq
               end
          new(Kind::Compare, column: pred.column, op: op, value: pred.value)
        when .in_list?
          vals = pred.values.try(&.map { |v| v.as(ScalarValue) }) || [] of ScalarValue
          new(Kind::InList, column: pred.column, values: vals)
        when .and?
          l = pred.left
          r = pred.right
          if l && r
            FilePredicate.and(from_parquet(l), from_parquet(r))
          elsif l
            from_parquet(l)
          elsif r
            from_parquet(r)
          else
            FilePredicate.eq("", nil)
          end
        when .or?
          l = pred.left
          r = pred.right
          if l && r
            FilePredicate.or(from_parquet(l), from_parquet(r))
          elsif l
            from_parquet(l)
          elsif r
            from_parquet(r)
          else
            FilePredicate.eq("", nil)
          end
        else
          FilePredicate.eq("", nil)
        end
      end

      # Converts this predicate to an `Arrow::Parquet::RowGroupPredicate` for
      # row-group statistics and Bloom filter pushdown (returns `nil` when not
      # representable as a Parquet row-group predicate, e.g. `!=` or null literals).
      def to_parquet_predicate : Arrow::Parquet::RowGroupPredicate?
        case @kind
        when .compare?
          v = @value
          return nil if v.nil?
          pq_op = case @op
                  when .eq?  then Arrow::Parquet::PredicateOp::Eq
                  when .lt?  then Arrow::Parquet::PredicateOp::Lt
                  when .lte? then Arrow::Parquet::PredicateOp::Lte
                  when .gt?  then Arrow::Parquet::PredicateOp::Gt
                  when .gte? then Arrow::Parquet::PredicateOp::Gte
                  else            return nil
                  end
          Arrow::Parquet::RowGroupPredicate.new(
            Arrow::Parquet::RowGroupPredicate::Kind::Compare,
            column: @column,
            op: pq_op,
            value: v,
          )
        when .in_list?
          vals = @values
          return nil unless vals
          non_null = Array(Arrow::Parquet::PredicateValue).new
          vals.each do |v|
            return nil if v.nil?
            non_null << v
          end
          return nil if non_null.empty?
          Arrow::Parquet::RowGroupPredicate.in_list(@column, non_null)
        when .and?
          lp = @left.try(&.to_parquet_predicate)
          rp = @right.try(&.to_parquet_predicate)
          if lp && rp
            Arrow::Parquet::RowGroupPredicate.and(lp, rp)
          else
            lp || rp
          end
        when .or?
          lp = @left.try(&.to_parquet_predicate)
          rp = @right.try(&.to_parquet_predicate)
          (lp && rp) ? Arrow::Parquet::RowGroupPredicate.or(lp, rp) : nil
        else
          nil
        end
      end
    end

    # Computes per-column Iceberg `lower_bounds`, `upper_bounds`, `null_value_counts`,
    # and `record_count` across columnar `Arrow::RecordBatch`es.
    module StatsCollector
      extend self

      struct CollectedStats
        getter record_count : Int64
        getter lower_bounds : Hash(Int32, String)
        getter upper_bounds : Hash(Int32, String)
        getter null_value_counts : Hash(Int32, Int64)

        def initialize(
          @record_count : Int64,
          @lower_bounds : Hash(Int32, String),
          @upper_bounds : Hash(Int32, String),
          @null_value_counts : Hash(Int32, Int64),
        )
        end
      end

      @[AlwaysInline]
      private def compare_raw_bytes(p1 : Pointer(UInt8), l1 : Int32, p2 : Pointer(UInt8), l2 : Int32) : Int32
        min_len = l1 < l2 ? l1 : l2
        if min_len > 0
          b1 = p1[0]
          b2 = p2[0]
          return b1.to_i32 - b2.to_i32 if b1 != b2
          if min_len > 1
            c = Arrow::AlignedLibC.memcmp((p1 + 1).as(Void*), (p2 + 1).as(Void*), (min_len - 1).to_u64)
            return c if c != 0
          end
        end
        l1 <=> l2
      end

      def collect(batches : Array(Arrow::RecordBatch), schema : IcebergSchema) : CollectedStats
        total_rows = 0_i64
        lower = {} of Int32 => String
        upper = {} of Int32 => String
        nulls = {} of Int32 => Int64

        int_mins = {} of Int32 => Int64
        int_maxs = {} of Int32 => Int64
        uint_mins = {} of Int32 => UInt64
        uint_maxs = {} of Int32 => UInt64
        flt_mins = {} of Int32 => Float64
        flt_maxs = {} of Int32 => Float64
        bool_mins = {} of Int32 => Bool
        bool_maxs = {} of Int32 => Bool
        str_mins = {} of Int32 => String
        str_maxs = {} of Int32 => String

        batches.each do |batch|
          rows = batch.row_count
          next if rows == 0
          total_rows += rows.to_i64
          sel = batch.selection

          batch.schema.fields.each_with_index do |afield, col_idx|
            ifield = schema.field_by_name(afield.name)
            next unless ifield
            fid = ifield.id
            col = batch[col_idx]
            null_c = nulls[fid]? || 0_i64
            has_nulls = !col.validity.nil? && col.null_count > 0

            case col
            when Arrow::Int64Array
              mn, mx, has_v, nc = scan_int_col(col, rows, sel, has_nulls)
              null_c += nc
              if has_v
                int_mins[fid] = mn if !int_mins.has_key?(fid) || mn < int_mins[fid]
                int_maxs[fid] = mx if !int_maxs.has_key?(fid) || mx > int_maxs[fid]
              end
            when Arrow::Int32Array
              mn, mx, has_v, nc = scan_int_col(col, rows, sel, has_nulls)
              null_c += nc
              if has_v
                int_mins[fid] = mn if !int_mins.has_key?(fid) || mn < int_mins[fid]
                int_maxs[fid] = mx if !int_maxs.has_key?(fid) || mx > int_maxs[fid]
              end
            when Arrow::Int16Array
              mn, mx, has_v, nc = scan_int_col(col, rows, sel, has_nulls)
              null_c += nc
              if has_v
                int_mins[fid] = mn if !int_mins.has_key?(fid) || mn < int_mins[fid]
                int_maxs[fid] = mx if !int_maxs.has_key?(fid) || mx > int_maxs[fid]
              end
            when Arrow::Int8Array
              mn, mx, has_v, nc = scan_int_col(col, rows, sel, has_nulls)
              null_c += nc
              if has_v
                int_mins[fid] = mn if !int_mins.has_key?(fid) || mn < int_mins[fid]
                int_maxs[fid] = mx if !int_maxs.has_key?(fid) || mx > int_maxs[fid]
              end
            when Arrow::UInt64Array
              mn, mx, has_v, nc = scan_uint_col(col, rows, sel, has_nulls)
              null_c += nc
              if has_v
                uint_mins[fid] = mn if !uint_mins.has_key?(fid) || mn < uint_mins[fid]
                uint_maxs[fid] = mx if !uint_maxs.has_key?(fid) || mx > uint_maxs[fid]
              end
            when Arrow::UInt32Array
              mn, mx, has_v, nc = scan_uint_col(col, rows, sel, has_nulls)
              null_c += nc
              if has_v
                uint_mins[fid] = mn if !uint_mins.has_key?(fid) || mn < uint_mins[fid]
                uint_maxs[fid] = mx if !uint_maxs.has_key?(fid) || mx > uint_maxs[fid]
              end
            when Arrow::UInt16Array
              mn, mx, has_v, nc = scan_uint_col(col, rows, sel, has_nulls)
              null_c += nc
              if has_v
                uint_mins[fid] = mn if !uint_mins.has_key?(fid) || mn < uint_mins[fid]
                uint_maxs[fid] = mx if !uint_maxs.has_key?(fid) || mx > uint_maxs[fid]
              end
            when Arrow::UInt8Array
              mn, mx, has_v, nc = scan_uint_col(col, rows, sel, has_nulls)
              null_c += nc
              if has_v
                uint_mins[fid] = mn if !uint_mins.has_key?(fid) || mn < uint_mins[fid]
                uint_maxs[fid] = mx if !uint_maxs.has_key?(fid) || mx > uint_maxs[fid]
              end
            when Arrow::Float64Array
              mn, mx, has_v, nc = scan_float_col(col, rows, sel, has_nulls)
              null_c += nc
              if has_v
                flt_mins[fid] = mn if !flt_mins.has_key?(fid) || mn < flt_mins[fid]
                flt_maxs[fid] = mx if !flt_maxs.has_key?(fid) || mx > flt_maxs[fid]
              end
            when Arrow::Float32Array
              mn, mx, has_v, nc = scan_float_col(col, rows, sel, has_nulls)
              null_c += nc
              if has_v
                flt_mins[fid] = mn if !flt_mins.has_key?(fid) || mn < flt_mins[fid]
                flt_maxs[fid] = mx if !flt_maxs.has_key?(fid) || mx > flt_maxs[fid]
              end
            when Arrow::BooleanArray
              has_t = false
              has_f = false
              if sel.nil? && !has_nulls
                tc = col.true_count
                has_t = tc > 0
                has_f = tc < rows
              else
                rows.times do |logical_i|
                  phys_i = sel ? sel[logical_i].to_i32 : logical_i
                  if has_nulls && col.null?(phys_i)
                    null_c += 1_i64
                  elsif col.raw_value(phys_i)
                    has_t = true
                  else
                    has_f = true
                  end
                end
              end
              if has_f
                bool_mins[fid] = false
                bool_maxs[fid] = false unless bool_maxs.has_key?(fid)
              end
              if has_t
                bool_maxs[fid] = true
                bool_mins[fid] = true unless bool_mins.has_key?(fid)
              end
            when Arrow::Utf8ViewArray
              has_v = false
              min_ptr = Pointer(UInt8).null
              min_len = 0
              max_ptr = Pointer(UInt8).null
              max_len = 0
              vptr = col.views_ptr
              buf_ptrs = col.data_buffers.map(&.data_ptr)
              bptrs = buf_ptrs.to_unsafe

              if sel.nil? && !has_nulls
                i = 0
                while i < rows
                  vp = vptr + i
                  slen = vp.value.length
                  src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                          vp.as(Pointer(UInt8)) + 4
                        else
                          bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                        end
                  if !has_v
                    min_ptr = src; min_len = slen
                    max_ptr = src; max_len = slen
                    has_v = true
                  elsif compare_raw_bytes(src, slen, min_ptr, min_len) < 0
                    min_ptr = src; min_len = slen
                  elsif compare_raw_bytes(src, slen, max_ptr, max_len) > 0
                    max_ptr = src; max_len = slen
                  end
                  i += 1
                end
              else
                rows.times do |logical_i|
                  phys_i = sel ? sel[logical_i].to_i32 : logical_i
                  if has_nulls && col.null?(phys_i)
                    null_c += 1_i64
                    next
                  end
                  vp = vptr + phys_i
                  slen = vp.value.length
                  src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                          vp.as(Pointer(UInt8)) + 4
                        else
                          bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                        end
                  if !has_v
                    min_ptr = src; min_len = slen
                    max_ptr = src; max_len = slen
                    has_v = true
                  elsif compare_raw_bytes(src, slen, min_ptr, min_len) < 0
                    min_ptr = src; min_len = slen
                  elsif compare_raw_bytes(src, slen, max_ptr, max_len) > 0
                    max_ptr = src; max_len = slen
                  end
                end
              end

              if has_v
                min_s = String.new(Bytes.new(min_ptr, min_len))
                max_s = (max_ptr == min_ptr && max_len == min_len) ? min_s : String.new(Bytes.new(max_ptr, max_len))
                str_mins[fid] = min_s if !str_mins.has_key?(fid) || min_s < str_mins[fid]
                str_maxs[fid] = max_s if !str_maxs.has_key?(fid) || max_s > str_maxs[fid]
              end
            else
              if has_nulls
                rows.times do |logical_i|
                  phys_i = sel ? sel[logical_i].to_i32 : logical_i
                  null_c += 1_i64 if col.null?(phys_i)
                end
              end
            end

            nulls[fid] = null_c
          end
        end

        int_mins.each { |k, v| lower[k] = v.to_s }
        int_maxs.each { |k, v| upper[k] = v.to_s }
        uint_mins.each { |k, v| lower[k] = v.to_s }
        uint_maxs.each { |k, v| upper[k] = v.to_s }
        flt_mins.each { |k, v| lower[k] = v.to_s }
        flt_maxs.each { |k, v| upper[k] = v.to_s }
        bool_mins.each { |k, v| lower[k] = v.to_s }
        bool_maxs.each { |k, v| upper[k] = v.to_s }
        str_mins.each { |k, v| lower[k] = v }
        str_maxs.each { |k, v| upper[k] = v }

        CollectedStats.new(total_rows, lower, upper, nulls)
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

      private def scan_int_col(col, rows : Int32, sel : Arrow::SelectionVector?, has_nulls : Bool) : {Int64, Int64, Bool, Int64}
        ptr = col.values_ptr
        if sel.nil? && !has_nulls
          return {0_i64, 0_i64, false, 0_i64} if rows == 0
          mn = ptr[0].to_i64
          mx = mn
          i = 1
          while i < rows
            v = ptr[i].to_i64
            if v < mn
              mn = v
            elsif v > mx
              mx = v
            end
            i += 1
          end
          return {mn, mx, true, 0_i64}
        end

        has_v = false
        mn = 0_i64
        mx = 0_i64
        nc = 0_i64
        rows.times do |logical_i|
          phys_i = sel ? sel[logical_i].to_i32 : logical_i
          if has_nulls && col.null?(phys_i)
            nc += 1_i64
            next
          end
          v = ptr[phys_i].to_i64
          if !has_v
            mn = v; mx = v; has_v = true
          elsif v < mn
            mn = v
          elsif v > mx
            mx = v
          end
        end
        {mn, mx, has_v, nc}
      end

      private def scan_uint_col(col, rows : Int32, sel : Arrow::SelectionVector?, has_nulls : Bool) : {UInt64, UInt64, Bool, Int64}
        ptr = col.values_ptr
        if sel.nil? && !has_nulls
          return {0_u64, 0_u64, false, 0_i64} if rows == 0
          mn = ptr[0].to_u64
          mx = mn
          i = 1
          while i < rows
            v = ptr[i].to_u64
            if v < mn
              mn = v
            elsif v > mx
              mx = v
            end
            i += 1
          end
          return {mn, mx, true, 0_i64}
        end

        has_v = false
        mn = 0_u64
        mx = 0_u64
        nc = 0_i64
        rows.times do |logical_i|
          phys_i = sel ? sel[logical_i].to_i32 : logical_i
          if has_nulls && col.null?(phys_i)
            nc += 1_i64
            next
          end
          v = ptr[phys_i].to_u64
          if !has_v
            mn = v; mx = v; has_v = true
          elsif v < mn
            mn = v
          elsif v > mx
            mx = v
          end
        end
        {mn, mx, has_v, nc}
      end

      private def scan_float_col(col, rows : Int32, sel : Arrow::SelectionVector?, has_nulls : Bool) : {Float64, Float64, Bool, Int64}
        ptr = col.values_ptr
        has_v = false
        mn = 0.0
        mx = 0.0
        nc = 0_i64
        if sel.nil? && !has_nulls
          i = 0
          while i < rows
            v = ptr[i].to_f64
            unless v.nan?
              if !has_v
                mn = v; mx = v; has_v = true
              elsif v < mn
                mn = v
              elsif v > mx
                mx = v
              end
            end
            i += 1
          end
          return {mn, mx, has_v, 0_i64}
        end

        rows.times do |logical_i|
          phys_i = sel ? sel[logical_i].to_i32 : logical_i
          if has_nulls && col.null?(phys_i)
            nc += 1_i64
            next
          end
          v = ptr[phys_i].to_f64
          next if v.nan?
          if !has_v
            mn = v; mx = v; has_v = true
          elsif v < mn
            mn = v
          elsif v > mx
            mx = v
          end
        end
        {mn, mx, has_v, nc}
      end
    end

    # Evaluates `FilePredicate` / `Arrow::Parquet::RowGroupPredicate` predicates
    # against Iceberg `DataFile` partition tuples and per-column min/max bounds
    # to skip irrelevant Parquet files before I/O.
    module FilePruner
      extend self

      # Returns `true` if `data_file` can be provably skipped for `predicates`.
      def can_prune?(
        data_file : DataFile,
        schema : IcebergSchema,
        partition_spec : IcebergPartitionSpec,
        predicates : Enumerable(FilePredicate | Arrow::Parquet::RowGroupPredicate),
      ) : Bool
        predicates.any? do |raw_pred|
          pred = raw_pred.is_a?(Arrow::Parquet::RowGroupPredicate) ? FilePredicate.from_parquet(raw_pred) : raw_pred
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
        when .in_list?
          vals = pred.values
          return false unless vals
          return true if vals.empty?
          vals.all? do |v|
            compare_prunes_file?(data_file, schema, partition_spec, pred.column, PredicateOp::Eq, v)
          end
        when .compare?
          compare_prunes_file?(data_file, schema, partition_spec, pred.column, pred.op, pred.value)
        else
          false
        end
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

        # 1. Partition pruning
        if pruned_by_partition?(data_file, field, dt, partition_spec, op, lit)
          return true
        end

        # 2. All-null column pruning
        if (nc = data_file.null_value_counts[field.id]?) && data_file.record_count > 0 && nc == data_file.record_count
          return true
        end

        # 3. Min/Max bounds stats pruning
        pruned_by_bounds?(data_file, field, dt, op, lit)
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
            return true if prune_point?(part_val, dt, op, lit)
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
            return true if prune_point?(part_val, dt, op, lit)
          end
        end

        false
      end

      private def prune_point?(
        part_val : String,
        dt : Arrow::DataType,
        op : PredicateOp,
        lit : ScalarValue,
      ) : Bool
        case dt.kind
        when .int8?, .int16?, .int32?, .int64?, .date32?, .timestamp?, .duration?
          pv = part_val.to_i64? || return false
          lv = to_int64?(lit) || return false
          prune_range?(pv, pv, lv, op)
        when .uint8?, .uint16?, .uint32?, .uint64?
          pv = part_val.to_u64? || return false
          lv = to_uint64?(lit) || return false
          prune_range?(pv, pv, lv, op)
        when .float32?, .float64?
          pv = part_val.to_f64? || return false
          lv = to_float64?(lit) || return false
          prune_range?(pv, pv, lv, op)
        when .boolean?
          pv = case part_val.downcase
               when "true"  then 1
               when "false" then 0
               else              return false
               end
          return false unless lit.is_a?(Bool)
          lv = lit ? 1 : 0
          prune_range?(pv, pv, lv, op)
        when .utf8_view?
          return false unless lit.is_a?(String)
          prune_range?(part_val, part_val, lit, op)
        else
          false
        end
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

      private def pruned_by_bounds?(
        data_file : DataFile,
        field : IcebergField,
        dt : Arrow::DataType,
        op : PredicateOp,
        lit : ScalarValue,
      ) : Bool
        min_s = data_file.lower_bounds[field.id]?
        max_s = data_file.upper_bounds[field.id]?
        return false unless min_s && max_s

        case dt.kind
        when .int8?, .int16?, .int32?, .int64?, .date32?, .timestamp?, .duration?
          lo = min_s.to_i64? || return false
          hi = max_s.to_i64? || return false
          val = to_int64?(lit) || return false
          prune_range?(lo, hi, val, op)
        when .uint8?, .uint16?, .uint32?, .uint64?
          lo = min_s.to_u64? || return false
          hi = max_s.to_u64? || return false
          val = to_uint64?(lit) || return false
          prune_range?(lo, hi, val, op)
        when .float32?, .float64?
          lo = min_s.to_f64? || return false
          hi = max_s.to_f64? || return false
          val = to_float64?(lit) || return false
          prune_range?(lo, hi, val, op)
        when .boolean?
          lo = min_s.downcase == "true" ? 1 : 0
          hi = max_s.downcase == "true" ? 1 : 0
          return false unless lit.is_a?(Bool)
          prune_range?(lo, hi, lit ? 1 : 0, op)
        when .utf8_view?
          return false unless lit.is_a?(String)
          prune_range?(min_s, max_s, lit, op)
        else
          false
        end
      end

      private def to_int64?(v : ScalarValue) : Int64?
        case v
        when Int8, Int16, Int32, Int64 then v.to_i64
        when UInt8, UInt16, UInt32     then v.to_i64
        when UInt64                    then v <= Int64::MAX.to_u64 ? v.to_i64 : nil
        else                                nil
        end
      end

      private def to_uint64?(v : ScalarValue) : UInt64?
        case v
        when UInt8, UInt16, UInt32, UInt64 then v.to_u64
        when Int8, Int16, Int32, Int64     then v >= 0 ? v.to_u64 : nil
        else                                    nil
        end
      end

      private def to_float64?(v : ScalarValue) : Float64?
        case v
        when Float32, Float64              then v.to_f64
        when Int8, Int16, Int32, Int64     then v.to_f64
        when UInt8, UInt16, UInt32, UInt64 then v.to_f64
        else                                    nil
        end
      end

      private def prune_range?(lo, hi, val, op : PredicateOp) : Bool
        case op
        when .eq?  then val < lo || val > hi
        when .neq? then lo == hi && lo == val
        when .lt?  then lo >= val
        when .lte? then lo > val
        when .gt?  then hi <= val
        when .gte? then hi < val
        else            false
        end
      end
    end
  end
end
