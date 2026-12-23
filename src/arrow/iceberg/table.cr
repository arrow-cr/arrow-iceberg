require "sync"
require "uuid"
require "wait_group"
require "arrow-array"
require "arrow-parquet"
require "object-store"
require "./errors"
require "./schema"
require "./manifest"
require "./metadata"
require "./pruning"

module Arrow
  module Iceberg
    # Cached immutable Parquet footer metadata + derived Arrow schema for a data file.
    struct CachedParquetMeta
      getter metadata : Arrow::Parquet::FileMetaData
      getter schema : Arrow::Schema

      def initialize(@metadata : Arrow::Parquet::FileMetaData, @schema : Arrow::Schema)
      end
    end

    # Thread-safe cache of immutable Parquet `FileMetaData` keyed by `{full_path, expected_size}`.
    class ParquetMetaCache
      @mutex = Sync::RWLock.new
      @entries = Hash({String, Int64}, CachedParquetMeta).new

      def get(path : String, size : Int64) : CachedParquetMeta?
        @mutex.read { @entries[{path, size}]? }
      end

      def put(path : String, size : Int64, entry : CachedParquetMeta) : CachedParquetMeta
        @mutex.write { @entries[{path, size}] = entry }
      end

      def fetch(path : String, size : Int64, & : -> CachedParquetMeta) : CachedParquetMeta
        if cached = get(path, size)
          return cached
        end
        entry = yield
        put(path, size, entry)
      end

      def clear : Nil
        @mutex.write { @entries.clear }
      end
    end

    # Reusable per-worker scratch buffers for direct Parquet file reads + decoding.
    class ScanScratch
      MAX_RETAINED_BYTES = 4 * 1024 * 1024

      getter reader : Arrow::Parquet::Reader::Scratch
      property read_buf : Bytes

      def initialize
        @reader = Arrow::Parquet::Reader::Scratch.new
        @read_buf = Bytes.empty
      end

      def ensure_read_buf(size : Int32) : Bytes
        if @read_buf.size < size
          cap = Math.max(size, @read_buf.size * 2)
          @read_buf = Bytes.new(cap)
        end
        @read_buf[0, size]
      end

      def trim_oversized : Nil
        if @read_buf.size > MAX_RETAINED_BYTES
          @read_buf = Bytes.empty
        end
        if @reader.comp_buf.size > MAX_RETAINED_BYTES
          @reader.comp_buf = Bytes.empty
        end
        if @reader.decomp_buf.size > MAX_RETAINED_BYTES
          @reader.decomp_buf = Bytes.empty
        end
      end

      def close : Nil
        @reader.close
      end
    end

    # Thread-safe bounded pool of `ScanScratch` instances to avoid repeated GC allocations
    # of page decompression buffers, dictionary index arrays, Zstd contexts, and file read buffers.
    module ParquetScratchPool
      extend self

      MAX_POOLED = 32
      @@mutex = Sync::Mutex.new
      @@pool = Array(ScanScratch).new(MAX_POOLED)

      def acquire : ScanScratch
        @@mutex.synchronize do
          @@pool.pop?
        end || ScanScratch.new
      end

      def release(sc : ScanScratch) : Nil
        sc.trim_oversized
        kept = @@mutex.synchronize do
          if @@pool.size < MAX_POOLED
            @@pool << sc
            true
          else
            false
          end
        end
        sc.close unless kept
      end
    end

    # Fast single-open whole-file read helper for small/medium Parquet files.
    # Returns `{bytes, true}` when loaded directly into memory, or `{Bytes.empty, false}`
    # when caller should fall back to streaming `store.open_read_io`.
    module FastParquetIO
      extend self

      MAX_WHOLE_FILE_BYTES = 8_i64 * 1024 * 1024

      def try_read_whole_file(
        store : ::ObjectStore,
        full_path : String,
        expected_size : Int64,
        scratch : ScanScratch,
        narrow_projection : Bool,
      ) : {Bytes, Bool}
        if store.is_a?(::ObjectStore::MemoryObjectStore)
          return {store.get(full_path), true}
        end

        return {Bytes.empty, false} if narrow_projection
        return {Bytes.empty, false} if expected_size > MAX_WHOLE_FILE_BYTES

        {% if flag?(:unix) %}
          if store.is_a?(::ObjectStore::LocalObjectStore) && !store.io_pool_active?
            fs_path = store.resolve(full_path)
            fd = LibC.open(fs_path, LibC::O_RDONLY)
            if fd < 0
              if Errno.value == Errno::ENOENT
                raise ::ObjectStore::NotFoundError.new("Object not found in LocalObjectStore: #{full_path.inspect}")
              end
              raise File::Error.from_errno("Error opening file", file: fs_path)
            end
            begin
              if LibC.fstat(fd, out st) != 0
                raise File::Error.from_errno("Error stating file", file: fs_path)
              end
              size = st.st_size.to_i64
              return {Bytes.empty, false} if size > MAX_WHOLE_FILE_BYTES
              return {Bytes.empty, true} if size <= 0_i64

              sz = size.to_i32
              dst = scratch.ensure_read_buf(sz)
              ptr = dst.to_unsafe
              total = 0
              while total < sz
                n = LibC.read(fd, (ptr + total).as(Void*), (sz - total).to_u64)
                if n < 0
                  next if Errno.value == Errno::EINTR
                  raise File::Error.from_errno("Error reading file", file: fs_path)
                end
                break if n == 0
                total += n.to_i32
              end
              return {dst[0, total], true}
            ensure
              LibC.close(fd)
            end
          end
        {% end %}

        {Bytes.empty, false}
      end
    end

    {% if flag?(:execution_context) %}
      # Lazily initialized shared parallel execution context used for multi-file
      # Parquet decoding when the caller runs on the single-worker default context.
      module ParallelScanContext
        extend self

        @@mutex = Sync::Mutex.new
        @@ctx = Atomic(Fiber::ExecutionContext::Parallel?).new(nil)

        def resolve : Fiber::ExecutionContext::Parallel?
          caller_ctx = Fiber::ExecutionContext.current
          if caller_ctx.is_a?(Fiber::ExecutionContext::Parallel) && caller_ctx.capacity > 1
            return caller_ctx
          end
          return nil unless caller_ctx == Fiber::ExecutionContext.default
          max_workers = Math.min(Fiber::ExecutionContext.default_workers_count, 16)
          return nil if max_workers <= 1

          if existing = @@ctx.get(:acquire)
            return existing
          end
          @@mutex.synchronize do
            if existing = @@ctx.get(:acquire)
              return existing
            end
            ctx = Fiber::ExecutionContext::Parallel.new("arrow-iceberg-scan", maximum: max_workers).tap(&.scale_up)
            @@ctx.set(ctx, :release)
            ctx
          end
        end
      end
    {% end %}

    # Zero-fiber empty `Arrow::BatchStream` returning `nil` immediately.
    class EmptyBatchStream
      include Arrow::BatchStream

      getter schema : Arrow::Schema

      def initialize(@schema : Arrow::Schema)
      end

      def next_batch : Arrow::RecordBatch?
        nil
      end
    end

    # Planned scan over an Apache Iceberg v2 snapshot's pruned Parquet data files
    # and active delete files, executable directly as an `Arrow::BatchStream`.
    class ScanPlan
      getter store : ::ObjectStore
      getter table_path : String
      getter snapshot_id : Int64?
      getter full_schema : Arrow::Schema
      getter schema : Arrow::Schema
      getter active_files : Array(DataFile)
      getter delete_files : Array(DataFile)
      getter pruned_files : Int32
      getter projection : Array(Int32)?
      getter predicates : Array(FilePredicate)
      getter parquet_predicates : Array(Arrow::Parquet::RowGroupPredicate)
      getter limit : Int64?

      @meta_cache : ParquetMetaCache?

      def initialize(
        @store : ::ObjectStore,
        @table_path : String,
        @snapshot_id : Int64?,
        @full_schema : Arrow::Schema,
        @active_files : Array(DataFile),
        @delete_files : Array(DataFile) = [] of DataFile,
        @pruned_files : Int32 = 0,
        @projection : Array(Int32)? = nil,
        predicates : Enumerable(FilePredicate | Arrow::Parquet::RowGroupPredicate) = [] of FilePredicate,
        @limit : Int64? = nil,
        @meta_cache : ParquetMetaCache? = nil,
      )
        @predicates = predicates.map do |p|
          p.is_a?(Arrow::Parquet::RowGroupPredicate) ? FilePredicate.from_parquet(p) : p
        end
        @parquet_predicates = @predicates.compact_map(&.to_parquet_predicate)
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      # Opens a streaming `Arrow::BatchStream` executing this scan plan.
      def open_stream(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
      ) : Arrow::BatchStream
        if @active_files.empty?
          return EmptyBatchStream.new(@schema)
        end

        pos_deletes = load_position_deletes(pool)

        {% if flag?(:execution_context) %}
          if @active_files.size >= 2 && @limit.nil?
            if pctx = ParallelScanContext.resolve
              return ParallelIcebergStream.spawn(
                @store,
                @table_path,
                @full_schema,
                @schema,
                @active_files,
                pos_deletes,
                @projection,
                @parquet_predicates,
                @meta_cache,
                pool,
                cancellation || Arrow::CancellationToken.new,
                pctx,
              )
            end
          end
        {% end %}

        DirectIcebergStream.new(
          @store,
          @table_path,
          @full_schema,
          @schema,
          @active_files,
          pos_deletes,
          @projection,
          @parquet_predicates,
          @limit,
          @meta_cache,
          pool,
          cancellation,
        )
      end

      # Executes this scan plan and collects all resulting `Arrow::RecordBatch`es.
      # Caller owns the returned batches and must call `#release` on each.
      def read_batches(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
      ) : Array(Arrow::RecordBatch)
        open_stream(pool: pool, cancellation: cancellation).collect_batches
      end

      def describe(io : IO) : Nil
        snap_label = @snapshot_id ? @snapshot_id.to_s : "none"
        parts = ["IcebergScan: #{@table_path.inspect} snapshot=#{snap_label} files=#{@active_files.size}"]
        parts << "pruned_files=#{@pruned_files}" if @pruned_files > 0
        parts << "delete_files=#{@delete_files.size}" unless @delete_files.empty?
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if lim = @limit
          parts << "limit=#{lim}"
        end
        io << parts.join(' ')
      end

      def describe : String
        String.build { |io| describe(io) }
      end

      private def load_position_deletes(pool : Arrow::MemoryPool) : Hash(String, Array(Int64))?
        pos_files = @delete_files.select(&.position_deletes?)
        return nil if pos_files.empty?

        deleted = Hash(String, Array(Int64)).new
        unsorted = Hash(String, Bool).new
        pos_files.each do |df|
          full_path = IcebergTable.resolve_store_path(@table_path, df.file_path)
          batches = Arrow::Parquet::Reader.read_all(@store, full_path, pool: pool)
          begin
            batches.each do |batch|
              fp_col = batch["file_path"].as(Arrow::Utf8ViewArray)
              pos_col = batch["pos"].as(Arrow::Int64Array)
              nrows = batch.row_count
              next if nrows == 0
              fp_has_nulls = !fp_col.validity.nil? && fp_col.null_count > 0
              pos_has_nulls = !pos_col.validity.nil? && pos_col.null_count > 0
              pos_ptr = pos_col.values_ptr
              vptr = fp_col.views_ptr
              buf_ptrs = fp_col.data_buffers.map(&.data_ptr)
              bptrs = buf_ptrs.to_unsafe

              last_fp : String? = nil
              last_arr : Array(Int64)? = nil
              last_pos = Int64::MIN
              last_unsorted = false

              i = 0
              while i < nrows
                if (fp_has_nulls && fp_col.null?(i)) || (pos_has_nulls && pos_col.null?(i))
                  i += 1
                  next
                end

                vp = vptr + i
                slen = vp.value.length
                src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                        vp.as(Pointer(UInt8)) + 4
                      else
                        bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                      end

                arr = if (lfp = last_fp) && lfp.bytesize == slen &&
                         (slen == 0 || Arrow::AlignedLibC.memcmp(lfp.to_unsafe.as(Void*), src.as(Void*), slen.to_u64) == 0)
                        last_arr.not_nil!
                      else
                        if lfp = last_fp
                          unsorted[lfp] = true if last_unsorted
                        end
                        fp = String.new(Bytes.new(src, slen))
                        a = deleted[fp]? || (deleted[fp] = Array(Int64).new(64))
                        last_fp = fp
                        last_arr = a
                        last_pos = a.empty? ? Int64::MIN : a.last
                        last_unsorted = unsorted[fp]? || false
                        a
                      end

                pos = pos_ptr[i]
                if pos <= last_pos
                  last_unsorted = true
                else
                  last_pos = pos
                end
                arr << pos
                i += 1
              end
              if lfp = last_fp
                unsorted[lfp] = true if last_unsorted
              end
            end
          ensure
            batches.each(&.release)
          end
        end

        return nil if deleted.empty?
        deleted.each do |fp, arr|
          if unsorted[fp]?
            arr.sort!
            arr.uniq!
          end
        end
        deleted
      end

      protected def self.lookup_position_deletes(
        pos_deletes : Hash(String, Array(Int64))?,
        table_path : String,
        df : DataFile,
      ) : Array(Int64)?
        return nil unless pos_deletes
        pos_deletes[df.file_path]? ||
          pos_deletes[IcebergTable.resolve_store_path(table_path, df.file_path)]? ||
          pos_deletes[File.basename(df.file_path)]?
      end

      protected def self.apply_position_deletes(
        batch : Arrow::RecordBatch,
        rg_start_row : Int64,
        deleted_positions : Array(Int64)?,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch?
        return batch unless deleted_positions && !deleted_positions.empty?

        row_count = batch.row_count
        return batch if row_count == 0

        rg_end = rg_start_row + row_count.to_i64
        # O(log D) binary search for first deleted position >= rg_start_row
        start_idx = deleted_positions.bsearch_index { |p| p >= rg_start_row }
        return batch unless start_idx

        dptr = deleted_positions.to_unsafe
        dlen = deleted_positions.size
        return batch if dptr[start_idx] >= rg_end

        # Find end_idx of deleted positions strictly within [rg_start_row, rg_end)
        end_idx = start_idx + 1
        while end_idx < dlen && dptr[end_idx] < rg_end
          end_idx += 1
        end

        del_in_rg = end_idx - start_idx
        surviving = row_count - del_in_rg
        if surviving <= 0
          batch.release
          return nil
        end

        # Build SelectionVector directly into pool-allocated AlignedBuffer using branchless run-fill!
        buf = Arrow::AlignedBuffer.allocate(surviving.to_i64 * sizeof(UInt32).to_i64, pool: pool, zero: false)
        sel : Arrow::SelectionVector? = nil
        begin
          out_ptr = buf.data_ptr.as(Pointer(UInt32))
          out_i = 0
          cursor = 0
          di = start_idx
          while di < end_idx
            del_local = (dptr[di] - rg_start_row).to_i32
            while cursor < del_local
              out_ptr[out_i] = cursor.to_u32
              out_i += 1
              cursor += 1
            end
            cursor = del_local + 1
            di += 1
          end
          while cursor < row_count
            out_ptr[out_i] = cursor.to_u32
            out_i += 1
            cursor += 1
          end

          sel = Arrow::SelectionVector.new(buf, out_i)
          filtered = batch.with_selection(sel)
          batch.release
          filtered
        rescue ex
          buf.release unless sel
          raise ex
        ensure
          sel.try(&.release)
        end
      end

      protected def self.load_metadata_from_io(
        io : IO,
        full_path : String,
        expected_size : Int64,
        meta_cache : ParquetMetaCache?,
      ) : {Arrow::Parquet::FileMetaData, Arrow::Schema}
        if cache = meta_cache
          if cached = cache.get(full_path, expected_size)
            return {cached.metadata, cached.schema}
          end
          meta = Arrow::Parquet::Reader.read_metadata(io)
          entry = CachedParquetMeta.new(meta, meta.to_arrow_schema)
          cache.put(full_path, expected_size, entry)
          {entry.metadata, entry.schema}
        else
          meta = Arrow::Parquet::Reader.read_metadata(io)
          {meta, meta.to_arrow_schema}
        end
      end

      protected def self.decode_row_group(
        io : IO,
        rg : Arrow::Parquet::RowGroupMeta,
        file_schema : Arrow::Schema,
        out_schema : Arrow::Schema,
        out_to_file_idx : Array(Int32?),
        pool : Arrow::MemoryPool,
        reader_scratch : Arrow::Parquet::Reader::Scratch,
      ) : Arrow::RecordBatch
        row_count = rg.num_rows.to_i32
        cols = Array(Arrow::ColumnArray).new(out_schema.size)
        begin
          out_schema.fields.each_with_index do |field, out_i|
            if fi = out_to_file_idx[out_i]
              ff = file_schema[fi]
              read_field = if ff.data_type != field.data_type &&
                              ff.data_type.kind == field.data_type.kind &&
                              ff.data_type.time_unit == field.data_type.time_unit
                             Arrow::Field.new(ff.name, field.data_type, nullable: ff.nullable?)
                           else
                             ff
                           end
              cols << Arrow::Parquet::Reader.read_column_chunk(io, rg.columns[fi], read_field, pool, reader_scratch)
            else
              cols << null_array(field.data_type, row_count, pool)
            end
          end
          Arrow::RecordBatch.new(out_schema, cols, row_count, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      protected def self.build_out_to_file_map(
        out_schema : Arrow::Schema,
        file_schema : Arrow::Schema,
      ) : {Array(Int32?), Bool}
        fields = out_schema.fields
        map = Array(Int32?).new(fields.size)
        any_present = false
        fields.each do |rf|
          if fi = file_schema.index_of?(rf.name)
            map << fi
            any_present = true
          else
            map << nil
          end
        end
        {map, any_present}
      end

      # Returns `{rg, file_row_offset}` pairs for unpruned row groups so position
      # deletes remain exact even when earlier row groups are pruned.
      protected def self.active_row_groups_for(
        io : IO,
        meta : Arrow::Parquet::FileMetaData,
        file_schema : Arrow::Schema,
        predicates : Array(Arrow::Parquet::RowGroupPredicate),
      ) : Array({Arrow::Parquet::RowGroupMeta, Int64})
        active = Array({Arrow::Parquet::RowGroupMeta, Int64}).new(meta.row_groups.size)
        row_offset = 0_i64
        meta.row_groups.each do |rg|
          if predicates.empty?
            active << {rg, row_offset}
          else
            is_pruned, _ = Arrow::Parquet::RowGroupPruner.prune_row_group(rg, file_schema, predicates) do |col_idx|
              Arrow::Parquet::Reader.read_bloom_filter(io, rg.columns[col_idx])
            end
            active << {rg, row_offset} unless is_pruned
          end
          row_offset += rg.num_rows
        end
        active
      end

      protected def self.build_null_batch(
        out_schema : Arrow::Schema,
        row_count : Int32,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch
        cols = Array(Arrow::ColumnArray).new(out_schema.size)
        begin
          out_schema.fields.each do |field|
            cols << null_array(field.data_type, row_count, pool)
          end
          Arrow::RecordBatch.new(out_schema, cols, row_count, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      protected def self.null_array(
        dt : Arrow::DataType,
        length : Int32,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray
        case dt.kind
        when .boolean?
          Arrow::BooleanArray.from_nullable(Array(Bool?).new(length, nil), pool: pool)
        when .int8?
          alloc_null_primitive(Int8, dt, length, pool)
        when .int16?
          alloc_null_primitive(Int16, dt, length, pool)
        when .int32?, .date32?
          alloc_null_primitive(Int32, dt, length, pool)
        when .int64?, .timestamp?, .duration?
          alloc_null_primitive(Int64, dt, length, pool)
        when .uint8?
          alloc_null_primitive(UInt8, dt, length, pool)
        when .uint16?
          alloc_null_primitive(UInt16, dt, length, pool)
        when .uint32?
          alloc_null_primitive(UInt32, dt, length, pool)
        when .uint64?
          alloc_null_primitive(UInt64, dt, length, pool)
        when .float32?
          alloc_null_primitive(Float32, dt, length, pool)
        when .float64?
          alloc_null_primitive(Float64, dt, length, pool)
        when .utf8_view?
          Arrow::Utf8ViewArray.from_nullable(Array(String?).new(length, nil), pool: pool)
        when .binary_view?
          Arrow::BinaryViewArray.from_nullable(Array(Bytes?).new(length, nil), pool: pool)
        else
          raise Arrow::UnsupportedError.new("Cannot synthesize null column for evolved Iceberg type #{dt}")
        end
      end

      private def self.alloc_null_primitive(
        type : T.class,
        dt : Arrow::DataType,
        length : Int32,
        pool : Arrow::MemoryPool,
      ) : Arrow::PrimitiveArray(T) forall T
        buf = Arrow::AlignedBuffer.allocate(length * sizeof(T), pool: pool, zero: true)
        begin
          vb = Arrow::ValidityBitmap.new_filled(length, false, pool: pool)
          Arrow::PrimitiveArray(T).new(buf, length, vb, dt)
        rescue ex
          buf.release
          raise ex
        end
      end
    end

    # Zero-fiber, zero-channel synchronous pull-based `Arrow::BatchStream` for
    # Iceberg scans (single-file, limit-bounded, or non-parallel mode).
    class DirectIcebergStream
      include Arrow::BatchStream

      getter schema : Arrow::Schema

      @store : ::ObjectStore
      @table_path : String
      @full_schema : Arrow::Schema
      @active_files : Array(DataFile)
      @pos_deletes : Hash(String, Array(Int64))?
      @projection : Array(Int32)?
      @parquet_predicates : Array(Arrow::Parquet::RowGroupPredicate)
      @limit : Int64?
      @meta_cache : ParquetMetaCache?
      @pool : Arrow::MemoryPool
      @cancellation : Arrow::CancellationToken?
      @scratch : ScanScratch?

      @file_idx : Int32 = 0
      @emitted : Int64 = 0_i64
      @finished : Bool = false

      @cur_io : IO? = nil
      @cur_owned_io : Bool = false
      @cur_file_schema : Arrow::Schema? = nil
      @cur_out_map : Array(Int32?)? = nil
      @cur_rgs : Array({Arrow::Parquet::RowGroupMeta, Int64})? = nil
      @cur_rg_idx : Int32 = 0
      @cur_file_deletes : Array(Int64)? = nil
      @narrow_projection : Bool

      def initialize(
        @store : ::ObjectStore,
        @table_path : String,
        @full_schema : Arrow::Schema,
        @schema : Arrow::Schema,
        @active_files : Array(DataFile),
        @pos_deletes : Hash(String, Array(Int64))?,
        @projection : Array(Int32)?,
        @parquet_predicates : Array(Arrow::Parquet::RowGroupPredicate),
        @limit : Int64?,
        @meta_cache : ParquetMetaCache?,
        @pool : Arrow::MemoryPool,
        @cancellation : Arrow::CancellationToken? = nil,
      )
        @scratch = ParquetScratchPool.acquire
        @narrow_projection = if proj = @projection
                               proj.size * 2 < @full_schema.size
                             else
                               false
                             end
      end

      def next_batch : Arrow::RecordBatch?
        return nil if @finished

        limit = @limit
        cancel = @cancellation

        loop do
          if (cancel && cancel.cancelled?) || (limit && @emitted >= limit)
            close
            return nil
          end

          if (rgs = @cur_rgs) && @cur_rg_idx < rgs.size
            rg, rg_start_row = rgs[@cur_rg_idx]
            @cur_rg_idx += 1

            io = @cur_io.not_nil!
            file_schema = @cur_file_schema.not_nil!
            out_map = @cur_out_map.not_nil!
            sc = @scratch.not_nil!

            batch = ScanPlan.decode_row_group(io, rg, file_schema, @schema, out_map, @pool, sc.reader)
            filtered = ScanPlan.apply_position_deletes(batch, rg_start_row, @cur_file_deletes, @pool)
            unless filtered
              close_current_file if @cur_rg_idx >= rgs.size
              next
            end
            batch = filtered

            if limit
              rem = (limit - @emitted).to_i32
              if rem <= 0
                batch.release
                close
                return nil
              end
              if batch.row_count > rem
                sliced = batch.slice(0, rem)
                batch.release
                batch = sliced
              end
            end

            @emitted += batch.row_count.to_i64
            close_current_file if @cur_rg_idx >= rgs.size
            return batch
          end

          close_current_file
          if @file_idx >= @active_files.size
            close
            return nil
          end

          df = @active_files[@file_idx]
          @file_idx += 1
          if null_batch = open_next_file(df, limit)
            return null_batch
          end
        end
      end

      def close : Nil
        close_current_file
        if sc = @scratch
          @scratch = nil
          ParquetScratchPool.release(sc)
        end
        @finished = true
      end

      private def close_current_file : Nil
        if io = @cur_io
          io.close if @cur_owned_io
          @cur_io = nil
          @cur_owned_io = false
        end
        @cur_file_schema = nil
        @cur_out_map = nil
        @cur_rgs = nil
        @cur_rg_idx = 0
        @cur_file_deletes = nil
      end

      private def open_next_file(df : DataFile, limit : Int64?) : Arrow::RecordBatch?
        full_path = IcebergTable.resolve_store_path(@table_path, df.file_path)
        sc = @scratch.not_nil!
        file_deletes = ScanPlan.lookup_position_deletes(@pos_deletes, @table_path, df)

        if (cache = @meta_cache) && (cached = cache.get(full_path, df.file_size_in_bytes))
          out_map, any_present = ScanPlan.build_out_to_file_map(@schema, cached.schema)
          unless any_present
            return emit_null_only_batch(cached.metadata.num_rows, file_deletes, limit)
          end
        end

        raw, loaded = FastParquetIO.try_read_whole_file(@store, full_path, df.file_size_in_bytes, sc, @narrow_projection)
        io : IO = if loaded
          IO::Memory.new(raw, writable: false)
        else
          @cur_owned_io = true
          @store.open_read_io(full_path)
        end
        @cur_io = io

        meta, file_schema = ScanPlan.load_metadata_from_io(io, full_path, df.file_size_in_bytes, @meta_cache)
        out_map, any_present = ScanPlan.build_out_to_file_map(@schema, file_schema)
        unless any_present
          close_current_file
          return emit_null_only_batch(meta.num_rows, file_deletes, limit)
        end

        rgs = ScanPlan.active_row_groups_for(io, meta, file_schema, @parquet_predicates)
        if rgs.empty?
          close_current_file
          return nil
        end

        @cur_file_schema = file_schema
        @cur_out_map = out_map
        @cur_rgs = rgs
        @cur_rg_idx = 0
        @cur_file_deletes = file_deletes
        nil
      rescue ex
        close_current_file
        raise ex
      end

      private def emit_null_only_batch(
        num_rows : Int64,
        file_deletes : Array(Int64)?,
        limit : Int64?,
      ) : Arrow::RecordBatch?
        return nil if num_rows <= 0_i64
        effective_rows = num_rows
        if del = file_deletes
          lo = del.bsearch_index { |p| p >= 0_i64 }
          if lo
            hi = del.bsearch_index { |p| p >= num_rows } || del.size
            del_in_file = hi - lo
            effective_rows = Math.max(0_i64, num_rows - del_in_file.to_i64)
          end
        end
        effective_rows = Math.min(effective_rows, limit - @emitted) if limit
        return nil if effective_rows <= 0_i64
        batch = ScanPlan.build_null_batch(@schema, effective_rows.to_i32, @pool)
        @emitted += batch.row_count.to_i64
        batch
      end
    end

    {% if flag?(:execution_context) %}
      # Multi-worker parallel `Arrow::BatchStream` decoding multiple Parquet files
      # concurrently across `Fiber::ExecutionContext::Parallel`.
      class ParallelIcebergStream
        include Arrow::BatchStream

        alias ChannelItem = Arrow::RecordBatch | Exception

        getter schema : Arrow::Schema

        @channel : Channel(ChannelItem)
        @local_cancel : Arrow::CancellationToken
        @done : WaitGroup
        @closed = Atomic(Bool).new(false)

        def self.spawn(
          store : ::ObjectStore,
          table_path : String,
          full_schema : Arrow::Schema,
          out_schema : Arrow::Schema,
          active_files : Array(DataFile),
          pos_deletes : Hash(String, Array(Int64))?,
          projection : Array(Int32)?,
          parquet_predicates : Array(Arrow::Parquet::RowGroupPredicate),
          meta_cache : ParquetMetaCache?,
          pool : Arrow::MemoryPool,
          cancellation : Arrow::CancellationToken,
          pctx : Fiber::ExecutionContext::Parallel,
        ) : ParallelIcebergStream
          worker_count = Math.min(active_files.size, Math.min(pctx.capacity, 16))
          ch_cap = Math.max(8, worker_count * 2)
          ch = Channel(ChannelItem).new(ch_cap)
          done = WaitGroup.new(worker_count)
          narrow_projection = projection ? (projection.size * 2 < full_schema.size) : false
          # Keep an internal cancellation token for worker teardown so closing this
          # stream at EOF never cancels the caller's shared query CancellationToken.
          local_cancel = Arrow::CancellationToken.new

          next_idx = Atomic(Int32).new(0)
          remaining = Atomic(Int32).new(worker_count)
          has_error = Atomic(Int32).new(0)

          stream = new(out_schema, ch, local_cancel, done)

          worker_count.times do
            pctx.spawn do
              sc = ParquetScratchPool.acquire
              begin
                loop do
                  break if local_cancel.cancelled? || cancellation.cancelled?
                  idx = next_idx.add(1)
                  break if idx >= active_files.size

                  df = active_files[idx]
                  full_path = IcebergTable.resolve_store_path(table_path, df.file_path)
                  file_deletes = ScanPlan.lookup_position_deletes(pos_deletes, table_path, df)

                  raw, loaded = FastParquetIO.try_read_whole_file(store, full_path, df.file_size_in_bytes, sc, narrow_projection)
                  io : IO = loaded ? IO::Memory.new(raw, writable: false) : store.open_read_io(full_path)
                  begin
                    meta, file_schema = ScanPlan.load_metadata_from_io(io, full_path, df.file_size_in_bytes, meta_cache)
                    out_map, any_present = ScanPlan.build_out_to_file_map(out_schema, file_schema)

                    if !any_present
                      rows = meta.num_rows
                      if del = file_deletes
                        lo = del.bsearch_index { |p| p >= 0_i64 }
                        if lo
                          hi = del.bsearch_index { |p| p >= rows } || del.size
                          rows = Math.max(0_i64, rows - (hi - lo).to_i64)
                        end
                      end
                      if rows > 0_i64
                        batch = ScanPlan.build_null_batch(out_schema, rows.to_i32, pool)
                        unless send_batch(ch, local_cancel, cancellation, batch)
                          break
                        end
                      end
                      next
                    end

                    rgs = ScanPlan.active_row_groups_for(io, meta, file_schema, parquet_predicates)
                    rgs.each do |(rg, rg_start_row)|
                      break if local_cancel.cancelled? || cancellation.cancelled?
                      batch = ScanPlan.decode_row_group(io, rg, file_schema, out_schema, out_map, pool, sc.reader)
                      filtered = ScanPlan.apply_position_deletes(batch, rg_start_row, file_deletes, pool)
                      next unless filtered
                      break unless send_batch(ch, local_cancel, cancellation, filtered)
                    end
                  ensure
                    io.close unless loaded
                  end
                end
              rescue ex
                if has_error.swap(1) == 0
                  begin
                    ch.send(ex)
                  rescue Channel::ClosedError
                  end
                  local_cancel.cancel
                end
              ensure
                ParquetScratchPool.release(sc)
                if remaining.sub(1) == 1
                  ch.close
                end
                done.done
              end
            end
          end

          pctx.scale_up(to: Math.min(pctx.capacity, worker_count))

          stream
        end

        private def self.send_batch(
          ch : Channel(ChannelItem),
          local_cancel : Arrow::CancellationToken,
          external_cancel : Arrow::CancellationToken,
          batch : Arrow::RecordBatch,
        ) : Bool
          if local_cancel.cancelled? || external_cancel.cancelled?
            batch.release
            return false
          end
          begin
            ch.send(batch)
            true
          rescue Channel::ClosedError
            batch.release
            false
          end
        end

        def initialize(
          @schema : Arrow::Schema,
          @channel : Channel(ChannelItem),
          @local_cancel : Arrow::CancellationToken,
          @done : WaitGroup,
        )
        end

        def next_batch : Arrow::RecordBatch?
          return nil if @closed.get

          item = @channel.receive?
          if item.nil?
            close
            return nil
          end

          if item.is_a?(Exception)
            close
            raise item
          end

          item
        end

        def close : Nil
          prev = @closed.swap(true)
          return if prev

          @local_cancel.cancel
          @channel.close
          while (queued = @channel.receive?)
            queued.release if queued.is_a?(Arrow::RecordBatch)
          end
          @done.wait
        end
      end
    {% end %}

    # Arrow-native Apache Iceberg v2 table backed by any `::ObjectStore`.
    # Supports ACID OCC snapshot commits, data & position-delete file tracking,
    # Avro manifests via `Arrow::Avro`, schema evolution, partition & min/max
    # stats pruning, time-travel queries, and zero-copy `Arrow::BatchStream` scans.
    class IcebergTable
      getter store : ::ObjectStore
      getter table_path : String
      getter metadata : IcebergTableMetadata
      getter pinned_snapshot_id : Int64?
      getter pinned_as_of_timestamp_ms : Int64?

      @snapshot_files_mutex = Sync::RWLock.new
      @snapshot_data_cache = Hash({Int64, String}, Array(DataFile)).new
      @snapshot_delete_cache = Hash({Int64, String}, Array(DataFile)).new
      @manifest_list_cache = Hash({Int64, String}, Array(ManifestFile)).new
      @parquet_meta_cache = ParquetMetaCache.new

      def self.create(
        store : ::ObjectStore,
        table_path : String,
        schema : Arrow::Schema,
        partition_spec : IcebergPartitionSpec? = nil,
        properties : Hash(String, String) = {} of String => String,
      ) : IcebergTable
        clean_path = table_path.rstrip('/')
        iceberg_schema = IcebergSchema.from_arrow_schema(schema, schema_id: 0, starting_field_id: 1)
        spec = partition_spec || IcebergPartitionSpec.unpartitioned(0)

        meta = IcebergTableMetadata.new(
          table_uuid: UUID.random.to_s,
          location: clean_path,
          schemas: [iceberg_schema],
          current_schema_id: iceberg_schema.schema_id,
          partition_specs: [spec],
          default_spec_id: spec.spec_id,
          last_sequence_number: 0_i64,
          last_updated_ms: Time.utc.to_unix_ms,
          last_column_id: iceberg_schema.max_field_id,
          last_partition_id: spec.max_field_id,
          current_snapshot_id: nil,
          snapshots: [] of IcebergSnapshot,
          format_version: 2,
          metadata_version: 1,
          properties: properties.dup,
        )

        commit_metadata(store, clean_path, meta)
        new(store, clean_path, meta, nil, nil)
      end

      def self.open(
        store : ::ObjectStore,
        table_path : String,
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      ) : IcebergTable
        clean_path = table_path.rstrip('/')
        meta = load_latest_metadata(store, clean_path)
        new(store, clean_path, meta, snapshot_id, as_of_timestamp_ms)
      end

      # Opens an Iceberg table from an explicit metadata JSON file path (e.g.
      # returned by an external catalog's `metadata-location`).
      def self.open_metadata(
        store : ::ObjectStore,
        table_path : String,
        metadata_path : String,
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      ) : IcebergTable
        clean_path = table_path.rstrip('/')
        raw = store.get(metadata_path)
        ver = extract_metadata_version(metadata_path)
        meta = IcebergTableMetadata.from_json_string(String.new(raw), metadata_version: ver)
        new(store, clean_path, meta, snapshot_id, as_of_timestamp_ms)
      end

      def initialize(
        @store : ::ObjectStore,
        table_path : String,
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      )
        @table_path = table_path.rstrip('/')
        @metadata = IcebergTable.load_latest_metadata(@store, @table_path)
        @pinned_snapshot_id = snapshot_id
        @pinned_as_of_timestamp_ms = as_of_timestamp_ms
      end

      protected def initialize(
        @store : ::ObjectStore,
        @table_path : String,
        @metadata : IcebergTableMetadata,
        @pinned_snapshot_id : Int64?,
        @pinned_as_of_timestamp_ms : Int64?,
      )
      end

      # Returns a time-travel view pinned to `snapshot_id`.
      def at_snapshot(snapshot_id : Int64) : IcebergTable
        IcebergTable.new(@store, @table_path, @metadata, snapshot_id, nil)
      end

      # Returns a time-travel view pinned to the latest snapshot at or before `timestamp_ms`.
      def as_of(timestamp_ms : Int64) : IcebergTable
        IcebergTable.new(@store, @table_path, @metadata, nil, timestamp_ms)
      end

      # Reloads the latest `IcebergTableMetadata` from the underlying `ObjectStore`.
      # Skips re-parsing the immutable metadata JSON when `version-hint.text` still
      # points to the currently loaded metadata version.
      def refresh : IcebergTableMetadata
        hint = IcebergTable.version_hint_path(@table_path)
        if raw_hint = @store.get_if_exists(hint)
          if ver = String.new(raw_hint).strip.to_i?
            return @metadata if ver == @metadata.metadata_version
          end
        end
        @metadata = IcebergTable.load_latest_metadata(@store, @table_path)
        @metadata
      end

      def schema : Arrow::Schema
        if @pinned_snapshot_id || @pinned_as_of_timestamp_ms
          if snap = snapshot(@pinned_snapshot_id, @pinned_as_of_timestamp_ms)
            if ischema = @metadata.schema_by_id(snap.schema_id)
              return ischema.to_arrow_schema
            end
          end
        end
        @metadata.current_schema.to_arrow_schema
      end

      def iceberg_schema : IcebergSchema
        if @pinned_snapshot_id || @pinned_as_of_timestamp_ms
          if snap = snapshot(@pinned_snapshot_id, @pinned_as_of_timestamp_ms)
            if ischema = @metadata.schema_by_id(snap.schema_id)
              return ischema
            end
          end
        end
        @metadata.current_schema
      end

      def snapshots : Array(IcebergSnapshot)
        @metadata.snapshots
      end

      def snapshot(
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      ) : IcebergSnapshot?
        if sid = snapshot_id
          @metadata.snapshot_by_id(sid)
        elsif ts = as_of_timestamp_ms
          @metadata.snapshot_as_of(ts)
        elsif psid = @pinned_snapshot_id
          @metadata.snapshot_by_id(psid)
        elsif pts = @pinned_as_of_timestamp_ms
          @metadata.snapshot_as_of(pts)
        else
          @metadata.current_snapshot
        end
      end

      # Writes `batches` to a Parquet data file, computes Iceberg column bounds,
      # commits a new Avro manifest + manifest list + `v<N+1>.metadata.json` via OCC
      # (`put_if_absent`), and updates `metadata/version-hint.text`.
      # Does not consume ownership of `batches`.
      def append(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        partition_values : Hash(String, String) = {} of String => String,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : IcebergSnapshot
        refresh
        cur_schema = @metadata.current_schema
        spec = @metadata.default_partition_spec
        write_schema = batches.first?.try(&.schema) || cur_schema.to_arrow_schema

        part_tuple = partition_values.dup
        if !spec.unpartitioned? && (first_batch = batches.find { |b| b.row_count > 0 })
          first_row = first_batch.selection ? first_batch.selection.not_nil![0].to_i32 : 0
          spec.fields.each do |pf|
            next if part_tuple.has_key?(pf.name)
            if src_field = cur_schema.field_by_id(pf.source_id)
              if col_idx = first_batch.schema.index_of?(src_field.name)
                val = StatsCollector.extract_value(first_batch[col_idx], first_row)
                if pv = PartitionTransform.apply(pf.transform, val, src_field.to_arrow_type)
                  part_tuple[pf.name] = pv
                end
              end
            end
          end
        end

        stats = StatsCollector.collect(batches, cur_schema)

        est_rows = batches.sum(&.row_count)
        init_cap = Math.min(4_194_304, Math.max(65_536, est_rows * Math.max(1, write_schema.size) * 4))
        parquet_io = IO::Memory.new(init_cap)
        Arrow::Parquet::Writer.write_batches(batches, write_schema, parquet_io, pool, options)
        parquet_bytes = parquet_io.to_slice

        rel_data_path = build_data_file_path(part_tuple)
        @store.put(resolve_path(rel_data_path), parquet_bytes)

        data_file = DataFile.new(
          file_path: rel_data_path,
          record_count: stats.record_count,
          file_size_in_bytes: parquet_bytes.size.to_i64,
          file_format: "PARQUET",
          partition: part_tuple,
          lower_bounds: stats.lower_bounds,
          upper_bounds: stats.upper_bounds,
          null_value_counts: stats.null_value_counts,
        )

        new_seq = @metadata.last_sequence_number + 1_i64
        snap_ts = timestamp_ms || Time.utc.to_unix_ms
        snap_id = next_snapshot_id(snap_ts)
        parent_snap = @metadata.current_snapshot

        entry = ManifestEntry.new(
          status: ManifestEntryStatus::Added,
          snapshot_id: snap_id,
          data_file: data_file,
          sequence_number: new_seq,
        )

        manifest_rel_path = "metadata/snap-#{snap_id}-m0.avro"
        mf, manifest_avro = ManifestFile.build_avro(
          manifest_path: manifest_rel_path,
          iceberg_schema: cur_schema,
          partition_spec: spec,
          sequence_number: new_seq,
          snapshot_id: snap_id,
          entries: [entry],
        )
        @store.put(resolve_path(manifest_rel_path), manifest_avro)

        manifests = parent_manifests(parent_snap)
        manifests << mf

        manifest_list_rel_path = "metadata/snap-#{snap_id}-manifest-list.avro"
        mlist_avro = ManifestList.new(manifests).to_avro_ocf(
          snapshot_id: snap_id,
          parent_snapshot_id: parent_snap.try(&.snapshot_id),
          sequence_number: new_seq,
        )
        @store.put(resolve_path(manifest_list_rel_path), mlist_avro)
        @snapshot_files_mutex.write { @manifest_list_cache[{snap_id, manifest_list_rel_path}] = manifests }

        prev_total_records = parent_snap.try(&.summary["total-records"]?.try(&.to_i64?)) || 0_i64
        prev_total_files = parent_snap.try(&.summary["total-data-files"]?.try(&.to_i64?)) || 0_i64

        summary = {
          "operation"        => "append",
          "added-data-files" => "1",
          "added-records"    => stats.record_count.to_s,
          "total-data-files" => (prev_total_files + 1_i64).to_s,
          "total-records"    => (prev_total_records + stats.record_count).to_s,
        }

        new_snap = IcebergSnapshot.new(
          snapshot_id: snap_id,
          parent_snapshot_id: parent_snap.try(&.snapshot_id),
          sequence_number: new_seq,
          timestamp_ms: snap_ts,
          manifest_list: manifest_list_rel_path,
          summary: summary,
          schema_id: cur_schema.schema_id,
        )

        commit_snapshot(new_snap)
        new_snap
      end

      # Commits an ACID delete manifest rewrite marking `file_paths` as `Deleted`
      # in a new snapshot while leaving all historical snapshots intact for time-travel.
      def delete_files(
        file_paths : Array(String),
        timestamp_ms : Int64? = nil,
      ) : IcebergSnapshot
        refresh
        parent_snap = @metadata.current_snapshot || raise Arrow::Error.new("Cannot delete files from Iceberg table #{@table_path.inspect} with no snapshots")
        targets = file_paths.to_set

        current_active, _ = load_files_for_snapshot(parent_snap)
        to_delete = current_active.select do |df|
          targets.includes?(df.file_path) ||
            targets.includes?(resolve_path(df.file_path)) ||
            targets.includes?(File.basename(df.file_path))
        end

        if to_delete.empty?
          raise Arrow::Error.new("No active data files matched for deletion: #{file_paths.inspect}")
        end

        new_seq = @metadata.last_sequence_number + 1_i64
        snap_ts = timestamp_ms || Time.utc.to_unix_ms
        snap_id = next_snapshot_id(snap_ts)
        cur_schema = @metadata.current_schema
        spec = @metadata.default_partition_spec

        deleted_paths = to_delete.map(&.file_path).to_set
        new_manifests = [] of ManifestFile
        rewritten_idx = 0

        parent_manifests(parent_snap).each do |pmf|
          if pmf.deletes?
            new_manifests << pmf
            next
          end

          raw_manifest = @store.get(resolve_path(pmf.manifest_path))
          old_entries = ManifestFile.parse_entries(raw_manifest, cur_schema)
          touches_target = old_entries.any? do |e|
            !e.status.deleted? && deleted_paths.includes?(e.data_file.file_path)
          end

          if touches_target
            rewritten_entries = [] of ManifestEntry
            old_entries.each do |e|
              next if e.status.deleted?
              if deleted_paths.includes?(e.data_file.file_path)
                rewritten_entries << ManifestEntry.new(
                  status: ManifestEntryStatus::Deleted,
                  snapshot_id: snap_id,
                  data_file: e.data_file,
                  sequence_number: e.sequence_number,
                )
              else
                rewritten_entries << ManifestEntry.new(
                  status: ManifestEntryStatus::Existing,
                  snapshot_id: e.snapshot_id,
                  data_file: e.data_file,
                  sequence_number: e.sequence_number,
                )
              end
            end

            mf_spec = @metadata.partition_spec_by_id(pmf.partition_spec_id) || spec
            manifest_rel_path = "metadata/snap-#{snap_id}-m#{rewritten_idx}.avro"
            rewritten_idx += 1
            mf, manifest_avro = ManifestFile.build_avro(
              manifest_path: manifest_rel_path,
              iceberg_schema: cur_schema,
              partition_spec: mf_spec,
              sequence_number: new_seq,
              snapshot_id: snap_id,
              entries: rewritten_entries,
              content: pmf.content,
            )
            @store.put(resolve_path(manifest_rel_path), manifest_avro)
            new_manifests << mf
          else
            new_manifests << pmf
          end
        end

        manifest_list_rel_path = "metadata/snap-#{snap_id}-manifest-list.avro"
        mlist_avro = ManifestList.new(new_manifests).to_avro_ocf(
          snapshot_id: snap_id,
          parent_snapshot_id: parent_snap.snapshot_id,
          sequence_number: new_seq,
        )
        @store.put(resolve_path(manifest_list_rel_path), mlist_avro)

        deleted_records = to_delete.sum(&.record_count)
        prev_total_records = parent_snap.summary["total-records"]?.try(&.to_i64?) || 0_i64
        prev_total_files = parent_snap.summary["total-data-files"]?.try(&.to_i64?) || 0_i64

        summary = {
          "operation"          => "delete",
          "deleted-data-files" => to_delete.size.to_s,
          "deleted-records"    => deleted_records.to_s,
          "total-data-files"   => Math.max(0_i64, prev_total_files - to_delete.size.to_i64).to_s,
          "total-records"      => Math.max(0_i64, prev_total_records - deleted_records).to_s,
        }

        new_snap = IcebergSnapshot.new(
          snapshot_id: snap_id,
          parent_snapshot_id: parent_snap.snapshot_id,
          sequence_number: new_seq,
          timestamp_ms: snap_ts,
          manifest_list: manifest_list_rel_path,
          summary: summary,
          schema_id: @metadata.current_schema_id,
        )

        commit_snapshot(new_snap)
        new_snap
      end

      # Registers a position-delete or equality-delete `DataFile` in a new Iceberg v2
      # delete manifest (`content = 1`) and commits a new snapshot via OCC.
      def add_delete_file(
        delete_file : DataFile,
        timestamp_ms : Int64? = nil,
      ) : IcebergSnapshot
        if delete_file.data?
          raise ArgumentError.new("Expected a position-delete (content=1) or equality-delete (content=2) DataFile")
        end

        refresh
        cur_schema = @metadata.current_schema
        spec = @metadata.default_partition_spec
        new_seq = @metadata.last_sequence_number + 1_i64
        snap_ts = timestamp_ms || Time.utc.to_unix_ms
        snap_id = next_snapshot_id(snap_ts)
        parent_snap = @metadata.current_snapshot

        entry = ManifestEntry.new(
          status: ManifestEntryStatus::Added,
          snapshot_id: snap_id,
          data_file: delete_file,
          sequence_number: new_seq,
        )

        manifest_rel_path = "metadata/snap-#{snap_id}-d0.avro"
        mf, manifest_avro = ManifestFile.build_avro(
          manifest_path: manifest_rel_path,
          iceberg_schema: cur_schema,
          partition_spec: spec,
          sequence_number: new_seq,
          snapshot_id: snap_id,
          entries: [entry],
          content: ManifestFile::CONTENT_DELETES,
        )
        @store.put(resolve_path(manifest_rel_path), manifest_avro)

        manifests = parent_manifests(parent_snap)
        manifests << mf

        manifest_list_rel_path = "metadata/snap-#{snap_id}-manifest-list.avro"
        mlist_avro = ManifestList.new(manifests).to_avro_ocf(
          snapshot_id: snap_id,
          parent_snapshot_id: parent_snap.try(&.snapshot_id),
          sequence_number: new_seq,
        )
        @store.put(resolve_path(manifest_list_rel_path), mlist_avro)
        @snapshot_files_mutex.write { @manifest_list_cache[{snap_id, manifest_list_rel_path}] = manifests }

        prev_total_deletes = parent_snap.try(&.summary["total-delete-files"]?.try(&.to_i64?)) || 0_i64
        summary = {
          "operation"              => "overwrite",
          "added-delete-files"     => "1",
          "added-position-deletes" => (delete_file.position_deletes? ? delete_file.record_count.to_s : "0"),
          "added-equality-deletes" => (delete_file.equality_deletes? ? delete_file.record_count.to_s : "0"),
          "total-delete-files"     => (prev_total_deletes + 1_i64).to_s,
        }

        new_snap = IcebergSnapshot.new(
          snapshot_id: snap_id,
          parent_snapshot_id: parent_snap.try(&.snapshot_id),
          sequence_number: new_seq,
          timestamp_ms: snap_ts,
          manifest_list: manifest_list_rel_path,
          summary: summary,
          schema_id: cur_schema.schema_id,
        )

        commit_snapshot(new_snap)
        new_snap
      end

      # Writes an Apache Iceberg v2 position-delete Parquet file (`file_path`, `pos`)
      # for the given `{data_file_path => [row_positions]}` mapping and commits a
      # delete manifest (`content = 1`) in a new snapshot.
      def write_position_deletes(
        deletes : Hash(String, Array(Int64)),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : IcebergSnapshot
        paths = [] of String
        positions = [] of Int64
        deletes.each do |fp, pos_list|
          pos_list.sort.each do |pos|
            paths << fp
            positions << pos
          end
        end
        if paths.empty?
          raise ArgumentError.new("Cannot write an empty position delete file")
        end

        pos_schema = Arrow::Schema.new([
          Arrow::Field.new("file_path", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("pos", Arrow::DataType.int64, nullable: false),
        ])
        batch = Arrow::RecordBatch.new(pos_schema, [
          Arrow::Utf8ViewArray.from_values(paths, pool: pool),
          Arrow::Int64Array.from_values(positions, pool: pool),
        ] of Arrow::ColumnArray)

        parquet_bytes = begin
          io = IO::Memory.new(4096)
          Arrow::Parquet::Writer.write_batches([batch], pos_schema, io, pool, options)
          io.to_slice.dup
        ensure
          batch.release
        end

        rel_path = "data/pos-delete-#{UUID.random}.parquet"
        @store.put(resolve_path(rel_path), parquet_bytes)

        df = DataFile.new(
          file_path: rel_path,
          record_count: paths.size.to_i64,
          file_size_in_bytes: parquet_bytes.size.to_i64,
          file_format: "PARQUET",
          content: DataFile::CONTENT_POSITION_DELETES,
        )
        add_delete_file(df, timestamp_ms: timestamp_ms)
      end

      # Evolves the table schema to `new_schema`, preserving existing column field IDs
      # and assigning new IDs to added columns, committing `v<N+1>.metadata.json` via OCC.
      def evolve_schema(new_schema : Arrow::Schema) : IcebergTableMetadata
        refresh
        cur_schema = @metadata.current_schema
        next_schema_id = (@metadata.schemas.max_of?(&.schema_id) || 0) + 1
        evolved, new_last_col_id = cur_schema.evolve(new_schema, next_schema_id, @metadata.last_column_id)

        schemas = @metadata.schemas.dup
        schemas << evolved

        updated = IcebergTableMetadata.new(
          table_uuid: @metadata.table_uuid,
          location: @metadata.location,
          schemas: schemas,
          current_schema_id: evolved.schema_id,
          partition_specs: @metadata.partition_specs.dup,
          default_spec_id: @metadata.default_spec_id,
          last_sequence_number: @metadata.last_sequence_number,
          last_updated_ms: Time.utc.to_unix_ms,
          last_column_id: new_last_col_id,
          last_partition_id: @metadata.last_partition_id,
          current_snapshot_id: @metadata.current_snapshot_id,
          snapshots: @metadata.snapshots.dup,
          format_version: 2,
          metadata_version: @metadata.metadata_version + 1,
          properties: @metadata.properties.dup,
        )

        IcebergTable.commit_metadata(@store, @table_path, updated)
        @metadata = updated
      end

      # Convenience wrapper over `#evolve_schema` that appends a single column.
      def add_column(
        name : String,
        data_type : Arrow::DataType,
        nullable : Bool = true,
        doc : String? = nil,
      ) : IcebergTableMetadata
        refresh
        cur_arrow = @metadata.current_schema.to_arrow_schema
        meta = doc ? {"doc" => doc} : nil
        fields = cur_arrow.fields.dup
        fields << Arrow::Field.new(name, data_type, nullable: nullable, metadata: meta)
        evolve_schema(Arrow::Schema.new(fields))
      end

      # Returns active data `DataFile`s for `snapshot_id` (or `as_of_timestamp_ms`, or
      # pinned/current snapshot) after applying partition pruning and min/max bounds pruning.
      def active_files(
        snapshot_id : Int64? = nil,
        predicates : Enumerable(FilePredicate | Arrow::Parquet::RowGroupPredicate) = [] of FilePredicate,
        as_of_timestamp_ms : Int64? = nil,
      ) : Array(DataFile)
        snap = snapshot(snapshot_id: snapshot_id, as_of_timestamp_ms: as_of_timestamp_ms)
        return [] of DataFile unless snap

        all_files, _ = load_files_for_snapshot(snap)
        pred_list = predicates.map do |p|
          p.is_a?(Arrow::Parquet::RowGroupPredicate) ? FilePredicate.from_parquet(p) : p
        end
        return all_files.dup if pred_list.empty?

        ischema = @metadata.schema_by_id(snap.schema_id) || @metadata.current_schema
        spec = @metadata.default_partition_spec
        all_files.reject { |df| FilePruner.can_prune?(df, ischema, spec, pred_list) }
      end

      # Returns active delete `DataFile`s (position & equality deletes) for the given
      # snapshot (or pinned/current snapshot).
      def active_delete_files(
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      ) : Array(DataFile)
        snap = snapshot(snapshot_id: snapshot_id, as_of_timestamp_ms: as_of_timestamp_ms)
        return [] of DataFile unless snap
        _, deletes = load_files_for_snapshot(snap)
        deletes.dup
      end

      # Builds a `ScanPlan` with file-level partition & min/max stats pruning applied.
      def plan_scan(
        projection : Array(Int32)? = nil,
        columns : Array(String)? = nil,
        predicates : Enumerable(FilePredicate | Arrow::Parquet::RowGroupPredicate) = [] of FilePredicate,
        limit : Int64? = nil,
      ) : ScanPlan
        unless @pinned_snapshot_id || @pinned_as_of_timestamp_ms
          refresh
        end

        snap = snapshot
        scan_schema = schema
        ischema = iceberg_schema
        spec = @metadata.default_partition_spec

        resolved_proj = if projection
                          projection
                        elsif cols = columns
                          cols.map { |c| scan_schema.index_of(c) }
                        else
                          nil
                        end

        pred_list = predicates.map do |p|
          p.is_a?(Arrow::Parquet::RowGroupPredicate) ? FilePredicate.from_parquet(p) : p
        end

        if snap
          all_data, all_deletes = load_files_for_snapshot(snap)
          kept = [] of DataFile
          pruned = 0
          all_data.each do |df|
            if !pred_list.empty? && FilePruner.can_prune?(df, ischema, spec, pred_list)
              pruned += 1
            else
              kept << df
            end
          end
          ScanPlan.new(
            @store,
            @table_path,
            snap.snapshot_id,
            scan_schema,
            kept,
            all_deletes,
            pruned,
            resolved_proj,
            pred_list,
            limit,
            meta_cache: @parquet_meta_cache,
          )
        else
          ScanPlan.new(
            @store,
            @table_path,
            nil,
            scan_schema,
            [] of DataFile,
            [] of DataFile,
            0,
            resolved_proj,
            pred_list,
            limit,
            meta_cache: @parquet_meta_cache,
          )
        end
      end

      # Opens an `Arrow::BatchStream` scanning this Iceberg table with projection,
      # partition/stats/row-group pruning, position-delete application, and limit pushdown.
      def scan(
        projection : Array(Int32)? = nil,
        columns : Array(String)? = nil,
        predicates : Enumerable(FilePredicate | Arrow::Parquet::RowGroupPredicate) = [] of FilePredicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
      ) : Arrow::BatchStream
        plan_scan(projection: projection, columns: columns, predicates: predicates, limit: limit)
          .open_stream(pool: pool, cancellation: cancellation)
      end

      # Reads all matching rows as an `Array(Arrow::RecordBatch)`.
      # Caller owns the returned batches and must call `#release` on each.
      def read_batches(
        projection : Array(Int32)? = nil,
        columns : Array(String)? = nil,
        predicates : Enumerable(FilePredicate | Arrow::Parquet::RowGroupPredicate) = [] of FilePredicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
      ) : Array(Arrow::RecordBatch)
        scan(
          projection: projection,
          columns: columns,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cancellation: cancellation,
        ).collect_batches
      end

      protected def self.resolve_store_path(table_path : String, rel_path : String) : String
        clean = rel_path.lstrip('/')
        return clean if table_path.empty?
        prefix = "#{table_path}/"
        clean.starts_with?(prefix) ? clean : "#{prefix}#{clean}"
      end

      protected def self.metadata_file_path(table_path : String, version : Int32) : String
        resolve_store_path(table_path, "metadata/v#{version}.metadata.json")
      end

      protected def self.version_hint_path(table_path : String) : String
        resolve_store_path(table_path, "metadata/version-hint.text")
      end

      protected def self.extract_metadata_version(path : String) : Int32
        base = File.basename(path)
        if base =~ /\Av(\d+)\.metadata\.json\z/
          $1.to_i
        else
          1
        end
      end

      # Atomic OCC metadata commit using `put_if_absent` on `metadata/v<N>.metadata.json`.
      # Raises `ConflictError` if a concurrent writer already committed that version.
      protected def self.commit_metadata(
        store : ::ObjectStore,
        table_path : String,
        meta : IcebergTableMetadata,
      ) : Nil
        meta_path = metadata_file_path(table_path, meta.metadata_version)
        unless store.put_if_absent(meta_path, meta.to_json_string.to_slice)
          raise ConflictError.new(
            "OCC conflict committing Iceberg metadata version #{meta.metadata_version} at #{meta_path.inspect}",
            status_code: 409,
            error_type: "CommitFailedException",
          )
        end
        store.put(version_hint_path(table_path), meta.metadata_version.to_s.to_slice)
      end

      protected def self.load_latest_metadata(
        store : ::ObjectStore,
        table_path : String,
      ) : IcebergTableMetadata
        hint = version_hint_path(table_path)
        if raw_hint = store.get_if_exists(hint)
          ver_str = String.new(raw_hint).strip
          if ver = ver_str.to_i?
            mpath = metadata_file_path(table_path, ver)
            if raw_meta = store.get_if_exists(mpath)
              return IcebergTableMetadata.from_json_string(String.new(raw_meta), metadata_version: ver)
            end
          end
        end

        meta_prefix = resolve_store_path(table_path, "metadata/")
        entries = store.list(meta_prefix)
        if entries.empty?
          entries = store.list(resolve_store_path(table_path, "metadata"))
        end

        best_ver = -1
        entries.each do |entry|
          base = File.basename(entry)
          if base =~ /\Av(\d+)\.metadata\.json\z/
            v = $1.to_i
            best_ver = v if v > best_ver
          end
        end

        if best_ver < 0
          raise NotFoundError.new("Iceberg table metadata not found at #{table_path.inspect}", status_code: 404)
        end

        mpath = metadata_file_path(table_path, best_ver)
        IcebergTableMetadata.from_json_string(String.new(store.get(mpath)), metadata_version: best_ver)
      end

      private def resolve_path(rel_path : String) : String
        IcebergTable.resolve_store_path(@table_path, rel_path)
      end

      private def build_data_file_path(partition : Hash(String, String)) : String
        fname = "part-#{UUID.random}.parquet"
        return "data/#{fname}" if partition.empty?
        segments = partition.map { |k, v| "#{k}=#{v}" }.join('/')
        "data/#{segments}/#{fname}"
      end

      private def next_snapshot_id(ts_ms : Int64) : Int64
        max_existing = @metadata.snapshots.max_of?(&.snapshot_id) || 0_i64
        candidate = ts_ms > 0_i64 ? ts_ms : 1_i64
        candidate > max_existing ? candidate : (max_existing + 1_i64)
      end

      private def parent_manifests(parent_snap : IcebergSnapshot?) : Array(ManifestFile)
        return [] of ManifestFile unless parent_snap
        key = {parent_snap.snapshot_id, parent_snap.manifest_list}
        if cached = @snapshot_files_mutex.read { @manifest_list_cache[key]? }
          return cached.dup
        end
        raw = @store.get(resolve_path(parent_snap.manifest_list))
        parsed = ManifestList.parse(raw).manifests
        @snapshot_files_mutex.write { @manifest_list_cache[key] = parsed }
        parsed.dup
      end

      private def load_files_for_snapshot(snap : IcebergSnapshot) : {Array(DataFile), Array(DataFile)}
        cache_key = {snap.snapshot_id, snap.manifest_list}
        cached = @snapshot_files_mutex.read do
          if (d = @snapshot_data_cache[cache_key]?) && (del = @snapshot_delete_cache[cache_key]?)
            {d, del}
          else
            nil
          end
        end
        return cached if cached

        raw_list = @store.get(resolve_path(snap.manifest_list))
        mlist = ManifestList.parse(raw_list)
        snap_schema = @metadata.schema_by_id(snap.schema_id) || @metadata.current_schema

        active_data = Hash(String, DataFile).new(initial_capacity: mlist.manifests.size)
        active_deletes = Hash(String, DataFile).new
        read_buf = Bytes.empty

        mlist.manifests.each do |mf|
          raw_manifest, read_buf = read_small_file_into(resolve_path(mf.manifest_path), read_buf)
          entries = ManifestFile.parse_entries(raw_manifest, snap_schema)
          entries.each do |entry|
            target = (mf.deletes? || !entry.data_file.data?) ? active_deletes : active_data
            case entry.status
            when .added?, .existing?
              target[entry.data_file.file_path] = entry.data_file
            when .deleted?
              target.delete(entry.data_file.file_path)
            end
          end
        end

        data_files = active_data.values
        delete_files = active_deletes.values
        @snapshot_files_mutex.write do
          @snapshot_data_cache[cache_key] = data_files
          @snapshot_delete_cache[cache_key] = delete_files
        end
        {data_files, delete_files}
      end

      private def read_small_file_into(full_path : String, buf : Bytes) : {Bytes, Bytes}
        {% if flag?(:unix) %}
          if (ls = @store).is_a?(::ObjectStore::LocalObjectStore) && !ls.io_pool_active?
            fs_path = ls.resolve(full_path)
            fd = LibC.open(fs_path, LibC::O_RDONLY)
            if fd < 0
              if Errno.value == Errno::ENOENT
                raise ::ObjectStore::NotFoundError.new("Object not found in LocalObjectStore: #{full_path.inspect}")
              end
              raise File::Error.from_errno("Error opening file", file: fs_path)
            end
            begin
              if LibC.fstat(fd, out st) != 0
                raise File::Error.from_errno("Error stating file", file: fs_path)
              end
              sz = st.st_size.to_i32
              return {Bytes.empty, buf} if sz <= 0
              if buf.size < sz
                buf = Bytes.new(Math.max(sz, Math.max(8192, buf.size * 2)))
              end
              ptr = buf.to_unsafe
              total = 0
              while total < sz
                n = LibC.read(fd, (ptr + total).as(Void*), (sz - total).to_u64)
                if n < 0
                  next if Errno.value == Errno::EINTR
                  raise File::Error.from_errno("Error reading file", file: fs_path)
                end
                break if n == 0
                total += n.to_i32
              end
              return {buf[0, total], buf}
            ensure
              LibC.close(fd)
            end
          end
        {% end %}
        {@store.get(full_path), buf}
      end

      private def commit_snapshot(snap : IcebergSnapshot) : Nil
        snaps = @metadata.snapshots.dup
        snaps << snap

        updated = IcebergTableMetadata.new(
          table_uuid: @metadata.table_uuid,
          location: @metadata.location,
          schemas: @metadata.schemas.dup,
          current_schema_id: @metadata.current_schema_id,
          partition_specs: @metadata.partition_specs.dup,
          default_spec_id: @metadata.default_spec_id,
          last_sequence_number: snap.sequence_number,
          last_updated_ms: snap.timestamp_ms,
          last_column_id: @metadata.last_column_id,
          last_partition_id: @metadata.last_partition_id,
          current_snapshot_id: snap.snapshot_id,
          snapshots: snaps,
          format_version: 2,
          metadata_version: @metadata.metadata_version + 1,
          properties: @metadata.properties.dup,
        )

        IcebergTable.commit_metadata(@store, @table_path, updated)
        @metadata = updated
      end
    end
  end
end
