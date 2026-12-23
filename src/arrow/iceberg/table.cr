require "sync"
require "uuid"
require "arrow-array"
require "arrow-predicate"
require "arrow-stats"
require "arrow-parquet"
require "arrow-dataset"
require "object-store"
require "./errors"
require "./schema"
require "./manifest"
require "./metadata"
require "./pruning"

module Arrow
  module Iceberg
    # Backwards-compatible aliases to shared `Arrow::Dataset` Parquet scan runtime.
    alias CachedParquetMeta = Arrow::Dataset::CachedParquetMeta
    alias ParquetMetaCache = Arrow::Dataset::ParquetMetaCache
    alias ScanScratch = Arrow::Dataset::ScanScratch
    alias ParquetScratchPool = Arrow::Dataset::ParquetScratchPool
    alias FastParquetIO = Arrow::Dataset::FastParquetIO
    {% if flag?(:execution_context) %}
      alias ParallelScanContext = Arrow::Dataset::ParallelScanContext
    {% end %}
    alias EmptyBatchStream = Arrow::EmptyBatchStream
    alias DirectIcebergStream = Arrow::Dataset::DirectParquetStream
    {% if flag?(:execution_context) %}
      alias ParallelIcebergStream = Arrow::Dataset::ParallelParquetStream
    {% end %}

    # Planned scan over an Apache Iceberg v2 snapshot's pruned Parquet data files
    # and active delete files, executable directly as an `Arrow::BatchStream`.
    class ScanPlan
      include Arrow::Dataset::ScanPlan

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
        predicates : Enumerable(FilePredicate) = [] of FilePredicate,
        @limit : Int64? = nil,
        @meta_cache : ParquetMetaCache? = nil,
      )
        @predicates = predicates.to_a
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      def parquet_predicates : Array(Arrow::Parquet::RowGroupPredicate)
        @predicates
      end

      def file_count : Int32
        @active_files.size
      end

      # Opens a streaming `Arrow::BatchStream` executing this scan plan via
      # `Arrow::Dataset::ParquetScanPlan` (`DirectParquetStream` / `ParallelParquetStream`).
      def open_stream(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
      ) : Arrow::BatchStream
        if @active_files.empty? || ((lim = @limit) && lim <= 0_i64)
          return EmptyBatchStream.new(@schema)
        end

        pos_files = @delete_files.select(&.position_deletes?)
        pos_deletes : Hash(String, Array(Int64))? = if pos_files.empty?
          nil
        else
          del_paths = pos_files.map do |df|
            {IcebergTable.resolve_store_path(@table_path, df.file_path), df.file_size_in_bytes}
          end
          loaded = Arrow::Dataset::PositionalDeletes.load_parquet_delete_files(
            @store,
            del_paths,
            pool: pool,
            meta_cache: @meta_cache,
          )
          loaded.empty? ? nil : loaded
        end

        tasks = Array(Arrow::Dataset::ParquetFileTask).new(@active_files.size)
        @active_files.each do |df|
          full_path = IcebergTable.resolve_store_path(@table_path, df.file_path)
          file_deletes = if pd = pos_deletes
                           pd[df.file_path]? || pd[full_path]? || pd[::File.basename(df.file_path)]?
                         else
                           nil
                         end
          tasks << Arrow::Dataset::ParquetFileTask.new(
            path: full_path,
            size: df.file_size_in_bytes,
            row_count: df.record_count > 0_i64 ? df.record_count : nil,
            deleted_positions: file_deletes,
          )
        end

        Arrow::Dataset::ParquetScanPlan.new(
          store: @store,
          full_schema: @full_schema,
          files: tasks,
          pruned_files: @pruned_files,
          projection: @projection,
          predicates: @predicates,
          limit: @limit,
          meta_cache: @meta_cache,
          delete_mode: Arrow::Dataset::DeleteMode::SelectionVector,
          label: "IcebergScan",
        ).open_stream(pool: pool, cancellation: cancellation, parallel: parallel)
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
    end

    # Arrow-native Apache Iceberg v2 table backed by any `::ObjectStore`.
    # Supports ACID OCC snapshot commits, data & position-delete file tracking,
    # Avro manifests via `Arrow::Avro`, schema evolution, partition & min/max
    # stats pruning, time-travel queries, and zero-copy `Arrow::BatchStream` scans.
    class IcebergTable
      include Arrow::Dataset::WritableTable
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
      #
      # Conforms to `Arrow::Dataset::WritableTable#append`, returning the committed
      # snapshot ID (`Int64`). Call `#append_snapshot` or pass Iceberg keyword options
      # (`partition_values:`, `timestamp_ms:`, `options:`) to obtain the full `IcebergSnapshot`.
      def append(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Int64
        append_snapshot(batches, pool: pool).snapshot_id
      end

      def append(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        *,
        partition_values : Hash(String, String) = {} of String => String,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : IcebergSnapshot
        append_snapshot(
          batches,
          pool: pool,
          partition_values: partition_values,
          timestamp_ms: timestamp_ms,
          options: options,
        )
      end

      def append_snapshot(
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
            targets.includes?(::File.basename(df.file_path))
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
        predicates : Enumerable(FilePredicate) = [] of FilePredicate,
        as_of_timestamp_ms : Int64? = nil,
      ) : Array(DataFile)
        snap = snapshot(snapshot_id: snapshot_id, as_of_timestamp_ms: as_of_timestamp_ms)
        return [] of DataFile unless snap

        all_files, _ = load_files_for_snapshot(snap)
        pred_list = predicates.to_a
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
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        *,
        columns : Array(String)? = nil,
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

        if snap
          all_data, all_deletes = load_files_for_snapshot(snap)
          kept = [] of DataFile
          pruned = 0
          all_data.each do |df|
            if !predicates.empty? && FilePruner.can_prune?(df, ischema, spec, predicates)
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
            predicates,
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
            predicates,
            limit,
            meta_cache: @parquet_meta_cache,
          )
        end
      end

      def plan_scan(
        projection : Array(Int32)? = nil,
        *,
        predicates : Enumerable(Arrow::Predicate),
        limit : Int64? = nil,
        columns : Array(String)? = nil,
      ) : ScanPlan
        plan_scan(projection: projection, predicates: predicates.to_a, limit: limit, columns: columns)
      end

      # Opens an `Arrow::BatchStream` scanning this Iceberg table with projection,
      # partition/stats/row-group pruning, position-delete application, and limit pushdown.
      def scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        *,
        columns : Array(String)? = nil,
      ) : Arrow::BatchStream
        plan_scan(projection: projection, predicates: predicates, limit: limit, columns: columns)
          .open_stream(pool: pool, cancellation: cancellation, parallel: parallel)
      end

      def scan(
        projection : Array(Int32)? = nil,
        *,
        predicates : Enumerable(Arrow::Predicate),
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        columns : Array(String)? = nil,
      ) : Arrow::BatchStream
        scan(
          projection: projection,
          predicates: predicates.to_a,
          limit: limit,
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          columns: columns,
        )
      end

      # Reads all matching rows as an `Array(Arrow::RecordBatch)`.
      # Caller owns the returned batches and must call `#release` on each.
      def read_batches(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        *,
        columns : Array(String)? = nil,
      ) : Array(Arrow::RecordBatch)
        scan(
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          columns: columns,
        ).collect_batches
      end

      def read_batches(
        projection : Array(Int32)? = nil,
        *,
        predicates : Enumerable(Arrow::Predicate),
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        columns : Array(String)? = nil,
      ) : Array(Arrow::RecordBatch)
        read_batches(
          projection: projection,
          predicates: predicates.to_a,
          limit: limit,
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          columns: columns,
        )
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
        base = ::File.basename(path)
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
          base = ::File.basename(entry)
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
              raise ::File::Error.from_errno("Error opening file", file: fs_path)
            end
            begin
              if LibC.fstat(fd, out st) != 0
                raise ::File::Error.from_errno("Error stating file", file: fs_path)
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
                  raise ::File::Error.from_errno("Error reading file", file: fs_path)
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
