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
    # Cached Parquet file metadata entry reused across Iceberg table scans.
    alias CachedParquetMeta = Arrow::Dataset::CachedParquetMeta

    # Thread-safe cache of parsed Parquet metadata shared across Iceberg scans.
    alias ParquetMetaCache = Arrow::Dataset::ParquetMetaCache

    # :nodoc:
    alias ScanScratch = Arrow::Dataset::ScanScratch
    # :nodoc:
    alias ParquetScratchPool = Arrow::Dataset::ParquetScratchPool
    # :nodoc:
    alias FastParquetIO = Arrow::Dataset::FastParquetIO
    {% if flag?(:execution_context) %}
      # :nodoc:
      alias ParallelScanContext = Arrow::Dataset::ParallelScanContext
    {% end %}
    # :nodoc:
    alias EmptyBatchStream = Arrow::EmptyBatchStream
    # :nodoc:
    alias DirectIcebergStream = Arrow::Dataset::DirectParquetStream
    {% if flag?(:execution_context) %}
      # :nodoc:
      alias ParallelIcebergStream = Arrow::Dataset::ParallelParquetStream
    {% end %}

    # Planned scan over an Apache Iceberg v2 snapshot's pruned Parquet data files
    # and active delete files, executable directly as an `Arrow::BatchStream`.
    #
    # ```
    # plan = table.plan_scan(
    #   columns: ["id", "amount"],
    #   predicates: [Arrow::Predicate.gt("amount", 15.0)],
    # )
    # puts plan.describe
    # batches = plan.read_batches(pool: pool)
    # batches.each(&.release)
    # ```
    class ScanPlan
      include Arrow::Dataset::ScanPlan

      # Backing `::ObjectStore` used to read Parquet data and delete files.
      getter store : ::ObjectStore

      # Root path of the Iceberg table in `#store`.
      getter table_path : String

      # Snapshot ID targeted by this scan plan, or `nil` if the table has no snapshots.
      getter snapshot_id : Int64?

      # Unprojected `Arrow::Schema` of the scanned snapshot.
      getter full_schema : Arrow::Schema

      # Output `Arrow::Schema` produced by this scan plan (after applying `#projection`).
      getter schema : Arrow::Schema

      # Surviving Parquet data files after partition and column-bounds pruning.
      getter active_files : Array(DataFile)

      # Active delete files (position and equality deletes) applicable to the snapshot.
      getter delete_files : Array(DataFile)

      # Number of data files skipped by partition or min/max bounds pruning.
      getter pruned_files : Int32

      # Optional zero-based column projection indices into `#full_schema`.
      getter projection : Array(Int32)?

      # Normalized predicates pushed down to Parquet row-group and batch filtering.
      getter predicates : Array(FilePredicate)

      # Optional maximum row count to emit across the scan.
      getter limit : Int64?

      # Optional `Arrow::Stats::ReadMetrics` collector attached to this scan plan.
      getter metrics : Arrow::Stats::ReadMetrics?

      @meta_cache : ParquetMetaCache?
      @bloom_cache : Arrow::Stats::BloomFilterCache?

      # Creates a new `ScanPlan` over `active_files` and `delete_files`.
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
        @metrics : Arrow::Stats::ReadMetrics? = nil,
        @bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      )
        @predicates = Arrow::Predicate.normalize_for_schema(predicates.to_a, @full_schema)
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      # Returns `#predicates` typed as `Array(Arrow::Parquet::RowGroupPredicate)` for Parquet pushdown.
      def parquet_predicates : Array(Arrow::Parquet::RowGroupPredicate)
        @predicates
      end

      # Returns the number of surviving data files scheduled for scanning.
      def file_count : Int32
        @active_files.size
      end

      # Opens a streaming `Arrow::BatchStream` executing this scan plan via
      # `Arrow::Dataset::ParquetScanPlan` (`DirectParquetStream` / `ParallelParquetStream`).
      #
      # ```
      # stream = plan.open_stream(pool: pool)
      # begin
      #   while batch = stream.next_batch
      #     puts batch.row_count
      #     batch.release
      #   end
      # ensure
      #   stream.close
      # end
      # ```
      def open_stream(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : Arrow::BatchStream
        eff_metrics = metrics || @metrics
        eff_bloom = bloom_cache || @bloom_cache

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
          bloom_cache: eff_bloom,
          metrics: eff_metrics,
          delete_mode: Arrow::Dataset::DeleteMode::SelectionVector,
          label: "IcebergScan",
        ).open_stream(
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          metrics: eff_metrics,
          bloom_cache: eff_bloom,
        )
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
    #
    # Implements `Arrow::Dataset::WritableTable` and `Arrow::Dataset::VersionedTable`,
    # supporting ACID OCC snapshot commits, data & position-delete file tracking,
    # Avro manifests via `Arrow::Avro`, schema evolution (`#evolve_schema`,
    # `#add_column`), partition & min/max stats pruning with `Arrow::Predicate`,
    # time-travel queries (`#at_snapshot`, `#as_of`, `#snapshot_history`, `#refresh`),
    # and zero-copy `Arrow::BatchStream` scans.
    #
    # ```
    # table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/orders", schema)
    #
    # # #append returns Int64 snapshot ID (WritableTable); #append_snapshot returns IcebergSnapshot
    # snap_id = table.append([batch], pool: pool)
    # table.add_column("tier", Arrow::DataType.utf8_view, nullable: true)
    #
    # batches = table.read_batches(
    #   columns: ["id", "amount", "tier"],
    #   predicates: [Arrow::Predicate.gt("amount", 10.0)],
    #   pool: pool,
    # )
    # batches.each(&.release)
    # historical = table.at_snapshot(snap_id)
    # ```
    class IcebergTable
      include Arrow::Dataset::WritableTable
      include Arrow::Dataset::VersionedTable

      # Backing `::ObjectStore` where table metadata, manifests, and Parquet files reside.
      getter store : ::ObjectStore

      # Normalized root path of the table within `#store`.
      getter table_path : String

      # Currently loaded `IcebergTableMetadata` snapshot of the table.
      getter metadata : IcebergTableMetadata

      # Explicit snapshot ID this table view is pinned to for time-travel reads, or `nil`.
      getter pinned_snapshot_id : Int64?

      # Explicit Unix epoch timestamp (ms) this table view is pinned to via `#as_of`, or `nil`.
      getter pinned_as_of_timestamp_ms : Int64?

      # Shared `ParquetMetaCache` reused across scans and time-travel views of this table.
      getter parquet_meta_cache : ParquetMetaCache

      @snapshot_files_mutex : Sync::RWLock
      @snapshot_data_cache : Hash({Int64, String}, Array(DataFile))
      @snapshot_delete_cache : Hash({Int64, String}, Array(DataFile))
      @manifest_list_cache : Hash({Int64, String}, Array(ManifestFile))

      # Creates a new Apache Iceberg v2 table at `table_path` and commits
      # `metadata/v1.metadata.json` atomically via `put_if_absent`.
      #
      # ```
      # spec = Arrow::Iceberg::IcebergPartitionSpec.identity(schema, ["region"])
      # table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/events", schema, partition_spec: spec)
      # ```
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

      # Opens an existing Apache Iceberg v2 table at `table_path`, optionally
      # pinned to `snapshot_id` or `as_of_timestamp_ms` for time-travel reads.
      #
      # ```
      # latest = Arrow::Iceberg::IcebergTable.open(store, "warehouse/events")
      # pinned = Arrow::Iceberg::IcebergTable.open(store, "warehouse/events", snapshot_id: snap_id)
      # ```
      def self.open(
        store : ::ObjectStore,
        table_path : String,
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      ) : IcebergTable
        clean_path = table_path.rstrip('/')
        meta = load_latest_metadata(store, clean_path)
        resolved_sid = snapshot_id || (as_of_timestamp_ms ? meta.snapshot_as_of(as_of_timestamp_ms).try(&.snapshot_id) : nil)
        new(store, clean_path, meta, resolved_sid, as_of_timestamp_ms)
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
        resolved_sid = snapshot_id || (as_of_timestamp_ms ? meta.snapshot_as_of(as_of_timestamp_ms).try(&.snapshot_id) : nil)
        new(store, clean_path, meta, resolved_sid, as_of_timestamp_ms)
      end

      # Opens an existing Apache Iceberg v2 table at `table_path` in `store`,
      # optionally pinned to `snapshot_id` or `as_of_timestamp_ms` for time-travel reads.
      #
      # ```
      # table = Arrow::Iceberg::IcebergTable.new(store, "warehouse/orders")
      # ```
      def initialize(
        @store : ::ObjectStore,
        table_path : String,
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      )
        @table_path = table_path.rstrip('/')
        @metadata = IcebergTable.load_latest_metadata(@store, @table_path)
        @pinned_snapshot_id = snapshot_id || (as_of_timestamp_ms ? @metadata.snapshot_as_of(as_of_timestamp_ms).try(&.snapshot_id) : nil)
        @pinned_as_of_timestamp_ms = as_of_timestamp_ms
        @snapshot_files_mutex = Sync::RWLock.new
        @snapshot_data_cache = Hash({Int64, String}, Array(DataFile)).new
        @snapshot_delete_cache = Hash({Int64, String}, Array(DataFile)).new
        @manifest_list_cache = Hash({Int64, String}, Array(ManifestFile)).new
        @parquet_meta_cache = ParquetMetaCache.new
      end

      protected def initialize(
        @store : ::ObjectStore,
        @table_path : String,
        @metadata : IcebergTableMetadata,
        @pinned_snapshot_id : Int64?,
        @pinned_as_of_timestamp_ms : Int64?,
        @snapshot_files_mutex : Sync::RWLock = Sync::RWLock.new,
        @snapshot_data_cache : Hash({Int64, String}, Array(DataFile)) = Hash({Int64, String}, Array(DataFile)).new,
        @snapshot_delete_cache : Hash({Int64, String}, Array(DataFile)) = Hash({Int64, String}, Array(DataFile)).new,
        @manifest_list_cache : Hash({Int64, String}, Array(ManifestFile)) = Hash({Int64, String}, Array(ManifestFile)).new,
        @parquet_meta_cache : ParquetMetaCache = ParquetMetaCache.new,
      )
      end

      def pinned? : Bool
        !@pinned_snapshot_id.nil? || !@pinned_as_of_timestamp_ms.nil?
      end

      def current_snapshot_id : Int64?
        snapshot.try(&.snapshot_id)
      end

      # Returns a time-travel view pinned to `snapshot_id`, sharing all table caches.
      #
      # ```
      # historical = table.at_snapshot(first_snap_id)
      # batches = historical.read_batches(pool: pool)
      # batches.each(&.release)
      # ```
      def at_snapshot(snapshot_id : Int64) : self
        IcebergTable.new(
          @store,
          @table_path,
          @metadata,
          snapshot_id,
          nil,
          @snapshot_files_mutex,
          @snapshot_data_cache,
          @snapshot_delete_cache,
          @manifest_list_cache,
          @parquet_meta_cache,
        )
      end

      # Returns a time-travel view pinned to the latest snapshot at or before `timestamp_ms`,
      # sharing all table caches.
      def as_of(timestamp_ms : Int64) : self
        resolved_sid = @metadata.snapshot_as_of(timestamp_ms).try(&.snapshot_id)
        IcebergTable.new(
          @store,
          @table_path,
          @metadata,
          resolved_sid,
          timestamp_ms,
          @snapshot_files_mutex,
          @snapshot_data_cache,
          @snapshot_delete_cache,
          @manifest_list_cache,
          @parquet_meta_cache,
        )
      end

      # Returns chronological snapshot descriptors (`Arrow::Dataset::SnapshotInfo`)
      # for `Arrow::Dataset::VersionedTable#snapshot_history`.
      def snapshot_history : Array(Arrow::Dataset::SnapshotInfo)
        @metadata.snapshots.map do |s|
          Arrow::Dataset::SnapshotInfo.new(
            id: s.snapshot_id,
            timestamp_ms: s.timestamp_ms,
            parent_id: s.parent_snapshot_id,
            operation: s.summary["operation"]?,
          )
        end
      end

      # Reloads the latest `IcebergTableMetadata` from the underlying `ObjectStore`.
      # Skips re-parsing the immutable metadata JSON when `version-hint.text` still
      # points to the currently loaded metadata version (unless `force: true`).
      def refresh(force : Bool = false) : IcebergTableMetadata
        unless force
          hint = IcebergTable.version_hint_path(@table_path)
          if raw_hint = @store.get_if_exists(hint)
            if ver = String.new(raw_hint).strip.to_i?
              return @metadata if ver == @metadata.metadata_version
            end
          end
        end
        @metadata = IcebergTable.load_latest_metadata(@store, @table_path, bypass_hint: force)
        @metadata
      end

      def schema : Arrow::Schema
        if pinned?
          if snap = snapshot(@pinned_snapshot_id, @pinned_as_of_timestamp_ms)
            if ischema = @metadata.schema_by_id(snap.schema_id)
              return ischema.to_arrow_schema
            end
          end
        end
        @metadata.current_schema.to_arrow_schema
      end

      # Returns the active `IcebergSchema` for the pinned snapshot (if time-traveling)
      # or the table's current schema.
      def iceberg_schema : IcebergSchema
        if pinned?
          if snap = snapshot(@pinned_snapshot_id, @pinned_as_of_timestamp_ms)
            if ischema = @metadata.schema_by_id(snap.schema_id)
              return ischema
            end
          end
        end
        @metadata.current_schema
      end

      # Returns all retained `IcebergSnapshot`s recorded in `#metadata`.
      def snapshots : Array(IcebergSnapshot)
        @metadata.snapshots
      end

      # Resolves the `IcebergSnapshot` for an explicit `snapshot_id` or `as_of_timestamp_ms`,
      # falling back to this table's pinned snapshot or the current head snapshot.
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
      # (`put_if_absent` with `Arrow::Dataset::OCC.retry`), and updates
      # `metadata/version-hint.text`. Does not consume ownership of `batches`.
      #
      # Conforms to `Arrow::Dataset::WritableTable#append`, returning the committed
      # snapshot ID (`Int64`). Call `#append_snapshot` to obtain the full `IcebergSnapshot`.
      def append(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        partition_values : Hash(String, String) = {} of String => String,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        max_retries : Int32 = 5,
      ) : Int64
        append_snapshot(
          batches,
          pool: pool,
          partition_values: partition_values,
          timestamp_ms: timestamp_ms,
          options: options,
          max_retries: max_retries,
        ).snapshot_id
      end

      # Writes `batches` to a Parquet data file, computes Iceberg column bounds,
      # commits a new Avro manifest + manifest list + `v<N+1>.metadata.json` via OCC
      # (`put_if_absent` with `Arrow::Dataset::OCC.retry`), and returns the full
      # committed `IcebergSnapshot`.
      #
      # See `#append` for the `Arrow::Dataset::WritableTable` overload returning
      # only the snapshot ID (`Int64`).
      def append_snapshot(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        partition_values : Hash(String, String) = {} of String => String,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        max_retries : Int32 = 5,
      ) : IcebergSnapshot
        ensure_writable!
        refresh
        data_file = IcebergTable.stage_data_file(
          @store,
          @table_path,
          @metadata,
          batches,
          pool: pool,
          partition_values: partition_values,
          options: options,
        )

        Arrow::Dataset::OCC.retry(max_retries: max_retries) do |attempt|
          refresh(force: true) if attempt > 0
          p_manifests = parent_manifests(@metadata.current_snapshot)
          new_snap, manifests = IcebergTable.stage_append_snapshot(
            @store,
            @table_path,
            @metadata,
            data_file,
            p_manifests,
            timestamp_ms: timestamp_ms,
          )
          commit_snapshot(new_snap)
          @snapshot_files_mutex.write { @manifest_list_cache[{new_snap.snapshot_id, new_snap.manifest_list}] = manifests }
          new_snap
        end
      end

      # Commits an ACID delete manifest rewrite marking `file_paths` as `Deleted`
      # in a new snapshot while leaving all historical snapshots intact for time-travel.
      def delete_files(
        file_paths : Array(String),
        timestamp_ms : Int64? = nil,
        max_retries : Int32 = 5,
      ) : IcebergSnapshot
        ensure_writable!
        targets = file_paths.to_set

        Arrow::Dataset::OCC.retry(max_retries: max_retries) do |attempt|
          refresh(force: attempt > 0)
          parent_snap = @metadata.current_snapshot || raise Arrow::Error.new("Cannot delete files from Iceberg table #{@table_path.inspect} with no snapshots")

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
          snap_id = IcebergTable.next_snapshot_id(@metadata, snap_ts)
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
          @snapshot_files_mutex.write { @manifest_list_cache[{snap_id, manifest_list_rel_path}] = new_manifests }
          new_snap
        end
      end

      # Registers a position-delete or equality-delete `DataFile` in a new Iceberg v2
      # delete manifest (`content = 1`) and commits a new snapshot via OCC.
      def add_delete_file(
        delete_file : DataFile,
        timestamp_ms : Int64? = nil,
        max_retries : Int32 = 5,
      ) : IcebergSnapshot
        ensure_writable!
        if delete_file.data?
          raise ArgumentError.new("Expected a position-delete (content=1) or equality-delete (content=2) DataFile")
        end

        Arrow::Dataset::OCC.retry(max_retries: max_retries) do |attempt|
          refresh(force: attempt > 0)
          cur_schema = @metadata.current_schema
          spec = @metadata.default_partition_spec
          new_seq = @metadata.last_sequence_number + 1_i64
          snap_ts = timestamp_ms || Time.utc.to_unix_ms
          snap_id = IcebergTable.next_snapshot_id(@metadata, snap_ts)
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
          @snapshot_files_mutex.write { @manifest_list_cache[{snap_id, manifest_list_rel_path}] = manifests }
          new_snap
        end
      end

      # Writes an Apache Iceberg v2 position-delete Parquet file (`file_path`, `pos`)
      # for the given `{data_file_path => [row_positions]}` mapping and commits a
      # delete manifest (`content = 1`) in a new snapshot.
      #
      # ```
      # data_path = table.active_files.first.file_path
      # table.write_position_deletes({data_path => [0_i64, 2_i64]}, pool: pool)
      # ```
      def write_position_deletes(
        deletes : Hash(String, Array(Int64)),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        max_retries : Int32 = 5,
      ) : IcebergSnapshot
        ensure_writable!
        rel_path = "data/pos-delete-#{UUID.random}.parquet"
        written_bytes, deleted_rows = Arrow::Dataset::PositionalDeletes.write_parquet_delete_file(
          @store,
          resolve_path(rel_path),
          deletes,
          pool: pool,
          options: options,
        )

        df = DataFile.new(
          file_path: rel_path,
          record_count: deleted_rows,
          file_size_in_bytes: written_bytes,
          file_format: "PARQUET",
          content: DataFile::CONTENT_POSITION_DELETES,
        )
        add_delete_file(df, timestamp_ms: timestamp_ms, max_retries: max_retries)
      end

      # Evolves the table schema to `new_schema`, preserving existing column field IDs
      # and assigning new IDs to added columns, committing `v<N+1>.metadata.json` via OCC.
      #
      # ```
      # new_schema = Arrow::Schema.new(table.schema.fields + [
      #   Arrow::Field.new("notes", Arrow::DataType.utf8_view, nullable: true),
      # ])
      # table.evolve_schema(new_schema)
      # ```
      def evolve_schema(
        new_schema : Arrow::Schema,
        max_retries : Int32 = 5,
      ) : IcebergTableMetadata
        ensure_writable!
        Arrow::Dataset::OCC.retry(max_retries: max_retries) do |attempt|
          refresh(force: attempt > 0)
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
      end

      # Convenience wrapper over `#evolve_schema` that appends a single column.
      def add_column(
        name : String,
        data_type : Arrow::DataType,
        nullable : Bool = true,
        doc : String? = nil,
        max_retries : Int32 = 5,
      ) : IcebergTableMetadata
        ensure_writable!
        Arrow::Dataset::OCC.retry(max_retries: max_retries) do |attempt|
          refresh(force: attempt > 0)
          cur_arrow = @metadata.current_schema.to_arrow_schema
          meta = doc ? {"doc" => doc} : nil
          fields = cur_arrow.fields.dup
          fields << Arrow::Field.new(name, data_type, nullable: nullable, metadata: meta)
          evolve_schema(Arrow::Schema.new(fields), max_retries: 0)
        end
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
        norm_preds = Arrow::Predicate.normalize_for_schema(pred_list, ischema.to_arrow_schema)
        spec = @metadata.default_partition_spec
        all_files.reject { |df| FilePruner.can_prune?(df, ischema, spec, norm_preds) }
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
      #
      # ```
      # plan = table.plan_scan(
      #   columns: ["id", "amount"],
      #   predicates: [Arrow::Predicate.gt("amount", 10.0)],
      #   limit: 100_i64,
      # )
      # puts plan.describe
      # ```
      def plan_scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : ScanPlan
        refresh unless pinned?

        snap = snapshot
        scan_schema = schema
        ischema = iceberg_schema
        spec = @metadata.default_partition_spec

        resolved_proj = resolve_projection(projection, columns)
        norm_preds = Arrow::Predicate.normalize_for_schema(predicates, scan_schema)

        if snap
          all_data, all_deletes = load_files_for_snapshot(snap)
          metrics.try(&.record_files_total(all_data.size))
          kept = [] of DataFile
          pruned = 0
          all_data.each do |df|
            if !norm_preds.empty? && FilePruner.can_prune?(df, ischema, spec, norm_preds)
              pruned += 1
            else
              kept << df
            end
          end
          metrics.try(&.record_files_pruned(pruned)) if pruned > 0
          ScanPlan.new(
            @store,
            @table_path,
            snap.snapshot_id,
            scan_schema,
            kept,
            all_deletes,
            pruned,
            resolved_proj,
            norm_preds,
            limit,
            meta_cache: @parquet_meta_cache,
            metrics: metrics,
            bloom_cache: bloom_cache,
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
            norm_preds,
            limit,
            meta_cache: @parquet_meta_cache,
            metrics: metrics,
            bloom_cache: bloom_cache,
          )
        end
      end

      # Builds a `ScanPlan` from any `Enumerable(Arrow::Predicate)` with file-level
      # partition and min/max stats pruning applied.
      def plan_scan(
        projection : Array(Int32)? = nil,
        *,
        predicates : Enumerable(Arrow::Predicate),
        limit : Int64? = nil,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : ScanPlan
        plan_scan(
          projection: projection,
          predicates: predicates.to_a,
          limit: limit,
          columns: columns,
          metrics: metrics,
          bloom_cache: bloom_cache,
        )
      end

      # Shared Parquet data-file writer + Iceberg bounds collector used by both
      # `IcebergTable#append_snapshot` and `RestClient#append_batches`.
      protected def self.stage_data_file(
        store : ::ObjectStore,
        table_path : String,
        meta : IcebergTableMetadata,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        partition_values : Hash(String, String) = {} of String => String,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : DataFile
        cur_schema = meta.current_schema
        spec = meta.default_partition_spec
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
        rel_data_path = build_data_file_path(part_tuple)
        written_bytes = Arrow::Dataset::ParquetIO.write_batches(
          store,
          resolve_store_path(table_path, rel_data_path),
          write_schema,
          batches,
          pool: pool,
          options: options,
        )

        DataFile.new(
          file_path: rel_data_path,
          record_count: stats.record_count,
          file_size_in_bytes: written_bytes,
          file_format: "PARQUET",
          partition: part_tuple,
          lower_bounds: stats.lower_bounds,
          upper_bounds: stats.upper_bounds,
          null_value_counts: stats.null_value_counts,
        )
      end

      # Shared manifest + manifest-list + `IcebergSnapshot` stager used by both
      # `IcebergTable#append_snapshot` and `RestClient#append_batches`.
      protected def self.stage_append_snapshot(
        store : ::ObjectStore,
        table_path : String,
        meta : IcebergTableMetadata,
        data_file : DataFile,
        parent_manifests : Array(ManifestFile),
        timestamp_ms : Int64? = nil,
      ) : {IcebergSnapshot, Array(ManifestFile)}
        cur_schema = meta.current_schema
        spec = meta.default_partition_spec
        new_seq = meta.last_sequence_number + 1_i64
        snap_ts = timestamp_ms || Time.utc.to_unix_ms
        snap_id = next_snapshot_id(meta, snap_ts)
        parent_snap = meta.current_snapshot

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
        store.put(resolve_store_path(table_path, manifest_rel_path), manifest_avro)

        manifests = parent_manifests.dup
        manifests << mf

        manifest_list_rel_path = "metadata/snap-#{snap_id}-manifest-list.avro"
        mlist_avro = ManifestList.new(manifests).to_avro_ocf(
          snapshot_id: snap_id,
          parent_snapshot_id: parent_snap.try(&.snapshot_id),
          sequence_number: new_seq,
        )
        store.put(resolve_store_path(table_path, manifest_list_rel_path), mlist_avro)

        prev_total_records = parent_snap.try(&.summary["total-records"]?.try(&.to_i64?)) || 0_i64
        prev_total_files = parent_snap.try(&.summary["total-data-files"]?.try(&.to_i64?)) || 0_i64
        summary = {
          "operation"        => "append",
          "added-data-files" => "1",
          "added-records"    => data_file.record_count.to_s,
          "total-data-files" => (prev_total_files + 1_i64).to_s,
          "total-records"    => (prev_total_records + data_file.record_count).to_s,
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
        {new_snap, manifests}
      end

      protected def self.build_data_file_path(partition : Hash(String, String)) : String
        fname = "part-#{UUID.random}.parquet"
        prefix = Arrow::Dataset::StorePaths.hive_partition_prefix(partition)
        Arrow::Dataset::StorePaths.join("data", prefix, fname)
      end

      @@last_snapshot_id = Atomic(Int64).new(0_i64)

      protected def self.next_snapshot_id(meta : IcebergTableMetadata, ts_ms : Int64) : Int64
        max_existing = meta.snapshots.max_of?(&.snapshot_id) || 0_i64
        floor_id = ts_ms > 0_i64 ? ts_ms : 1_i64
        loop do
          prev = @@last_snapshot_id.get(:relaxed)
          min_next = Math.max(max_existing, prev) + 1_i64
          candidate = floor_id >= min_next ? floor_id : min_next
          _, swapped = @@last_snapshot_id.compare_and_set(prev, candidate)
          return candidate if swapped
        end
      end

      protected def self.resolve_store_path(table_path : String, rel_path : String) : String
        Arrow::Dataset::StorePaths.resolve(table_path, rel_path)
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
        bypass_hint : Bool = false,
      ) : IcebergTableMetadata
        unless bypass_hint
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

      private def ensure_writable! : Nil
        if sid = @pinned_snapshot_id
          raise Error.new("Cannot mutate time-travel pinned Iceberg table #{@table_path.inspect} at snapshot #{sid}")
        elsif ts = @pinned_as_of_timestamp_ms
          raise Error.new("Cannot mutate time-travel pinned Iceberg table #{@table_path.inspect} as_of #{ts}")
        end
      end

      private def resolve_path(rel_path : String) : String
        IcebergTable.resolve_store_path(@table_path, rel_path)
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
          raw_manifest, read_buf = Arrow::Dataset::FastParquetIO.read_small_file_into(
            @store,
            resolve_path(mf.manifest_path),
            read_buf,
          )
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
