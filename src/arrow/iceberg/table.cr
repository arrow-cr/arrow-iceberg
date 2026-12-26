require "sync"
require "uuid"
require "compress/gzip"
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
require "./locations"
require "./file_schema"
require "./deletes"
require "./partitioning"
require "./literals"
require "./table_cache"
require "./scan_tasks"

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

    # Planned scan over an Apache Iceberg snapshot's pruned data files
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

      # Surviving data files after partition and column-bounds pruning.
      getter active_files : Array(DataFile)

      # Active delete files (position and equality deletes) applicable to the snapshot.
      getter delete_files : Array(DataFile)

      # Number of data files skipped by partition or min/max bounds pruning.
      getter pruned_files : Int32

      # Optional zero-based column projection indices into `#full_schema`, `nil` as well if
      # only parts of nested columns are read.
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
        @iceberg_schema : IcebergSchema? = nil,
        @table_metadata : IcebergTableMetadata? = nil,
        @file_reader : FileReader? = nil,
        metadata_columns : Array(String) = [] of String,
        @selected : IcebergSchema? = nil,
        @assigned_deletes : Hash({String, Int64?}, Array(DataFile))? = nil,
        @restricted : RestrictedView? = nil,
      )
        filterable = @iceberg_schema.try(&.filter_schema) || @full_schema
        @predicates = predicates.map { |predicate| Literals.normalize(predicate, filterable) }.to_a
        @metadata_fields = metadata_columns.map { |name| MetadataColumns.field(name) }
        @schema = if selected = @selected
                    selected.to_arrow_schema
                  elsif proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
        unless @metadata_fields.empty?
          @schema = Arrow::Schema.new(@schema.fields + @metadata_fields.map(&.to_arrow_field))
        end
      end

      @metadata_fields : Array(IcebergField)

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

        ischema = @iceberg_schema || IcebergSchema.from_arrow_schema(@full_schema)
        fields = @selected.try(&.fields) || @projection.try(&.map { |i| ischema.fields[i] }) || ischema.fields
        schema, limit = @schema, @limit
        if restricted = @restricted
          wanted = fields
          fields = restricted.read_fields(wanted)
          schema = Arrow::Schema.new((fields + @metadata_fields).map(&.to_arrow_field))
          limit = nil if restricted.condition
        end
        reader = @file_reader || FileReader.new(@store, Locations.new(@store, @table_path, @table_path), nil, @meta_cache || ParquetMetaCache.new)
        deletes = Boundary.guard("delete file") { DeleteIndex.new(reader, @delete_files, @table_metadata, pool, @limit ? nil : @active_files, @assigned_deletes) }

        # Predicates may refer to columns outside of the projection, which are not scanned;
        # those only prune whole files.
        scanned = @predicates.select(&.referenced_columns.all? { |name| schema.index_of?(name) })
        stream = Boundary.guard("data file") do
          reader.open(
            @active_files,
            fields + @metadata_fields,
            schema,
            pool,
            predicates: scanned,
            limit: limit,
            parallel: parallel,
            cancellation: cancellation,
            metrics: eff_metrics,
            bloom_cache: eff_bloom,
          ) { |file| deletes.positions(file) }
        end
        return stream unless restricted && wanted
        RestrictedStream.new(stream, restricted, fields, wanted, @schema, @limit, pool)
      end

      def describe(io : IO) : Nil
        snap_label = @snapshot_id ? @snapshot_id.to_s : "none"
        parts = ["IcebergScan: #{@table_path.inspect} snapshot=#{snap_label} files=#{@active_files.size}"]
        parts << "pruned_files=#{@pruned_files}" if @pruned_files > 0
        parts << "delete_files=#{@delete_files.size}" unless @delete_files.empty?
        if selected = @selected
          parts << "projection=[#{selected.to_arrow_schema.fields.join(", ")}]"
        elsif proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if lim = @limit
          parts << "limit=#{lim}"
        end
        parts << "restricted" if @restricted
        io << parts.join(' ')
      end

      def describe : String
        String.build { |io| describe(io) }
      end
    end

    # Arrow-native Apache Iceberg table (format versions 1 to 3) backed by any `::ObjectStore`.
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
      def parquet_meta_cache : ParquetMetaCache
        @cache.parquet
      end

      # Creates a new Apache Iceberg table at `table_path` and commits
      # `metadata/v1.metadata.json` atomically via `put_if_absent`.
      #
      # ```
      # spec = Arrow::Iceberg::IcebergPartitionSpec.identity(schema, ["region"])
      # table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/events", schema, partition_spec: spec)
      # ```
      #
      # `format_version` may be `1`, `2`, or `3`. Version 3 adds nanosecond timestamps,
      # deletion vectors, row lineage, and column defaults, but fewer readers support it.
      def self.create(
        store : ::ObjectStore,
        table_path : String,
        schema : Arrow::Schema,
        partition_spec : IcebergPartitionSpec? = nil,
        properties : Hash(String, String) = {} of String => String,
        location : String? = nil,
        format_version : Int32 = 2,
      ) : IcebergTable
        clean_path = table_path.rstrip('/')
        meta = initial_metadata(store, clean_path, schema, partition_spec, properties, location, format_version)
        commit_metadata(store, clean_path, meta)
        new(store, clean_path, meta, nil, nil)
      end

      # Metadata of a new table without data.
      protected def self.initial_metadata(
        store : ::ObjectStore,
        table_path : String,
        schema : Arrow::Schema,
        partition_spec : IcebergPartitionSpec?,
        properties : Hash(String, String),
        location : String?,
        format_version : Int32,
      ) : IcebergTableMetadata
        unless IcebergTableMetadata::FORMAT_VERSIONS.includes?(format_version)
          raise ArgumentError.new("Unsupported Iceberg format version #{format_version}")
        end
        iceberg_schema = IcebergSchema.from_arrow_schema(schema, schema_id: 0, starting_field_id: 1, format_version: format_version)
        spec = partition_spec || IcebergPartitionSpec.unpartitioned(0)

        IcebergTableMetadata.new(
          table_uuid: UUID.random.to_s,
          location: location.try(&.rstrip('/')) || Locations.default(store, table_path),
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
          format_version: format_version,
          metadata_version: 1,
          properties: properties.dup,
        )
      end

      # Opens an existing Apache Iceberg table at `table_path`, optionally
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
        meta, meta_path = load_latest_metadata_file(store, clean_path)
        resolved_sid = snapshot_id || (as_of_timestamp_ms ? meta.snapshot_as_of(as_of_timestamp_ms).try(&.snapshot_id) : nil)
        new(store, clean_path, meta, resolved_sid, as_of_timestamp_ms).with_metadata_path(meta_path)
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
        raw = Boundary.guard("metadata file #{metadata_path.inspect}") { store.get(metadata_path) }
        meta = parse_metadata(raw, extract_metadata_version(metadata_path))
        resolved_sid = snapshot_id || (as_of_timestamp_ms ? meta.snapshot_as_of(as_of_timestamp_ms).try(&.snapshot_id) : nil)
        new(store, clean_path, meta, resolved_sid, as_of_timestamp_ms).with_metadata_path(metadata_path, catalog: true)
      end

      # :nodoc:
      # Opens a table whose metadata `source` manages: the catalog's own commit protocol is
      # used to change it.
      def self.open_managed(
        store : ::ObjectStore,
        table_path : String,
        metadata : IcebergTableMetadata,
        metadata_path : String?,
        source : MetadataSource,
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      ) : IcebergTable
        resolved_sid = snapshot_id || (as_of_timestamp_ms ? metadata.snapshot_as_of(as_of_timestamp_ms).try(&.snapshot_id) : nil)
        new(store, table_path.rstrip('/'), metadata, resolved_sid, as_of_timestamp_ms).managed_by(source, metadata_path)
      end

      # Opens an existing Apache Iceberg table at `table_path` in `store`,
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
        @metadata, @metadata_path = IcebergTable.load_latest_metadata_file(@store, @table_path)
        @pinned_snapshot_id = snapshot_id || (as_of_timestamp_ms ? @metadata.snapshot_as_of(as_of_timestamp_ms).try(&.snapshot_id) : nil)
        @pinned_as_of_timestamp_ms = as_of_timestamp_ms
      end

      protected def initialize(
        @store : ::ObjectStore,
        @table_path : String,
        @metadata : IcebergTableMetadata,
        @pinned_snapshot_id : Int64?,
        @pinned_as_of_timestamp_ms : Int64?,
        @cache : TableCache = TableCache.new,
      )
      end

      protected getter cache : TableCache = TableCache.new
      # Catalog that manages the metadata, if any.
      @source : MetadataSource? = nil

      # File `@metadata` was read from, if known.
      @metadata_path : String? = nil
      # Whether this is the working copy of a single operation.
      protected property? private_copy : Bool = false
      @adopt_lock : Sync::Mutex = Sync::Mutex.new
      # Whether `@metadata_path` was given by a catalog, which then decides what is current.
      @catalog_managed = false
      @file_reader : FileReader? = nil

      # What the catalog lets readers see of this table. Scans obey it.
      def read_restrictions : ReadRestrictions
        @source.try(&.read_restrictions) || ReadRestrictions.new
      end

      # :nodoc:
      # Raises `Arrow::Error` if not all rows may be read as they are.
      def check_unrestricted : Nil
        return if read_restrictions.empty?
        raise Arrow::Error.new("Cannot choose rows of Iceberg table #{@table_path.inspect} by their values, as the catalog restricts what may be read of it")
      end

      private def restricted_view(schema : IcebergSchema) : RestrictedView?
        restrictions = read_restrictions
        RestrictedView.new(restrictions, schema) unless restrictions.empty?
      end

      # `predicates` for finding the files of a scan that `restricted` limits.
      private def restrict(predicates : Array(Arrow::Predicate), restricted : RestrictedView?, schema : IcebergSchema) : Array(Arrow::Predicate)
        return predicates unless restricted
        found = restricted.visible(predicates)
        restricted.pruning.try { |filter| found << Literals.normalize(filter, schema.filter_schema) }
        found
      end

      protected def with_metadata_path(path : String?, catalog : Bool = false) : self
        @metadata_path = path
        @catalog_managed = catalog && !IcebergTable.versioned_metadata?(path)
        self
      end

      protected def managed_by(@source : MetadataSource, @metadata_path : String?) : self
        self
      end

      # View of this table pinned to a snapshot, sharing its caches.
      private def view(snapshot_id : Int64?, timestamp_ms : Int64?) : self
        table = IcebergTable.new(@store, @table_path, @metadata, snapshot_id, timestamp_ms, @cache)
        if source = @source
          table.managed_by(source, @metadata_path)
        else
          table.with_metadata_path(@metadata_path, catalog: @catalog_managed)
        end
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
        unless @metadata.snapshot_by_id(snapshot_id)
          raise NotFoundError.new("Iceberg table #{@table_path.inspect} has no snapshot #{snapshot_id}", status_code: 404)
        end
        view(snapshot_id, nil)
      end

      # Returns a time-travel view pinned to the latest snapshot at or before `timestamp_ms`,
      # sharing all table caches.
      def as_of(timestamp_ms : Int64) : self
        resolved_sid = @metadata.snapshot_as_of(timestamp_ms).try(&.snapshot_id)
        view(resolved_sid, timestamp_ms)
      end

      # Returns a view pinned to the snapshot that the branch or tag `name` points to.
      #
      # ```
      # table.at_ref("audit").read_batches(pool: pool)
      # ```
      def at_ref(name : String) : self
        ref = @metadata.reference(name) || raise NotFoundError.new("Iceberg table #{@table_path.inspect} has no branch or tag #{name.inspect}", status_code: 404)
        at_snapshot(ref.snapshot_id)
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
        if source = @source
          return adopt(*source.load, force: true)
        end
        return @metadata if @catalog_managed
        if (path = @metadata_path) && IcebergTable.versioned_metadata?(path)
          version, newer = IcebergTable.newest_version_from(@store, @table_path, @metadata.metadata_version, path)
          return @metadata if !force && newer == path
          path = newer
          if path && (raw = Boundary.guard("metadata file #{path.inspect}") { @store.get_if_exists(path) })
            return adopt(IcebergTable.parse_metadata(raw, version, @metadata), path)
          end
        end
        # Not necessarily newer: the metadata may have been restored from a backup.
        adopt(*IcebergTable.load_latest_metadata_file(@store, @table_path), force: true)
      end

      def schema : Arrow::Schema
        iceberg_schema.to_arrow_schema
      end

      # Returns the active `IcebergSchema` for the pinned snapshot (if time-traveling)
      # or the table's current schema.
      def iceberg_schema : IcebergSchema
        if pinned? && (snap = snapshot(@pinned_snapshot_id, @pinned_as_of_timestamp_ms))
          return @metadata.schema_of(snap)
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

        ischema = @metadata.schema_of(snap)
        types = types_unlike(ischema)
        norm_preds = pred_list.map { |predicate| Literals.normalize(predicate, ischema.filter_schema) }
        all_files.reject { |df| FilePruner.can_prune?(df, ischema, spec_of(df), norm_preds, types) }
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
      #
      # `columns` and predicates may name fields of structs, such as `"address.city"`, and
      # `columns` also parts of lists and maps. The result then has only these parts of their
      # columns.
      #
      # `metadata_columns` appends columns such as `MetadataColumns::ROW_ID` to the result.
      def plan_scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        metadata_columns : Array(String) = [] of String,
      ) : ScanPlan
        unless private_copy?
          copy = settled
          return copy.plan_scan(projection, predicates, limit, columns, metrics, bloom_cache, metadata_columns)
        end

        snap = snapshot
        if snap.nil? && (sid = @pinned_snapshot_id)
          raise NotFoundError.new("Iceberg table #{@table_path.inspect} has no snapshot #{sid}", status_code: 404)
        end
        scan_schema = schema
        ischema = iceberg_schema

        if projection.nil? && columns && columns.any? { |name| scan_schema.index_of?(name).nil? }
          selected = ischema.select(columns)
        else
          resolved_proj = resolve_projection(projection, columns)
        end
        restricted = restricted_view(ischema)
        norm_preds = restrict(predicates.map { |predicate| Literals.normalize(predicate, ischema.filter_schema) }, restricted, ischema)

        if snap
          names = columns || resolved_proj.try(&.map { |i| scan_schema[i].name })
          request = ScanRequest.new(snap.snapshot_id, ischema, names, norm_preds, limit, snapshot_schema: pinned?, filtered: !restricted.nil?)
          files = planned_files(request) || begin
            total, kept, deletes = select_files(snap, ischema, norm_preds)
            ScanFiles.new(kept, deletes, total - kept.size)
          end
        end
        scan_plan(files, snap, ischema, resolved_proj, norm_preds, limit, metrics, bloom_cache, metadata_columns, selected, restricted)
      end

      # Plans to read the rows that were appended after the snapshot `from`, up to the snapshot
      # `to`, by default the current one, which has to descend from `from`. Rows that other
      # operations added, changed, or deleted in between are not part of the result.
      #
      # ```
      # last_seen = table.current_snapshot_id.not_nil!
      # table.append([batch], pool: pool)
      # stream = table.plan_incremental_scan(last_seen).open_stream(pool: pool)
      # ```
      #
      # See `#plan_scan` for the other arguments.
      def plan_incremental_scan(
        from : Int64,
        to : Int64? = nil,
        columns : Array(String)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        metadata_columns : Array(String) = [] of String,
      ) : ScanPlan
        return settled.plan_incremental_scan(from, to, columns, predicates, limit, metrics, metadata_columns) unless private_copy?
        snap = to ? @metadata.snapshot_by_id(to) : snapshot
        raise NotFoundError.new("Iceberg table #{@table_path.inspect} has no snapshot #{to || "to read"}", status_code: 404) unless snap
        ischema = iceberg_schema
        selected = ischema.select(columns) if columns
        restricted = restricted_view(ischema)
        norm_preds = restrict(predicates.map { |predicate| Literals.normalize(predicate, ischema.filter_schema) }, restricted, ischema)
        request = ScanRequest.new(snap.snapshot_id, ischema, columns, norm_preds, limit, snapshot_schema: pinned?, filtered: !restricted.nil?, start_snapshot_id: from)
        files = planned_files(request) || begin
          total, kept = appended_files(from, snap, ischema, norm_preds)
          ScanFiles.new(kept, [] of DataFile, total - kept.size)
        end
        scan_plan(files, snap, ischema, nil, norm_preds, limit, metrics, nil, metadata_columns, selected, restricted)
      end

      # Copy of this table in its newest state, which others that share the table cannot replace
      # while a scan is planned.
      private def settled : IcebergTable
        refresh unless pinned?
        file_reader
        copy = dup
        copy.private_copy = true
        copy
      end

      # Files that a scan reads. `store` and `assigned` are given if a catalog planned it.
      private record ScanFiles,
        data : Array(DataFile),
        deletes : Array(DataFile),
        pruned : Int32,
        store : ::ObjectStore? = nil,
        assigned : Hash({String, Int64?}, Array(DataFile))? = nil

      private def planned_files(request : ScanRequest) : ScanFiles?
        found = @source.try(&.plan(@metadata, request)) || return
        planned, store = found
        assigned = {} of {String, Int64?} => Array(DataFile)
        # Catalogs may return a file in parts.
        planned.tasks.each { |task| assigned[task.data_file.key] = ((assigned[task.data_file.key]? || [] of DataFile) + task.delete_files).uniq(&.key) }
        data = planned.tasks.map(&.data_file).uniq!(&.key)
        ScanFiles.new(data, assigned.values.flatten.uniq!(&.key), 0, store, assigned)
      end

      private def scan_plan(
        files : ScanFiles?,
        snap : IcebergSnapshot?,
        ischema : IcebergSchema,
        projection : Array(Int32)?,
        predicates : Array(Arrow::Predicate),
        limit : Int64?,
        metrics : Arrow::Stats::ReadMetrics?,
        bloom_cache : Arrow::Stats::BloomFilterCache?,
        metadata_columns : Array(String),
        selected : IcebergSchema?,
        restricted : RestrictedView?,
      ) : ScanPlan
        restricted.try(&.check(selected.try(&.fields) || projection.try(&.map { |i| ischema.fields[i] }) || ischema.fields))
        if files
          metrics.try(&.record_files_total(files.data.size + files.pruned))
          metrics.try(&.record_files_pruned(files.pruned)) if files.pruned > 0
          if store = files.store
            reader = FileReader.new(store, Locations.new(store, @table_path, @metadata.location), @metadata, parquet_meta_cache, file_reader)
          else
            reader = file_reader
          end
        end
        ScanPlan.new(
          files.try(&.store) || @store,
          @table_path,
          snap.try(&.snapshot_id),
          ischema.to_arrow_schema,
          files.try(&.data) || [] of DataFile,
          files.try(&.deletes) || [] of DataFile,
          files.try(&.pruned) || 0,
          projection,
          predicates,
          limit,
          meta_cache: parquet_meta_cache,
          metrics: metrics,
          bloom_cache: bloom_cache,
          iceberg_schema: ischema,
          table_metadata: files ? @metadata : nil,
          file_reader: reader,
          metadata_columns: metadata_columns,
          selected: selected,
          assigned_deletes: files.try(&.assigned),
          restricted: restricted,
        )
      end

      # Number of data files that were appended after the snapshot `from` until `to`, and those
      # that may hold rows matching `predicates`.
      protected def appended_files(from : Int64, to : IcebergSnapshot, ischema : IcebergSchema, predicates : Array(Arrow::Predicate)) : {Int32, Array(DataFile)}
        line = @metadata.ancestors(to.snapshot_id)
        start = line.index { |s| s.snapshot_id == from }
        # The first snapshot may have expired, but is still named by the one after it.
        start = line.size if start.nil? && line.last?.try(&.parent_snapshot_id) == from
        raise Error.new("Iceberg snapshot #{from} is not an ancestor of #{to.snapshot_id}") unless start
        found = {} of {String, Int64?} => DataFile
        line.first(start).reverse_each do |snapshot|
          next unless snapshot.summary["operation"]?.try(&.downcase).in?("append", nil)
          manifests = manifests_of(snapshot).select { |m| !m.deletes? && m.added_snapshot_id == snapshot.snapshot_id }
          contents = Concurrently.map(@store, manifests) { |manifest| @cache.manifests.fetch(@store, locations, manifest, @metadata.all_fields) }
          contents.each &.each do |entry|
            found[entry.data_file.key] = entry.data_file if entry.status.added? && entry.snapshot_id == snapshot.snapshot_id && entry.data_file.data?
          end
        end
        types = types_unlike(ischema)
        {found.size, found.values.reject { |df| FilePruner.can_prune?(df, ischema, spec_of(df), predicates, types) }}
      end

      # Fields that the files of this table are described by, unless `schema` has the same.
      private def types_unlike(schema : IcebergSchema) : IcebergSchema?
        types = @metadata.all_fields
        types unless types.same_values?(schema)
      end

      # Number of data files in `snap`, those that may hold rows matching `predicates`, and the
      # delete files. Manifests without such data files are not read.
      protected def select_files(snap : IcebergSnapshot, ischema : IcebergSchema, predicates : Array(Arrow::Predicate)) : {Int32, Array(DataFile), Array(DataFile)}
        types = types_unlike(ischema)
        if predicates.empty? || @cache.files?({snap.snapshot_id, snap.manifest_list}, @metadata.all_fields)
          data, deletes = load_files_for_snapshot(snap)
          return {data.size, data, deletes} if predicates.empty?
          return {data.size, data.reject { |df| FilePruner.can_prune?(df, ischema, spec_of(df), predicates, types) }, deletes}
        end
        manifests = manifests_of(snap)
        read = manifests.reject do |manifest|
          spec = @metadata.partition_spec_by_id(manifest.partition_spec_id)
          !manifest.deletes? && manifest.counted? && spec && ManifestPruner.can_prune?(manifest, spec, @metadata.all_fields, ischema, predicates)
        end
        if read.size == manifests.size
          load_files_for_snapshot(snap)
          return select_files(snap, ischema, predicates)
        end
        data, deletes = collect_files(read)
        skipped = manifests.sum(&.live_files_count) - read.sum(&.live_files_count)
        {data.size + skipped, data.reject { |df| FilePruner.can_prune?(df, ischema, spec_of(df), predicates, types) }, deletes}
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
        metadata_columns : Array(String) = [] of String,
      ) : ScanPlan
        plan_scan(
          projection: projection,
          predicates: predicates.to_a,
          limit: limit,
          columns: columns,
          metrics: metrics,
          bloom_cache: bloom_cache,
          metadata_columns: metadata_columns,
        )
      end

      # Bits of a snapshot id below its creation time.
      private SNAPSHOT_ID_RANDOM_BITS = 21

      # Returns an id above all existing ones. It has a random part because files are named
      # after the snapshots of writers that do not know of each other.
      protected def self.next_snapshot_id(meta : IcebergTableMetadata, ts_ms : Int64) : Int64
        random = Random::Secure.rand(1_i64 << SNAPSHOT_ID_RANDOM_BITS)
        newest = meta.snapshots.max_of?(&.snapshot_id) || 0_i64
        timed = ts_ms.clamp(0_i64, 1_i64 << 41) << SNAPSHOT_ID_RANDOM_BITS
        return timed + random if timed > newest
        return newest + 1 + random if newest < Int64::MAX - (1_i64 << SNAPSHOT_ID_RANDOM_BITS)
        # Other writers use arbitrary ids, so there may be no room above.
        loop do
          candidate = Random::Secure.rand(Int64::MAX - 1) + 1
          return candidate unless meta.snapshot_by_id(candidate)
        end
      end

      protected def self.resolve_store_path(table_path : String, rel_path : String) : String
        Locations.join(table_path, rel_path)
      end

      protected def self.metadata_file_path(table_path : String, version : Int32, compressed : Bool = false) : String
        resolve_store_path(table_path, "metadata/v#{version}#{".gz" if compressed}.metadata.json")
      end

      # Path of the metadata of `version` if it exists.
      private def self.existing_metadata(store : ::ObjectStore, table_path : String, version : Int32) : String?
        paths = [metadata_file_path(table_path, version), metadata_file_path(table_path, version, compressed: true)]
        first_existing(store, paths)
      end

      private def self.first_existing(store : ::ObjectStore, paths : Array(String)) : String?
        found = Concurrently.map(store, paths) { |path| store.exists?(path) }
        found.index(true).try { |i| paths[i] }
      end

      # Whether the version that follows `previous` is compressed. The new version has no say,
      # so that concurrent writers always compete for the same name.
      protected def self.compress_metadata?(previous : IcebergTableMetadata?) : Bool
        previous.try(&.properties["write.metadata.compression-codec"]?).try(&.downcase) == "gzip"
      end

      protected def self.encode_metadata(meta : IcebergTableMetadata, compressed : Bool) : Bytes
        return meta.to_json_string.to_slice unless compressed
        io = IO::Memory.new
        Compress::Gzip::Writer.open(io) { |gzip| gzip << meta.to_json_string }
        io.to_slice
      end

      protected def self.version_hint_path(table_path : String) : String
        resolve_store_path(table_path, "metadata/version-hint.text")
      end

      # `v3.metadata.json`, or `00003-<uuid>.metadata.json` as written by catalogs.
      private METADATA_NAME = /\A(?:v(\d+)|(\d+)-.+?)(?:\.gz)?\.metadata\.json(?:\.gz)?\z/

      # Whether the version after the metadata file at `path` has a predictable name.
      protected def self.versioned_metadata?(path : String?) : Bool
        !path.nil? && ::File.basename(path).matches?(/\Av\d+(?:\.gz)?\.metadata\.json\z/)
      end

      # Largest size of compressed metadata after decompression.
      private MAX_METADATA_SIZE = 1 << 30

      protected def self.parse_metadata(raw : Bytes, version : Int32, known : IcebergTableMetadata? = nil) : IcebergTableMetadata
        IcebergTableMetadata.from_json_string(String.new(inflate_metadata(raw)), version, known)
      end

      # Contents of a metadata file that may be compressed.
      protected def self.inflate_metadata(raw : Bytes) : Bytes
        return raw unless raw.size > 2 && raw[0] == 0x1f && raw[1] == 0x8b
        io = IO::Memory.new
        Compress::Gzip::Reader.open(IO::Memory.new(raw, writable: false)) { |gzip| IO.copy(gzip, io, MAX_METADATA_SIZE) }
        raise Arrow::Error.new("Iceberg metadata is larger than #{MAX_METADATA_SIZE} bytes") if io.size == MAX_METADATA_SIZE
        io.to_slice
      rescue ex : Compress::Gzip::Error | Compress::Deflate::Error | IO::Error
        raise Arrow::Error.new("Failed to decompress Iceberg metadata: #{ex.message}", cause: ex)
      end

      protected def self.extract_metadata_version(path : String) : Int32
        ::File.basename(path) =~ METADATA_NAME ? ($1? || $2).to_i? || 1 : 1
      end

      protected def self.load_latest_metadata_file(store : ::ObjectStore, table_path : String) : {IcebergTableMetadata, String}
        Boundary.guard("metadata of #{table_path.inspect}") do
          attempt = 0
          loop do
            attempt += 1
            return find_latest_metadata_file(store, table_path)
          rescue ex : ::ObjectStore::NotFoundError
            # Old versions may get deleted while they are looked at.
            raise ex if attempt == 3
          end
        end
      end

      private def self.find_latest_metadata_file(store : ::ObjectStore, table_path : String) : {IcebergTableMetadata, String}
        # The hint is written after the version it names, and may lag behind or get lost.
        if raw_hint = store.get_if_exists(version_hint_path(table_path))
          hinted = String.new(raw_hint).strip.to_i?
          if hinted && (path = existing_metadata(store, table_path, hinted))
            return load_version(store, table_path, hinted, path)
          end
        end

        prefix = resolve_store_path(table_path, "metadata/")
        entries = store.list(prefix)
        entries = store.list(resolve_store_path(table_path, "metadata")) if entries.empty?
        candidates = entries.map { |entry| ::File.basename(entry) }.select(&.matches?(METADATA_NAME))
        if newest = candidates.select { |name| versioned_metadata?(name) }.max_by? { |name| extract_metadata_version(name) }
          return load_version(store, table_path, extract_metadata_version(newest), resolve_store_path(table_path, "metadata/#{newest}"))
        end

        # Files named by catalogs do not tell which of several with the same number was committed.
        highest = candidates.max_of? { |name| extract_metadata_version(name) }
        unless highest
          # Listings of some stores miss new objects for a while.
          if path = existing_metadata(store, table_path, 1)
            return load_version(store, table_path, 1, path)
          end
          if former = former_metadata(store, table_path)
            return load_version(store, table_path, *former)
          end
          raise NotFoundError.new("Iceberg table metadata not found at #{table_path.inspect}", status_code: 404)
        end
        candidates.select { |name| extract_metadata_version(name) == highest }.map { |name|
          path = resolve_store_path(table_path, "metadata/#{name}")
          {parse_metadata(store.get(path), highest), path}
        }.max_by { |(meta, _)| meta.last_updated_ms }
      end

      # Newest metadata file where `Locations.former` tells, and its version.
      private def self.former_metadata(store : ::ObjectStore, table_path : String) : {Int32, String}?
        return unless directory = Locations.former(table_path, "metadata/")
        names = store.list(directory).select { |path| path == "#{directory}#{::File.basename(path)}" && versioned_metadata?(path) }
        names.map { |path| {extract_metadata_version(path), path} }.max_by?(&.[0])
      end

      # Loads the newest version, given that `version` existed at `path`.
      private def self.load_version(store : ::ObjectStore, table_path : String, version : Int32, path : String) : {IcebergTableMetadata, String}
        version, newest = newest_version_from(store, table_path, version, path)
        path = newest || path
        {parse_metadata(store.get(path), version), path}
      end

      # Newest version after `version`, which was seen at `path`, and its path. The path is
      # `nil` if that version was deleted since, so that later ones cannot be found from it.
      protected def self.newest_version_from(store : ::ObjectStore, table_path : String, version : Int32, path : String) : {Int32, String?}
        Boundary.guard("metadata of #{table_path.inspect}") do
          loop do
            following = {false, true}.map { |compressed| metadata_file_path(table_path, version + 1, compressed) }
            found = first_existing(store, following.to_a << path)
            return {version, found} if found.nil? || found == path
            version += 1
            path = found
          end
        end
      end

      protected getter metadata_path : String?

      # Makes `metadata` current unless a newer version is already loaded.
      private def adopt(metadata : IcebergTableMetadata, path : String?, force : Bool = false) : IcebergTableMetadata
        unless metadata.table_uuid == @metadata.table_uuid
          raise Error.new("Iceberg table #{@table_path.inspect} was replaced by another table: open it again to use that one")
        end
        @adopt_lock.synchronize do
          if force || metadata.metadata_version >= @metadata.metadata_version
            @metadata = metadata
            @metadata_path = path
          end
          @metadata
        end
      end

      private def resolve_path(recorded : String) : String
        locations.resolve(recorded)
      end

      private def locations : Locations
        Locations.new(@store, @table_path, @metadata.location)
      end

      private def spec_of(file : DataFile) : IcebergPartitionSpec
        file.partition_spec_id.try { |id| @metadata.partition_spec_by_id(id) } || @metadata.default_partition_spec
      end

      protected def file_reader : FileReader
        reader = @file_reader
        metadata = @metadata
        return reader if reader && reader.metadata.same?(metadata)
        @file_reader = FileReader.new(@store, locations, metadata, parquet_meta_cache, reader)
      end

      # Manifests of `snap`, which must not be modified.
      protected def manifests_of(snap : IcebergSnapshot?) : Array(ManifestFile)
        return [] of ManifestFile unless snap
        key = {snap.snapshot_id, snap.manifest_list}
        @cache.list?(key) || @cache.store_list(key, read_manifest_list(snap))
      end

      private def read_manifest_list(snap : IcebergSnapshot) : Array(ManifestFile)
        if paths = snap.manifests
          return paths.map do |path|
            raw = Boundary.guard("manifest #{path.inspect}") { @store.get(resolve_path(path)) }
            spec_id = ManifestFile.recorded_spec_id(raw) || @metadata.default_spec_id
            manifest = ManifestFile.new(manifest_path: path, manifest_length: raw.size.to_i64, partition_spec_id: spec_id, sequence_number: 0_i64, added_snapshot_id: snap.snapshot_id)
            manifest.uncounted!
            manifest
          end
        end
        raw = Boundary.guard("manifest list #{snap.manifest_list.inspect}") { @store.get(resolve_path(snap.manifest_list)) }
        ManifestList.parse(raw).manifests
      end

      # Data and delete files of `snap`, which must not be modified.
      protected def load_files_for_snapshot(snap : IcebergSnapshot) : TableCache::Files
        key = {snap.snapshot_id, snap.manifest_list}
        @cache.files?(key, @metadata.all_fields) || @cache.store_files(key, collect_files(manifests_of(snap)), @metadata.all_fields)
      end

      private def collect_files(manifests : Array(ManifestFile)) : TableCache::Files
        data = Hash({String, Int64?}, DataFile).new
        deletes = Hash({String, Int64?}, DataFile).new
        locations = self.locations
        schema = @metadata.all_fields
        # The files that were added first come first.
        manifests = manifests.reverse
        contents = Concurrently.map(@store, manifests) { |manifest| @cache.manifests.fetch(@store, locations, manifest, schema) }
        contents.each_with_index do |entries, i|
          entries.each do |entry|
            # Deleted entries only record what a snapshot removed.
            next if entry.status.deleted?
            file = entry.data_file
            (manifests[i].deletes? || !file.data? ? deletes : data)[file.key] = file
          end
        end
        {data.values, deletes.values}
      end
    end
  end
end
