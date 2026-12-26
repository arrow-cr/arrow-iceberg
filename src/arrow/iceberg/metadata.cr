require "json"
require "uuid"
require "./errors"
require "./schema"
require "./values"
require "./name_mapping"

module Arrow
  module Iceberg
    # Named reference to a snapshot: a branch, which moves with commits, or a tag.
    struct SnapshotRef
      # Snapshot the reference points to.
      getter snapshot_id : Int64

      # `"branch"` or `"tag"`.
      getter type : String

      # Number of snapshots `expire_snapshots` keeps in a branch, if set.
      getter min_snapshots_to_keep : Int32?

      # Age in milliseconds beyond which snapshots of a branch expire, if set.
      getter max_snapshot_age_ms : Int64?

      # Age in milliseconds beyond which the reference itself expires, if set.
      getter max_ref_age_ms : Int64?

      # Creates a reference. The retention of snapshots only applies to branches.
      def initialize(@snapshot_id : Int64, @type : String = "branch", @min_snapshots_to_keep : Int32? = nil, @max_snapshot_age_ms : Int64? = nil, @max_ref_age_ms : Int64? = nil)
        raise ArgumentError.new("Invalid Iceberg reference type #{@type.inspect}") unless @type.in?("branch", "tag")
        if tag? && (@min_snapshots_to_keep || @max_snapshot_age_ms)
          raise ArgumentError.new("Iceberg tags have no snapshot retention")
        end
        if {@min_snapshots_to_keep, @max_snapshot_age_ms, @max_ref_age_ms}.any? { |n| n && n <= 0 }
          raise ArgumentError.new("Iceberg reference retention must be positive")
        end
      end

      # Whether this is a branch.
      def branch? : Bool
        @type == "branch"
      end

      # Whether this is a tag.
      def tag? : Bool
        @type == "tag"
      end

      # Copy of this reference pointing to `snapshot_id`.
      def at(snapshot_id : Int64) : SnapshotRef
        SnapshotRef.new(snapshot_id, @type, @min_snapshots_to_keep, @max_snapshot_age_ms, @max_ref_age_ms)
      end

      # :nodoc:
      def to_json_any : JSON::Any
        h = {"snapshot-id" => JSON::Any.new(@snapshot_id), "type" => JSON::Any.new(@type)}
        @min_snapshots_to_keep.try { |n| h["min-snapshots-to-keep"] = JSON::Any.new(n.to_i64) }
        @max_snapshot_age_ms.try { |n| h["max-snapshot-age-ms"] = JSON::Any.new(n) }
        @max_ref_age_ms.try { |n| h["max-ref-age-ms"] = JSON::Any.new(n) }
        JSON::Any.new(h)
      end

      # Parses a reference from table metadata.
      def self.from_json_any(any : JSON::Any) : SnapshotRef
        any = JSON::Any.new(any.as_h)
        new(
          any["snapshot-id"].as_i64,
          any["type"].as_s.downcase,
          any["min-snapshots-to-keep"]?.try(&.as_i?),
          any["max-snapshot-age-ms"]?.try(&.as_i64?),
          any["max-ref-age-ms"]?.try(&.as_i64?),
        )
      rescue ex : KeyError | TypeCastError | OverflowError | ArgumentError
        raise Arrow::Error.new("Invalid Iceberg reference JSON: #{ex.message}")
      end
    end

    # Immutable point-in-time table snapshot in Apache Iceberg.
    #
    # ```
    # snap = Arrow::Iceberg::IcebergSnapshot.new(
    #   snapshot_id: 1_i64,
    #   sequence_number: 1_i64,
    #   timestamp_ms: Time.utc.to_unix_ms,
    #   manifest_list: "metadata/snap-1-manifest-list.avro",
    #   summary: {"operation" => "append"},
    #   schema_id: 0,
    # )
    # ```
    class IcebergSnapshot
      # Unique monotonically assigned snapshot identifier.
      getter snapshot_id : Int64

      # Identifier of the parent snapshot, or `nil` for the first snapshot.
      getter parent_snapshot_id : Int64?

      # Monotonically increasing table sequence number assigned to this snapshot.
      getter sequence_number : Int64

      # Commit timestamp in milliseconds since the Unix epoch.
      getter timestamp_ms : Int64

      # Path to the Avro manifest list file describing this snapshot's manifests.
      getter manifest_list : String

      # Key-value summary map (e.g., `"operation"`, `"added-data-files"`, `"total-records"`).
      getter summary : Hash(String, String)

      # Schema ID active when this snapshot was committed.
      getter schema_id : Int32

      # Creates a new `IcebergSnapshot`.
      def initialize(
        @snapshot_id : Int64,
        @sequence_number : Int64,
        @timestamp_ms : Int64,
        @manifest_list : String,
        @summary : Hash(String, String) = {} of String => String,
        @parent_snapshot_id : Int64? = nil,
        schema_id : Int32? = 0,
        @manifests : Array(String)? = nil,
        @first_row_id : Int64? = nil,
        @added_rows : Int64? = nil,
        @key_id : String? = nil,
      )
        @recorded_schema_id = schema_id
        @schema_id = schema_id || 0
      end

      # Schema ID stored with the snapshot, or `nil` if its writer did not record one.
      getter recorded_schema_id : Int32?

      # Manifests of a snapshot without manifest list, as format version 1 allows.
      getter manifests : Array(String)?

      # First row id assigned by this snapshot (format version 3).
      getter first_row_id : Int64?

      # Number of row ids assigned by this snapshot (format version 3).
      getter added_rows : Int64?

      # Identifier of the key that encrypts the manifest list key metadata, if encrypted.
      getter key_id : String?

      # Text for one format version. A reference, so that threads see all of it or nothing.
      private class Rendered
        getter format_version : Int32
        getter text : String

        def initialize(@format_version : Int32, @text : String)
        end
      end

      @json : Rendered?

      # :nodoc:
      # JSON form for tables of `format_version`. Snapshots never change, so that it is kept
      # for later metadata versions.
      def json_for(format_version : Int32) : String
        if (cached = @json) && cached.format_version == format_version
          return cached.text
        end
        text = JSON.build { |json| to_json(json, format_version) }
        @json = Rendered.new(format_version, text)
        text
      end

      # Operation that produced this snapshot, e.g. `"append"`, if recorded.
      def operation : String?
        @summary["operation"]?
      end

      # Serializes this snapshot to Apache Iceberg JSON of the given format version.
      def to_json(json : JSON::Builder, format_version : Int32 = 2) : Nil
        json.object do
          json.field "snapshot-id", @snapshot_id
          if pid = @parent_snapshot_id
            json.field "parent-snapshot-id", pid
          end
          json.field "sequence-number", @sequence_number if format_version > 1
          json.field "timestamp-ms", @timestamp_ms
          if (paths = @manifests) && @manifest_list.empty?
            json.field "manifests", paths
          else
            json.field "manifest-list", @manifest_list
          end
          if id = @first_row_id
            json.field "first-row-id", id
            json.field "added-rows", @added_rows || 0_i64
          end
          if key = @key_id
            json.field "key-id", key
          end
          json.field "summary" do
            json.object do
              @summary.each { |k, v| json.field k, v }
            end
          end
          if id = @recorded_schema_id
            json.field "schema-id", id
          end
        end
      end

      # Deserializes an `IcebergSnapshot` from parsed Iceberg v2 JSON.
      def self.from_json_any(any : JSON::Any) : IcebergSnapshot
        any = JSON::Any.new(any.as_h)
        summary = {} of String => String
        if raw_s = any["summary"]?.try(&.as_h?)
          raw_s.each { |k, v| summary[k] = v.as_s? || v.to_json }
        end
        manifests = any["manifests"]?.try(&.as_a.map(&.as_s)) unless any["manifest-list"]?

        new(
          snapshot_id: any["snapshot-id"].as_i64,
          parent_snapshot_id: any["parent-snapshot-id"]?.try(&.as_i64?),
          sequence_number: any["sequence-number"]?.try(&.as_i64) || 0_i64,
          timestamp_ms: any["timestamp-ms"].as_i64,
          manifest_list: manifests ? "" : any["manifest-list"].as_s,
          summary: summary,
          schema_id: any["schema-id"]?.try(&.as_i?),
          manifests: manifests,
          first_row_id: any["first-row-id"]?.try(&.as_i64?),
          added_rows: any["added-rows"]?.try(&.as_i64?),
          key_id: any["key-id"]?.try(&.as_s?),
        )
      rescue ex : KeyError | TypeCastError | OverflowError
        raise Arrow::Error.new("Invalid Iceberg Snapshot JSON: #{ex.message}")
      end
    end

    # Short alias for `IcebergSnapshot`.
    alias Snapshot = IcebergSnapshot

    # Apache Iceberg v2 root table metadata persisted to `metadata/v<N>.metadata.json`.
    #
    # ```
    # meta = Arrow::Iceberg::IcebergTableMetadata.new(
    #   table_uuid: UUID.random.to_s,
    #   location: "warehouse/orders",
    #   schemas: [iceberg_schema],
    # )
    # json = meta.to_json_string
    # restored = Arrow::Iceberg::IcebergTableMetadata.from_json_string(json)
    # ```
    class IcebergTableMetadata
      private MAX_RECENT_METADATA = 1000

      private INTERPRETED_KEYS = {
        "format-version", "table-uuid", "location", "last-sequence-number", "last-updated-ms", "last-column-id",
        "current-schema-id", "schemas", "default-spec-id", "partition-specs", "last-partition-id", "properties",
        "current-snapshot-id", "refs", "snapshots", "snapshot-log", "schema", "partition-spec", "next-row-id",
      }

      # Format versions that can be read and written.
      FORMAT_VERSIONS = 1..3

      # Iceberg table format version: `1`, `2`, or `3`.
      getter format_version : Int32

      # Row id that the next added row gets (format version 3).
      getter next_row_id : Int64

      # Universally unique identifier (UUID) of the table.
      getter table_uuid : String

      # Root storage location URI or path of the table.
      getter location : String

      # Highest sequence number assigned to any committed snapshot.
      getter last_sequence_number : Int64

      # Timestamp (in milliseconds since epoch) of the most recent metadata update.
      getter last_updated_ms : Int64

      # Highest column field ID assigned across all schemas in this table.
      getter last_column_id : Int32

      # All schema versions registered in the table.
      getter schemas : Array(IcebergSchema)

      # Schema ID of the table's active schema.
      getter current_schema_id : Int32

      # All partition specifications registered in the table.
      getter partition_specs : Array(IcebergPartitionSpec)

      # Spec ID of the table's default partition specification.
      getter default_spec_id : Int32

      # Highest partition field ID assigned across all partition specifications.
      getter last_partition_id : Int32

      # Snapshot ID of the current `main` branch head, or `nil` if empty.
      getter current_snapshot_id : Int64?

      # All retained snapshots in the table.
      getter snapshots : Array(IcebergSnapshot)

      # Monotonic metadata file version number (`v<N>.metadata.json`).
      getter metadata_version : Int32

      # Table-level string key-value properties.
      getter properties : Hash(String, String)

      # Creates a new `IcebergTableMetadata` instance.
      def initialize(
        @table_uuid : String,
        @location : String,
        @schemas : Array(IcebergSchema),
        @current_schema_id : Int32 = 0,
        @partition_specs : Array(IcebergPartitionSpec) = [IcebergPartitionSpec.unpartitioned],
        @default_spec_id : Int32 = 0,
        @last_sequence_number : Int64 = 0_i64,
        @last_updated_ms : Int64 = Time.utc.to_unix_ms,
        last_column_id : Int32? = nil,
        last_partition_id : Int32? = nil,
        @current_snapshot_id : Int64? = nil,
        @snapshots : Array(IcebergSnapshot) = [] of IcebergSnapshot,
        @format_version : Int32 = 2,
        @metadata_version : Int32 = 1,
        @properties : Hash(String, String) = {} of String => String,
        @snapshot_log : Array({Int64, Int64})? = nil,
        @refs : Hash(String, JSON::Any) = {} of String => JSON::Any,
        @extra : Hash(String, JSON::Any) = {} of String => JSON::Any,
        @next_row_id : Int64 = 0_i64,
      )
        @last_column_id = last_column_id || (@schemas.max_of?(&.max_field_id) || 0)
        @last_partition_id = last_partition_id || (@partition_specs.max_of?(&.max_field_id) || 999)
      end

      # Schema of the rows in `snapshot`.
      def schema_of(snapshot : IcebergSnapshot) : IcebergSchema
        snapshot.recorded_schema_id.try { |id| schema_by_id(id) } || current_schema
      end

      # Recorded paths of the previous metadata files, the oldest first.
      def metadata_log : Array(String)
        entries = @extra["metadata-log"]?.try(&.as_a?) || return [] of String
        entries.compact_map { |entry| entry["metadata-file"]?.try(&.as_s?) }
      end

      # All branches and tags, including `main` if the table has a current snapshot.
      def references : Hash(String, SnapshotRef)
        named = {} of String => SnapshotRef
        @refs.each { |name, ref| named[name] = SnapshotRef.from_json_any(ref) }
        named.delete("main")
        if id = @current_snapshot_id
          main = @refs["main"]?.try { |ref| SnapshotRef.from_json_any(ref) } || SnapshotRef.new(id)
          named["main"] = main.at(id)
        end
        named
      end

      # Branch or tag called `name`, or `nil`.
      def reference(name : String) : SnapshotRef?
        references[name]?
      end

      # All declared sort orders, including the unsorted order `0` if it is recorded.
      def sort_orders : Array(SortOrder)
        raw = @extra["sort-orders"]?.try(&.as_a?) || return [SortOrder.new]
        raw.map { |order| SortOrder.from_json_any(order) }
      end

      # Sort order that writers should use.
      def default_sort_order : SortOrder
        id = @extra["default-sort-order-id"]?.try(&.as_i?) || 0
        sort_orders.find { |order| order.order_id == id } || SortOrder.new
      end

      # Snapshot `id` followed by its ancestors, the newest first.
      def ancestors(id : Int64?) : Array(IcebergSnapshot)
        found = [] of IcebergSnapshot
        seen = Set(Int64).new
        while id && seen.add?(id) && (snapshot = snapshot_by_id(id))
          found << snapshot
          id = snapshot.parent_snapshot_id
        end
        found
      end

      # Returns the active `IcebergSchema` matching `#current_schema_id` (falling back to the last schema).
      def current_schema : IcebergSchema
        schema_by_id(@current_schema_id) || raise Arrow::SchemaError.new("Iceberg metadata has no schema #{@current_schema_id}")
      end

      # :nodoc:
      # Current schema with the fields that only other schemas have added at the end. Files
      # and partition specs may still refer to them.
      getter all_fields : IcebergSchema do
        current = current_schema
        known = Set(Int32).new
        current.each_field { |field| known << field.id }
        dropped = [] of IcebergField
        @schemas.reverse_each do |schema|
          schema.each_field do |field|
            next unless known.add?(field.id)
            # Nested fields go by their path.
            dropped << (schema.name_of(field.id).try { |name| field.with(name: name) } || field)
            field.each_nested { |inner| known << inner.id }
          end
        end
        dropped.empty? ? current : IcebergSchema.new(current.schema_id, current.fields + dropped, current.identifier_field_ids)
      end

      # Looks up a registered `IcebergSchema` by its `id`, returning `nil` if not found.
      def schema_by_id(id : Int32) : IcebergSchema?
        @schemas.find { |s| s.schema_id == id }
      end

      # Returns the default `IcebergPartitionSpec` matching `#default_spec_id` (falling back to the last spec).
      def default_partition_spec : IcebergPartitionSpec
        partition_spec_by_id(@default_spec_id) || raise Arrow::SchemaError.new("Iceberg metadata has no partition spec #{@default_spec_id}")
      end

      # Looks up a registered `IcebergPartitionSpec` by its `id`, returning `nil` if not found.
      def partition_spec_by_id(id : Int32) : IcebergPartitionSpec?
        @partition_specs.find { |p| p.spec_id == id }
      end

      # Returns the active `IcebergSnapshot` matching `#current_snapshot_id`, or `nil` if the table has no snapshots.
      def current_snapshot : IcebergSnapshot?
        if sid = @current_snapshot_id
          snapshot_by_id(sid) || raise Error.new("Iceberg metadata has no snapshot #{sid}, although it is the current one")
        else
          nil
        end
      end

      # Named branches and tags as stored in the metadata, including `main`.
      getter refs : Hash(String, JSON::Any)

      # `{timestamp_ms, snapshot_id}` of every change of the current snapshot, if recorded.
      getter snapshot_log : Array({Int64, Int64})?

      # Top-level metadata entries that this library does not interpret but preserves.
      getter extra : Hash(String, JSON::Any)

      # Copy of this metadata for the next table version. Everything not given is kept.
      #
      # Metadata files written after `logged_since` (milliseconds) are listed in the log beyond
      # the number that the table's properties ask for.
      def next_version(
        *,
        table_uuid : String = @table_uuid,
        location : String = @location,
        schemas : Array(IcebergSchema) = @schemas,
        current_schema_id : Int32 = @current_schema_id,
        partition_specs : Array(IcebergPartitionSpec) = @partition_specs,
        default_spec_id : Int32 = @default_spec_id,
        last_sequence_number : Int64 = @last_sequence_number,
        last_updated_ms : Int64 = Time.utc.to_unix_ms,
        last_column_id : Int32 = @last_column_id,
        last_partition_id : Int32 = @last_partition_id,
        current_snapshot_id : Int64? = @current_snapshot_id,
        snapshots : Array(IcebergSnapshot) = @snapshots,
        properties : Hash(String, String) = @properties,
        refs : Hash(String, JSON::Any) = @refs,
        extra : Hash(String, JSON::Any) = @extra,
        previous_location : String? = nil,
        format_version : Int32 = @format_version,
        next_row_id : Int64 = @next_row_id,
        logged_since : Int64 = Int64::MAX,
      ) : IcebergTableMetadata
        log = effective_snapshot_log
        if current_snapshot_id && current_snapshot_id != @current_snapshot_id
          log = log + [{last_updated_ms, current_snapshot_id}]
        end
        if snapshots.size < @snapshots.size
          kept = snapshots.map(&.snapshot_id).to_set
          # History is only valid from the last snapshot that is gone.
          if gone = log.rindex { |entry| !kept.includes?(entry[1]) }
            log = log[(gone + 1)..]
          end
          {"statistics", "partition-statistics"}.each do |key|
            entries = extra[key]?.try(&.as_a?) || next
            extra = extra.merge({key => JSON::Any.new(entries.select { |e| e["snapshot-id"]?.try(&.as_i64?).try { |id| kept.includes?(id) } })})
          end
        end
        if previous_location
          entry = JSON::Any.new({"timestamp-ms" => JSON::Any.new(@last_updated_ms), "metadata-file" => JSON::Any.new(previous_location)})
          previous = extra["metadata-log"]?.try(&.as_a?) || [] of JSON::Any
          keep = Math.max(1, properties["write.metadata.previous-versions-max"]?.try(&.to_i?) || 100)
          entries = previous + [entry]
          # Later versions stay listed even if there are more of them than the table wants.
          recent = entries.last(MAX_RECENT_METADATA).count { |e| (e["timestamp-ms"]?.try(&.as_i64?) || 0_i64) >= logged_since }
          extra = extra.merge({"metadata-log" => JSON::Any.new(entries.last(Math.max(keep, recent)))})
        end
        following = IcebergTableMetadata.new(
          table_uuid: table_uuid,
          location: location,
          schemas: schemas,
          current_schema_id: current_schema_id,
          partition_specs: partition_specs,
          default_spec_id: default_spec_id,
          last_sequence_number: last_sequence_number,
          last_updated_ms: last_updated_ms,
          last_column_id: last_column_id,
          last_partition_id: last_partition_id,
          current_snapshot_id: current_snapshot_id,
          snapshots: snapshots,
          format_version: format_version,
          next_row_id: next_row_id,
          metadata_version: @metadata_version + 1,
          properties: properties,
          snapshot_log: log,
          refs: refs,
          extra: extra,
        )
        following.extend_log_json(self)
        following
      end

      # :nodoc:
      # This metadata with only `snapshots`, for clients that did not ask for all.
      def with_snapshots(snapshots : Array(IcebergSnapshot)) : IcebergTableMetadata
        IcebergTableMetadata.new(
          table_uuid: @table_uuid,
          location: @location,
          schemas: @schemas,
          current_schema_id: @current_schema_id,
          partition_specs: @partition_specs,
          default_spec_id: @default_spec_id,
          last_sequence_number: @last_sequence_number,
          last_updated_ms: @last_updated_ms,
          last_column_id: @last_column_id,
          last_partition_id: @last_partition_id,
          current_snapshot_id: @current_snapshot_id,
          snapshots: snapshots,
          format_version: @format_version,
          next_row_id: @next_row_id,
          metadata_version: @metadata_version,
          properties: @properties,
          snapshot_log: effective_snapshot_log,
          refs: @refs,
          extra: @extra,
        )
      end

      # :nodoc:
      protected def effective_snapshot_log : Array({Int64, Int64})
        @snapshot_log || @snapshots.map { |s| {s.timestamp_ms, s.snapshot_id} }
      end

      # Looks up a retained `IcebergSnapshot` by its `id`, returning `nil` if not found.
      def snapshot_by_id(id : Int64) : IcebergSnapshot?
        # Mostly one of the latest is wanted, and the index has to be built for every version.
        @snapshots.last(32).reverse_each { |s| return s if s.snapshot_id == id }
        return if @snapshots.size <= 32
        index = @snapshot_index ||= @snapshots.to_h { |s| {s.snapshot_id, s} }
        index[id]?
      end

      @snapshot_index : Hash(Int64, IcebergSnapshot)?

      # Returns the latest snapshot committed at or before `timestamp_ms`.
      def snapshot_as_of(timestamp_ms : Int64) : IcebergSnapshot?
        found : {Int64, Int64}? = nil
        effective_snapshot_log.each do |entry|
          found = entry if entry[0] <= timestamp_ms && (found.nil? || entry[0] >= found[0])
        end
        found.try { |entry| snapshot_by_id(entry[1]) }
      end

      # The snapshot log as JSON, without the closing bracket.
      @log_json : String?

      private def log_json : String
        @log_json ||= String.build do |io|
          io << '['
          effective_snapshot_log.each_with_index { |entry, i| write_log_entry(io, entry, i == 0) }
        end
      end

      private def write_log_entry(io : IO, entry : {Int64, Int64}, first : Bool) : Nil
        io << ',' unless first
        io << %({"timestamp-ms":) << entry[0] << %(,"snapshot-id":) << entry[1] << '}'
      end

      # Takes over the JSON of the log of `previous`, which this version adds an entry to: a
      # commit should not have to write out the whole history of the table again.
      protected def extend_log_json(previous : IcebergTableMetadata) : Nil
        known = previous.@log_json || return
        before, log = previous.effective_snapshot_log, effective_snapshot_log
        if log.same?(before)
          @log_json = known
        elsif log.size == before.size + 1 && log.first == (before.first? || log.first)
          @log_json = String.build(known.bytesize + 80) do |io|
            io << known
            write_log_entry(io, log.last, before.empty?)
          end
        end
      end

      # Serializes this metadata document to an Apache Iceberg JSON string,
      # including the spec-compliant `schema.name-mapping.default` entry.
      def to_json_string : String
        snapshots = @snapshots.map(&.json_for(@format_version))
        # Most of a long-lived table's metadata are snapshots; growing the buffer would copy it.
        String.build(snapshots.sum(&.bytesize) + snapshots.size + log_json.bytesize + 4096) do |io|
          JSON.build(io) { |json| write_json(json, snapshots) }
        end
      end

      private def write_json(json : JSON::Builder, snapshots : Array(String)) : Nil
        json.object do
          json.field "format-version", @format_version
          json.field "table-uuid", @table_uuid
          json.field "location", @location
          json.field "last-sequence-number", @last_sequence_number if @format_version > 1
          json.field "next-row-id", @next_row_id if @format_version > 2
          json.field "last-updated-ms", @last_updated_ms
          json.field "last-column-id", @last_column_id
          if @format_version == 1
            json.field("schema") { current_schema.to_json(json) }
            json.field("partition-spec") do
              json.array { default_partition_spec.fields.each(&.to_json(json)) }
            end
          end
          json.field "current-schema-id", @current_schema_id
          json.field "schemas" do
            json.array do
              @schemas.each(&.to_json(json))
            end
          end
          json.field "default-spec-id", @default_spec_id
          json.field "partition-specs" do
            json.array do
              @partition_specs.each(&.to_json(json))
            end
          end
          json.field "last-partition-id", @last_partition_id
          unless @extra.has_key?("sort-orders")
            json.field "default-sort-order-id", 0
            json.field "sort-orders" do
              json.array do
                json.object do
                  json.field "order-id", 0
                  json.field "fields" do
                    json.array { }
                  end
                end
              end
            end
          end
          json.field "properties" do
            json.object do
              @properties.each do |k, v|
                next if k == NameMapping::PROPERTY
                json.field k, v
              end
              # Apache Iceberg v2 Name Mapping (spec §Name Mapping Serialization):
              # allows Iceberg readers (DuckDB, Spark, Trino, PyIceberg) to map
              # Parquet columns without embedded Parquet field_ids to Iceberg field IDs.
              names = NameMapping.build(@schemas.map(&.fields), current_schema.fields, existing_name_mapping)
              json.field NameMapping::PROPERTY, names.to_json_string unless names.empty?
            end
          end
          if sid = @current_snapshot_id
            json.field "current-snapshot-id", sid
          elsif @format_version > 2
            json.field "current-snapshot-id", nil
          else
            json.field "current-snapshot-id", -1_i64
          end
          json.field "refs" do
            json.object do
              if sid = @current_snapshot_id
                json.field "main" do
                  json.object do
                    json.field "snapshot-id", sid
                    json.field "type", "branch"
                    @refs["main"]?.try &.as_h?.try &.each do |k, v|
                      json.field k, v unless k == "snapshot-id" || k == "type"
                    end
                  end
                end
              end
              @refs.each { |name, ref| json.field name, ref unless name == "main" }
            end
          end
          json.field "snapshots" do
            json.array do
              snapshots.each { |snapshot| json.raw(snapshot) }
            end
          end
          json.field("snapshot-log") { json.raw(log_json + ']') }
          unless @extra.has_key?("metadata-log")
            json.field "metadata-log" do
              json.array { }
            end
          end
          @extra.each { |k, v| json.field k, v }
        end
      end

      # :nodoc:
      # Names of fields in files without ids according to the stored `schema.name-mapping.default`.
      getter existing_name_mapping : NameMapping? do
        @properties[NameMapping::PROPERTY]?.try { |raw| NameMapping.parse(raw) }
      end

      # Parses an Apache Iceberg metadata JSON string into `IcebergTableMetadata`.
      # Raises `Arrow::Error` if the format version is unsupported or JSON is malformed.
      def self.from_json_string(raw : String, metadata_version : Int32 = 1) : IcebergTableMetadata
        from_json_string(raw, metadata_version, nil)
      end

      # :nodoc:
      # Shares snapshots with `known`, an earlier version.
      def self.from_json_string(raw : String, metadata_version : Int32, known : IcebergTableMetadata?) : IcebergTableMetadata
        raw, snapshots = without_known(raw, known)
        raise Arrow::Error.new("Failed to parse Iceberg TableMetadata JSON: invalid UTF-8") unless raw.valid_encoding?
        from_json_any(JSON.parse(raw), metadata_version, snapshots)
      rescue ex : JSON::ParseException
        raise Arrow::Error.new("Failed to parse Iceberg TableMetadata JSON: #{ex.message}")
      end

      # Fields that are kept as they are, but have to list objects.
      private LISTS = {"metadata-log", "sort-orders", "statistics", "partition-statistics", "encryption-keys"}

      # Number of snapshots below which looking for known ones is not worth it.
      private MIN_KNOWN_SNAPSHOTS = 16

      # :nodoc:
      # `raw`, which contains table metadata, without the snapshots at its start that `known`
      # has as well, and those snapshots. Most of the metadata of a long-lived table are
      # snapshots, which do not have to be parsed again with every commit. This finds them if
      # they were written like this library does it.
      def self.without_known(raw : String, known : IcebergTableMetadata?) : {String, Array(IcebergSnapshot)}
        nothing = {raw, [] of IcebergSnapshot}
        return nothing if known.nil? || known.snapshots.size < MIN_KNOWN_SNAPSHOTS
        # The quotes of this cannot be a part of a string.
        start = raw.byte_index(%("snapshots":[)) || return nothing
        start += %("snapshots":[).bytesize
        bytes = raw.to_slice
        position = start
        count = 0
        known.snapshots.each do |snapshot|
          text = snapshot.json_for(known.format_version).to_slice
          from = count == 0 ? position : position + 1
          break unless from + text.size < bytes.size && bytes[from, text.size] == text
          break unless count == 0 || bytes[position] === ','
          break unless bytes[from + text.size].in?(','.ord, ']'.ord)
          position = from + text.size
          count += 1
        end
        return nothing if count == 0
        position += 1 if bytes[position] === ','
        rest = String.build(bytes.size - position + start) do |io|
          io.write(bytes[0, start])
          io.write(bytes[position..])
        end
        {rest, known.snapshots.first(count)}
      end

      # Identifier for a table that has none, the same whenever its metadata is read.
      private def self.unidentified(parsed : JSON::Any) : String
        UUID.v5(parsed["location"].as_s, UUID.new("6ba7b811-9dad-11d1-80b4-00c04fd430c8")).to_s
      end

      # Parses already parsed Apache Iceberg metadata JSON.
      # Raises `Arrow::Error` if the format version is unsupported or JSON is malformed.
      def self.from_json_any(parsed : JSON::Any, metadata_version : Int32 = 1) : IcebergTableMetadata
        from_json_any(parsed, metadata_version, [] of IcebergSnapshot)
      end

      # :nodoc:
      # Parses metadata from which `#without_known` removed the snapshots `known`.
      def self.from_json_any(parsed : JSON::Any, metadata_version : Int32, known : Array(IcebergSnapshot)) : IcebergTableMetadata
        raise Arrow::Error.new("Failed to parse Iceberg TableMetadata JSON: not an object") unless parsed.as_h?
        format_ver = parsed["format-version"]?.try(&.as_i?) || 2
        unless FORMAT_VERSIONS.includes?(format_ver)
          raise Arrow::Error.new("Unsupported Iceberg format-version #{format_ver}, expected #{FORMAT_VERSIONS}")
        end
        next_row_id = parsed["next-row-id"]?.try(&.as_i64?)
        if format_ver > 2 && (next_row_id.nil? || next_row_id < 0)
          raise Arrow::Error.new("Iceberg format version #{format_ver} metadata lacks a valid 'next-row-id'")
        end

        # Version 1 may only have the current schema and partition spec.
        raw_schemas = parsed["schemas"]?.try(&.as_a?) || parsed["schema"]?.try { |s| [s] }
        raise Arrow::SchemaError.new("Iceberg metadata missing 'schemas'") unless raw_schemas
        schemas = raw_schemas.map { |s| IcebergSchema.from_json_any(s) }

        raw_specs = parsed["partition-specs"]?.try(&.as_a?) || parsed["partition-spec"]?.try { |s| [s] }
        specs = if raw_specs && !raw_specs.empty?
                  raw_specs.map { |p| IcebergPartitionSpec.from_json_any(p) }
                else
                  [IcebergPartitionSpec.unpartitioned]
                end
        default_schema_id = parsed["schemas"]? ? 0 : schemas.first.schema_id
        default_spec_id = parsed["partition-specs"]? ? 0 : specs.first.spec_id

        raw_snaps = parsed["snapshots"]?.try(&.as_a?)
        snapshots = known.dup
        raw_snaps.try &.each { |s| snapshots << IcebergSnapshot.from_json_any(s) }

        cur_snap_id = parsed["current-snapshot-id"]?.try(&.as_i64?)
        cur_snap_id = nil if cur_snap_id == -1_i64

        props = {} of String => String
        if raw_props = parsed["properties"]?.try(&.as_h?)
          raw_props.each { |k, v| props[k] = v.as_s? || v.to_json }
        end

        log = parsed["snapshot-log"]?.try(&.as_a?).try &.map do |e|
          {e["timestamp-ms"].as_i64, e["snapshot-id"].as_i64}
        end
        refs = parsed["refs"]?.try(&.as_h?) || {} of String => JSON::Any
        refs.each_value { |ref| SnapshotRef.from_json_any(ref) }
        extra = parsed.as_h.reject { |k, _| INTERPRETED_KEYS.includes?(k) }
        LISTS.each { |key| extra[key]?.try(&.as_a?).try &.each(&.as_h) }

        # Version 1 does not require an identifier; it gets one with the next commit.
        uuid = parsed["table-uuid"]?.try(&.as_s?) || (format_ver == 1 ? unidentified(parsed) : parsed["table-uuid"].as_s)

        new(
          table_uuid: uuid,
          location: parsed["location"].as_s,
          schemas: schemas,
          current_schema_id: parsed["current-schema-id"]?.try(&.as_i?) || default_schema_id,
          partition_specs: specs,
          default_spec_id: parsed["default-spec-id"]?.try(&.as_i?) || default_spec_id,
          last_sequence_number: parsed["last-sequence-number"]?.try(&.as_i64?) || 0_i64,
          last_updated_ms: parsed["last-updated-ms"]?.try(&.as_i64?) || 0_i64,
          last_column_id: parsed["last-column-id"]?.try(&.as_i?),
          last_partition_id: parsed["last-partition-id"]?.try(&.as_i?),
          current_snapshot_id: cur_snap_id,
          snapshots: snapshots,
          format_version: format_ver,
          metadata_version: metadata_version,
          properties: props,
          snapshot_log: log,
          refs: refs,
          extra: extra,
          next_row_id: next_row_id || 0_i64,
        )
      rescue ex : Arrow::Error
        raise ex
      rescue ex
        raise Arrow::Error.new("Failed to parse Iceberg TableMetadata JSON: #{ex.message}")
      end
    end

    # Short alias for `IcebergTableMetadata`.
    alias TableMetadata = IcebergTableMetadata
  end
end
