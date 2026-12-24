require "json"
require "./schema"

module Arrow
  module Iceberg
    # Immutable point-in-time table snapshot in Apache Iceberg v2.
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
        @schema_id : Int32 = 0,
      )
      end

      # Serializes this snapshot to Apache Iceberg v2 JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "snapshot-id", @snapshot_id
          if pid = @parent_snapshot_id
            json.field "parent-snapshot-id", pid
          end
          json.field "sequence-number", @sequence_number
          json.field "timestamp-ms", @timestamp_ms
          json.field "manifest-list", @manifest_list
          json.field "summary" do
            json.object do
              @summary.each { |k, v| json.field k, v }
            end
          end
          json.field "schema-id", @schema_id
        end
      end

      # Deserializes an `IcebergSnapshot` from parsed Iceberg v2 JSON.
      def self.from_json_any(any : JSON::Any) : IcebergSnapshot
        summary = {} of String => String
        if raw_s = any["summary"]?.try(&.as_h?)
          raw_s.each { |k, v| summary[k] = v.as_s? || v.to_json }
        end

        new(
          snapshot_id: any["snapshot-id"].as_i64,
          parent_snapshot_id: any["parent-snapshot-id"]?.try(&.as_i64?),
          sequence_number: any["sequence-number"].as_i64,
          timestamp_ms: any["timestamp-ms"].as_i64,
          manifest_list: any["manifest-list"].as_s,
          summary: summary,
          schema_id: any["schema-id"]?.try(&.as_i?) || 0,
        )
      rescue ex : KeyError | TypeCastError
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
      # Iceberg table format version (always `2`).
      getter format_version : Int32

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
      )
        @last_column_id = last_column_id || (@schemas.max_of?(&.max_field_id) || 0)
        @last_partition_id = last_partition_id || (@partition_specs.max_of?(&.max_field_id) || 999)
      end

      # Returns the active `IcebergSchema` matching `#current_schema_id` (falling back to the last schema).
      def current_schema : IcebergSchema
        schema_by_id(@current_schema_id) || @schemas.last
      end

      # Looks up a registered `IcebergSchema` by its `id`, returning `nil` if not found.
      def schema_by_id(id : Int32) : IcebergSchema?
        @schemas.find { |s| s.schema_id == id }
      end

      # Returns the default `IcebergPartitionSpec` matching `#default_spec_id` (falling back to the last spec).
      def default_partition_spec : IcebergPartitionSpec
        partition_spec_by_id(@default_spec_id) || @partition_specs.last
      end

      # Looks up a registered `IcebergPartitionSpec` by its `id`, returning `nil` if not found.
      def partition_spec_by_id(id : Int32) : IcebergPartitionSpec?
        @partition_specs.find { |p| p.spec_id == id }
      end

      # Returns the active `IcebergSnapshot` matching `#current_snapshot_id`, or `nil` if the table has no snapshots.
      def current_snapshot : IcebergSnapshot?
        if sid = @current_snapshot_id
          snapshot_by_id(sid)
        else
          nil
        end
      end

      # Looks up a retained `IcebergSnapshot` by its `id`, returning `nil` if not found.
      def snapshot_by_id(id : Int64) : IcebergSnapshot?
        @snapshots.find { |s| s.snapshot_id == id }
      end

      # Returns the latest snapshot committed at or before `timestamp_ms`.
      def snapshot_as_of(timestamp_ms : Int64) : IcebergSnapshot?
        eligible = @snapshots.select { |s| s.timestamp_ms <= timestamp_ms }
        return nil if eligible.empty?
        eligible.max_by { |s| {s.timestamp_ms, s.sequence_number} }
      end

      # Serializes this metadata document to an Apache Iceberg v2 JSON string,
      # including the spec-compliant `schema.name-mapping.default` entry.
      def to_json_string : String
        JSON.build do |json|
          json.object do
            json.field "format-version", @format_version
            json.field "table-uuid", @table_uuid
            json.field "location", @location
            json.field "last-sequence-number", @last_sequence_number
            json.field "last-updated-ms", @last_updated_ms
            json.field "last-column-id", @last_column_id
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
            json.field "properties" do
              json.object do
                @properties.each do |k, v|
                  next if k == "schema.name-mapping.default"
                  json.field k, v
                end
                # Apache Iceberg v2 Name Mapping (spec §Name Mapping Serialization):
                # allows Iceberg readers (DuckDB, Spark, Trino, PyIceberg) to map
                # Parquet columns without embedded Parquet field_ids to Iceberg field IDs.
                name_mapping = build_name_mapping_json
                json.field "schema.name-mapping.default", name_mapping unless name_mapping.empty?
              end
            end
            if sid = @current_snapshot_id
              json.field "current-snapshot-id", sid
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
                    end
                  end
                end
              end
            end
            json.field "snapshots" do
              json.array do
                @snapshots.each(&.to_json(json))
              end
            end
            json.field "snapshot-log" do
              json.array do
                @snapshots.each do |s|
                  json.object do
                    json.field "timestamp-ms", s.timestamp_ms
                    json.field "snapshot-id", s.snapshot_id
                  end
                end
              end
            end
            json.field "metadata-log" do
              json.array { }
            end
          end
        end
      end

      private def build_name_mapping_json : String
        id_to_names = {} of Int32 => Array(String)
        @schemas.each do |s|
          s.fields.each do |f|
            names = id_to_names[f.id]? || (id_to_names[f.id] = [] of String)
            names << f.name unless names.includes?(f.name)
          end
        end
        return "" if id_to_names.empty?

        JSON.build do |json|
          json.array do
            id_to_names.keys.sort!.each do |fid|
              json.object do
                json.field "field-id", fid
                json.field "names" do
                  json.array do
                    id_to_names[fid].each { |n| json.string n }
                  end
                end
              end
            end
          end
        end
      end

      # Parses an Apache Iceberg v2 metadata JSON string into `IcebergTableMetadata`.
      # Raises `Arrow::Error` if the format version is unsupported or JSON is malformed.
      def self.from_json_string(raw : String, metadata_version : Int32 = 1) : IcebergTableMetadata
        parsed = JSON.parse(raw)
        format_ver = parsed["format-version"]?.try(&.as_i?) || 2
        raise Arrow::Error.new("Unsupported Iceberg format-version #{format_ver}, expected 2") unless format_ver == 2

        raw_schemas = parsed["schemas"]?.try(&.as_a?) || raise Arrow::SchemaError.new("Iceberg metadata missing 'schemas'")
        schemas = raw_schemas.map { |s| IcebergSchema.from_json_any(s) }

        raw_specs = parsed["partition-specs"]?.try(&.as_a?)
        specs = if raw_specs && !raw_specs.empty?
                  raw_specs.map { |p| IcebergPartitionSpec.from_json_any(p) }
                else
                  [IcebergPartitionSpec.unpartitioned]
                end

        raw_snaps = parsed["snapshots"]?.try(&.as_a?)
        snapshots = raw_snaps ? raw_snaps.map { |s| IcebergSnapshot.from_json_any(s) } : [] of IcebergSnapshot

        cur_snap_id = parsed["current-snapshot-id"]?.try(&.as_i64?)
        cur_snap_id = nil if cur_snap_id == -1_i64

        props = {} of String => String
        if raw_props = parsed["properties"]?.try(&.as_h?)
          raw_props.each { |k, v| props[k] = v.as_s? || v.to_json }
        end

        new(
          table_uuid: parsed["table-uuid"].as_s,
          location: parsed["location"].as_s,
          schemas: schemas,
          current_schema_id: parsed["current-schema-id"]?.try(&.as_i?) || 0,
          partition_specs: specs,
          default_spec_id: parsed["default-spec-id"]?.try(&.as_i?) || 0,
          last_sequence_number: parsed["last-sequence-number"]?.try(&.as_i64?) || 0_i64,
          last_updated_ms: parsed["last-updated-ms"]?.try(&.as_i64?) || 0_i64,
          last_column_id: parsed["last-column-id"]?.try(&.as_i?),
          last_partition_id: parsed["last-partition-id"]?.try(&.as_i?),
          current_snapshot_id: cur_snap_id,
          snapshots: snapshots,
          format_version: format_ver,
          metadata_version: metadata_version,
          properties: props,
        )
      rescue ex : JSON::ParseException | KeyError | TypeCastError
        raise Arrow::Error.new("Failed to parse Iceberg TableMetadata JSON: #{ex.message}")
      end
    end

    # Short alias for `IcebergTableMetadata`.
    alias TableMetadata = IcebergTableMetadata
  end
end
