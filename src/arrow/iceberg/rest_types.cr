require "json"
require "uri"
require "./errors"
require "./schema"
require "./metadata"
require "./read_restrictions"

module Arrow
  module Iceberg
    # Apache Iceberg REST Catalog namespace encoding utilities (ASCII Unit Separator `\x1F`).
    #
    # ```
    # encoded = Arrow::Iceberg::RestEncoding.encode_namespace(["prod", "analytics"])
    # Arrow::Iceberg::RestEncoding.decode_namespace(encoded) # => ["prod", "analytics"]
    # ```
    module RestEncoding
      extend self

      # ASCII Unit Separator (`\u001F`) used to join multi-level Iceberg REST namespaces.
      NAMESPACE_SEPARATOR = "\u001F"

      # Normalizes a namespace given as an `Array(String)` or separator-delimited `String`
      # into a non-empty `Array(String)`. Raises `ArgumentError` if empty.
      def normalize_namespace(ns : Array(String) | String) : Array(String)
        if ns.is_a?(Array(String))
          raise ArgumentError.new("Iceberg namespace cannot be empty") if ns.empty?
          ns
        else
          raise ArgumentError.new("Iceberg namespace cannot be empty") if ns.empty?
          if ns.includes?(NAMESPACE_SEPARATOR)
            ns.split(NAMESPACE_SEPARATOR)
          else
            [ns]
          end
        end
      end

      # URL-encodes a multi-level namespace for use in REST path segments and query parameters.
      # Servers may ask for another `separator` in their configuration.
      def encode_namespace(ns : Array(String) | String, separator : String = NAMESPACE_SEPARATOR) : String
        parts = normalize_namespace(ns)
        URI.encode_path_segment(parts.join(separator))
      end

      # Decodes a URL-encoded REST namespace string back into its component parts.
      def decode_namespace(encoded : String) : Array(String)
        decoded = URI.decode(encoded)
        decoded.split(NAMESPACE_SEPARATOR)
      end
    end

    # :nodoc:
    module RestJson
      # String properties of the JSON object `any`.
      def self.strings(any : JSON::Any?) : Hash(String, String)
        properties = {} of String => String
        any.try(&.as_h?).try &.each { |k, v| properties[k] = v.as_s? || v.to_json unless v.raw.nil? }
        properties
      end

      # Runs the block, raising errors about missing or mistyped fields as `CatalogError`.
      def self.parse(what : String, & : -> T) : T forall T
        yield
      rescue ex : JSON::ParseException | KeyError | TypeCastError | OverflowError | ArgumentError
        raise CatalogError.new("Invalid Iceberg REST #{what}: #{ex.message}", cause: ex)
      rescue ex : Exception
        # `JSON::Any#[]` raises this for values of other types.
        raise ex unless RestJson.mistyped?(ex)
        raise CatalogError.new("Invalid Iceberg REST #{what}: #{ex.message}", cause: ex)
      end

      # Whether `ex` was raised by `JSON::Any` for being accessed as another type.
      def self.mistyped?(ex : Exception) : Bool
        ex.class == ::Exception && ex.message.try(&.starts_with?("Expected ")) == true
      end
    end

    # Server configuration returned by `GET /v1/config`.
    #
    # ```
    # cfg = Arrow::Iceberg::CatalogConfig.new(
    #   defaults: {"warehouse" => "s3://bucket/wh"},
    #   overrides: {"prefix" => "prod"},
    # )
    # cfg.prefix    # => "prod"
    # cfg.warehouse # => "s3://bucket/wh"
    # ```
    struct CatalogConfig
      # Default client configuration properties supplied by the REST catalog server.
      getter defaults : Hash(String, String)

      # Server-enforced configuration overrides that take precedence over `#defaults`.
      getter overrides : Hash(String, String)

      # Endpoints the server supports, e.g. `"POST /v1/{prefix}/transactions/commit"`, or
      # `nil` if it does not tell.
      getter endpoints : Array(String)?

      # ISO 8601 duration for which the server recognizes repeated requests by their
      # `Idempotency-Key`, or `nil` if it does not support that.
      getter idempotency_key_lifetime : String?

      # Creates a new `CatalogConfig` with optional `defaults` and `overrides` maps.
      def initialize(
        @defaults : Hash(String, String) = {} of String => String,
        @overrides : Hash(String, String) = {} of String => String,
        @endpoints : Array(String)? = nil,
        @idempotency_key_lifetime : String? = nil,
      )
      end

      # Configuration of a client with the properties `client`: they replace the defaults, and
      # are replaced by the overrides.
      def apply(client : Hash(String, String)) : Hash(String, String)
        @defaults.merge(client).merge(@overrides)
      end

      # Separator of the levels of a namespace in URLs.
      def namespace_separator : String
        raw = @overrides["namespace-separator"]? || @defaults["namespace-separator"]?
        raw ? URI.decode(raw) : RestEncoding::NAMESPACE_SEPARATOR
      end

      # Returns the normalized catalog path prefix (stripped of leading/trailing `/`), or `nil`.
      def prefix : String?
        raw = @overrides["prefix"]? || @defaults["prefix"]?
        raw && !raw.empty? ? raw.strip('/') : nil
      end

      # Returns the configured warehouse URI from `#overrides` or `#defaults`, or `nil`.
      def warehouse : String?
        @overrides["warehouse"]? || @defaults["warehouse"]?
      end

      # Deserializes a `CatalogConfig` from a parsed `GET /v1/config` JSON payload.
      def self.from_json_any(any : JSON::Any) : CatalogConfig
        new(
          RestJson.strings(any["defaults"]?),
          RestJson.strings(any["overrides"]?),
          any["endpoints"]?.try(&.as_a?).try(&.compact_map(&.as_s?)),
          any["idempotency-key-lifetime"]?.try(&.as_s?),
        )
      end
    end

    # OAuth2 Bearer token returned by `POST /v1/oauth/tokens`.
    #
    # ```
    # token = Arrow::Iceberg::OAuthToken.new("eyJ...", expires_at: Time.utc + 1.hour)
    # token.expired? # => false
    # ```
    class OAuthToken
      # Raw OAuth2 access token string sent in the `Authorization: Bearer` header.
      getter access_token : String

      # OAuth2 token type (typically `"bearer"`).
      getter token_type : String

      # UTC expiration timestamp of this token, or `nil` if non-expiring.
      getter expires_at : Time?

      # Optional OAuth2 scope granted to this token.
      getter scope : String?

      def_equals @access_token, @token_type, @expires_at, @scope

      # Creates a new `OAuthToken`.
      def initialize(
        @access_token : String,
        @token_type : String = "bearer",
        @expires_at : Time? = nil,
        @scope : String? = nil,
      )
      end

      # Returns `true` if the token has expired or will expire within `leeway`.
      def expired?(leeway : Time::Span = 30.seconds) : Bool
        if exp = @expires_at
          Time.utc >= (exp - leeway)
        else
          false
        end
      end
    end

    # Fully qualified Iceberg REST table identifier (`namespace` + `name`).
    #
    # ```
    # ident = Arrow::Iceberg::TableIdentifier.new(["analytics"], "orders")
    # ident.namespace # => ["analytics"]
    # ident.name      # => "orders"
    # ```
    struct TableIdentifier
      # Multi-level namespace path containing the table.
      getter namespace : Array(String)

      # Unqualified table name.
      getter name : String

      # Creates a new `TableIdentifier` for `namespace` and `name`.
      def initialize(@namespace : Array(String), @name : String)
      end

      # Serializes this identifier to Iceberg REST JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "namespace" do
            json.array { @namespace.each { |part| json.string(part) } }
          end
          json.field "name", @name
        end
      end

      # Deserializes a `TableIdentifier` from parsed Iceberg REST JSON.
      def self.from_json_any(any : JSON::Any) : TableIdentifier
        ns = any["namespace"].as_a.map(&.as_s)
        name = any["name"].as_s
        new(ns, name)
      end

      # Returns `true` if `other` refers to the same `#namespace` and `#name`.
      def ==(other : TableIdentifier) : Bool
        @namespace == other.namespace && @name == other.name
      end
    end

    # Optimistic concurrency control requirement sent in `POST /v1/namespaces/{ns}/tables/{table}`.
    #
    # ```
    # reqs = [
    #   Arrow::Iceberg::TableRequirement.assert_table_uuid(meta.table_uuid),
    #   Arrow::Iceberg::TableRequirement.assert_ref_snapshot_id("main", meta.current_snapshot_id),
    # ]
    # ```
    struct TableRequirement
      # Requirement discriminator string (e.g., `"assert-table-uuid"`, `"assert-ref-snapshot-id"`).
      getter type : String

      # Expected table UUID for `"assert-table-uuid"`.
      getter uuid : String?

      # Snapshot reference name (e.g., `"main"`) for `"assert-ref-snapshot-id"`.
      getter ref : String?

      # Expected snapshot ID for `"assert-ref-snapshot-id"`, or `nil` when asserting no snapshot exists.
      getter snapshot_id : Int64?

      # Expected highest assigned field ID for `"assert-last-assigned-field-id"`.
      getter last_assigned_field_id : Int32?

      # Expected active schema ID for `"assert-current-schema-id"`.
      getter current_schema_id : Int32?

      # Expected highest assigned partition field ID for `"assert-last-assigned-partition-id"`.
      getter last_assigned_partition_id : Int32?

      # Expected default sort order ID for `"assert-default-sort-order-id"`.
      getter default_sort_order_id : Int32?

      # Expected default partition spec ID for `"assert-default-spec-id"`.
      getter default_spec_id : Int32?

      # Returns `true` if `snapshot-id` was explicitly present (including JSON `null`).
      getter? has_snapshot_id : Bool

      # Creates a new `TableRequirement`. Prefer the typed factory methods such as
      # `.assert_table_uuid` and `.assert_ref_snapshot_id`.
      def initialize(
        @type : String,
        @uuid : String? = nil,
        @ref : String? = nil,
        @snapshot_id : Int64? = nil,
        @last_assigned_field_id : Int32? = nil,
        @current_schema_id : Int32? = nil,
        @last_assigned_partition_id : Int32? = nil,
        @default_sort_order_id : Int32? = nil,
        @default_spec_id : Int32? = nil,
        @has_snapshot_id : Bool = false,
      )
      end

      # Builds an `"assert-create"` requirement asserting that the table does not yet exist.
      def self.assert_create : TableRequirement
        new("assert-create")
      end

      # Builds an `"assert-table-uuid"` requirement asserting the table's UUID matches `uuid`.
      def self.assert_table_uuid(uuid : String) : TableRequirement
        new("assert-table-uuid", uuid: uuid)
      end

      # Builds an `"assert-ref-snapshot-id"` requirement asserting branch/tag `ref` points to `snapshot_id`.
      def self.assert_ref_snapshot_id(ref : String, snapshot_id : Int64?) : TableRequirement
        new("assert-ref-snapshot-id", ref: ref, snapshot_id: snapshot_id, has_snapshot_id: true)
      end

      # Builds an `"assert-current-schema-id"` requirement asserting the active schema ID equals `schema_id`.
      def self.assert_current_schema_id(schema_id : Int32) : TableRequirement
        new("assert-current-schema-id", current_schema_id: schema_id)
      end

      # Builds an `"assert-last-assigned-field-id"` requirement asserting the last column ID equals `field_id`.
      def self.assert_last_assigned_field_id(field_id : Int32) : TableRequirement
        new("assert-last-assigned-field-id", last_assigned_field_id: field_id)
      end

      # Builds an `"assert-default-spec-id"` requirement asserting the default partition spec ID equals `spec_id`.
      def self.assert_default_spec_id(spec_id : Int32) : TableRequirement
        new("assert-default-spec-id", default_spec_id: spec_id)
      end

      # Builds an `"assert-last-assigned-partition-id"` requirement asserting the last partition field ID equals `partition_id`.
      def self.assert_last_assigned_partition_id(partition_id : Int32) : TableRequirement
        new("assert-last-assigned-partition-id", last_assigned_partition_id: partition_id)
      end

      # Builds an `"assert-default-sort-order-id"` requirement asserting the default sort order ID equals `order_id`.
      def self.assert_default_sort_order_id(order_id : Int32) : TableRequirement
        new("assert-default-sort-order-id", default_sort_order_id: order_id)
      end

      # Builds an `"assert-view-uuid"` requirement asserting that a view's UUID matches `uuid`.
      def self.assert_view_uuid(uuid : String) : TableRequirement
        new("assert-view-uuid", uuid: uuid)
      end

      # Serializes this requirement to Iceberg REST JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "type", @type
          if u = @uuid
            json.field "uuid", u
          end
          if r = @ref
            json.field "ref", r
          end
          if @has_snapshot_id
            if sid = @snapshot_id
              json.field "snapshot-id", sid
            else
              json.field "snapshot-id", nil
            end
          end
          if fid = @last_assigned_field_id
            json.field "last-assigned-field-id", fid
          end
          if csid = @current_schema_id
            json.field "current-schema-id", csid
          end
          if order_id = @default_sort_order_id
            json.field "default-sort-order-id", order_id
          end
          if pid = @last_assigned_partition_id
            json.field "last-assigned-partition-id", pid
          end
          if dsid = @default_spec_id
            json.field "default-spec-id", dsid
          end
        end
      end

      # Deserializes a `TableRequirement` from parsed Iceberg REST JSON.
      def self.from_json_any(any : JSON::Any) : TableRequirement
        t = any["type"].as_s
        has_sid = any.as_h.has_key?("snapshot-id")
        sid = has_sid ? any["snapshot-id"].as_i64? : nil
        new(
          type: t,
          uuid: any["uuid"]?.try(&.as_s?),
          ref: any["ref"]?.try(&.as_s?),
          snapshot_id: sid,
          last_assigned_field_id: any["last-assigned-field-id"]?.try(&.as_i?),
          current_schema_id: any["current-schema-id"]?.try(&.as_i?),
          last_assigned_partition_id: any["last-assigned-partition-id"]?.try(&.as_i?),
          default_sort_order_id: any["default-sort-order-id"]?.try(&.as_i?),
          default_spec_id: any["default-spec-id"]?.try(&.as_i?),
          has_snapshot_id: has_sid,
        )
      end
    end

    # Metadata mutation sent in `POST /v1/namespaces/{ns}/tables/{table}`.
    #
    # ```
    # updates = [
    #   Arrow::Iceberg::TableUpdate.set_properties({"owner" => "data-eng"}),
    #   Arrow::Iceberg::TableUpdate.remove_properties(["deprecated-key"]),
    # ]
    # ```
    struct TableUpdate
      private PARSED_FIELDS = Set{
        "action", "schema", "last-column-id", "schema-id", "spec", "spec-id", "snapshot", "ref-name",
        "type", "snapshot-id", "updates", "removals", "location", "uuid", "format-version",
      }

      # Action discriminator string (e.g., `"add-snapshot"`, `"set-properties"`).
      getter action : String

      # Schema payload for `"add-schema"`.
      getter schema : IcebergSchema?

      # Highest column field ID for `"add-schema"`.
      getter last_column_id : Int32?

      # Target schema ID for `"set-current-schema"` (`-1` selects the last added schema).
      getter schema_id : Int32?

      # Partition specification payload for `"add-spec"`.
      getter spec : IcebergPartitionSpec?

      # Target partition spec ID for `"set-default-spec"` (`-1` selects the last added spec).
      getter spec_id : Int32?

      # Snapshot payload for `"add-snapshot"`.
      getter snapshot : IcebergSnapshot?

      # Branch or tag name (e.g., `"main"`) for `"set-snapshot-ref"`.
      getter ref_name : String?

      # Reference type (`"branch"` or `"tag"`) for `"set-snapshot-ref"`.
      getter ref_type : String?

      # Target snapshot ID for `"set-snapshot-ref"`.
      getter snapshot_id : Int64?

      # Property key-value pairs to add or overwrite for `"set-properties"`.
      getter updates : Hash(String, String)?

      # Property keys to delete for `"remove-properties"`.
      getter removals : Array(String)?

      # New table storage location URI for `"set-location"`.
      getter location : String?

      # New table UUID for `"assign-uuid"`.
      getter uuid : String?

      # Target format version for `"upgrade-format-version"`.
      getter format_version : Int32?

      # Creates a new `TableUpdate`. Prefer the typed factory methods such as
      # `.add_snapshot`, `.set_snapshot_ref`, and `.set_properties`.
      def initialize(
        @action : String,
        @schema : IcebergSchema? = nil,
        @last_column_id : Int32? = nil,
        @schema_id : Int32? = nil,
        @spec : IcebergPartitionSpec? = nil,
        @spec_id : Int32? = nil,
        @snapshot : IcebergSnapshot? = nil,
        @ref_name : String? = nil,
        @ref_type : String? = nil,
        @snapshot_id : Int64? = nil,
        @updates : Hash(String, String)? = nil,
        @removals : Array(String)? = nil,
        @location : String? = nil,
        @uuid : String? = nil,
        @format_version : Int32? = nil,
        @fields : Hash(String, JSON::Any) = {} of String => JSON::Any,
      )
      end

      # Other fields of the update by name, e.g. `"snapshot-ids"`.
      getter fields : Hash(String, JSON::Any)

      # Builds an `"add-schema"` update registering `schema` (with optional `last_column_id`).
      def self.add_schema(schema : IcebergSchema, last_column_id : Int32? = nil) : TableUpdate
        new("add-schema", schema: schema, last_column_id: last_column_id || schema.max_field_id)
      end

      # Builds a `"set-current-schema"` update switching the active schema to `schema_id`.
      def self.set_current_schema(schema_id : Int32) : TableUpdate
        new("set-current-schema", schema_id: schema_id)
      end

      # Builds an `"add-spec"` update registering a new `IcebergPartitionSpec`.
      def self.add_spec(spec : IcebergPartitionSpec) : TableUpdate
        new("add-spec", spec: spec)
      end

      # Builds a `"set-default-spec"` update switching the default partition spec to `spec_id`.
      def self.set_default_spec(spec_id : Int32) : TableUpdate
        new("set-default-spec", spec_id: spec_id)
      end

      # Builds an `"add-snapshot"` update appending `snapshot` to table metadata.
      def self.add_snapshot(snapshot : IcebergSnapshot) : TableUpdate
        new("add-snapshot", snapshot: snapshot)
      end

      # Builds a `"set-snapshot-ref"` update pointing `ref_name` (`"branch"` or `"tag"`) to `snapshot_id`.
      def self.set_snapshot_ref(ref_name : String, snapshot_id : Int64, ref_type : String = "branch") : TableUpdate
        new("set-snapshot-ref", ref_name: ref_name, ref_type: ref_type, snapshot_id: snapshot_id)
      end

      # Builds a `"set-snapshot-ref"` update for a branch or tag including its retention settings.
      def self.set_snapshot_ref(ref_name : String, ref : SnapshotRef) : TableUpdate
        fields = ref.to_json_any.as_h.reject("snapshot-id", "type")
        new("set-snapshot-ref", ref_name: ref_name, ref_type: ref.type, snapshot_id: ref.snapshot_id, fields: fields)
      end

      # Builds a `"remove-snapshot-ref"` update removing a branch or tag.
      def self.remove_snapshot_ref(ref_name : String) : TableUpdate
        new("remove-snapshot-ref", ref_name: ref_name)
      end

      # Builds a `"remove-snapshots"` update removing snapshots by id.
      def self.remove_snapshots(snapshot_ids : Array(Int64)) : TableUpdate
        new("remove-snapshots", fields: {"snapshot-ids" => JSON::Any.new(snapshot_ids.map { |id| JSON::Any.new(id) })})
      end

      # Builds an `"add-sort-order"` update registering `order`.
      def self.add_sort_order(order : SortOrder) : TableUpdate
        new("add-sort-order", fields: {"sort-order" => order.to_json_any})
      end

      # Builds a `"set-default-sort-order"` update switching the default to `order_id` (`-1`
      # selects the last added sort order).
      def self.set_default_sort_order(order_id : Int32) : TableUpdate
        new("set-default-sort-order", fields: {"sort-order-id" => JSON::Any.new(order_id.to_i64)})
      end

      # Builds a `"set-properties"` update setting or updating table properties.
      def self.set_properties(updates : Hash(String, String)) : TableUpdate
        new("set-properties", updates: updates)
      end

      # Builds a `"remove-properties"` update removing table properties by key.
      def self.remove_properties(removals : Array(String)) : TableUpdate
        new("remove-properties", removals: removals)
      end

      # Builds a `"set-location"` update changing the table's root storage `location`.
      def self.set_location(location : String) : TableUpdate
        new("set-location", location: location)
      end

      # Builds an `"assign-uuid"` update assigning `uuid` to the table.
      def self.assign_uuid(uuid : String) : TableUpdate
        new("assign-uuid", uuid: uuid)
      end

      # Builds an `"upgrade-format-version"` update setting the table format version.
      def self.upgrade_format_version(format_version : Int32) : TableUpdate
        new("upgrade-format-version", format_version: format_version)
      end

      # Builds an `"add-view-version"` update adding `version` to a view.
      def self.add_view_version(version : ViewVersion) : TableUpdate
        new("add-view-version", fields: {"view-version" => version.to_json_any})
      end

      # Builds a `"set-current-view-version"` update switching a view to the version
      # `version_id` (`-1` selects the last added version).
      def self.set_current_view_version(version_id : Int32) : TableUpdate
        new("set-current-view-version", fields: {"view-version-id" => JSON::Any.new(version_id.to_i64)})
      end

      # Serializes this metadata update to Iceberg REST JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "action", @action
          if s = @schema
            json.field "schema" { s.to_json(json) }
          end
          if lcid = @last_column_id
            json.field "last-column-id", lcid
          end
          if sid = @schema_id
            json.field "schema-id", sid
          end
          if sp = @spec
            json.field "spec" { sp.to_json(json) }
          end
          if spid = @spec_id
            json.field "spec-id", spid
          end
          if snap = @snapshot
            json.field "snapshot" { snap.to_json(json, 3) }
          end
          if rn = @ref_name
            json.field "ref-name", rn
          end
          if rt = @ref_type
            json.field "type", rt
          end
          if snid = @snapshot_id
            json.field "snapshot-id", snid
          end
          if upd = @updates
            json.field "updates" do
              json.object { upd.each { |k, v| json.field k, v } }
            end
          end
          if rem = @removals
            json.field "removals" do
              json.array { rem.each { |k| json.string(k) } }
            end
          end
          if loc = @location
            json.field "location", loc
          end
          if u = @uuid
            json.field "uuid", u
          end
          if fv = @format_version
            json.field "format-version", fv
          end
          @fields.each { |name, value| json.field name, value }
        end
      end

      # Deserializes a `TableUpdate` from parsed Iceberg REST JSON.
      def self.from_json_any(any : JSON::Any) : TableUpdate
        action = any["action"].as_s
        schema = any["schema"]?.try { |s| IcebergSchema.from_json_any(s) }
        spec = any["spec"]?.try { |s| IcebergPartitionSpec.from_json_any(s) }
        snap = any["snapshot"]?.try { |s| IcebergSnapshot.from_json_any(s) }
        upd : Hash(String, String)? = nil
        if raw_u = any["updates"]?.try(&.as_h?)
          upd = {} of String => String
          raw_u.each { |k, v| upd[k] = v.as_s? || v.to_json }
        end
        rem : Array(String)? = nil
        if raw_r = any["removals"]?.try(&.as_a?)
          rem = raw_r.map(&.as_s)
        end
        new(
          action: action,
          schema: schema,
          last_column_id: any["last-column-id"]?.try(&.as_i?),
          schema_id: any["schema-id"]?.try(&.as_i?),
          spec: spec,
          spec_id: any["spec-id"]?.try(&.as_i?),
          snapshot: snap,
          ref_name: any["ref-name"]?.try(&.as_s?),
          ref_type: any["type"]?.try(&.as_s?),
          snapshot_id: any["snapshot-id"]?.try(&.as_i64?),
          updates: upd,
          removals: rem,
          location: any["location"]?.try(&.as_s?),
          uuid: any["uuid"]?.try(&.as_s?),
          format_version: any["format-version"]?.try(&.as_i?),
          fields: any.as_h.reject { |name, _| PARSED_FIELDS.includes?(name) },
        )
      end
    end

    # Credentials that a catalog vends for the files below a location.
    struct StorageCredential
      # Location the credentials are for, e.g. `"s3://bucket/table"`.
      getter prefix : String

      # Settings of the storage client, e.g. `"s3.access-key-id"`.
      getter config : Hash(String, String)

      def_equals_and_hash @prefix, @config

      # Creates credentials for `prefix`.
      def initialize(@prefix : String, @config : Hash(String, String))
      end

      # Most specific of `credentials` for `location`.
      def self.for(credentials : Array(StorageCredential), location : String) : StorageCredential?
        credentials.select { |c| location.starts_with?(c.prefix) }.max_by?(&.prefix.size)
      end

      # Credentials in the `storage-credentials` field of `any`.
      def self.list(any : JSON::Any) : Array(StorageCredential)
        entries = any["storage-credentials"]?.try(&.as_a?) || [] of JSON::Any
        entries.map { |entry| new(entry["prefix"].as_s, RestJson.strings(entry["config"]?)) }
      end

      # When the credentials expire, if `#config` tells.
      def expires_at : Time?
        StorageCredential.expiry(@config)
      end

      protected def self.expiry(config : Hash(String, String)) : Time?
        times = config.compact_map { |key, value| value.to_i64? if key.matches?(/expires-at(-ms)?(\.|\z)/) }
        times.min?.try { |ms| Time.unix_ms(ms.clamp(0_i64, 253_402_300_799_999_i64)) }
      end

      # Serializes these credentials to Iceberg REST JSON format.
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "prefix", @prefix
          json.field "config", @config
        end
      end
    end

    # Response envelope for create/load/commit table operations.
    #
    # ```
    # resp = client.load_table(["analytics"], "orders")
    # resp.metadata_location # => "mem://warehouse/analytics/orders/metadata/v1.metadata.json"
    # resp.metadata.table_uuid
    # ```
    struct LoadTableResponse
      # Storage URI or path of the table's current metadata JSON file.
      getter metadata_location : String

      # Parsed `IcebergTableMetadata` document returned by the catalog.
      getter metadata : IcebergTableMetadata

      # Per-table configuration properties returned alongside metadata.
      getter config : Hash(String, String)

      # Credentials for the storage of the table, if the catalog vends them.
      getter storage_credentials : Array(StorageCredential)

      # Creates a new `LoadTableResponse`.
      def initialize(
        @metadata_location : String,
        @metadata : IcebergTableMetadata,
        @config : Hash(String, String) = {} of String => String,
        @storage_credentials : Array(StorageCredential) = [] of StorageCredential,
        @read_restrictions : ReadRestrictions = ReadRestrictions.new,
      )
      end

      # What readers may see of the table.
      getter read_restrictions : ReadRestrictions

      # :nodoc:
      def with_metadata(metadata : IcebergTableMetadata) : LoadTableResponse
        LoadTableResponse.new(@metadata_location, metadata, @config, @storage_credentials, @read_restrictions)
      end

      # Configuration for accessing `location`: `#config` and the credentials for it.
      def storage_config(location : String = @metadata.location) : Hash(String, String)
        best = StorageCredential.for(@storage_credentials, location)
        best ? @config.merge(best.config) : @config
      end

      # Deserializes a `LoadTableResponse` from parsed Iceberg REST JSON.
      def self.from_json_any(any : JSON::Any) : LoadTableResponse
        from_json_any(any, [] of IcebergSnapshot)
      end

      # :nodoc:
      # Parses a response, sharing snapshots with `known`, an earlier version of the table.
      def self.from_json_string(raw : String, known : IcebergTableMetadata?) : LoadTableResponse
        raw, snapshots = IcebergTableMetadata.without_known(raw, known)
        from_json_any(JSON.parse(raw), snapshots)
      end

      private def self.from_json_any(any : JSON::Any, known : Array(IcebergSnapshot)) : LoadTableResponse
        location = any["metadata-location"]?.try(&.as_s?) || ""
        metadata = IcebergTableMetadata.from_json_any(any["metadata"], IcebergTable.extract_metadata_version(location), known)
        restrictions = any["read-restrictions"]?.try { |value| ReadRestrictions.from_json_any(value) unless value.raw.nil? }
        new(location, metadata, RestJson.strings(any["config"]?), StorageCredential.list(any), restrictions || ReadRestrictions.new)
      end
    end
  end
end
