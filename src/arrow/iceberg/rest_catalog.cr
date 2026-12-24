require "http/client"
require "http/server"
require "json"
require "random/secure"
require "sync"
require "uri"
require "uuid"
require "object-store"
require "./errors"
require "./schema"
require "./manifest"
require "./metadata"
require "./pruning"
require "./table"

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
      def encode_namespace(ns : Array(String) | String) : String
        parts = normalize_namespace(ns)
        URI.encode_path_segment(parts.join(NAMESPACE_SEPARATOR))
      end

      # Decodes a URL-encoded REST namespace string back into its component parts.
      def decode_namespace(encoded : String) : Array(String)
        decoded = URI.decode(encoded)
        decoded.split(NAMESPACE_SEPARATOR)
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

      # Creates a new `CatalogConfig` with optional `defaults` and `overrides` maps.
      def initialize(
        @defaults : Hash(String, String) = {} of String => String,
        @overrides : Hash(String, String) = {} of String => String,
      )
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
        defs = {} of String => String
        if d = any["defaults"]?.try(&.as_h?)
          d.each { |k, v| defs[k] = v.as_s? || v.to_json }
        end
        ovrs = {} of String => String
        if o = any["overrides"]?.try(&.as_h?)
          o.each { |k, v| ovrs[k] = v.as_s? || v.to_json }
        end
        new(defs, ovrs)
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
      )
      end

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
            json.field "snapshot" { snap.to_json(json) }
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
        )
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

      # Creates a new `LoadTableResponse`.
      def initialize(
        @metadata_location : String,
        @metadata : IcebergTableMetadata,
        @config : Hash(String, String) = {} of String => String,
      )
      end

      # Deserializes a `LoadTableResponse` from parsed Iceberg REST JSON.
      def self.from_json_any(any : JSON::Any) : LoadTableResponse
        meta_loc = any["metadata-location"]?.try(&.as_s?) || ""
        meta_ver = IcebergTable.extract_metadata_version(meta_loc)
        raw_meta = any["metadata"]
        meta = IcebergTableMetadata.from_json_string(raw_meta.to_json, metadata_version: meta_ver)
        cfg = {} of String => String
        if raw_cfg = any["config"]?.try(&.as_h?)
          raw_cfg.each { |k, v| cfg[k] = v.as_s? || v.to_json }
        end
        new(meta_loc, meta, cfg)
      end
    end

    # Apache Iceberg REST Catalog OpenAPI client implementing `Arrow::Dataset::Catalog`.
    #
    # Supports:
    # - `GET /v1/config` prefix & warehouse override discovery
    # - `POST /v1/oauth/tokens` (`client_credentials` + automatic Bearer token refresh)
    # - Namespace CRUD with nested `\x1F` encoding (`list`, `create`, `load`, `exists?`, `drop`)
    # - Table CRUD, existence checks, rename, and OCC atomic commits (mapping HTTP 409 to `ConflictError`)
    # - Direct opening of live Arrow-native `IcebergTable` instances backed by `::ObjectStore`
    #
    # Note: `#list_tables(namespace) : Array(String)` conforms to `Arrow::Dataset::Catalog`;
    # call `#list_table_identifiers(namespace) : Array(TableIdentifier)` for full identifiers.
    #
    # ```
    # client = Arrow::Iceberg::RestClient.new(
    #   "http://127.0.0.1:8181",
    #   default_store: store,
    # )
    # client.create_namespace(["analytics"])
    # client.create_table(["analytics"], "orders", schema)
    # names = client.list_tables(["analytics"])             # => ["orders"]
    # idents = client.list_table_identifiers(["analytics"]) # => [TableIdentifier(["analytics"], "orders")]
    # table = client.open_table(["analytics"], "orders")
    # ```
    class RestClient
      include Arrow::Dataset::Catalog

      # Base HTTP(S) URL of the Iceberg REST catalog server (without trailing slash).
      getter base_url : String

      # Warehouse identifier or URI passed to `GET /v1/config` or overridden by the server.
      getter warehouse : String?

      # Catalog routing prefix inserted after `/v1/` (e.g., `"prod"`), if configured.
      getter prefix : String?

      # Most recently fetched `CatalogConfig`, or `nil` if `#config` has not been called.
      getter catalog_config : CatalogConfig?

      # Registry resolving URI-based table locations (e.g., `s3://`, `mem://`) to `::ObjectStore` instances.
      getter object_stores : ::ObjectStore::ObjectStoreRegistry

      # Fallback `::ObjectStore` used when a table location has no URI scheme.
      getter default_store : ::ObjectStore?

      # HTTP connect and read timeout applied to catalog requests.
      getter timeout : Time::Span

      @uri : URI
      @static_token : String?
      @client_id : String?
      @client_secret : String?
      @oauth_scope : String
      @oauth_endpoint : String?
      @extra_headers : Hash(String, String)
      @oauth_token = Atomic(OAuthToken?).new(nil)

      # Creates a new `RestClient` targeting `base_url`.
      #
      # When `auto_fetch_config` is `true` (default), immediately invokes `#config`
      # (`GET /v1/config`) to discover any server-configured `#prefix` and `#warehouse`.
      # Accepts either a static Bearer `token` or OAuth2 `client_credentials`
      # (`oauth_credential: "id:secret"` or `client_id:` / `client_secret:`).
      def initialize(
        base_url : String,
        @warehouse : String? = nil,
        @prefix : String? = nil,
        token : String? = nil,
        oauth_credential : String? = nil,
        client_id : String? = nil,
        client_secret : String? = nil,
        @oauth_scope : String = "catalog",
        @oauth_endpoint : String? = nil,
        @object_stores : ::ObjectStore::ObjectStoreRegistry = ::ObjectStore::ObjectStoreRegistry.new,
        @default_store : ::ObjectStore? = nil,
        auto_fetch_config : Bool = true,
        headers : Hash(String, String) = {} of String => String,
        @timeout : Time::Span = 30.seconds,
      )
        @base_url = base_url.rstrip('/')
        @uri = URI.parse(@base_url)
        @static_token = token
        @extra_headers = headers.dup

        if cred = oauth_credential
          if idx = cred.index(':')
            @client_id = cred[0...idx]
            @client_secret = cred[(idx + 1)..]
          else
            @client_id = ""
            @client_secret = cred
          end
        else
          @client_id = client_id
          @client_secret = client_secret
        end

        if auto_fetch_config
          config
        end
      end

      # Exchanges OAuth2 `client_credentials` at `POST /v1/oauth/tokens` and caches the Bearer token.
      def authenticate! : OAuthToken
        cid = @client_id
        csec = @client_secret
        raise AuthError.new("OAuth2 credentials not configured for Arrow::Iceberg::RestClient") unless cid && csec

        form = URI::Params.build do |p|
          p.add("grant_type", "client_credentials")
          p.add("client_id", cid) unless cid.empty?
          p.add("client_secret", csec)
          p.add("scope", @oauth_scope) unless @oauth_scope.empty?
        end

        token_uri = if ep = @oauth_endpoint
                      URI.parse(ep)
                    else
                      @uri
                    end
        token_path = @oauth_endpoint ? (token_uri.path.empty? ? "/v1/oauth/tokens" : token_uri.path) : "#{base_path}/v1/oauth/tokens"

        req_headers = HTTP::Headers{
          "Content-Type" => "application/x-www-form-urlencoded",
          "Accept"       => "application/json",
        }
        @extra_headers.each { |k, v| req_headers[k] = v }

        resp = http_exec(token_uri, "POST", token_path, req_headers, form)
        unless resp.status_code == 200
          raise parse_error_response(resp)
        end

        parsed = JSON.parse(resp.body)
        access_token = parsed["access_token"].as_s
        token_type = parsed["token_type"]?.try(&.as_s?) || "bearer"
        expires_in = parsed["expires_in"]?.try(&.as_i64?)
        expires_at = expires_in ? (Time.utc + expires_in.seconds) : nil
        scope = parsed["scope"]?.try(&.as_s?)

        tok = OAuthToken.new(access_token, token_type, expires_at, scope)
        @oauth_token.set(tok)
        tok
      end

      # Returns the current cached OAuth2 token, if any.
      def current_oauth_token : OAuthToken?
        @oauth_token.get
      end

      # Discovers catalog prefix and warehouse overrides via `GET /v1/config`.
      def config : CatalogConfig
        path = "#{base_path}/v1/config"
        if wh = @warehouse
          path = "#{path}?warehouse=#{URI.encode_www_form(wh)}"
        end
        resp = request_json("GET", path)
        cfg = CatalogConfig.from_json_any(resp.not_nil!)
        @catalog_config = cfg
        if p = cfg.prefix
          @prefix = p
        end
        if wh = cfg.warehouse
          @warehouse = wh
        end
        cfg
      end

      # Alias for `#config` that discovers catalog prefix and warehouse overrides via `GET /v1/config`.
      def fetch_config : CatalogConfig
        config
      end

      # Lists namespaces (`GET /v1/[{prefix}/]namespaces`).
      def list_namespaces(parent : Array(String) | String | Nil = nil) : Array(Array(String))
        path = "#{v1_prefix}/namespaces"
        if parent
          encoded = RestEncoding.encode_namespace(parent)
          path = "#{path}?parent=#{encoded}"
        end
        parsed = request_json("GET", path).not_nil!
        raw = parsed["namespaces"]?.try(&.as_a?) || [] of JSON::Any
        raw.map { |ns| ns.as_a.map(&.as_s) }
      end

      # Creates a namespace (`POST /v1/[{prefix}/]namespaces`).
      def create_namespace(
        namespace : Array(String) | String,
        properties : Hash(String, String) = {} of String => String,
      ) : Hash(String, String)
        parts = RestEncoding.normalize_namespace(namespace)
        body = JSON.build do |json|
          json.object do
            json.field "namespace" do
              json.array { parts.each { |p| json.string(p) } }
            end
            json.field "properties" do
              json.object { properties.each { |k, v| json.field k, v } }
            end
          end
        end
        parsed = request_json("POST", "#{v1_prefix}/namespaces", body).not_nil!
        parse_properties(parsed["properties"]?)
      end

      # Loads namespace properties (`GET /v1/[{prefix}/]namespaces/{ns}`).
      def load_namespace_metadata(namespace : Array(String) | String) : Hash(String, String)
        enc = RestEncoding.encode_namespace(namespace)
        parsed = request_json("GET", "#{v1_prefix}/namespaces/#{enc}").not_nil!
        parse_properties(parsed["properties"]?)
      end

      # Checks whether a namespace exists (`HEAD /v1/[{prefix}/]namespaces/{ns}`).
      def namespace_exists?(namespace : Array(String) | String) : Bool
        enc = RestEncoding.encode_namespace(namespace)
        request_json("HEAD", "#{v1_prefix}/namespaces/#{enc}")
        true
      rescue NotFoundError
        false
      end

      # Drops an empty namespace (`DELETE /v1/[{prefix}/]namespaces/{ns}`).
      def drop_namespace(namespace : Array(String) | String) : Nil
        enc = RestEncoding.encode_namespace(namespace)
        request_json("DELETE", "#{v1_prefix}/namespaces/#{enc}")
        nil
      end

      # Lists table identifiers in a namespace (`GET /v1/[{prefix}/]namespaces/{ns}/tables`).
      def list_table_identifiers(namespace : Array(String) | String) : Array(TableIdentifier)
        enc = RestEncoding.encode_namespace(namespace)
        parsed = request_json("GET", "#{v1_prefix}/namespaces/#{enc}/tables").not_nil!
        raw = parsed["identifiers"]?.try(&.as_a?) || [] of JSON::Any
        raw.map { |id| TableIdentifier.from_json_any(id) }
      end

      # Lists table names in a namespace (`GET /v1/[{prefix}/]namespaces/{ns}/tables`).
      # Conforms to `Arrow::Dataset::Catalog#list_tables`. Call `#list_table_identifiers`
      # to obtain full `TableIdentifier` structs.
      def list_tables(namespace : Array(String) | String) : Array(String)
        list_table_identifiers(namespace).map(&.name)
      end

      # Checks whether a table exists (`HEAD /v1/[{prefix}/]namespaces/{ns}/tables/{table}`).
      def table_exists?(namespace : Array(String) | String, name : String) : Bool
        enc_ns = RestEncoding.encode_namespace(namespace)
        enc_tbl = URI.encode_path_segment(name)
        request_json("HEAD", "#{v1_prefix}/namespaces/#{enc_ns}/tables/#{enc_tbl}")
        true
      rescue NotFoundError
        false
      end

      # Creates a new Iceberg table (`POST /v1/[{prefix}/]namespaces/{ns}/tables`).
      def create_table(
        namespace : Array(String) | String,
        name : String,
        schema : Arrow::Schema | IcebergSchema,
        location : String? = nil,
        partition_spec : IcebergPartitionSpec? = nil,
        properties : Hash(String, String) = {} of String => String,
      ) : LoadTableResponse
        enc = RestEncoding.encode_namespace(namespace)
        ischema = schema.is_a?(IcebergSchema) ? schema : IcebergSchema.from_arrow_schema(schema)
        body = JSON.build do |json|
          json.object do
            json.field "name", name
            if loc = location
              json.field "location", loc
            end
            json.field "schema" { ischema.to_json(json) }
            if spec = partition_spec
              json.field "partition-spec" { spec.to_json(json) }
            end
            unless properties.empty?
              json.field "properties" do
                json.object { properties.each { |k, v| json.field k, v } }
              end
            end
          end
        end
        parsed = request_json("POST", "#{v1_prefix}/namespaces/#{enc}/tables", body).not_nil!
        LoadTableResponse.from_json_any(parsed)
      end

      # Loads Iceberg table metadata (`GET /v1/[{prefix}/]namespaces/{ns}/tables/{table}`).
      def load_table(namespace : Array(String) | String, name : String) : LoadTableResponse
        enc_ns = RestEncoding.encode_namespace(namespace)
        enc_tbl = URI.encode_path_segment(name)
        parsed = request_json("GET", "#{v1_prefix}/namespaces/#{enc_ns}/tables/#{enc_tbl}").not_nil!
        LoadTableResponse.from_json_any(parsed)
      end

      # Loads a table from the catalog and opens it as an Arrow-native `IcebergTable`
      # backed by the configured `ObjectStoreRegistry` / `default_store`.
      def open_table(
        namespace : Array(String) | String,
        name : String,
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      ) : IcebergTable
        loaded = load_table(namespace, name)
        loc = loaded.metadata.location
        store, path = resolve_store(loc)
        clean_path = path.rstrip('/')
        begin
          IcebergTable.open(store, clean_path, snapshot_id: snapshot_id, as_of_timestamp_ms: as_of_timestamp_ms)
        rescue NotFoundError
          if !loaded.metadata_location.empty?
            mstore, mpath = resolve_store(loaded.metadata_location)
            return IcebergTable.open_metadata(
              mstore,
              clean_path,
              mpath,
              snapshot_id: snapshot_id,
              as_of_timestamp_ms: as_of_timestamp_ms,
            )
          end
          raise NotFoundError.new("Iceberg table metadata not found at #{loc.inspect}", status_code: 404)
        end
      end

      # Atomically commits requirements & metadata updates to a table
      # (`POST /v1/[{prefix}/]namespaces/{ns}/tables/{table}`).
      # Raises `ConflictError` on HTTP 409 Conflict.
      #
      # ```
      # loaded = client.load_table(["analytics"], "orders")
      # client.commit_table(
      #   ["analytics"],
      #   "orders",
      #   requirements: [Arrow::Iceberg::TableRequirement.assert_table_uuid(loaded.metadata.table_uuid)],
      #   updates: [Arrow::Iceberg::TableUpdate.set_properties({"owner" => "data-eng"})],
      # )
      # ```
      def commit_table(
        namespace : Array(String) | String,
        name : String,
        requirements : Array(TableRequirement),
        updates : Array(TableUpdate),
      ) : LoadTableResponse
        enc_ns = RestEncoding.encode_namespace(namespace)
        enc_tbl = URI.encode_path_segment(name)
        body = JSON.build do |json|
          json.object do
            json.field "requirements" do
              json.array { requirements.each(&.to_json(json)) }
            end
            json.field "updates" do
              json.array { updates.each(&.to_json(json)) }
            end
          end
        end
        parsed = request_json("POST", "#{v1_prefix}/namespaces/#{enc_ns}/tables/#{enc_tbl}", body).not_nil!
        LoadTableResponse.from_json_any(parsed)
      end

      # Writes `batches` to a Parquet data file + Avro manifest + Avro manifest list in
      # the table's `ObjectStore` and atomically commits the new snapshot via REST OCC
      # (`assert-table-uuid` + `assert-ref-snapshot-id` + `add-snapshot` + `set-snapshot-ref`)
      # with `Arrow::Dataset::OCC.retry` backoff on transient 409 conflicts.
      #
      # ```
      # resp = client.append_batches(["analytics"], "orders", [batch], pool: pool)
      # puts resp.metadata.current_snapshot_id
      # ```
      def append_batches(
        namespace : Array(String) | String,
        name : String,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        partition_values : Hash(String, String) = {} of String => String,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        max_retries : Int32 = 5,
      ) : LoadTableResponse
        loaded = load_table(namespace, name)
        meta = loaded.metadata
        store, table_path = resolve_store(meta.location)
        clean_path = table_path.rstrip('/')
        data_file = IcebergTable.stage_data_file(
          store,
          clean_path,
          meta,
          batches,
          pool: pool,
          partition_values: partition_values,
          options: options,
        )

        Arrow::Dataset::OCC.retry(max_retries: max_retries) do |attempt|
          if attempt > 0
            loaded = load_table(namespace, name)
            meta = loaded.metadata
            store, table_path = resolve_store(meta.location)
            clean_path = table_path.rstrip('/')
          end

          p_manifests = if ps = meta.current_snapshot
                          raw_list = store.get(Arrow::Dataset::StorePaths.resolve(clean_path, ps.manifest_list))
                          ManifestList.parse(raw_list).manifests.dup
                        else
                          [] of ManifestFile
                        end

          new_snap, _ = IcebergTable.stage_append_snapshot(
            store,
            clean_path,
            meta,
            data_file,
            p_manifests,
            timestamp_ms: timestamp_ms,
          )

          commit_table(
            namespace,
            name,
            requirements: [
              TableRequirement.assert_table_uuid(meta.table_uuid),
              TableRequirement.assert_ref_snapshot_id("main", meta.current_snapshot_id),
            ],
            updates: [
              TableUpdate.add_snapshot(new_snap),
              TableUpdate.set_snapshot_ref("main", new_snap.snapshot_id, "branch"),
            ],
          )
        end
      end

      # Drops a table (`DELETE /v1/[{prefix}/]namespaces/{ns}/tables/{table}`).
      def drop_table(
        namespace : Array(String) | String,
        name : String,
        purge_requested : Bool = false,
      ) : Nil
        enc_ns = RestEncoding.encode_namespace(namespace)
        enc_tbl = URI.encode_path_segment(name)
        path = "#{v1_prefix}/namespaces/#{enc_ns}/tables/#{enc_tbl}"
        path = "#{path}?purgeRequested=true" if purge_requested
        request_json("DELETE", path)
        nil
      end

      # Renames a table (`POST /v1/[{prefix}/]tables/rename`).
      def rename_table(
        source_namespace : Array(String) | String,
        source_name : String,
        dest_namespace : Array(String) | String,
        dest_name : String,
      ) : Nil
        src = TableIdentifier.new(RestEncoding.normalize_namespace(source_namespace), source_name)
        dst = TableIdentifier.new(RestEncoding.normalize_namespace(dest_namespace), dest_name)
        body = JSON.build do |json|
          json.object do
            json.field "source" { src.to_json(json) }
            json.field "destination" { dst.to_json(json) }
          end
        end
        request_json("POST", "#{v1_prefix}/tables/rename", body)
        nil
      end

      private def resolve_store(location : String) : {::ObjectStore, String}
        if location.includes?("://")
          @object_stores.resolve(location)
        elsif store = @default_store
          {store, location}
        else
          @object_stores.resolve(location)
        end
      end

      private def base_path : String
        p = @uri.path.rstrip('/')
        p == "/" ? "" : p
      end

      private def v1_prefix : String
        if pref = @prefix
          "#{base_path}/v1/#{pref}"
        else
          "#{base_path}/v1"
        end
      end

      private def resolve_bearer_token(force_refresh : Bool = false) : String?
        if @client_id && @client_secret
          cached = @oauth_token.get
          if !force_refresh && cached && !cached.expired?
            return cached.access_token
          end
          return authenticate!.access_token
        end
        @static_token
      end

      private def request_json(method : String, path : String, body : String? = nil) : JSON::Any?
        attempt = 0
        loop do
          req_headers = HTTP::Headers{"Accept" => "application/json"}
          req_headers["Content-Type"] = "application/json" if body
          if tok = resolve_bearer_token(force_refresh: attempt > 0)
            req_headers["Authorization"] = "Bearer #{tok}"
          end
          @extra_headers.each { |k, v| req_headers[k] = v }

          resp = http_exec(@uri, method, path, req_headers, body)
          if resp.status_code == 401 && attempt == 0 && @client_id && @client_secret
            attempt += 1
            next
          end

          if resp.status_code == 204 || (resp.status_code >= 200 && resp.status_code < 300 && resp.body.strip.empty?)
            return nil
          end

          if resp.status_code >= 200 && resp.status_code < 300
            return JSON.parse(resp.body)
          end

          raise parse_error_response(resp)
        end
      end

      private def http_exec(
        uri : URI,
        method : String,
        path : String,
        headers : HTTP::Headers,
        body : String?,
      ) : HTTP::Client::Response
        host = uri.host || raise CatalogError.new("Invalid Iceberg REST URL: #{@base_url.inspect}")
        port = uri.port || (uri.scheme == "https" ? 443 : 80)
        tls = uri.scheme == "https"
        client = HTTP::Client.new(host, port, tls: tls)
        client.connect_timeout = @timeout
        client.read_timeout = @timeout
        begin
          client.exec(method, path, headers: headers, body: body)
        ensure
          client.close
        end
      end

      private def parse_error_response(resp : HTTP::Client::Response) : CatalogError
        msg = "Iceberg REST error (HTTP #{resp.status_code})"
        err_type : String? = nil
        unless resp.body.empty?
          begin
            parsed = JSON.parse(resp.body)
            if err = parsed["error"]?.try(&.as_h?)
              msg = err["message"]?.try(&.as_s?) || msg
              err_type = err["type"]?.try(&.as_s?)
            elsif emsg = parsed["error_description"]?.try(&.as_s?) || parsed["message"]?.try(&.as_s?)
              msg = emsg
              err_type = parsed["error"]?.try(&.as_s?)
            end
          rescue JSON::ParseException
            msg = "#{msg}: #{resp.body}"
          end
        end

        case resp.status_code
        when 401, 403
          AuthError.new(msg, status_code: resp.status_code, error_type: err_type)
        when 404
          NotFoundError.new(msg, status_code: resp.status_code, error_type: err_type)
        when 409
          if err_type == "AlreadyExistsException"
            AlreadyExistsError.new(msg, status_code: resp.status_code, error_type: err_type)
          else
            ConflictError.new(msg, status_code: resp.status_code, error_type: err_type)
          end
        else
          CatalogError.new(msg, status_code: resp.status_code, error_type: err_type)
        end
      end

      private def parse_properties(any : JSON::Any?) : Hash(String, String)
        props = {} of String => String
        if h = any.try(&.as_h?)
          h.each { |k, v| props[k] = v.as_s? || v.to_json }
        end
        props
      end
    end

    # Self-hosted Apache Iceberg REST Catalog `HTTP::Handler` backed by any
    # `::ObjectStore` and `IcebergTableMetadata` with optimistic concurrency
    # control (OCC) metadata locking.
    #
    # Mount directly in `HTTP::Server.new([server])`.
    #
    # ```
    # store = ObjectStore::MemoryObjectStore.new
    # handler = Arrow::Iceberg::RestServer.new(store, warehouse_uri: "mem://warehouse")
    # server = HTTP::Server.new([handler])
    # ```
    class RestServer
      include HTTP::Handler

      private class StoredTable
        property metadata : IcebergTableMetadata
        property metadata_location : String
        property store_table_path : String
        property properties : Hash(String, String)

        def initialize(
          @metadata : IcebergTableMetadata,
          @metadata_location : String,
          @store_table_path : String,
          @properties : Hash(String, String) = {} of String => String,
        )
        end
      end

      private struct IssuedToken
        getter client_id : String
        getter expires_at : Time
        getter scope : String

        def initialize(@client_id : String, @expires_at : Time, @scope : String)
        end
      end

      # Backing `::ObjectStore` where table metadata files are committed.
      getter store : ::ObjectStore

      # Root warehouse URI advertised in `GET /v1/config` and used for default table locations.
      getter warehouse_uri : String

      # Normalized path prefix inside `#store` corresponding to `#warehouse_uri`.
      getter warehouse_prefix : String

      # Optional catalog routing prefix advertised in `GET /v1/config` overrides (e.g., `"prod"`).
      getter prefix : String?

      @mutex = Sync::RWLock.new
      @namespaces = {} of Array(String) => Hash(String, String)
      @tables = {} of {Array(String), String} => StoredTable
      @oauth_clients : Hash(String, String)
      @oauth_tokens = {} of String => IssuedToken
      @token_ttl : Time::Span

      # Creates a new `RestServer` `HTTP::Handler` backed by `store`.
      # Pass `oauth_clients` (`{client_id => client_secret}`) to enable OAuth2
      # `client_credentials` authentication at `POST /v1/oauth/tokens`.
      def initialize(
        @store : ::ObjectStore,
        warehouse_uri : String = "mem://warehouse",
        warehouse_prefix : String? = nil,
        @prefix : String? = nil,
        oauth_clients : Hash(String, String) = {} of String => String,
        @token_ttl : Time::Span = 3600.seconds,
      )
        @warehouse_uri = warehouse_uri.rstrip('/')
        @warehouse_prefix = if wp = warehouse_prefix
                              wp.rstrip('/')
                            elsif idx = @warehouse_uri.index("://")
                              @warehouse_uri[(idx + 3)..].rstrip('/')
                            else
                              @warehouse_uri.rstrip('/')
                            end
        @oauth_clients = oauth_clients.dup
      end

      # Returns `true` if OAuth2 client authentication is enabled on this server.
      def oauth_enabled? : Bool
        !@oauth_clients.empty?
      end

      # Revokes all currently issued OAuth2 tokens (useful for testing token refresh).
      def revoke_all_tokens! : Nil
        @mutex.write { @oauth_tokens.clear }
      end

      # Handles an incoming Apache Iceberg REST Catalog HTTP request (`HTTP::Handler#call`).
      def call(context : HTTP::Server::Context) : Nil
        req = context.request
        method = req.method
        raw_path = req.path

        # 1. OAuth2 token endpoint (always unauthenticated)
        if method == "POST" && raw_path == "/v1/oauth/tokens"
          handle_oauth_token(context)
          return
        end

        # 2. Authenticate when OAuth2 clients are configured
        if oauth_enabled? && !authorized?(req)
          write_error(context, 401, "NotAuthorizedException", "Missing or invalid Bearer token")
          return
        end

        # 3. Config discovery endpoint
        if method == "GET" && raw_path == "/v1/config"
          handle_config(context)
          return
        end

        # 4. Strip `/v1` and optional catalog prefix
        sub_path = strip_v1_prefix(raw_path)
        unless sub_path
          write_error(context, 404, "NoSuchRouteException", "Unknown Iceberg REST route: #{raw_path}")
          return
        end

        # Route matching
        if sub_path == "/namespaces"
          case method
          when "GET"  then handle_list_namespaces(context)
          when "POST" then handle_create_namespace(context)
          else             write_error(context, 405, "MethodNotAllowedException", "Method #{method} not allowed")
          end
          return
        end

        if sub_path == "/tables/rename" && method == "POST"
          handle_rename_table(context)
          return
        end

        # `/namespaces/{ns}...`
        if sub_path.starts_with?("/namespaces/")
          rest = sub_path["/namespaces/".size..]
          segments = rest.split('/')
          case segments.size
          when 1
            ns = RestEncoding.decode_namespace(segments[0])
            case method
            when "GET"    then handle_get_namespace(context, ns)
            when "HEAD"   then handle_head_namespace(context, ns)
            when "DELETE" then handle_delete_namespace(context, ns)
            else               write_error(context, 405, "MethodNotAllowedException", "Method #{method} not allowed")
            end
            return
          when 2
            if segments[1] == "tables"
              ns = RestEncoding.decode_namespace(segments[0])
              case method
              when "GET"  then handle_list_tables(context, ns)
              when "POST" then handle_create_table(context, ns)
              else             write_error(context, 405, "MethodNotAllowedException", "Method #{method} not allowed")
              end
              return
            end
          when 3
            if segments[1] == "tables"
              ns = RestEncoding.decode_namespace(segments[0])
              table_name = URI.decode(segments[2])
              case method
              when "GET"    then handle_load_table(context, ns, table_name)
              when "HEAD"   then handle_head_table(context, ns, table_name)
              when "POST"   then handle_commit_table(context, ns, table_name)
              when "DELETE" then handle_delete_table(context, ns, table_name)
              else               write_error(context, 405, "MethodNotAllowedException", "Method #{method} not allowed")
              end
              return
            end
          end
        end

        write_error(context, 404, "NoSuchRouteException", "Unknown Iceberg REST route: #{raw_path}")
      rescue ex : JSON::ParseException | KeyError | TypeCastError | ArgumentError
        write_error(context, 400, "BadRequestException", ex.message || "Bad request")
      rescue ex : ConflictError
        write_error(context, 409, ex.error_type || "CommitFailedException", ex.message || "Conflict")
      rescue ex : NotFoundError
        write_error(context, 404, ex.error_type || "NotFoundException", ex.message || "Not found")
      rescue ex : Exception
        write_error(context, 500, "InternalServerError", ex.message || "Internal server error")
      end

      private def strip_v1_prefix(raw_path : String) : String?
        return nil unless raw_path.starts_with?("/v1/")
        after_v1 = raw_path[3..]
        if pref = @prefix
          expected = "/#{pref}"
          if after_v1 == expected
            return "/"
          elsif after_v1.starts_with?("#{expected}/")
            return after_v1[expected.size..]
          else
            return nil
          end
        end
        after_v1
      end

      private def authorized?(req : HTTP::Request) : Bool
        auth = req.headers["Authorization"]?
        return false unless auth && auth.starts_with?("Bearer ")
        token = auth[7..].strip
        expired = false
        valid = @mutex.read do
          if issued = @oauth_tokens[token]?
            if Time.utc < issued.expires_at
              true
            else
              expired = true
              false
            end
          else
            false
          end
        end
        if expired
          @mutex.write do
            if issued = @oauth_tokens[token]?
              @oauth_tokens.delete(token) unless Time.utc < issued.expires_at
            end
          end
        end
        valid
      end

      private def handle_oauth_token(context : HTTP::Server::Context) : Nil
        raw_body = context.request.body.try(&.gets_to_end) || ""
        params = URI::Params.parse(raw_body)
        grant_type = params["grant_type"]?
        unless grant_type == "client_credentials"
          write_error(context, 400, "OAuthError", "Unsupported grant_type: #{grant_type.inspect}")
          return
        end

        client_id = params["client_id"]? || ""
        client_secret = params["client_secret"]? || ""
        scope = params["scope"]? || "catalog"

        expected_secret = @oauth_clients[client_id]?
        unless expected_secret && expected_secret == client_secret
          write_error(context, 401, "OAuthError", "Invalid client credentials")
          return
        end

        token = "icg_#{Random::Secure.hex(24)}"
        ttl_secs = @token_ttl.total_seconds.to_i64
        @mutex.write do
          @oauth_tokens[token] = IssuedToken.new(client_id, Time.utc + @token_ttl, scope)
        end

        write_json(context, 200) do |json|
          json.object do
            json.field "access_token", token
            json.field "token_type", "bearer"
            json.field "issued_token_type", "urn:ietf:params:oauth:token-type:access_token"
            json.field "expires_in", ttl_secs
            json.field "scope", scope
          end
        end
      end

      private def handle_config(context : HTTP::Server::Context) : Nil
        write_json(context, 200) do |json|
          json.object do
            json.field "defaults" do
              json.object do
                json.field "warehouse", @warehouse_uri
              end
            end
            json.field "overrides" do
              json.object do
                if pref = @prefix
                  json.field "prefix", pref
                end
              end
            end
          end
        end
      end

      private def handle_list_namespaces(context : HTTP::Server::Context) : Nil
        parent_param = context.request.query_params["parent"]?
        parent = parent_param && !parent_param.empty? ? RestEncoding.decode_namespace(parent_param) : nil

        matched = @mutex.read do
          if p = parent
            @namespaces.keys.select { |ns| ns.size == p.size + 1 && ns[0, p.size] == p }
          else
            @namespaces.keys.select { |ns| ns.size == 1 }
          end
        end
        matched.sort!

        write_json(context, 200) do |json|
          json.object do
            json.field "namespaces" do
              json.array do
                matched.each do |ns|
                  json.array { ns.each { |part| json.string(part) } }
                end
              end
            end
          end
        end
      end

      private def handle_create_namespace(context : HTTP::Server::Context) : Nil
        body = context.request.body.try(&.gets_to_end) || ""
        parsed = JSON.parse(body)
        ns = parsed["namespace"].as_a.map(&.as_s)
        raise ArgumentError.new("Namespace cannot be empty") if ns.empty?

        props = {} of String => String
        if raw_p = parsed["properties"]?.try(&.as_h?)
          raw_p.each { |k, v| props[k] = v.as_s? || v.to_json }
        end

        @mutex.write do
          if @namespaces.has_key?(ns)
            raise AlreadyExistsError.new(
              "Namespace already exists: #{ns.join('.')}",
              status_code: 409,
              error_type: "AlreadyExistsException",
            )
          end
          @namespaces[ns] = props
        end

        write_json(context, 200) do |json|
          json.object do
            json.field "namespace" do
              json.array { ns.each { |part| json.string(part) } }
            end
            json.field "properties" do
              json.object { props.each { |k, v| json.field k, v } }
            end
          end
        end
      end

      private def handle_get_namespace(context : HTTP::Server::Context, ns : Array(String)) : Nil
        props = @mutex.read { @namespaces[ns]? }
        unless props
          write_error(context, 404, "NoSuchNamespaceException", "Namespace does not exist: #{ns.join('.')}")
          return
        end

        write_json(context, 200) do |json|
          json.object do
            json.field "namespace" do
              json.array { ns.each { |part| json.string(part) } }
            end
            json.field "properties" do
              json.object { props.each { |k, v| json.field k, v } }
            end
          end
        end
      end

      private def handle_head_namespace(context : HTTP::Server::Context, ns : Array(String)) : Nil
        exists = @mutex.read { @namespaces.has_key?(ns) }
        context.response.status_code = exists ? 204 : 404
      end

      private def handle_delete_namespace(context : HTTP::Server::Context, ns : Array(String)) : Nil
        @mutex.write do
          unless @namespaces.has_key?(ns)
            raise NotFoundError.new(
              "Namespace does not exist: #{ns.join('.')}",
              status_code: 404,
              error_type: "NoSuchNamespaceException",
            )
          end
          has_tables = @tables.keys.any? { |(tns, _)| tns == ns }
          if has_tables
            raise ConflictError.new(
              "Namespace is not empty: #{ns.join('.')}",
              status_code: 409,
              error_type: "NamespaceNotEmptyException",
            )
          end
          @namespaces.delete(ns)
        end

        context.response.status_code = 204
      end

      private def handle_list_tables(context : HTTP::Server::Context, ns : Array(String)) : Nil
        names = @mutex.read do
          unless @namespaces.has_key?(ns)
            raise NotFoundError.new(
              "Namespace does not exist: #{ns.join('.')}",
              status_code: 404,
              error_type: "NoSuchNamespaceException",
            )
          end
          @tables.keys.select { |(tns, _)| tns == ns }.map(&.[1]).sort!
        end

        write_json(context, 200) do |json|
          json.object do
            json.field "identifiers" do
              json.array do
                names.each do |tbl|
                  TableIdentifier.new(ns, tbl).to_json(json)
                end
              end
            end
          end
        end
      end

      private def handle_create_table(context : HTTP::Server::Context, ns : Array(String)) : Nil
        body = context.request.body.try(&.gets_to_end) || ""
        parsed = JSON.parse(body)
        name = parsed["name"].as_s
        ischema = IcebergSchema.from_json_any(parsed["schema"])
        spec = if raw_spec = parsed["partition-spec"]?
                 IcebergPartitionSpec.from_json_any(raw_spec)
               else
                 IcebergPartitionSpec.unpartitioned(0)
               end
        props = {} of String => String
        if raw_p = parsed["properties"]?.try(&.as_h?)
          raw_p.each { |k, v| props[k] = v.as_s? || v.to_json }
        end

        ns_path = ns.join('/')
        location = parsed["location"]?.try(&.as_s?) || "#{@warehouse_uri}/#{ns_path}/#{name}"
        store_table_path = extract_store_path(location, "#{ns_path}/#{name}")

        stored = @mutex.write do
          unless @namespaces.has_key?(ns)
            raise NotFoundError.new(
              "Namespace does not exist: #{ns.join('.')}",
              status_code: 404,
              error_type: "NoSuchNamespaceException",
            )
          end
          if @tables.has_key?({ns, name})
            raise AlreadyExistsError.new(
              "Table already exists: #{ns.join('.')}.#{name}",
              status_code: 409,
              error_type: "AlreadyExistsException",
            )
          end

          meta = IcebergTableMetadata.new(
            table_uuid: UUID.random.to_s,
            location: location,
            schemas: [ischema],
            current_schema_id: ischema.schema_id,
            partition_specs: [spec],
            default_spec_id: spec.spec_id,
            last_sequence_number: 0_i64,
            last_updated_ms: Time.utc.to_unix_ms,
            last_column_id: ischema.max_field_id,
            last_partition_id: spec.max_field_id,
            current_snapshot_id: nil,
            snapshots: [] of IcebergSnapshot,
            format_version: 2,
            metadata_version: 1,
            properties: props.dup,
          )

          meta_rel = "metadata/v1.metadata.json"
          meta_store_path = join_store_path(store_table_path, meta_rel)
          unless @store.put_if_absent(meta_store_path, meta.to_json_string.to_slice)
            raise ConflictError.new(
              "Metadata file already exists at #{meta_store_path}",
              status_code: 409,
              error_type: "CommitFailedException",
            )
          end
          @store.put(join_store_path(store_table_path, "metadata/version-hint.text"), "1".to_slice)

          meta_loc = "#{location.rstrip('/')}/#{meta_rel}"
          st = StoredTable.new(meta, meta_loc, store_table_path, props)
          @tables[{ns, name}] = st
          st
        end

        write_table_response(context, 200, stored)
      end

      private def handle_load_table(context : HTTP::Server::Context, ns : Array(String), name : String) : Nil
        stored = @mutex.read { @tables[{ns, name}]? }
        unless stored
          write_error(context, 404, "NoSuchTableException", "Table does not exist: #{ns.join('.')}.#{name}")
          return
        end
        write_table_response(context, 200, stored)
      end

      private def handle_head_table(context : HTTP::Server::Context, ns : Array(String), name : String) : Nil
        exists = @mutex.read { @tables.has_key?({ns, name}) }
        context.response.status_code = exists ? 204 : 404
      end

      private def handle_commit_table(context : HTTP::Server::Context, ns : Array(String), name : String) : Nil
        body = context.request.body.try(&.gets_to_end) || ""
        parsed = JSON.parse(body)
        reqs = (parsed["requirements"]?.try(&.as_a?) || [] of JSON::Any).map { |r| TableRequirement.from_json_any(r) }
        upds = (parsed["updates"]?.try(&.as_a?) || [] of JSON::Any).map { |u| TableUpdate.from_json_any(u) }

        stored = @mutex.write do
          st = @tables[{ns, name}]?
          unless st
            raise NotFoundError.new(
              "Table does not exist: #{ns.join('.')}.#{name}",
              status_code: 404,
              error_type: "NoSuchTableException",
            )
          end

          cur = st.metadata
          verify_requirements!(cur, reqs)

          table_uuid = cur.table_uuid
          location = cur.location
          schemas = cur.schemas.dup
          current_schema_id = cur.current_schema_id
          partition_specs = cur.partition_specs.dup
          default_spec_id = cur.default_spec_id
          last_sequence_number = cur.last_sequence_number
          last_column_id = cur.last_column_id
          last_partition_id = cur.last_partition_id
          current_snapshot_id = cur.current_snapshot_id
          snapshots = cur.snapshots.dup
          format_version = cur.format_version
          props = st.properties.dup

          upds.each do |u|
            case u.action
            when "assign-uuid"
              table_uuid = u.uuid || raise ArgumentError.new("assign-uuid requires uuid")
            when "upgrade-format-version"
              fv = u.format_version || 2
              raise ArgumentError.new("Unsupported format-version #{fv}") unless fv == 2
              format_version = fv
            when "set-location"
              location = u.location || raise ArgumentError.new("set-location requires location")
            when "add-schema"
              new_s = u.schema || raise ArgumentError.new("add-schema requires schema")
              schemas.reject! { |s| s.schema_id == new_s.schema_id }
              schemas << new_s
              lcid = u.last_column_id || new_s.max_field_id
              last_column_id = lcid if lcid > last_column_id
            when "set-current-schema"
              sid = u.schema_id || raise ArgumentError.new("set-current-schema requires schema-id")
              current_schema_id = sid == -1 ? schemas.last.schema_id : sid
            when "add-spec"
              new_sp = u.spec || raise ArgumentError.new("add-spec requires spec")
              partition_specs.reject! { |p| p.spec_id == new_sp.spec_id }
              partition_specs << new_sp
              lpid = new_sp.max_field_id
              last_partition_id = lpid if lpid > last_partition_id
            when "set-default-spec"
              spid = u.spec_id || raise ArgumentError.new("set-default-spec requires spec-id")
              default_spec_id = spid == -1 ? partition_specs.last.spec_id : spid
            when "add-snapshot"
              snap = u.snapshot || raise ArgumentError.new("add-snapshot requires snapshot")
              snapshots << snap
              last_sequence_number = snap.sequence_number if snap.sequence_number > last_sequence_number
            when "set-snapshot-ref"
              if u.ref_name == "main"
                current_snapshot_id = u.snapshot_id
              end
            when "set-properties"
              u.updates.try &.each { |k, v| props[k] = v }
            when "remove-properties"
              u.removals.try &.each { |k| props.delete(k) }
            end
          end

          next_ver = cur.metadata_version + 1
          new_meta = IcebergTableMetadata.new(
            table_uuid: table_uuid,
            location: location,
            schemas: schemas,
            current_schema_id: current_schema_id,
            partition_specs: partition_specs,
            default_spec_id: default_spec_id,
            last_sequence_number: last_sequence_number,
            last_updated_ms: Time.utc.to_unix_ms,
            last_column_id: last_column_id,
            last_partition_id: last_partition_id,
            current_snapshot_id: current_snapshot_id,
            snapshots: snapshots,
            format_version: format_version,
            metadata_version: next_ver,
            properties: props.dup,
          )

          meta_rel = "metadata/v#{next_ver}.metadata.json"
          meta_store_path = join_store_path(st.store_table_path, meta_rel)
          unless @store.put_if_absent(meta_store_path, new_meta.to_json_string.to_slice)
            raise ConflictError.new(
              "OCC conflict committing metadata version #{next_ver} for #{ns.join('.')}.#{name}",
              status_code: 409,
              error_type: "CommitFailedException",
            )
          end
          @store.put(join_store_path(st.store_table_path, "metadata/version-hint.text"), next_ver.to_s.to_slice)

          st.metadata = new_meta
          st.metadata_location = "#{location.rstrip('/')}/#{meta_rel}"
          st.properties = props
          st
        end

        write_table_response(context, 200, stored)
      end

      private def verify_requirements!(cur : IcebergTableMetadata, reqs : Array(TableRequirement)) : Nil
        reqs.each do |req|
          case req.type
          when "assert-create"
            raise AlreadyExistsError.new(
              "Requirement failed: table already exists",
              status_code: 409,
              error_type: "AlreadyExistsException",
            )
          when "assert-table-uuid"
            if req.uuid != cur.table_uuid
              raise ConflictError.new(
                "Requirement failed: table UUID mismatch (expected #{req.uuid.inspect}, actual #{cur.table_uuid.inspect})",
                status_code: 409,
                error_type: "CommitFailedException",
              )
            end
          when "assert-ref-snapshot-id"
            expected = req.snapshot_id
            expected = nil if expected == -1_i64
            actual = (req.ref == "main" || req.ref.nil?) ? cur.current_snapshot_id : nil
            if actual != expected
              raise ConflictError.new(
                "Requirement failed: ref #{(req.ref || "main").inspect} snapshot-id mismatch (expected #{expected.inspect}, actual #{actual.inspect})",
                status_code: 409,
                error_type: "CommitFailedException",
              )
            end
          when "assert-current-schema-id"
            if req.current_schema_id != cur.current_schema_id
              raise ConflictError.new(
                "Requirement failed: current-schema-id mismatch (expected #{req.current_schema_id}, actual #{cur.current_schema_id})",
                status_code: 409,
                error_type: "CommitFailedException",
              )
            end
          when "assert-last-assigned-field-id"
            if req.last_assigned_field_id != cur.last_column_id
              raise ConflictError.new(
                "Requirement failed: last-assigned-field-id mismatch (expected #{req.last_assigned_field_id}, actual #{cur.last_column_id})",
                status_code: 409,
                error_type: "CommitFailedException",
              )
            end
          when "assert-default-spec-id"
            if req.default_spec_id != cur.default_spec_id
              raise ConflictError.new(
                "Requirement failed: default-spec-id mismatch (expected #{req.default_spec_id}, actual #{cur.default_spec_id})",
                status_code: 409,
                error_type: "CommitFailedException",
              )
            end
          when "assert-last-assigned-partition-id"
            if req.last_assigned_partition_id != cur.last_partition_id
              raise ConflictError.new(
                "Requirement failed: last-assigned-partition-id mismatch (expected #{req.last_assigned_partition_id}, actual #{cur.last_partition_id})",
                status_code: 409,
                error_type: "CommitFailedException",
              )
            end
          end
        end
      end

      private def handle_delete_table(context : HTTP::Server::Context, ns : Array(String), name : String) : Nil
        purge = context.request.query_params["purgeRequested"]?.try { |v| v.downcase == "true" } || false
        removed = @mutex.write do
          st = @tables.delete({ns, name})
          unless st
            raise NotFoundError.new(
              "Table does not exist: #{ns.join('.')}.#{name}",
              status_code: 404,
              error_type: "NoSuchTableException",
            )
          end
          st
        end

        if purge
          prefix = removed.store_table_path.empty? ? "" : "#{removed.store_table_path}/"
          keys = @store.list(prefix)
          @store.delete_many(keys) unless keys.empty?
        end

        context.response.status_code = 204
      end

      private def handle_rename_table(context : HTTP::Server::Context) : Nil
        body = context.request.body.try(&.gets_to_end) || ""
        parsed = JSON.parse(body)
        src = TableIdentifier.from_json_any(parsed["source"])
        dst = TableIdentifier.from_json_any(parsed["destination"])

        @mutex.write do
          unless @namespaces.has_key?(dst.namespace)
            raise NotFoundError.new(
              "Destination namespace does not exist: #{dst.namespace.join('.')}",
              status_code: 404,
              error_type: "NoSuchNamespaceException",
            )
          end
          st = @tables[{src.namespace, src.name}]?
          unless st
            raise NotFoundError.new(
              "Source table does not exist: #{src.namespace.join('.')}.#{src.name}",
              status_code: 404,
              error_type: "NoSuchTableException",
            )
          end
          if @tables.has_key?({dst.namespace, dst.name})
            raise AlreadyExistsError.new(
              "Destination table already exists: #{dst.namespace.join('.')}.#{dst.name}",
              status_code: 409,
              error_type: "AlreadyExistsException",
            )
          end
          @tables.delete({src.namespace, src.name})
          @tables[{dst.namespace, dst.name}] = st
        end

        context.response.status_code = 204
      end

      private def extract_store_path(location : String, fallback_rel : String) : String
        if idx = location.index("://")
          location[(idx + 3)..].rstrip('/')
        else
          Arrow::Dataset::StorePaths.join(@warehouse_prefix, fallback_rel)
        end
      end

      private def join_store_path(root : String, rel : String) : String
        Arrow::Dataset::StorePaths.resolve(root, rel)
      end

      private def write_table_response(context : HTTP::Server::Context, status : Int32, stored : StoredTable) : Nil
        meta_json = stored.metadata.to_json_string
        write_json(context, status) do |json|
          json.object do
            json.field "metadata-location", stored.metadata_location
            json.field "metadata" { json.raw(meta_json) }
            json.field "config" do
              json.object do
                stored.properties.each { |k, v| json.field k, v }
              end
            end
          end
        end
      end

      private def write_json(context : HTTP::Server::Context, status : Int32, &block : JSON::Builder ->) : Nil
        payload = JSON.build(&block)
        context.response.status_code = status
        context.response.content_type = "application/json"
        context.response.print(payload)
      end

      private def write_error(context : HTTP::Server::Context, status : Int32, type : String, message : String) : Nil
        write_json(context, status) do |json|
          json.object do
            json.field "error" do
              json.object do
                json.field "message", message
                json.field "type", type
                json.field "code", status
              end
            end
          end
        end
      end
    end
  end
end
