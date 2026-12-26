require "json"
require "sync"
require "uri"
require "object-store"
require "./errors"
require "./rest_types"
require "./rest_http"
require "./metadata_changes"
require "./vended_store"
require "./table"
require "./table_append"

module Arrow
  module Iceberg
    # Apache Iceberg REST Catalog OpenAPI client implementing `Arrow::Dataset::Catalog`.
    #
    # Supports:
    # - `GET /v1/config` prefix & warehouse override discovery
    # - `POST /v1/oauth/tokens` (`client_credentials` + automatic Bearer token refresh)
    # - Namespace CRUD with nested `\x1F` encoding (`list`, `create`, `load`, `exists?`, `drop`)
    # - Table CRUD, existence checks, rename, and OCC atomic commits (mapping HTTP 409 to `ConflictError`)
    # - Opening tables as `IcebergTable`s whose changes are committed through the catalog
    # - Creating tables together with their data, and committing changes of several tables at once
    # - Temporary storage credentials handed out by the catalog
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
      private LOCAL_FILES = ::ObjectStore::LocalObjectStore.new("/")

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

      # Opens the store for a location with settings from the catalog, such as vended credentials.
      # Returns `nil` to use `#object_stores`.
      alias StoreFactory = Proc(String, Hash(String, String), ::ObjectStore?)

      # Settings of this client: server defaults, those passed to it, and server overrides.
      getter properties : Hash(String, String)

      @uri : URI
      @static_token : String?
      @client_id : String?
      @client_secret : String?
      @oauth_scope : String
      @oauth_endpoint : String?
      @extra_headers : Hash(String, String)
      @oauth_lock = Sync::Mutex.new
      @oauth_token : OAuthToken?
      @separator : String = RestEncoding::NAMESPACE_SEPARATOR
      @endpoints : Set(String)?

      # Creates a new `RestClient` targeting `base_url`.
      #
      # When `auto_fetch_config` is `true` (default), immediately invokes `#config`
      # (`GET /v1/config`) to discover any server-configured `#prefix` and `#warehouse`.
      # Accepts either a static Bearer `token` or OAuth2 `client_credentials`
      # (`oauth_credential: "id:secret"` or `client_id:` / `client_secret:`).
      #
      # `properties` are further settings; `"token"`, `"credential"`, `"scope"`,
      # `"oauth2-server-uri"`, and `"header.*"` have the meaning they have in other clients, and
      # may also come from the server. `store_factory` opens stores with the settings of a table;
      # with it, catalogs are asked for `vended-credentials`. `page_size` limits how many names
      # are requested at once. `retry_delay` is the wait before a failed request is repeated for
      # the first time; it grows with every attempt.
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
        properties : Hash(String, String) = {} of String => String,
        @store_factory : StoreFactory? = nil,
        @page_size : Int32? = nil,
        @retry_delay : Time::Span = 100.milliseconds,
      )
        @base_url = base_url.rstrip('/')
        @uri = URI.parse(@base_url)
        @given_properties = properties.dup
        @given_token = token
        @given_credential = client_secret ? "#{client_id}:#{client_secret}" : oauth_credential
        @given_scope = @oauth_scope
        @given_oauth_endpoint = @oauth_endpoint
        @given_headers = headers.dup
        @extra_headers = {} of String => String
        @properties = {} of String => String
        configure(@given_properties)
        @transport = RestTransport.new(@uri, @timeout, @extra_headers, @retry_delay) { |renew| bearer_token(renew) }

        if auto_fetch_config
          config
        end
      end

      @given_properties : Hash(String, String)
      @given_token : String?
      @given_credential : String?
      @given_scope : String
      @given_oauth_endpoint : String?
      @given_headers : Hash(String, String)

      # Applies settings; arguments of the constructor replace those of the same meaning.
      private def configure(@properties : Hash(String, String)) : Nil
        @static_token = @given_token || @properties["token"]?
        if credential = @given_credential || @properties["credential"]?
          id, separator, secret = credential.partition(':')
          @client_id, @client_secret = separator.empty? ? {"", id} : {id, secret}
        end
        @oauth_scope = @given_scope == "catalog" ? @properties["scope"]? || @given_scope : @given_scope
        @oauth_endpoint = @given_oauth_endpoint || @properties["oauth2-server-uri"]?
        @properties.each { |key, value| @extra_headers[key.lchop("header.")] = value if key.starts_with?("header.") }
        @extra_headers.merge!(@given_headers)
      end

      # Whether `other` would send credentials to the same server as the catalog itself.
      private def catalog_origin?(other : URI) : Bool
        {other.scheme, other.host, other.port} == {@uri.scheme, @uri.host, @uri.port}
      end

      # Exchanges OAuth2 `client_credentials` at `POST /v1/oauth/tokens`, or at the endpoint
      # that was configured, and caches the Bearer token.
      def authenticate! : OAuthToken
        id = @client_id
        secret = @client_secret
        raise AuthError.new("OAuth2 credentials not configured for Arrow::Iceberg::RestClient") unless id && secret
        form = URI::Params.build do |p|
          p.add("grant_type", "client_credentials")
          p.add("client_id", id) unless id.empty?
          p.add("client_secret", secret)
          add_token_parameters(p)
        end
        request_token(form)
      end

      # Exchanges `subject_token`, e.g. the identity token of a user, for an access token of this
      # catalog (RFC 8693) and uses it for further requests.
      def exchange_token(
        subject_token : String,
        subject_token_type : String = "urn:ietf:params:oauth:token-type:access_token",
        actor_token : String? = nil,
        actor_token_type : String = "urn:ietf:params:oauth:token-type:access_token",
      ) : OAuthToken
        form = URI::Params.build do |p|
          p.add("grant_type", "urn:ietf:params:oauth:grant-type:token-exchange")
          p.add("subject_token", subject_token)
          p.add("subject_token_type", subject_token_type)
          if actor_token
            p.add("actor_token", actor_token)
            p.add("actor_token_type", actor_token_type)
          end
          add_token_parameters(p)
        end
        request_token(form)
      end

      private def add_token_parameters(params : URI::Params::Builder) : Nil
        params.add("scope", @oauth_scope) unless @oauth_scope.empty?
        {"audience", "resource"}.each { |name| @properties[name]?.try { |value| params.add(name, value) } }
      end

      private def request_token(form : String) : OAuthToken
        path = "#{base_path}/v1/oauth/tokens"
        uri = @uri
        if endpoint = @oauth_endpoint
          # Relative endpoints refer to the catalog.
          uri = @uri.resolve(endpoint)
          path = uri.path.empty? ? "/v1/oauth/tokens" : uri.request_target
        end
        headers = HTTP::Headers{"Content-Type" => "application/x-www-form-urlencoded"}
        own = catalog_origin?(uri) ? @extra_headers : {} of String => String
        transport = RestTransport.new(uri, @timeout, own, @retry_delay) { |_| nil }
        # Asking for another token does no harm.
        transport.idempotent_requests = true
        response = transport.request("POST", path, form, headers)
        RestJson.parse("token response") do
          parsed = JSON.parse(response.body)
          lifetime = parsed["expires_in"]?.try(&.as_i64?)
          token = OAuthToken.new(
            parsed["access_token"].as_s,
            parsed["token_type"]?.try(&.as_s?) || "bearer",
            lifetime ? Time.utc + lifetime.clamp(0_i64, 3_153_600_000_i64).seconds : nil,
            parsed["scope"]?.try(&.as_s?),
          )
          @oauth_lock.synchronize { @oauth_token = token }
        end
      end

      # Returns the current cached OAuth2 token, if any.
      def current_oauth_token : OAuthToken?
        @oauth_lock.synchronize { @oauth_token }
      end

      private def bearer_token(renew : Bool) : String?
        cached = current_oauth_token
        return cached.access_token if cached && !renew && !cached.expired?
        return authenticate!.access_token if @client_id && @client_secret
        if cached
          # Tokens obtained by an exchange can be exchanged for one that expires later.
          return exchange_token(cached.access_token).access_token
        end
        @static_token
      end

      # Discovers catalog prefix, warehouse, and other settings via `GET /v1/config`.
      def config : CatalogConfig
        path = "#{base_path}/v1/config"
        if wh = @warehouse
          path = "#{path}?warehouse=#{URI.encode_www_form(wh)}"
        end
        cfg = RestJson.parse("configuration") { CatalogConfig.from_json_any(request_json("GET", path)) }
        @catalog_config = cfg
        if p = cfg.prefix
          @prefix = p
        end
        if wh = cfg.warehouse
          @warehouse = wh
        end
        @separator = cfg.namespace_separator
        @endpoints = cfg.endpoints.try(&.map(&.gsub("/{prefix}", "")).to_set)
        @transport.idempotent_requests = !cfg.idempotency_key_lifetime.nil?
        configure(cfg.apply(@given_properties))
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
          path = "#{path}?parent=#{encoded(parent)}"
        end
        pages(path, "namespaces").map { |ns| ns.as_a.map(&.as_s) }
      end

      # Entries `key` of all pages of a listing.
      private def pages(path : String, key : String) : Array(JSON::Any)
        separator = path.includes?('?') ? '&' : '?'
        entries = [] of JSON::Any
        token = ""
        loop do
          url = path
          if size = @page_size
            url = "#{path}#{separator}pageToken=#{URI.encode_www_form(token)}&pageSize=#{size}"
          elsif !token.empty?
            url = "#{path}#{separator}pageToken=#{URI.encode_www_form(token)}"
          end
          following = RestJson.parse("listing") do
            page = request_json("GET", url)
            page[key]?.try(&.as_a?).try { |found| entries.concat(found) }
            page["next-page-token"]?.try(&.as_s?).presence
          end
          return entries unless following
          raise CatalogError.new("Iceberg REST listing #{path} repeats page token #{following.inspect}") if following == token
          token = following
        end
      end

      private def encoded(namespace : Array(String) | String) : String
        RestEncoding.encode_namespace(namespace, @separator)
      end

      private def table_path(namespace : Array(String) | String, name : String) : String
        "#{v1_prefix}/namespaces/#{encoded(namespace)}/tables/#{URI.encode_path_segment(name)}"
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
        begin
          response = @transport.request("POST", "#{v1_prefix}/namespaces", body)
          accepted { RestJson.parse("namespace response") { RestJson.strings(JSON.parse(response.body)["properties"]?) } }
        rescue ex : RestTransport::AmbiguousError
          # Its own request may have created it.
          found = settle(ex) { load_namespace_metadata(parts) if namespace_exists?(parts) }
          raise ex unless found && properties.all? { |key, value| found[key]? == value }
          found
        end
      end

      # Loads namespace properties (`GET /v1/[{prefix}/]namespaces/{ns}`).
      def load_namespace_metadata(namespace : Array(String) | String) : Hash(String, String)
        RestJson.strings(request_json("GET", "#{v1_prefix}/namespaces/#{encoded(namespace)}")["properties"]?)
      end

      # Sets the properties `updates` of a namespace and removes `removals`
      # (`POST /v1/[{prefix}/]namespaces/{ns}/properties`).
      def update_namespace_properties(
        namespace : Array(String) | String,
        updates : Hash(String, String) = {} of String => String,
        removals : Array(String) = [] of String,
      ) : Nil
        body = {"removals" => removals, "updates" => updates}.to_json
        path = "#{v1_prefix}/namespaces/#{encoded(namespace)}/properties"
        # Repeating the request leads to the same result.
        repeatedly do
          response = @transport.request("POST", path, body)
          accepted { RestJson.parse("namespace response") { JSON.parse(response.body) } } unless response.body.blank?
        end
      end

      # Checks whether a namespace exists (`HEAD /v1/[{prefix}/]namespaces/{ns}`).
      def namespace_exists?(namespace : Array(String) | String) : Bool
        exists?("#{v1_prefix}/namespaces/#{encoded(namespace)}", "/v1/namespaces/{namespace}")
      rescue NotFoundError
        false
      end

      # Drops an empty namespace (`DELETE /v1/[{prefix}/]namespaces/{ns}`).
      def drop_namespace(namespace : Array(String) | String) : Nil
        delete("#{v1_prefix}/namespaces/#{encoded(namespace)}")
      end

      # Lists table identifiers in a namespace (`GET /v1/[{prefix}/]namespaces/{ns}/tables`).
      def list_table_identifiers(namespace : Array(String) | String) : Array(TableIdentifier)
        found = pages("#{v1_prefix}/namespaces/#{encoded(namespace)}/tables", "identifiers")
        RestJson.parse("listing") { found.map { |id| TableIdentifier.from_json_any(id) } }
      end

      # Lists table names in a namespace (`GET /v1/[{prefix}/]namespaces/{ns}/tables`).
      # Conforms to `Arrow::Dataset::Catalog#list_tables`. Call `#list_table_identifiers`
      # to obtain full `TableIdentifier` structs.
      def list_tables(namespace : Array(String) | String) : Array(String)
        list_table_identifiers(namespace).map(&.name)
      end

      # Checks whether a table exists (`HEAD /v1/[{prefix}/]namespaces/{ns}/tables/{table}`).
      def table_exists?(namespace : Array(String) | String, name : String) : Bool
        exists?(table_path(namespace, name), "/v1/namespaces/{namespace}/tables/{table}")
      rescue NotFoundError
        false
      end

      # Creates a new Iceberg table (`POST /v1/[{prefix}/]namespaces/{ns}/tables`).
      # The property `format-version` selects the format version.
      def create_table(
        namespace : Array(String) | String,
        name : String,
        schema : Arrow::Schema | IcebergSchema,
        location : String? = nil,
        partition_spec : IcebergPartitionSpec? = nil,
        properties : Hash(String, String) = {} of String => String,
        sort_order : SortOrder? = nil,
      ) : LoadTableResponse
        send_create(namespace, name, schema, location, partition_spec, properties, sort_order, staged: false)
      rescue ex : RestTransport::AmbiguousError
        # If the table exists, it could also be that of another client.
        raise ex if settle(ex) { table_exists?(namespace, name) }
        begin
          send_create(namespace, name, schema, location, partition_spec, properties, sort_order, staged: false)
        rescue AlreadyExistsError
          raise ex
        end
      end

      private def send_create(
        namespace : Array(String) | String,
        name : String,
        schema : Arrow::Schema | IcebergSchema,
        location : String?,
        partition_spec : IcebergPartitionSpec?,
        properties : Hash(String, String),
        sort_order : SortOrder?,
        staged : Bool,
      ) : LoadTableResponse
        version = properties["format-version"]?.try(&.to_i?) || 2
        ischema = schema.is_a?(IcebergSchema) ? schema : IcebergSchema.from_arrow_schema(schema, format_version: version)
        body = JSON.build do |json|
          json.object do
            json.field "name", name
            json.field "location", location if location
            json.field "schema" { ischema.to_json(json) }
            json.field "partition-spec" { partition_spec.to_json(json) } if partition_spec
            json.field "write-order" { sort_order.to_json(json) } if sort_order
            json.field "stage-create", true if staged
            json.field "properties", properties unless properties.empty?
          end
        end
        response = @transport.request("POST", "#{v1_prefix}/namespaces/#{encoded(namespace)}/tables", body, access_headers)
        accepted { load_response(response) }
      end

      # Creates a table together with its first contents: the block gets the new table and
      # changes it, and only then does it become visible to others. Nothing is created if the
      # block raises.
      #
      # ```
      # client.create_table(["analytics"], "orders", schema) { |table| table.append([batch], pool: pool) }
      # ```
      def create_table(
        namespace : Array(String) | String,
        name : String,
        schema : Arrow::Schema | IcebergSchema,
        location : String? = nil,
        partition_spec : IcebergPartitionSpec? = nil,
        properties : Hash(String, String) = {} of String => String,
        sort_order : SortOrder? = nil,
        & : IcebergTable ->
      ) : IcebergTable
        # Staging changes nothing, so that it can be repeated.
        staged = repeatedly { send_create(namespace, name, schema, location, partition_spec, properties, sort_order, staged: true) }
        identifier = TableIdentifier.new(RestEncoding.normalize_namespace(namespace), name)
        within_transaction { |transaction| yield transaction.create(identifier, staged) }
        begin
          open_table(namespace, name)
        rescue ex : Arrow::Error
          # Other errors mean that there is no table.
          raise CommitStateUnknownError.new("Iceberg table #{name.inspect} was created, but cannot be opened: #{ex.message}", cause: ex)
        end
      end

      # Changes several tables such that others see all changes or none. The block opens them
      # with `Transaction#table`; its changes are committed when it returns. Raises
      # `ConflictError` if one of the tables was changed concurrently, in which case the
      # transaction can be repeated.
      #
      # ```
      # client.transaction do |tx|
      #   tx.table(["analytics"], "orders").append([orders], pool: pool)
      #   tx.table(["analytics"], "items").append([items], pool: pool)
      # end
      # ```
      def transaction(& : Transaction -> T) : T forall T
        within_transaction { |transaction| yield transaction }
      end

      private def within_transaction(& : Transaction -> T) : T forall T
        transaction = Transaction.new(self)
        begin
          result = yield transaction
        rescue ex
          transaction.discard
          raise ex
        end
        transaction.commit
        result
      end

      # Loads Iceberg table metadata (`GET /v1/[{prefix}/]namespaces/{ns}/tables/{table}`).
      def load_table(namespace : Array(String) | String, name : String) : LoadTableResponse
        load_response(@transport.request("GET", table_path(namespace, name), headers: access_headers))
      end

      # Loads a table unless it is still at the version `etag`. `token` replaces that of this
      # client.
      protected def load_newer(namespace : Array(String), name : String, etag : String?, token : String?, known : IcebergTableMetadata? = nil) : {LoadTableResponse, String?}?
        headers = access_headers
        headers["If-None-Match"] = etag if etag
        response = @transport.request("GET", table_path(namespace, name), headers: headers, token: token)
        return if response.status_code == 304
        {load_response(response, known), response.headers["ETag"]?}
      end

      # Loads new credentials for the storage of a table
      # (`GET /v1/[{prefix}/]namespaces/{ns}/tables/{table}/credentials`).
      def load_credentials(namespace : Array(String) | String, name : String) : Array(StorageCredential)
        RestJson.parse("credentials") { StorageCredential.list(request_json("GET", "#{table_path(namespace, name)}/credentials")) }
      end

      # Adds the table with the metadata file `metadata_location` to the catalog
      # (`POST /v1/[{prefix}/]namespaces/{ns}/register`).
      def register_table(namespace : Array(String) | String, name : String, metadata_location : String, overwrite : Bool = false) : LoadTableResponse
        fields = {"name" => name, "metadata-location" => metadata_location} of String => String | Bool
        fields["overwrite"] = true if overwrite
        begin
          response = @transport.request("POST", "#{v1_prefix}/namespaces/#{encoded(namespace)}/register", fields.to_json, access_headers)
          accepted { load_response(response) }
        rescue ex : RestTransport::AmbiguousError
          found = settle(ex) { load_table(namespace, name) if table_exists?(namespace, name) }
          raise ex unless found && found.metadata_location == metadata_location
          found
        end
      end

      # Loads a table from the catalog and opens it as an Arrow-native `IcebergTable` backed by
      # the configured `store_factory`, `ObjectStoreRegistry`, or `default_store`. Changes of
      # the table are committed through the catalog, and `IcebergTable#refresh`, as well as every
      # scan of an unpinned table, asks the catalog for its current state.
      def open_table(
        namespace : Array(String) | String,
        name : String,
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      ) : IcebergTable
        open_loaded(CatalogSource.new(self, RestEncoding.normalize_namespace(namespace), name), snapshot_id, as_of_timestamp_ms)
      end

      protected def open_loaded(source : CatalogSource, snapshot_id : Int64? = nil, as_of_timestamp_ms : Int64? = nil) : IcebergTable
        loaded = source.current
        store, path = resolve_store(loaded, source.identifier)
        IcebergTable.open_managed(store, path.rstrip('/'), loaded.metadata, nil, source, snapshot_id: snapshot_id, as_of_timestamp_ms: as_of_timestamp_ms)
      end

      # Opens a table that does not exist in the catalog yet.
      protected def open_staged(identifier : TableIdentifier, loaded : LoadTableResponse) : IcebergTable
        store, path = resolve_store(loaded, identifier)
        IcebergTable.new(store, path.rstrip('/'), loaded.metadata, nil, nil)
      end

      # Atomically commits requirements & metadata updates to a table
      # (`POST /v1/[{prefix}/]namespaces/{ns}/tables/{table}`).
      # Raises `ConflictError` on HTTP 409 Conflict, and `CommitStateUnknownError` if it cannot
      # be established whether the commit took place.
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
        send_commit(RestEncoding.normalize_namespace(namespace), name, requirements, updates)[0]
      end

      # Returns the new state together with its `ETag`.
      protected def send_commit(namespace : Array(String), name : String, requirements : Array(TableRequirement), updates : Array(TableUpdate), token : String? = nil, known : IcebergTableMetadata? = nil) : {LoadTableResponse, String?}
        body = JSON.build { |json| json.object { write_changes(json, requirements, updates) } }
        path = table_path(namespace, name)
        load = -> { load_newer(namespace, name, nil, token) }
        applied = ->(loaded : {LoadTableResponse, String?}) { MetadataChanges.outcome(loaded[0].metadata, updates) }
        committing(load, applied, missing: creates?(requirements) ? false : nil) do
          response = @transport.request("POST", path, body, token: token)
          {accepted { load_response(response, known) }, response.headers["ETag"]?}
        end
      end

      # Commits changes of several tables at once (`POST /v1/[{prefix}/]transactions/commit`).
      # See `#transaction` for a more convenient way.
      def commit_transaction(changes : Array({TableIdentifier, Array(TableRequirement), Array(TableUpdate)})) : Nil
        body = JSON.build do |json|
          json.object do
            json.field "table-changes" do
              json.array do
                changes.each do |(identifier, requirements, updates)|
                  json.object do
                    json.field "identifier" { identifier.to_json(json) }
                    write_changes(json, requirements, updates)
                  end
                end
              end
            end
          end
        end
        # All changes have the same outcome.
        outcomes = -> do
          changes.map do |(id, requirements, updates)|
            MetadataChanges.outcome(load_table(id.namespace, id.name).metadata, updates)
          rescue ex : NotFoundError
            raise ex if ex.error_type.nil?
            creates?(requirements) ? false : nil
          end.as(Array(Bool?)?)
        end
        applied = ->(found : Array(Bool?)) do
          # A later change may have undone a property, but not a snapshot.
          certain = found.zip(changes).any? { |(outcome, (_, _, updates))| outcome && updates.any?(&.snapshot) }
          certain || found.all? ? true : (found.includes?(nil) ? nil : false)
        end
        committing(outcomes, applied) do
          check_empty(@transport.request("POST", "#{v1_prefix}/transactions/commit", body))
          [true] of Bool?
        end
        nil
      end

      private def creates?(requirements : Array(TableRequirement)) : Bool
        requirements.any? { |requirement| requirement.type == "assert-create" }
      end

      # Runs the block, which reads the response to a request that the catalog carried out.
      private def accepted(& : -> T) : T forall T
        yield
      rescue ex : Arrow::Error
        raise RestTransport::AmbiguousError.new("The catalog accepted a request, but its response is invalid: #{ex.message}", cause: ex)
      end

      # Raises unless `response`, which needs no contents, can be that of a catalog.
      private def check_empty(response : HTTP::Client::Response) : Nil
        return if response.status_code == 204 || response.body.blank?
        accepted { RestJson.parse("response") { JSON.parse(response.body) } }
      end

      private def write_changes(json : JSON::Builder, requirements : Array(TableRequirement), updates : Array(TableUpdate)) : Nil
        json.field "requirements" { json.array { requirements.each(&.to_json(json)) } }
        json.field "updates" { json.array { updates.each(&.to_json(json)) } }
      end

      private COMMIT_ATTEMPTS = 3

      # Sends a commit. When its outcome is unknown, `load` returns the current state and
      # `applied` tells whether that includes the commit, or returns `nil` if that is unclear. If
      # not, it is safe to send the commit again, as its requirements only hold as long as it
      # was not applied. `missing` is what it means if there is no current state: something that
      # was renamed or dropped may have been changed before.
      private def committing(load : -> T?, applied : T -> Bool?, missing : Bool? = nil, & : -> T) : T forall T
        attempt = 0
        doubt : CommitStateUnknownError? = nil
        loop do
          attempt += 1
          return yield
        rescue ex : RestTransport::AmbiguousError
          doubt = ex
          state = settle(ex) { load.call }
          done = state.nil? ? missing : applied.call(state)
          return state if done && !state.nil?
          raise ex if done.nil? || attempt >= COMMIT_ATTEMPTS
        rescue ex : CatalogError
          raise ex unless first = doubt
          # This may be the conflict with the attempt whose response got lost. Other errors
          # do not tell that the earlier attempt cannot succeed any more.
          state = settle(first) { load.call }
          done = state.nil? ? missing : applied.call(state)
          return state if done && !state.nil?
          raise done == false && ex.is_a?(ConflictError) ? ex : first
        end
      end

      # Runs the block to find out about the outcome of a request that failed with `doubt`.
      private def settle(doubt : CommitStateUnknownError, & : -> T) : T? forall T
        yield
      rescue ex : NotFoundError
        # Something else than the catalog may have answered.
        raise doubt if ex.error_type.nil?
      rescue Arrow::Error
        # An answer that makes no sense tells as little as none.
        raise doubt
      end

      # Repeats a request that does no harm when it is processed twice.
      private def repeatedly(& : -> T) : T forall T
        attempt = 0
        loop do
          attempt += 1
          return yield
        rescue ex : RestTransport::AmbiguousError
          raise ex if attempt >= COMMIT_ATTEMPTS
          sleep @retry_delay * attempt
        end
      end

      # Appends `batches` to a table and commits the new snapshot through the catalog, retrying
      # when others changed the table concurrently.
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
        source = CatalogSource.new(self, RestEncoding.normalize_namespace(namespace), name)
        open_loaded(source).append(batches, pool, partition_values, timestamp_ms, options, max_retries)
        source.current
      end

      # Drops a table (`DELETE /v1/[{prefix}/]namespaces/{ns}/tables/{table}`).
      def drop_table(
        namespace : Array(String) | String,
        name : String,
        purge_requested : Bool = false,
      ) : Nil
        path = table_path(namespace, name)
        path = "#{path}?purgeRequested=true" if purge_requested
        delete(path)
      end

      # Renames a table (`POST /v1/[{prefix}/]tables/rename`).
      def rename_table(
        source_namespace : Array(String) | String,
        source_name : String,
        dest_namespace : Array(String) | String,
        dest_name : String,
      ) : Nil
        send_rename("#{v1_prefix}/tables/rename", source_namespace, source_name, dest_namespace, dest_name) { |id| table_exists?(id.namespace, id.name) }
      end

      # Sends a request to rename a table or view. The block tells whether one exists.
      private def send_rename(
        path : String,
        source_namespace : Array(String) | String,
        source_name : String,
        dest_namespace : Array(String) | String,
        dest_name : String,
        & : TableIdentifier -> Bool
      ) : Nil
        src = TableIdentifier.new(RestEncoding.normalize_namespace(source_namespace), source_name)
        dst = TableIdentifier.new(RestEncoding.normalize_namespace(dest_namespace), dest_name)
        body = JSON.build do |json|
          json.object do
            json.field "source" { src.to_json(json) }
            json.field "destination" { dst.to_json(json) }
          end
        end
        begin
          check_empty(@transport.request("POST", path, body))
        rescue ex : RestTransport::AmbiguousError
          return if settle(ex) { !(yield src) && (yield dst) }
          begin
            check_empty(@transport.request("POST", path, body))
          rescue CatalogError
            raise ex unless settle(ex) { !(yield src) && (yield dst) }
          end
        end
        nil
      end

      # Store and path of the files of `loaded`.
      private def resolve_store(loaded : LoadTableResponse, identifier : TableIdentifier) : {::ObjectStore, String}
        location = loaded.metadata.location
        if factory = @store_factory
          config = @properties.merge(loaded.storage_config)
          open = ->(settings : Hash(String, String)) { factory.call(location, settings) || resolve_location(location)[0] }
          expires_at = StorageCredential.expiry(loaded.storage_config)
          unless expires_at
            store = open.call(config)
            return {store, root_of(store, store_path(store, location), loaded)}
          end
          renew = -> { lease(identifier, location) }
          store = VendedStore.new(VendedStore::Lease.new(config, expires_at), renew, open)
          return {store, root_of(store, store_path(store, location), loaded)}
        end
        store, path = resolve_location(location)
        {store, root_of(store, path, loaded)}
      end

      # Tables whose files are not where their location says.
      @former_roots = {} of String => Bool
      @former_roots_lock = Sync::Mutex.new

      private MAX_FORMER_ROOTS = 10_000

      # Path of the files of `loaded`, which is `path` unless an earlier version of this library
      # wrote them: it repeated the bucket in the keys of stores that hold a single one.
      private def root_of(store : ::ObjectStore, path : String, loaded : LoadTableResponse) : String
        location = loaded.metadata.location.rstrip('/')
        former = location.partition("://")[2]
        return path if former.empty? || former == path || StoreRoots.uri(store).nil?
        file = loaded.metadata_location.try(&.lchop?("#{location}/")) || return path
        uuid = loaded.metadata.table_uuid
        moved = @former_roots_lock.synchronize { @former_roots[uuid]? }
        if moved.nil?
          moved = !store.exists?(path.empty? ? file : "#{path.rstrip('/')}/#{file}") && store.exists?("#{former}/#{file}")
          @former_roots_lock.synchronize do
            @former_roots.shift if @former_roots.size >= MAX_FORMER_ROOTS
            @former_roots[uuid] = moved
          end
        end
        moved ? former : path
      rescue ::ObjectStore::Error | IO::Error
        # Reading the table tells what is wrong.
        path
      end

      # Path of `location` in `store`. It starts with the bucket unless that is all that the
      # store holds.
      private def store_path(store : ::ObjectStore, location : String) : String
        StoreRoots.key(store, location) || (location.includes?("://") ? location.partition("://")[2] : location)
      end

      # New credentials for `location`.
      private def lease(identifier : TableIdentifier, location : String) : VendedStore::Lease
        path = "/v1/namespaces/{namespace}/tables/{table}/credentials"
        if supported?("GET", path)
          credential = StorageCredential.for(load_credentials(identifier.namespace, identifier.name), location)
          return VendedStore::Lease.new(@properties.merge(credential.config), credential.expires_at) if credential
        end
        config = load_table(identifier.namespace, identifier.name).storage_config(location)
        VendedStore::Lease.new(@properties.merge(config), StorageCredential.expiry(config))
      end

      private def resolve_location(location : String) : {::ObjectStore, String}
        store = @default_store
        local = location.starts_with?("file:/")
        return {store, location} if store && !local && !location.includes?("://")
        uri = local ? "file:///#{location.lchop("file:").lstrip('/')}" : location.sub(/\As3[an]:/, "s3:")
        found, path = Boundary.guard("location #{location.inspect}") { registered_store(uri) }
        # Paths in a store without a root are relative to the working directory.
        found = LOCAL_FILES if local && found.is_a?(::ObjectStore::LocalObjectStore) && found.root.empty?
        {found, StoreRoots.key(found, uri) || path}
      end

      # Store and path of `uri`, whose scheme may have been registered by another name.
      private def registered_store(uri : String) : {::ObjectStore, String}
        scheme, separator, rest = uri.partition("://")
        return @object_stores.resolve(uri) if separator.empty?
        failure = nil
        StoreRoots.equivalent_schemes(scheme).each do |name|
          return @object_stores.resolve("#{name}://#{rest}")
        rescue ex : ::ObjectStore::Error
          failure ||= ex
        end
        raise failure.not_nil!
      end

      private def base_path : String
        @uri.path.rstrip('/')
      end

      private def v1_prefix : String
        if pref = @prefix.presence
          "#{base_path}/v1/#{pref}"
        else
          "#{base_path}/v1"
        end
      end

      private def access_headers : HTTP::Headers
        headers = HTTP::Headers.new
        headers["X-Iceberg-Access-Delegation"] = "vended-credentials" if @store_factory
        headers
      end

      # Whether the server supports an endpoint. Servers that do not list endpoints get asked.
      private def supported?(method : String, path : String) : Bool
        endpoints = @endpoints
        endpoints.nil? || endpoints.includes?("#{method} #{path}")
      end

      private def exists?(path : String, endpoint : String) : Bool
        # Servers may only support loading, which takes longer.
        @transport.request(supported?("HEAD", endpoint) ? "HEAD" : "GET", path)
        true
      rescue NotFoundError
        false
      end

      private def delete(path : String) : Nil
        doubt = false
        attempt = 0
        loop do
          attempt += 1
          check_empty(@transport.request("DELETE", path))
          return
        rescue ex : RestTransport::AmbiguousError
          raise ex if attempt >= COMMIT_ATTEMPTS
          doubt = true
        rescue ex : NotFoundError
          return if doubt && ex.error_type
          raise ex
        end
      end

      private def request_json(method : String, path : String, body : String? = nil) : JSON::Any
        RestJson.parse("response to #{method} #{path}") { JSON.parse(@transport.request(method, path, body).body) }
      end

      private def load_response(response : HTTP::Client::Response, known : IcebergTableMetadata? = nil) : LoadTableResponse
        RestJson.parse("table response") { LoadTableResponse.from_json_string(response.body, known) }
      end
    end
  end
end
