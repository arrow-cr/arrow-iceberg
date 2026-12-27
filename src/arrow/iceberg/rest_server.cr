require "http/server"
require "json"
require "random/secure"
require "sync"
require "uri"
require "uuid"
require "base64"
require "crypto/subtle"
require "digest/sha256"
require "object-store"
require "./errors"
require "./rest_types"
require "./metadata_changes"
require "./commit"

module Arrow
  module Iceberg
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
    #
    # The catalog is kept in memory. With `state_path`, it is also stored in an object of the
    # store and read from there at the start; only one server may use it at a time. With
    # `shared_state` as well, any number of servers that all have it can offer the same
    # catalog: each looks for changes of the others before it answers a request. They need the
    # same `oauth_clients`. What is left of a scan plan can be fetched from any of them.
    class RestServer
      include HTTP::Handler

      private class StoredTable
        property metadata : IcebergTableMetadata
        property metadata_location : String
        property store_table_path : String
        # Whether programs that do not use this catalog find this version, if that was checked.
        property public : Bool?

        def initialize(@metadata : IcebergTableMetadata, @metadata_location : String, @store_table_path : String)
        end
      end

      # Response to a request that may get repeated.
      private class Answer
        getter done = Channel(Nil).new
        property status : Int32 = 0
        property body : String = ""
        # Table whose current state is the response instead of `body`.
        property table : {Array(String), String}?
        property created_at : Time = Time.utc
      end

      # Returns credentials for a location to clients that ask for them.
      alias Vendor = Proc(String, Array(StorageCredential))

      # Returns what the sender of a request may see of a table, or `nil` for everything.
      alias Restrictor = Proc(TableIdentifier, HTTP::Request, ReadRestrictions?)

      # Endpoints advertised to clients.
      ENDPOINTS = [
        "GET /v1/{prefix}/namespaces",
        "POST /v1/{prefix}/namespaces",
        "GET /v1/{prefix}/namespaces/{namespace}",
        "HEAD /v1/{prefix}/namespaces/{namespace}",
        "DELETE /v1/{prefix}/namespaces/{namespace}",
        "POST /v1/{prefix}/namespaces/{namespace}/properties",
        "GET /v1/{prefix}/namespaces/{namespace}/tables",
        "POST /v1/{prefix}/namespaces/{namespace}/tables",
        "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials",
        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics",
        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/unregister",
        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan",
        "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}",
        "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}",
        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks",
        "POST /v1/{prefix}/namespaces/{namespace}/register",
        "POST /v1/{prefix}/tables/rename",
        "POST /v1/{prefix}/transactions/commit",
        "GET /v1/{prefix}/namespaces/{namespace}/views",
        "POST /v1/{prefix}/namespaces/{namespace}/views",
        "GET /v1/{prefix}/namespaces/{namespace}/views/{view}",
        "HEAD /v1/{prefix}/namespaces/{namespace}/views/{view}",
        "POST /v1/{prefix}/namespaces/{namespace}/views/{view}",
        "DELETE /v1/{prefix}/namespaces/{namespace}/views/{view}",
        "POST /v1/{prefix}/namespaces/{namespace}/register-view",
        "POST /v1/{prefix}/views/rename",
      ]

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
      # Entries whose metadata file was missing at load time; preserved across save_state
      # so unrelated catalog writes never drop them permanently.
      @missing_tables = {} of {Array(String), String} => String
      @missing_views = {} of {Array(String), String} => String
      # Active purge prefixes (purge_id => canonical prefix with trailing '/'),
      # synchronized through CatalogState when shared_state is enabled.
      @purging = {} of String => String
      # Store table paths currently being created/registered, so concurrent purges
      # and default_location cannot collide with in-flight table metadata writes.
      @pending_locations = {} of String => Int32
      @oauth_clients : Hash(String, String)
      @oauth_tokens = {} of String => IssuedToken
      @token_ttl : Time::Span
      @answers = {} of String => Answer
      @answers_lock = Sync::Mutex.new
      @answers_size = 0_i64

      # Changes of the same table exclude each other while they access the store. They are taken
      # before `@mutex`.
      private class TableLock
        getter mutex = Sync::Mutex.new
        property waiters = 0
      end

      @table_locks_guard = Sync::Mutex.new
      @table_locks = {} of {Array(String), String} => TableLock

      # Limits of what is kept to answer repeated requests, above which the oldest is dropped.
      private MAX_ANSWERS      = 100_000
      private MAX_ANSWERS_SIZE = 64_i64 * 1024 * 1024

      # Largest body of requests that are read before their sender is known.
      private MAX_TOKEN_REQUEST = 64_i64 * 1024

      # Creates a new `RestServer` `HTTP::Handler` backed by `store`. Clients that repeat a
      # request within `idempotency_lifetime` get the response of the first one, except that
      # tables are returned in their current state. Servers with `shared_state` do not offer
      # this, as each only knows its own responses. `vendor`
      # returns the storage credentials for a table's location.
      # Pass `oauth_clients` (`{client_id => client_secret}`) to enable OAuth2
      # `client_credentials` authentication at `POST /v1/oauth/tokens`.
      #
      # Clients that support it can leave the planning of scans to this server; the
      # `scan_planning_mode` `"server"` tells them to do so, and `"client"` not to. A scan that
      # takes longer than `planning_wait` to plan continues in the background, and clients
      # have to ask for its result. Results are returned in parts of `plan_task_size` files.
      #
      # Tables with the property `write.metadata.delete-after-commit.enabled` lose their old
      # metadata files once these are older than `metadata_grace`.
      #
      # `restrictor` tells what a client may see of a table. Clients are trusted to obey, as
      # they read the files on their own.
      def initialize(
        @store : ::ObjectStore,
        warehouse_uri : String = "mem://warehouse",
        warehouse_prefix : String? = nil,
        @prefix : String? = nil,
        oauth_clients : Hash(String, String) = {} of String => String,
        @token_ttl : Time::Span = 3600.seconds,
        @vendor : Vendor? = nil,
        @state_path : String? = nil,
        @shared_state : Bool = false,
        @max_body_size : Int64 = 64_i64 * 1024 * 1024,
        @idempotency_lifetime : Time::Span? = 30.minutes,
        @scan_planning_mode : String? = nil,
        @planning_wait : Time::Span = 10.seconds,
        @plan_task_size : Int32 = 1000,
        @restrictor : Restrictor? = nil,
        @metadata_grace : Time::Span = 5.minutes,
      )
        raise ArgumentError.new("Invalid scan planning mode #{@scan_planning_mode.inspect}") unless @scan_planning_mode.in?(nil, "client", "server")
        raise ArgumentError.new("shared_state needs a state_path") if @shared_state && @state_path.nil?
        raise ArgumentError.new("plan_task_size has to be positive") if @plan_task_size < 1
        @warehouse_uri = warehouse_uri.rstrip('/')
        @warehouse_prefix = if wp = warehouse_prefix
                              wp.rstrip('/')
                            elsif key = StoreRoots.key(@store, @warehouse_uri)
                              key
                            elsif idx = @warehouse_uri.index("://")
                              @warehouse_uri[(idx + 3)..].rstrip('/')
                            else
                              @warehouse_uri.rstrip('/')
                            end
        @oauth_clients = oauth_clients.dup
        load_state
      end

      # Returns `true` if OAuth2 client authentication is enabled on this server.
      def oauth_enabled? : Bool
        !@oauth_clients.empty?
      end

      # Revokes all currently issued OAuth2 tokens (useful for testing token refresh). Those
      # of servers with `shared_state` stay valid until they expire.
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

        once(context) do
          refresh_state
          route(context, method, sub_path, raw_path)
        end
      rescue ex : Exception
        write_failure(context, ex)
      end

      private def route(context : HTTP::Server::Context, method : String, sub_path : String, raw_path : String) : Nil
        segments = sub_path.lchop('/').split('/')
        namespace = segments[0] == "namespaces" && segments.size > 1 ? RestEncoding.decode_namespace(segments[1]) : nil
        name = segments[3]?.try { |segment| URI.decode(segment) }
        known = true
        case {segments.size, segments[0], segments[2]?, segments[4]?}
        when {1, "namespaces", nil, nil}
          case method
          when "GET"  then return handle_list_namespaces(context)
          when "POST" then return handle_create_namespace(context)
          end
        when {2, "tables", nil, nil}
          return handle_rename_table(context) if segments[1] == "rename" && method == "POST"
          known = segments[1] == "rename"
        when {2, "views", nil, nil}
          return handle_rename_view(context) if segments[1] == "rename" && method == "POST"
          known = segments[1] == "rename"
        when {2, "transactions", nil, nil}
          return handle_transaction(context) if segments[1] == "commit" && method == "POST"
          known = segments[1] == "commit"
        when {2, "namespaces", nil, nil}
          ns = namespace.not_nil!
          case method
          when "GET"    then return handle_get_namespace(context, ns)
          when "HEAD"   then return handle_head_namespace(context, ns)
          when "DELETE" then return handle_delete_namespace(context, ns)
          end
        when {3, "namespaces", "properties", nil}
          return handle_update_namespace(context, namespace.not_nil!) if method == "POST"
        when {3, "namespaces", "register", nil}
          return handle_register_table(context, namespace.not_nil!) if method == "POST"
        when {3, "namespaces", "register-view", nil}
          return handle_register_view(context, namespace.not_nil!) if method == "POST"
        when {3, "namespaces", "views", nil}, {4, "namespaces", "views", nil}
          return if route_views(context, method, namespace.not_nil!, name)
        when {3, "namespaces", "tables", nil}
          case method
          when "GET"  then return handle_list_tables(context, namespace.not_nil!)
          when "POST" then return handle_create_table(context, namespace.not_nil!)
          end
        when {4, "namespaces", "tables", nil}
          ns, table = namespace.not_nil!, name.not_nil!
          case method
          when "GET"    then return handle_load_table(context, ns, table)
          when "HEAD"   then return handle_head_table(context, ns, table)
          when "POST"   then return handle_commit_table(context, ns, table)
          when "DELETE" then return handle_delete_table(context, ns, table)
          end
        when {5, "namespaces", "tables", "credentials"}
          return handle_credentials(context, namespace.not_nil!, name.not_nil!) if method == "GET"
        when {5, "namespaces", "tables", "unregister"}
          return handle_unregister_table(context, namespace.not_nil!, name.not_nil!) if method == "POST"
        when {5, "namespaces", "tables", "plan"}
          return handle_plan(context, namespace.not_nil!, name.not_nil!) if method == "POST"
        when {6, "namespaces", "tables", "plan"}
          return if route_plan(context, method, namespace.not_nil!, name.not_nil!, URI.decode(segments[5]))
        when {5, "namespaces", "tables", "tasks"}
          return handle_tasks(context, namespace.not_nil!, name.not_nil!) if method == "POST"
        when {5, "namespaces", "tables", "metrics"}
          return handle_metrics(context, namespace.not_nil!, name.not_nil!) if method == "POST"
        else
          known = false
        end
        if known
          write_error(context, 405, "MethodNotAllowedException", "Method #{method} not allowed")
        else
          write_error(context, 404, "NoSuchRouteException", "Unknown Iceberg REST route: #{raw_path}")
        end
      end

      private def write_failure(context : HTTP::Server::Context, ex : Exception) : Nil
        message = ex.message
        case ex
        when CommitStateUnknownError                     then write_error(context, 500, "CommitStateUnknownException", message || "Commit state unknown")
        when TooLargeError                               then write_error(context, 413, "BadRequestException", message || "Request too large")
        when UnprocessableError                          then write_error(context, 422, "UnprocessableEntityException", message || "Unprocessable")
        when ConflictError                               then write_error(context, 409, ex.error_type || "CommitFailedException", message || "Conflict")
        when NotFoundError                               then write_error(context, 404, ex.error_type || "NotFoundException", message || "Not found")
        when StoreError, ::ObjectStore::Error, IO::Error then write_error(context, 500, "InternalServerError", message || "Internal server error")
        when JSON::ParseException, KeyError, TypeCastError, ArgumentError, IndexError, OverflowError, Arrow::Error
          write_error(context, 400, "BadRequestException", message || "Bad request")
        else
          return write_error(context, 400, "BadRequestException", message || "Bad request") if RestJson.mistyped?(ex)
          write_error(context, 500, "InternalServerError", message || "Internal server error")
        end
      end

      private class TooLargeError < Error
      end

      private class UnprocessableError < Error
      end

      private def read_body(context : HTTP::Server::Context, limit : Int64 = @max_body_size) : String
        body = context.request.body || return ""
        raise TooLargeError.new("The request exceeds #{limit} bytes") if context.request.content_length.try(&.> limit)
        text = String.build { |io| IO.copy(body, io, limit + 1) }
        raise TooLargeError.new("The request exceeds #{limit} bytes") if text.bytesize > limit
        text
      end

      private def handle_metrics(context : HTTP::Server::Context, ns : Array(String), name : String) : Nil
        raise missing_table(ns, name) unless @mutex.read { @tables.has_key?({ns, name}) }
        context.response.status_code = 204
      end

      # Raises unless `names` can be parts of the path of a table.
      private def check_names(names : Array(String)) : Nil
        bad = names.find { |name| name.in?("", ".", "..") || name.includes?('\0') } || return
        raise ArgumentError.new("Invalid name #{bad.inspect}")
      end

      # Answers a request that was sent before with the same `Idempotency-Key` like the first
      # time, unless that failed because of the server.
      private def once(context : HTTP::Server::Context, & : ->) : Nil
        key = answer_key(context.request) || return yield
        answer = Answer.new
        loop do
          earlier = @answers_lock.synchronize do
            forget_answers
            found = @answers[key]?
            @answers[key] = answer unless found
            found
          end
          break unless earlier
          earlier.done.receive?
          next if earlier.status == 0 || earlier.status >= 500
          if changed = earlier.table
            stored = @mutex.read { @tables[changed]? } || raise missing_table(*changed)
            return write_table_response(context, earlier.status, changed[0], changed[1], stored)
          end
          return respond(context, earlier.status, earlier.body)
        end
        begin
          begin
            yield
          rescue ex
            write_failure(context, ex)
          end
          answer.status = context.response.status_code
        ensure
          if answer.status == 0 || answer.status >= 500
            @answers_lock.synchronize { @answers_size -= answer.body.bytesize if @answers.delete(key) }
          end
          answer.done.close
        end
      end

      # Drops what is too old, or too much.
      private def forget_answers : Nil
        forgotten = Time.utc - (@idempotency_lifetime || Time::Span.zero)
        while (first = @answers.first?) && first[1].status != 0
          break unless first[1].created_at < forgotten || @answers.size > MAX_ANSWERS || @answers_size > MAX_ANSWERS_SIZE
          @answers.shift
          @answers_size -= first[1].body.bytesize
        end
      end

      private def strip_v1_prefix(raw_path : String) : String?
        return nil unless raw_path.starts_with?("/v1/")
        after_v1 = raw_path[3..]
        after_v1 = after_v1.rchop('/') if after_v1.size > 1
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
        token = credentials_of(req, "bearer") || return false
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
        valid || signed(token).try { |issued| Time.utc < issued.expires_at } || false
      end

      # What follows the name of the scheme, in any case, in the `Authorization` header.
      private def credentials_of(request : HTTP::Request, scheme : String) : String?
        name, _, rest = request.headers["Authorization"]?.try(&.partition(' ')) || return
        rest.strip if name.compare(scheme, case_insensitive: true) == 0
      end

      private def handle_oauth_token(context : HTTP::Server::Context) : Nil
        raw_body = read_body(context, Math.min(MAX_TOKEN_REQUEST, @max_body_size))
        params = URI::Params.parse(raw_body)
        scope = params["scope"]? || "catalog"
        case grant_type = params["grant_type"]?
        when "client_credentials"
          client_id, client_secret = basic_credentials(context.request) || {params["client_id"]? || "", params["client_secret"]? || ""}
          expected_secret = @oauth_clients[client_id]?
          unless expected_secret && Crypto::Subtle.constant_time_compare(expected_secret, client_secret)
            return write_oauth_error(context, 401, "invalid_client", "Invalid client credentials")
          end
        when "urn:ietf:params:oauth:grant-type:token-exchange"
          # A valid token can be exchanged for one that expires later.
          subject = params["subject_token"]? || ""
          issued = @mutex.read { @oauth_tokens[subject]? } || signed(subject)
          unless issued && Time.utc < issued.expires_at
            return write_oauth_error(context, 401, "invalid_grant", "Invalid subject token")
          end
          client_id = issued.client_id
          scope = params["scope"]? || issued.scope
        else
          return write_oauth_error(context, 400, "unsupported_grant_type", "Unsupported grant_type: #{grant_type.inspect}")
        end

        ttl_secs = @token_ttl.total_seconds.to_i64
        now = Time.utc
        if @shared_state
          token = signed_token(client_id, now + @token_ttl, scope)
        else
          token = "icg_#{Random::Secure.hex(24)}"
          @mutex.write do
            @oauth_tokens.reject! { |_, old| old.expires_at <= now }
            @oauth_tokens[token] = IssuedToken.new(client_id, now + @token_ttl, scope)
          end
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

      private def basic_credentials(request : HTTP::Request) : {String, String}?
        encoded = credentials_of(request, "basic") || return
        id, separator, secret = Base64.decode_string(encoded).partition(':')
        {URI.decode_www_form(id), URI.decode_www_form(secret)} unless separator.empty?
      rescue Base64::Error
        nil
      end

      private def write_oauth_error(context : HTTP::Server::Context, status : Int32, type : String, message : String) : Nil
        write_json(context, status) do |json|
          json.object do
            json.field "error", type
            json.field "error_description", message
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
            json.field "endpoints", ENDPOINTS
            if (lifetime = @idempotency_lifetime) && !@shared_state
              json.field "idempotency-key-lifetime", "PT#{lifetime.total_seconds.to_i}S"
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
        if parent && matched.empty? && !@mutex.read { @namespaces.has_key?(parent) }
          raise missing_namespace(parent)
        end
        matched, following = page(context, matched.sort!)

        write_json(context, 200) do |json|
          json.object do
            json.field "next-page-token", following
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

      # Part of the sorted `items` that a client asked for, and the token of the next one. A
      # token is the last item of its page, so that changes in between do no harm.
      private def page(context : HTTP::Server::Context, items : Array(T)) : {Array(T), String?} forall T
        params = context.request.query_params
        token = params["pageToken"]? || return {items, nil}
        size = params["pageSize"]?.try { |raw| raw.to_i? || raise ArgumentError.new("Invalid pageSize #{raw.inspect}") } || 1000
        raise ArgumentError.new("Invalid pageSize #{size}") if size < 1
        unless token.empty?
          last = T.from_json(Base64.decode_string(token))
          items = items.select { |item| item > last }
        end
        return {items, nil} if items.size <= size
        items = items.first(size)
        {items, Base64.urlsafe_encode(items.last.to_json)}
      rescue Base64::Error
        raise ArgumentError.new("Invalid pageToken")
      end

      private def missing_namespace(namespace : Array(String)) : NotFoundError
        NotFoundError.new("Namespace does not exist: #{namespace.join('.')}", status_code: 404, error_type: "NoSuchNamespaceException")
      end

      private def missing_table(namespace : Array(String), name : String) : NotFoundError
        NotFoundError.new("Table does not exist: #{namespace.join('.')}.#{name}", status_code: 404, error_type: "NoSuchTableException")
      end

      private def handle_update_namespace(context : HTTP::Server::Context, ns : Array(String)) : Nil
        parsed = JSON.parse(read_body(context))
        updates = RestJson.strings(parsed["updates"]?)
        removals = (parsed["removals"]?.try(&.as_a?) || [] of JSON::Any).map(&.as_s)
        both = removals & updates.keys
        raise UnprocessableError.new("Properties to both update and remove: #{both.join(", ")}") unless both.empty?
        removed, missing = @mutex.write do
          props = @namespaces[ns]? || raise missing_namespace(ns)
          found = removals.partition { |key| props.has_key?(key) }
          @namespaces[ns] = props.reject(found[0]).merge(updates)
          save_state
          found
        end
        write_json(context, 200) do |json|
          json.object do
            json.field "updated", updates.keys
            json.field "removed", removed
            json.field "missing", missing
          end
        end
      end

      private def handle_create_namespace(context : HTTP::Server::Context) : Nil
        body = read_body(context)
        parsed = JSON.parse(body)
        ns = parsed["namespace"].as_a.map(&.as_s)
        raise ArgumentError.new("Namespace cannot be empty") if ns.empty?
        check_names(ns)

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
          save_state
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
          has_tables = {@tables.keys, @missing_tables.keys, @views.keys, @missing_views.keys}.any?(&.any? { |(tns, _)| tns == ns })
          has_children = @namespaces.keys.any? { |other| other.size > ns.size && other[0, ns.size] == ns }
          if has_tables || has_children
            raise ConflictError.new(
              "Namespace is not empty: #{ns.join('.')}",
              status_code: 409,
              error_type: "NamespaceNotEmptyException",
            )
          end
          @namespaces.delete(ns)
          save_state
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

        write_identifiers(context, ns, names)
      end

      private def write_identifiers(context : HTTP::Server::Context, ns : Array(String), names : Array(String)) : Nil
        names, following = page(context, names)
        write_json(context, 200) do |json|
          json.object do
            json.field "next-page-token", following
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
        body = read_body(context)
        parsed = JSON.parse(body)
        name = parsed["name"].as_s
        check_names([name])
        ischema = IcebergSchema.from_json_any(parsed["schema"])
        spec = parsed["partition-spec"]?.try { |raw| IcebergPartitionSpec.from_json_any(raw) if raw.as_h? } || IcebergPartitionSpec.unpartitioned(0)
        order = parsed["write-order"]?.try { |raw| SortOrder.from_json_any(raw) if raw.as_h? } || SortOrder.new
        props = RestJson.strings(parsed["properties"]?)
        version = props.delete("format-version").try { |raw| raw.to_i? || raise ArgumentError.new("Invalid format-version #{raw.inspect}") } || 2
        location = parsed["location"]?.try(&.as_s?).try(&.rstrip('/')) || @mutex.read { default_location(ns, name) }
        updates = [
          TableUpdate.assign_uuid(UUID.random.to_s),
          TableUpdate.upgrade_format_version(version),
          TableUpdate.set_location(location),
          TableUpdate.add_schema(ischema),
          TableUpdate.set_current_schema(-1),
          TableUpdate.add_spec(spec),
          TableUpdate.set_default_spec(-1),
          TableUpdate.add_sort_order(order),
          TableUpdate.set_default_sort_order(-1),
          TableUpdate.set_properties(props),
        ]

        if parsed["stage-create"]?.try(&.as_bool?)
          @mutex.read { check_available(ns, name) }
          staged = StoredTable.new(MetadataChanges.apply(nil, updates), "", store_path_of(location, ns, name))
          return write_table_response(context, 200, ns, name, staged)
        end
        key = {ns, name}
        pending_path = store_path_of(location, ns, name)
        stored = reserving([key]) do
          reserving_location(pending_path) do
            @mutex.read { check_available(ns, name) }
            # Do not hold the global catalog write lock while writing metadata to the store.
            table = write_metadata(nil, MetadataChanges.apply(nil, updates), ns, name, locked: false)
            @mutex.write do
              begin
                check_available(ns, name)
                check_not_purging!(pending_path)
              rescue ex
                retract(nil, table)
                raise ex
              end
              @tables[key] = table
              keep({key => {nil, table}}) { check_available(ns, name) }
              verify_metadata_present!(key, nil, table)
            end
            table
          end
        end
        write_changed_table(context, ns, name, stored)
      end

      # With `shared_state`, another server process cannot see our in-memory `@pending_locations`
      # and could purge a parent path while we wrote metadata. Verify the file still exists after
      # publishing state so we never leave a dangling table entry in the shared catalog.
      private def verify_metadata_present!(key : {Array(String), String}, previous : StoredTable?, table : StoredTable) : Nil
        return unless @state_path
        ns, name = key
        meta_path = store_path_of(table.metadata_location, ns, name)
        former = table.metadata_location.partition("://")[2]
        return if @store.exists?(meta_path) || (former != meta_path && @store.exists?(former))
        previous ? (@tables[key] = previous) : @tables.delete(key)
        save_state
        raise ConflictError.new("Table metadata for #{ns.join('.')}.#{name} was removed concurrently", status_code: 409, error_type: "CommitFailedException")
      end

      # Records `path` as an in-flight table location under `@mutex` so concurrent purges
      # and `default_location` treat it as occupied until creation finishes.
      private def reserving_location(path : String, & : -> T) : T forall T
        @mutex.write do
          check_not_purging!(path)
          @pending_locations[path] = (@pending_locations[path]? || 0) + 1
        end
        begin
          yield
        ensure
          @mutex.write do
            if (n = @pending_locations[path]?) && n > 1
              @pending_locations[path] = n - 1
            else
              @pending_locations.delete(path)
            end
          end
        end
      end

      # Maximum lifetime of a shared purge marker before it is treated as stale (if a server died mid-purge).
      private PURGE_MARKER_TTL_MS = 300_000_i64

      private def encode_purge_marker(prefix : String) : String
        "#{Time.utc.to_unix_ms + PURGE_MARKER_TTL_MS}|#{prefix}"
      end

      private def active_purge_prefixes(purging : Hash(String, String) = @purging) : Array(String)
        now = Time.utc.to_unix_ms
        prefixes = [] of String
        purging.each_value do |raw|
          sep = raw.index('|')
          next unless sep
          expiry = raw[0, sep].to_i64?
          next unless expiry && expiry > now
          prefixes << raw[(sep + 1)..]
        end
        prefixes
      end

      private def prune_expired_purges! : Nil
        return if @purging.empty?
        now = Time.utc.to_unix_ms
        @purging.reject! do |_, raw|
          sep = raw.index('|')
          next true unless sep
          expiry = raw[0, sep].to_i64?
          expiry.nil? || expiry <= now
        end
      end

      # Derives the table/view root store path from a metadata file location so
      # missing entries protect their entire directory (data + metadata).
      private def table_root_of(metadata_location : String, ns : Array(String), name : String) : String
        meta_path = store_path_of(metadata_location, ns, name)
        if idx = meta_path.rindex("/metadata/")
          meta_path[0, idx]
        else
          ::File.dirname(meta_path)
        end
      end

      # Raises `ConflictError` if `path` sits beneath any table path currently being purged.
      private def check_not_purging!(path : String) : Nil
        return if @purging.empty?
        target = "#{StoreRoots.canonical(@store, path)}/"
        if active_purge_prefixes.any? { |prefix| target.starts_with?(prefix) }
          raise ConflictError.new("Location #{path.inspect} is currently being purged", status_code: 409, error_type: "CommitFailedException")
        end
      end

      # Location of a table without another one. Tables that were renamed keep theirs, and must
      # not share it with others, as maintenance deletes files that are not known to a table.
      private def default_location(ns : Array(String), name : String) : String
        location = "#{@warehouse_uri}/#{ns.join('/')}/#{name}"
        root = store_path_of(location, ns, name)
        canonical = "#{StoreRoots.canonical(@store, root)}/"
        if active_purge_prefixes.any? { |prefix| canonical.starts_with?(prefix) }
          # Place the fallback at the warehouse root so it cannot sit beneath a purging namespace prefix.
          return "#{@warehouse_uri}/#{name}-#{UUID.random}"
        end
        used = @pending_locations.has_key?(root) ||
               @tables.each_value.any? { |table| table.store_table_path == root } ||
               @missing_tables.any? { |(owner, tname), loc| table_root_of(loc, owner, tname) == root } ||
               @views.each_value.any? { |view| view.metadata.location == location } ||
               @missing_views.any? { |(owner, vname), loc| table_root_of(loc, owner, vname) == root }
        used ? "#{location}-#{UUID.random}" : location
      end

      private def existing_table(ns : Array(String), name : String) : AlreadyExistsError
        AlreadyExistsError.new("Table already exists: #{ns.join('.')}.#{name}", status_code: 409, error_type: "AlreadyExistsException")
      end

      private def handle_register_table(context : HTTP::Server::Context, ns : Array(String)) : Nil
        parsed = JSON.parse(read_body(context))
        name = parsed["name"].as_s
        check_names([name])
        location = parsed["metadata-location"].as_s
        overwrite = parsed["overwrite"]?.try(&.as_bool?) || false
        key = {ns, name}
        meta_path = store_path_of(location, ns, name)
        stored = reserving([key]) do
          reserving_location(meta_path) do
            @mutex.read { check_available(ns, name) unless overwrite && @tables.has_key?(key) }
            # Do not hold the global catalog write lock while reading metadata from the store.
            table = read_table(location, ns, name)
            reserving_location(table.store_table_path) do
              @mutex.write do
                previous = @tables[key]?
                check_available(ns, name) unless overwrite && !previous.nil?
                check_not_purging!(table.store_table_path)
                @tables[key] = table
                save_state
                verify_metadata_present!(key, previous, table)
              end
            end
            table
          end
        end
        write_changed_table(context, ns, name, stored)
      end

      private def read_table(metadata_location : String, ns : Array(String), name : String) : StoredTable
        path = store_path_of(metadata_location, ns, name)
        # Earlier versions had no regard for `warehouse_prefix` or the bucket of the store.
        former = metadata_location.partition("://")[2]
        raw, moved = Boundary.guard("metadata file #{metadata_location.inspect}") do
          found = @store.get_if_exists(former) if former != path && !@store.exists?(path)
          {found || @store.get(path), !found.nil?}
        end
        metadata = IcebergTable.parse_metadata(raw, IcebergTable.extract_metadata_version(metadata_location))
        StoredTable.new(metadata, metadata_location, moved ? metadata.location.partition("://")[2].rstrip('/') : store_path_of(metadata.location, ns, name))
      end

      # Excludes other changes of the tables `keys` while the block runs.
      private def reserving(keys : Array({Array(String), String}), & : -> T) : T forall T
        # Always taken in the same order.
        sorted = keys.uniq.sort_by! { |k| {k[0], k[1]} }
        entries = @table_locks_guard.synchronize do
          sorted.map do |key|
            entry = (@table_locks[key] ||= TableLock.new)
            entry.waiters += 1
            entry
          end
        end
        taken = 0
        begin
          entries.each do |entry|
            entry.mutex.lock
            taken += 1
          end
          yield
        ensure
          taken.times { |i| entries[i].mutex.unlock }
          @table_locks_guard.synchronize do
            sorted.each_with_index do |key, i|
              entry = entries[i]
              entry.waiters -= 1
              @table_locks.delete(key) if entry.waiters == 0
            end
          end
        end
      end

      # Runs a change of the catalog that concerns the tables `keys`.
      private def changing(*keys : {Array(String), String}, & : -> T) : T forall T
        reserving(keys.to_a) { @mutex.write { yield } }
      end

      # Whether programs that do not use this catalog see the version `table`. Those that are part
      # of a transaction only get a predictable name when the catalog has them: before, it is
      # not certain that they will last.
      private def public?(table : StoredTable) : Bool
        known = table.public
        return known unless known.nil?
        table.public = IcebergTable.versioned_metadata?(table.metadata_location) || publish(table)
      end

      # Gives the metadata of `table` its predictable name if the version before had one.
      # Returns whether `table` is found there.
      private def publish(table : StoredTable) : Bool
        metadata = table.metadata
        former = metadata.metadata_log.last?
        root = table.store_table_path
        path = IcebergTable.metadata_file_path(root, metadata.metadata_version, former.try(&.ends_with?(".gz.metadata.json")) || false)
        return false unless follows_public?(metadata, former, root)
        data = metadata.to_json_string.to_slice
        data = IcebergTable.encode_metadata(metadata, true) if path.ends_with?(".gz.metadata.json")
        if ExclusiveWrite.put(@store, path, data)
          write_hint(root, metadata)
          return true
        end
        found = @store.get_if_exists(path).try { |raw| IcebergTable.parse_metadata(raw, metadata.metadata_version) }
        !found.nil? && found.table_uuid == metadata.table_uuid && found.last_updated_ms == metadata.last_updated_ms && found.current_snapshot_id == metadata.current_snapshot_id
      end

      # Whether the version before `metadata` has a predictable name below `root`.
      private def follows_public?(metadata : IcebergTableMetadata, former : String?, root : String) : Bool
        return metadata.metadata_version == 1 unless former
        version = IcebergTable.extract_metadata_version(former)
        return false unless version + 1 == metadata.metadata_version && former.starts_with?("#{metadata.location}/metadata/")
        return true if IcebergTable.versioned_metadata?(former)
        # It was part of a transaction as well.
        copy = {false, true}.each.compact_map { |compressed| @store.get_if_exists(IcebergTable.metadata_file_path(root, version, compressed)) }.first?
        !copy.nil? && IcebergTable.parse_metadata(copy, version).table_uuid == metadata.table_uuid
      end

      private def write_hint(root : String, metadata : IcebergTableMetadata) : Nil
        @store.put(join_store_path(root, "metadata/version-hint.text"), metadata.metadata_version.to_s.to_slice)
      rescue ::ObjectStore::Error | IO::Error
        # Newer versions are found without it.
      end

      # Writes `metadata`, the version after that of `previous`, or the first one. Returns the
      # new state of the table. With `tentative`, nobody else can find it. `locked` tells whether
      # the caller has `@mutex`.
      private def write_metadata(previous : StoredTable?, metadata : IcebergTableMetadata, ns : Array(String), name : String, tentative : Bool = false, locked : Bool = true) : StoredTable
        root = previous.store_table_path if previous && previous.metadata.location == metadata.location
        root ||= store_path_of(metadata.location, ns, name)
        if tentative
          if previous && previous.store_table_path == root && public?(previous)
            found = {false, true}.map { |compressed| IcebergTable.metadata_file_path(root, metadata.metadata_version, compressed) }.find { |path| @store.exists?(path) }
            adopt(previous, "#{metadata.location}/metadata/#{::File.basename(found)}", ns, name) if found
          end
          relative = "metadata/#{metadata.metadata_version.to_s.rjust(5, '0')}-#{UUID.random}.metadata.json"
          ExclusiveWrite.put(@store, join_store_path(root, relative), metadata.to_json_string.to_slice)
          return StoredTable.new(metadata, "#{metadata.location}/#{relative}", root)
        end
        # Tables that others can open without this catalog keep their predictable names.
        if previous.nil? || previous.store_table_path == root && public?(previous)
          compressed = IcebergTable.compress_metadata?(previous.try(&.metadata))
          path = IcebergTable.metadata_file_path(root, metadata.metadata_version, compressed)
          relative = "metadata/#{::File.basename(path)}"
          if ExclusiveWrite.put(@store, path, IcebergTable.encode_metadata(metadata, compressed))
            write_hint(root, metadata)
            return StoredTable.new(metadata, "#{metadata.location}/#{relative}", root).tap(&.public = true)
          end
          if previous
            location = "#{metadata.location}/#{relative}"
            locked ? adopt(previous, location, ns, name) : @mutex.write { adopt(previous, location, ns, name) }
          end
          # The files of an earlier table at this location were not deleted.
        end
        # Numbers start with zero, as those of other catalogs.
        number = previous ? IcebergTable.extract_metadata_version(previous.metadata_location) + 1 : 0
        relative = "metadata/#{number.to_s.rjust(5, '0')}-#{UUID.random}.metadata.json"
        ExclusiveWrite.put(@store, join_store_path(root, relative), metadata.to_json_string.to_slice)
        StoredTable.new(metadata, "#{metadata.location}/#{relative}", root)
      end

      # Continues with the version at `location`, which follows `previous`: somebody changed the
      # table without this catalog, or an earlier commit of unknown outcome succeeded.
      private def adopt(previous : StoredTable, location : String, ns : Array(String), name : String) : NoReturn
        newer = read_table(location, ns, name)
        if newer.metadata.table_uuid == previous.metadata.table_uuid && @tables[{ns, name}]?.same?(previous)
          @tables[{ns, name}] = newer
          save_state
        end
        raise ConflictError.new("OCC conflict committing metadata version #{newer.metadata.metadata_version} for #{ns.join('.')}.#{name}", status_code: 409, error_type: "CommitFailedException")
      end

      private def handle_load_table(context : HTTP::Server::Context, ns : Array(String), name : String) : Nil
        stored = @mutex.read { @tables[{ns, name}]? }
        if stored.nil? && (missing_loc = @mutex.read { @missing_tables[{ns, name}]? })
          table = read_table(missing_loc, ns, name)
          @mutex.write do
            if @missing_tables[{ns, name}]? == missing_loc
              @missing_tables.delete({ns, name})
              @tables[{ns, name}] = table
            end
          end
          stored = table
        end
        unless stored
          write_error(context, 404, "NoSuchTableException", "Table does not exist: #{ns.join('.')}.#{name}")
          return
        end
        etag = etag_of(context, stored, restrictions_for(context, ns, name))
        if context.request.headers["If-None-Match"]? == etag
          context.response.headers["ETag"] = etag
          return context.response.status_code = 304
        end
        write_table_response(context, 200, ns, name, stored)
      end

      private def restrictions_for(context : HTTP::Server::Context, ns : Array(String), name : String) : ReadRestrictions?
        found = @restrictor.try(&.call(TableIdentifier.new(ns, name), context.request))
        found unless found.try(&.empty?)
      end

      private def etag_of(context : HTTP::Server::Context, stored : StoredTable, restrictions : ReadRestrictions?) : String
        %("#{Digest::SHA256.hexdigest("#{stored.metadata_location}#{restrictions.try(&.to_json)}")}-#{context.request.query_params["snapshots"]? || "all"}")
      end

      private def handle_credentials(context : HTTP::Server::Context, ns : Array(String), name : String) : Nil
        stored = @mutex.read { @tables[{ns, name}]? } || raise missing_table(ns, name)
        credentials = @vendor.try(&.call(stored.metadata.location)) || [] of StorageCredential
        write_json(context, 200) do |json|
          json.object { json.field("storage-credentials") { json.array { credentials.each(&.to_json(json)) } } }
        end
      end

      private def handle_head_table(context : HTTP::Server::Context, ns : Array(String), name : String) : Nil
        exists = @mutex.read { @tables.has_key?({ns, name}) }
        context.response.status_code = exists ? 204 : 404
      end

      private def handle_commit_table(context : HTTP::Server::Context, ns : Array(String), name : String) : Nil
        requirements, updates = parse_changes(JSON.parse(read_body(context)))
        key = {ns, name}
        stored = reserving([key]) do
          done = @mutex.read { @tables[key]? }
          # The client may not know that an earlier attempt succeeded.
          next done if done && repeated?(done.metadata, updates)
          previous, changed = @mutex.read { {@tables[key]?, next_metadata(ns, name, requirements, updates)} }
          new_location = previous.nil? || changed.location != previous.metadata.location
          target_path = store_path_of(changed.location, ns, name)
          commit_op = -> do
            # Commits to other tables do not wait for the store.
            table = write_metadata(previous, changed, ns, name, locked: false)
            @mutex.write do
              current = @tables[key]?
              # Another server may have found the new version already, and continued with it.
              next table = current if current && (current.metadata_location == table.metadata_location || current.metadata.metadata_log.includes?(table.metadata_location))
              unless current.same?(previous) && @namespaces.has_key?(ns) && !@views.has_key?(key)
                retract(previous, table)
                raise ConflictError.new("Table #{ns.join('.')}.#{name} was changed by another server", status_code: 409, error_type: "CommitFailedException")
              end
              if new_location
                begin
                  check_not_purging!(target_path)
                rescue ex
                  retract(previous, table)
                  raise ex
                end
              end
              @tables[key] = table
              keep({key => {previous, table}}) { }
              verify_metadata_present!(key, previous, table)
            end
            table
          end
          new_location ? reserving_location(target_path) { commit_op.call } : commit_op.call
        end
        write_changed_table(context, ns, name, stored)
      end

      # Whether `updates` add snapshots, all of which `metadata` has.
      private def repeated?(metadata : IcebergTableMetadata, updates : Array(TableUpdate)) : Bool
        added = updates.compact_map(&.snapshot)
        !added.empty? && added.all? { |snapshot| metadata.snapshot_by_id(snapshot.snapshot_id).try(&.manifest_list) == snapshot.manifest_list }
      end

      private def handle_transaction(context : HTTP::Server::Context) : Nil
        changes = JSON.parse(read_body(context))["table-changes"].as_a.map do |change|
          {TableIdentifier.from_json_any(change["identifier"]), *parse_changes(change)}
        end
        keys = changes.map { |change| {change[0].namespace, change[0].name} }
        raise ArgumentError.new("A transaction can change each table only once") if keys.uniq.size != keys.size
        tentative = changes.size > 1
        reserving(keys) { @mutex.write do
          # The client may not know that an earlier attempt succeeded.
          next if changes.any? { |(id, _, updates)| @tables[{id.namespace, id.name}]?.try { |table| repeated?(table.metadata, updates) } }
          # Everything is checked before anything is written.
          changes.each do |(id, requirements, updates)|
            key = {id.namespace, id.name}
            prev = @tables[key]?
            changed = next_metadata(id.namespace, id.name, requirements, updates)
            if prev.nil? || changed.location != prev.metadata.location
              check_not_purging!(store_path_of(changed.location, id.namespace, id.name))
            end
          end
          written = {} of {Array(String), String} => StoredTable
          previous = {} of {Array(String), String} => StoredTable?
          begin
            changes.each do |(id, requirements, updates)|
              key = {id.namespace, id.name}
              previous[key] = @tables[key]?
              written[key] = write_metadata(previous[key], next_metadata(id.namespace, id.name, requirements, updates), id.namespace, id.name, tentative)
            end
          rescue ex
            # Metadata versions that no catalog entry names must not be found by others.
            written.each { |key, table| retract(previous[key], table) }
            raise ex
          end
          @tables.merge!(written)
          keep(written.map { |key, table| {key, {previous[key], table}} }.to_h) { }
          if @state_path
            missing = written.any? do |key, table|
              ns, name = key
              meta_path = store_path_of(table.metadata_location, ns, name)
              former = table.metadata_location.partition("://")[2]
              !(@store.exists?(meta_path) || (former != meta_path && @store.exists?(former)))
            end
            if missing
              written.each_key { |key| (prev = previous[key]) ? (@tables[key] = prev) : @tables.delete(key) }
              save_state
              written.each { |key, table| retract(previous[key], table) }
              raise ConflictError.new("Transaction metadata was removed concurrently", status_code: 409, error_type: "CommitFailedException")
            end
          end
          written.each_value { |table| show(table) } if tentative
        end }
        context.response.status_code = 204
      end

      # Stores the state with the tables `written`, whose metadata files are deleted if another
      # server rules them out. The block may raise a better error.
      private def keep(written : Hash({Array(String), String}, {StoredTable?, StoredTable}), & : ->) : Nil
        save_state
        written.each { |(ns, name), (previous, table)| delete_old_metadata(previous, table, ns, name) if previous }
      rescue ex : ConflictError
        written.each_value { |(previous, table)| retract(previous, table) }
        yield
        raise ex
      end

      # Lets others see a table that a transaction changed. If this fails, the next commit does it.
      private def show(table : StoredTable) : Nil
        public?(table)
      rescue Arrow::Error | ::ObjectStore::Error | IO::Error
      end

      # Deletes metadata files that fell out of the log, if the table asks for it.
      private def delete_old_metadata(previous : StoredTable, table : StoredTable, ns : Array(String), name : String) : Nil
        return unless IcebergTable.prunes_metadata?(table.metadata)
        kept = table.metadata.metadata_log.to_set << table.metadata_location
        previous.metadata.metadata_log.each do |location|
          next if kept.includes?(location)
          IcebergTable.delete_quietly(@store, store_path_of(location, ns, name))
          next if IcebergTable.versioned_metadata?(location) || !table.public
          IcebergTable.delete_quietly(@store, IcebergTable.metadata_file_path(table.store_table_path, IcebergTable.extract_metadata_version(location)))
        end
      rescue Arrow::Error | ArgumentError
        # The commit is done; a location of another store is none of ours.
      end

      # Deletes the metadata file of `table`, which was not committed. Raises instead if that
      # is not certain: the file is where others look for the version after `previous`, and the
      # table still exists, perhaps with another name.
      private def retract(previous : StoredTable?, table : StoredTable) : Nil
        if previous && table.public && @tables.each_value.any? { |other| other.metadata.table_uuid == table.metadata.table_uuid }
          raise CommitStateUnknownError.new("Another server changed the catalog during a commit to the table at #{table.metadata.location.inspect}")
        end
        root = table.store_table_path
        IcebergTable.delete_quietly(@store, "#{root}/metadata/#{::File.basename(table.metadata_location)}")
        if previous && IcebergTable.versioned_metadata?(previous.metadata_location)
          @store.put(join_store_path(root, "metadata/version-hint.text"), previous.metadata.metadata_version.to_s.to_slice)
        end
      rescue ::ObjectStore::Error | IO::Error
        # The hint does not have to be right.
      end

      private def parse_changes(any : JSON::Any) : {Array(TableRequirement), Array(TableUpdate)}
        requirements = (any["requirements"]?.try(&.as_a?) || [] of JSON::Any).map { |r| TableRequirement.from_json_any(r) }
        updates = (any["updates"]?.try(&.as_a?) || [] of JSON::Any).map { |u| TableUpdate.from_json_any(u) }
        {requirements, updates}
      end

      private def next_metadata(ns : Array(String), name : String, requirements : Array(TableRequirement), updates : Array(TableUpdate)) : IcebergTableMetadata
        table = @tables[{ns, name}]?
        creating = requirements.any? { |r| r.type == "assert-create" }
        raise missing_table(ns, name) unless table || creating
        check_available(ns, name) unless table
        MetadataChanges.check(table.try(&.metadata), requirements)
        if table.nil? && updates.none? { |u| u.action == "set-location" }
          updates = [TableUpdate.set_location(default_location(ns, name))] + updates
        end
        since = table && IcebergTable.prunes_metadata?(table.metadata) ? (Time.utc - @metadata_grace).to_unix_ms : Int64::MAX
        MetadataChanges.apply(table.try(&.metadata), updates, table.try(&.metadata_location), since)
      end

      private def handle_delete_table(context : HTTP::Server::Context, ns : Array(String), name : String) : Nil
        purge = context.request.query_params["purgeRequested"]?.try { |v| v.downcase == "true" } || false
        kept = [] of String
        purge_id : String? = nil
        # Once the name is free, others can create a table at the same place, whose files must
        # not be found here.
        found = @mutex.read { @tables[{ns, name}]? }
        if found.nil?
          # Allow dropping a permanently missing table entry so its name and namespace can be cleaned up.
          dropped_missing = changing({ns, name}) do
            if @missing_tables.delete({ns, name})
              save_state
              true
            else
              false
            end
          end
          raise missing_table(ns, name) unless dropped_missing
          context.response.status_code = 204
          return
        end
        files = purge ? StoreRoots.files_below(@store, found.store_table_path) : [] of String
        changing({ns, name}) do
          st = @tables[{ns, name}]? || raise missing_table(ns, name)
          files = StoreRoots.files_below(@store, st.store_table_path) if purge && !st.same?(found)
          @tables.delete({ns, name})
          if purge
            pid = UUID.random.to_s
            @purging[pid] = encode_purge_marker("#{StoreRoots.canonical(@store, st.store_table_path)}/")
            purge_id = pid
          end
          save_state
          if purge
            # Clients choose locations, so that one may contain others.
            kept = @tables.values.map(&.store_table_path)
            @missing_tables.each { |(owner, tname), loc| kept << table_root_of(loc, owner, tname) }
            @pending_locations.each_key { |path| kept << path }
            @views.each { |(owner, view_name), view| kept << store_path_of(view.metadata.location, owner, view_name) }
            @missing_views.each { |(owner, vname), loc| kept << table_root_of(loc, owner, vname) }
            kept = kept.map { |path| "#{StoreRoots.canonical(@store, path)}/" }
            # The state may have a name that extends this one.
            @state_path.try { |path| kept << "#{StoreRoots.canonical(@store, path)}/" << "#{StoreRoots.canonical(@store, path)}.d/" << "#{StoreRoots.canonical(@store, path)}.plans/" }
          end
        end

        if purge
          begin
            keys = files.reject do |key|
              file = "#{StoreRoots.canonical(@store, key)}/"
              kept.any? { |path| file.starts_with?(path) }
            end
            @store.delete_many(keys) unless keys.empty?
          ensure
            if pid = purge_id
              @mutex.write do
                @purging.delete(pid)
                begin
                  save_state
                rescue ConflictError | CommitStateUnknownError
                end
              end
            end
          end
        end

        context.response.status_code = 204
      end

      private def handle_rename_table(context : HTTP::Server::Context) : Nil
        body = read_body(context)
        parsed = JSON.parse(body)
        src = TableIdentifier.from_json_any(parsed["source"])
        dst = TableIdentifier.from_json_any(parsed["destination"])
        check_names([dst.name])

        changing({src.namespace, src.name}, {dst.namespace, dst.name}) do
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
          check_available(dst.namespace, dst.name)
          @tables.delete({src.namespace, src.name})
          @tables[{dst.namespace, dst.name}] = st
          save_state
        end

        context.response.status_code = 204
      end

      # Path in the store of a location given by a client.
      private def store_path_of(location : String, ns : Array(String), name : String) : String
        path = if location.starts_with?("#{@warehouse_uri}/")
                 Arrow::Dataset::StorePaths.join(@warehouse_prefix, location[@warehouse_uri.size + 1..])
               else
                 StoreRoots.key(@store, location) || location.partition("://")[2]
               end
        path = Arrow::Dataset::StorePaths.join(@warehouse_prefix, "#{ns.join('/')}/#{name}") if path.empty?
        path = path.rstrip('/')
        raise ArgumentError.new("Invalid table location #{location.inspect}") if path.empty? || path.split('/').includes?("..")
        path
      end

      private def join_store_path(root : String, rel : String) : String
        Locations.join(root, rel)
      end

      # Answers a request that changed the table `stored`.
      private def write_changed_table(context : HTTP::Server::Context, ns : Array(String), name : String, stored : StoredTable) : Nil
        write_table_response(context, 200, ns, name, stored)
      rescue ex
        # Only the answer failed.
        raise CommitStateUnknownError.new("The table was changed, but the response failed: #{ex.message}", cause: ex)
      end

      private def write_table_response(context : HTTP::Server::Context, status : Int32, ns : Array(String), name : String, stored : StoredTable) : Nil
        metadata = stored.metadata
        if context.request.query_params["snapshots"]? == "refs"
          referenced = metadata.references.values.map(&.snapshot_id).to_set
          metadata = metadata.with_snapshots(metadata.snapshots.select { |s| referenced.includes?(s.snapshot_id) })
        end
        if !stored.metadata_location.empty? && (key = answer_key(context.request))
          @answers_lock.synchronize { @answers[key]?.try(&.table = {ns, name}) }
        end
        restrictions = restrictions_for(context, ns, name)
        delegated = context.request.headers["X-Iceberg-Access-Delegation"]?.try(&.includes?("vended-credentials"))
        credentials = @vendor.try(&.call(metadata.location)) if delegated
        context.response.headers["ETag"] = etag_of(context, stored, restrictions) unless stored.metadata_location.empty?
        write_json(context, status) do |json|
          json.object do
            json.field "metadata-location", stored.metadata_location.presence
            json.field "metadata" { json.raw(metadata.to_json_string) }
            @scan_planning_mode.try { |mode| json.field "config", {"scan-planning-mode" => mode} }
            json.field "read-restrictions", restrictions if restrictions
            if credentials
              json.field("storage-credentials") { json.array { credentials.each(&.to_json(json)) } }
            end
          end
        end
      end

      private def write_json(context : HTTP::Server::Context, status : Int32, &block : JSON::Builder ->) : Nil
        respond(context, status, JSON.build(&block))
      end

      private def respond(context : HTTP::Server::Context, status : Int32, body : String) : Nil
        context.response.status_code = status
        return if body.empty?
        context.response.content_type = "application/json"
        if key = answer_key(context.request)
          @answers_lock.synchronize do
            if (answer = @answers[key]?) && answer.table.nil?
              @answers_size += body.bytesize - answer.body.bytesize
              answer.body = body
            end
          end
        end
        context.response.print(body)
      end

      private def answer_key(request : HTTP::Request) : String?
        key = request.headers["Idempotency-Key"]? if @idempotency_lifetime
        "#{request.method} #{request.path} #{key}" if key && !request.method.in?("GET", "HEAD")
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
