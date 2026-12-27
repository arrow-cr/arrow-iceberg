require "openssl/hmac"
require "openssl/pkcs5"
require "./rest_server"

module Arrow
  module Iceberg
    class RestServer
      # What a catalog knows apart from the contents of its tables and views.
      private class CatalogState
        alias Name = {Array(String), String}

        # Number of changes before this state.
        getter version : Int64
        getter namespaces : Hash(Array(String), Hash(String, String))
        # Locations of the current metadata files.
        getter tables : Hash(Name, String)
        getter views : Hash(Name, String)
        # Identifies the latest changes, the newest first.
        getter changes : Array(String)
        # Active purge prefixes (purge_id => canonical prefix with trailing '/'),
        # shared across servers so concurrent commits beneath a purging path are rejected.
        getter purging : Hash(String, String)

        private MAX_CHANGES = 20

        def initialize(
          @version : Int64 = 0_i64,
          @namespaces = {} of Array(String) => Hash(String, String),
          @tables = {} of Name => String,
          @views = {} of Name => String,
          @changes = [] of String,
          @purging = {} of String => String,
        )
        end

        def self.parse(raw : Bytes) : CatalogState
          RestJson.parse("catalog state") do
            state = JSON.parse(String.new(raw))
            namespaces = state["namespaces"].as_a.to_h { |entry| {entry["namespace"].as_a.map(&.as_s), RestJson.strings(entry["properties"]?)} }
            changes = state["changes"]?.try(&.as_a.map(&.as_s)) || [] of String
            purging = RestJson.strings(state["purging"]?)
            new(state["version"]?.try(&.as_i64) || 0_i64, namespaces, locations(state["tables"]), locations(state["views"]?), changes, purging)
          end
        end

        private def self.locations(any : JSON::Any?) : Hash(Name, String)
          (any.try(&.as_a) || [] of JSON::Any).to_h { |entry| { {entry["namespace"].as_a.map(&.as_s), entry["name"].as_s}, entry["metadata-location"].as_s } }
        end

        def to_json(json : JSON::Builder) : Nil
          json.object do
            json.field "version", @version
            json.field "changes", @changes
            json.field("namespaces") do
              json.array { @namespaces.each { |ns, props| json.object { json.field "namespace", ns; json.field "properties", props } } }
            end
            {"tables" => @tables, "views" => @views}.each do |kind, locations|
              json.field(kind) do
                json.array do
                  locations.each { |(ns, name), location| json.object { json.field "namespace", ns; json.field "name", name; json.field "metadata-location", location } }
                end
              end
            end
            json.field("purging", @purging) unless @purging.empty?
          end
        end

        # This state as the change `id` after `earlier`.
        def after(earlier : CatalogState, id : String) : CatalogState
          CatalogState.new(earlier.version + 1, @namespaces, @tables, @views, ([id] + earlier.changes).first(MAX_CHANGES), @purging)
        end

        # `latest` with what was changed from `base` to this state, or `nil` if both changed
        # the same, or would not go together. The block tells whether the table of a name in
        # `latest` is based on the metadata file at the location it is given.
        def applied(base : CatalogState, latest : CatalogState, & : Name, String -> Bool) : CatalogState?
          namespaces = combine(base.namespaces, @namespaces, latest.namespaces) { false } || return
          tables = combine(base.tables, @tables, latest.tables) { |name, location| yield name, location } || return
          views = combine(base.views, @views, latest.views) { false } || return
          purging = combine(base.purging, @purging, latest.purging) { false } || return
          return unless {tables, views}.all? { |known| known.each_key.all? { |(ns, _)| namespaces.has_key?(ns) } }
          return if tables.any? { |name, _| views.has_key?(name) }
          CatalogState.new(latest.version, namespaces, tables, views, latest.changes, purging)
        end

        private def combine(base : Hash(K, V), ours : Hash(K, V), latest : Hash(K, V), & : K, V -> Bool) : Hash(K, V)? forall K, V
          result = latest.dup
          (base.keys | ours.keys).each do |key|
            before, after, now = base[key]?, ours[key]?, latest[key]?
            next if before == after || now == after
            next if now && after && now != before && yield(key, after)
            return unless now == before
            after ? (result[key] = after) : result.delete(key)
          end
          result
        end
      end

      # States that are kept, so that a server that fell behind notices.
      private KEPT_STATES = 20

      @known = CatalogState.new

      # Whether what is in memory may differ from what is stored, as storing it failed.
      @doubtful = false

      # Stores what is not part of the tables themselves. Raises `ConflictError` if another
      # server made a change that rules this one out.
      private def save_state : Nil
        path = @state_path || return
        # Until it is stored, nobody may learn of the change.
        @doubtful = true
        prune_expired_purges!
        all_tables = @missing_tables.merge(@tables.transform_values(&.metadata_location))
        all_views = @missing_views.merge(@views.transform_values(&.metadata_location))
        state = CatalogState.new(@known.version, @namespaces.dup, all_tables, all_views, @known.changes, @purging.dup)
        if @shared_state
          share(state, path)
        else
          @store.put(path, state.to_json.to_slice)
          @known = state
        end
        @doubtful = false
      rescue ex : ConflictError | CommitStateUnknownError
        raise ex
      rescue ex
        # Clients delete what they wrote for a change if they are told that it failed.
        raise CommitStateUnknownError.new("Failed to store the state of the catalog: #{ex.message}", cause: ex)
      end

      private MAX_ATTEMPTS = 100

      # Every change creates the next of a series of files, which only one server can do.
      private def share(state : CatalogState, path : String) : Nil
        attempts = 0
        loop do
          id = UUID.random.to_s
          following = state.after(@known, id)
          written = ExclusiveWrite.put(@store, state_file(path, following.version), following.to_json.to_slice)
          newest = newest_state(path, written ? following : nil)
          # The file could also have been created again after others had removed it.
          if written && newest.changes.includes?(id)
            install(newest)
            tidy(path, following)
            return
          end
          merged = state.applied(@known, newest) { |name, location| based_on?(newest.tables[name], name, location) }
          if merged && !merged.purging.empty?
            active = active_purge_prefixes(merged.purging)
            unless active.empty?
              table_conflict = state.tables.any? do |name, loc|
                prev_loc = @known.tables[name]?
                next false if prev_loc == loc
                # Exempt updates to an existing table that stays in the same root directory.
                if prev_loc && table_root_of(prev_loc, name[0], name[1]) == table_root_of(loc, name[0], name[1])
                  next false
                end
                table_path = "#{StoreRoots.canonical(@store, table_root_of(loc, name[0], name[1]))}/"
                active.any? { |prefix| table_path.starts_with?(prefix) }
              end
              view_conflict = state.views.any? do |name, loc|
                prev_loc = @known.views[name]?
                next false if prev_loc == loc
                if prev_loc && table_root_of(prev_loc, name[0], name[1]) == table_root_of(loc, name[0], name[1])
                  next false
                end
                view_path = "#{StoreRoots.canonical(@store, table_root_of(loc, name[0], name[1]))}/"
                active.any? { |prefix| view_path.starts_with?(prefix) }
              end
              merged = nil if table_conflict || view_conflict
            end
          end
          # A purge that finished since `@known` may have deleted what this change refers to.
          if merged
            gone = { {state.tables, @known.tables}, {state.views, @known.views} }
            merged = nil if gone.any? do |(ours, before)|
                              ours.any? do |(ns, name), loc|
                                before[{ns, name}]? != loc &&
                                !@store.exists?(store_path_of(loc, ns, name)) &&
                                !@store.exists?(loc.partition("://")[2])
                              end
                            end
          end
          @known = newest
          break unless merged
          state = merged
          if (attempts += 1) == MAX_ATTEMPTS
            # Files that were written for this change may be in use by now.
            install(@known)
            raise CommitStateUnknownError.new("Other servers changed the catalog #{attempts} times before this change could be stored")
          end
          sleep Random.rand(attempts).milliseconds
        end
        install(@known)
        raise ConflictError.new("Another server changed the catalog", status_code: 409, error_type: "CommitFailedException")
      end

      # Whether the metadata file at `earlier` is a former version of the table at `location`.
      # The server that committed that one had found it before this server named it.
      private def based_on?(location : String, name : CatalogState::Name, earlier : String) : Bool
        read_table(location, *name).metadata.metadata_log.includes?(earlier)
      rescue NotFoundError
        false
      end

      private def state_file(path : String, version : Int64) : String
        "#{path}.d/#{version.to_s.rjust(19, '0')}.json"
      end

      private def state_versions(path : String) : Array(Int64)
        @store.list("#{path}.d/").compact_map { |file| ::File.basename(file, ".json").to_i64? }
      end

      # The newest state of all servers, which is `known` unless there is a later one.
      private def newest_state(path : String, known : CatalogState?) : CatalogState
        3.times do
          version = state_versions(path).max? || break
          return known if known && version <= known.version
          raw = @store.get_if_exists(state_file(path, version)) || next
          return CatalogState.parse(raw)
        end
        known || @known
      end

      # Leaves the state where a server without `shared_state` looks for it, and removes old
      # ones. Listing them now and then finds those that were left when that failed.
      private def tidy(path : String, state : CatalogState) : Nil
        @store.put(path, state.to_json.to_slice)
        last = state.version - KEPT_STATES
        old = last % KEPT_STATES == 0 ? state_versions(path).select { |version| version <= last } : [last]
        @store.delete_many(old.map { |version| state_file(path, version) }) unless old.empty? || last < 1
      rescue ::ObjectStore::Error | IO::Error
        # A later change does it.
      end

      # Makes `state` that of this server, reading only what differs.
      # Preserves entries whose metadata files are temporarily unreadable so
      # unrelated writes never erase them from the catalog.
      private def install(state : CatalogState) : Nil
        tables = {} of {Array(String), String} => StoredTable
        missing_tables = {} of {Array(String), String} => String
        state.tables.each do |(ns, name), location|
          held = @tables[{ns, name}]?
          if held && held.metadata_location == location
            tables[{ns, name}] = held
          else
            begin
              tables[{ns, name}] = read_table(location, ns, name)
            rescue NotFoundError
              missing_tables[{ns, name}] = location
            end
          end
        end
        views = {} of {Array(String), String} => StoredView
        missing_views = {} of {Array(String), String} => String
        state.views.each do |(ns, name), location|
          held = @views[{ns, name}]?
          if held && held.metadata_location == location
            views[{ns, name}] = held
          else
            begin
              views[{ns, name}] = read_view(location, ns, name)
            rescue NotFoundError
              missing_views[{ns, name}] = location
            end
          end
        end
        @namespaces, @tables, @views, @known = state.namespaces.dup, tables, views, state
        @missing_tables, @missing_views, @purging = missing_tables, missing_views, state.purging.dup
      end

      private def load_state : Nil
        path = @state_path || return
        state = Boundary.guard("catalog state") do
          stored = @store.get_if_exists(path).try { |raw| CatalogState.parse(raw) }
          newest_state(path, stored)
        end
        install(state)
        # In single-server mode no prior process can still be purging; clear stale markers on startup.
        if !@shared_state && !@purging.empty?
          @purging.clear
          save_state
        end
        @doubtful = false
      end

      # Takes over what other servers changed, or what is stored if that is not certain.
      private def refresh_state : Nil
        read_newer_state
      rescue ex : Arrow::Error
        # That files of the catalog are missing or damaged is not the fault of the request.
        raise StoreError.new("Failed to read the state of the catalog: #{ex.message}", cause: ex)
      end

      private def read_newer_state : Nil
        path = @state_path || return
        @mutex.write { load_state if @doubtful } if @mutex.read { @doubtful }
        return unless @shared_state
        Boundary.guard("catalog state") do
          version = state_versions(path).max? || return
          return if version <= @mutex.read { @known.version }
          @mutex.write do
            attempts = 0
            loop do
              install(newest_state(path, @known))
              break
            rescue ex : NotFoundError
              # A table was deleted after the state was read, but is missing from the next one.
              raise ex if (attempts += 1) > 3
            end
          end
        end
      end

      # A token that all servers with the same clients accept.
      private def signed_token(client_id : String, expires_at : Time, scope : String) : String
        claims = Base64.urlsafe_encode({client_id, expires_at.to_unix, scope}.to_json, padding: false)
        "icg_#{claims}.#{signature(claims, client_id, @oauth_clients[client_id]? || "")}"
      end

      # What `token` stands for, if another server issued it and it is still valid.
      private def signed(token : String) : IssuedToken?
        return unless @shared_state && (text = token.lchop?("icg_"))
        claims, dot, signed = text.partition('.')
        return if dot.empty?
        client_id, expires, scope = Tuple(String, Int64, String).from_json(Base64.decode_string(claims))
        secret = @oauth_clients[client_id]? || return
        return unless Crypto::Subtle.constant_time_compare(signature(claims, client_id, secret), signed)
        IssuedToken.new(client_id, Time.unix(expires), scope)
      rescue Base64::Error | JSON::ParseException | ArgumentError
        nil
      end

      private def signature(claims : String, client_id : String, secret : String) : String
        OpenSSL::HMAC.hexdigest(:sha256, signing_key(client_id, secret), claims)
      end

      private KEY_ITERATIONS = 100_000

      @signing_keys = {} of {String, String} => Bytes
      @signing_lock = Sync::Mutex.new

      # Key for the tokens of a client. Whoever sees a token must not be able to find the
      # secret by trying likely ones, which takes much longer with a key derived from it.
      private def signing_key(client_id : String, secret : String) : Bytes
        @signing_lock.synchronize do
          @signing_keys[{client_id, secret}] ||= OpenSSL::PKCS5.pbkdf2_hmac(secret, "arrow-iceberg token #{client_id}", KEY_ITERATIONS, OpenSSL::Algorithm::SHA256, 32)
        end
      end
    end
  end
end
