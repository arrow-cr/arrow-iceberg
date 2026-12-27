require "./spec_helper"
require "./bucket_stores"

private alias Ice = Arrow::Iceberg
private alias Client = Arrow::Iceberg::RestClient
private alias Server = Arrow::Iceberg::RestServer

private SCHEMA = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])

# Runs `hook` with every operation, before it takes place.
private class Hooked < ObjectStore::MemoryObjectStore
  property hook : Proc(Symbol, String, Nil)?

  # Runs `hook` for the first operation it returns `true` for.
  def once(&block : Symbol, String -> Bool) : Nil
    busy = false
    @hook = ->(operation : Symbol, path : String) do
      return if busy
      busy = true
      done = block.call(operation, path)
      busy = false
      @hook = nil if done
      nil
    end
  end

  def put(path : String, data : Bytes) : Nil
    @hook.try(&.call(:put, path))
    super
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    @hook.try(&.call(:create, path))
    super
  end

  def list(prefix : String = "") : Array(String)
    @hook.try(&.call(:list, prefix))
    super
  end

  def delete_many(paths : Array(String)) : Int32
    @hook.try(&.call(:delete, paths[0]))
    super
  end
end

# Answers requests on its own if the block does.
private class Intercepting
  include HTTP::Handler

  def initialize(@server : HTTP::Handler, &@answer : HTTP::Server::Context -> Bool)
  end

  def call(context)
    @server.call(context) unless @answer.call(context)
  end
end

private class Forwarding
  include HTTP::Handler

  def initialize(@handler : HTTP::Handler::HandlerProc)
  end

  def call(context)
    @handler.call(context)
  end
end

private def registry(store)
  ObjectStore::ObjectStoreRegistry.new.tap { |all| {"mem", "s3"}.each { |scheme| all.register(scheme, store) } }
end

private def client(url, store, **options)
  Client.new(url, **options, retry_delay: 1.millisecond, object_stores: registry(store))
end

private def append(table, pool, ids : Array(Int), **options)
  batch = Arrow::RecordBatch.new(table.schema, [Arrow::Int64Array.from_values(ids.map(&.to_i64), pool: pool)] of Arrow::ColumnArray)
  table.append([batch], pool, **options)
ensure
  batch.try(&.release)
end

private def ids(table, pool)
  table_rows(table, pool).flatten.map(&.as(Int64)).sort!
end

private def set(key, value)
  [Ice::TableUpdate.set_properties({key => value})]
end

private NO_CHECKS = [] of Ice::TableRequirement

private def post(url, path, body, headers = HTTP::Headers.new)
  headers["Content-Type"] ||= "application/json"
  HTTP::Client.post("#{url}#{path}", headers, body)
end

private def error_type(response)
  JSON.parse(response.body)["error"]["type"].as_s
end

describe "Iceberg REST server" do
  it "does not delete the files of a table that takes the place of a purged one" do
    with_checked_pool do |pool|
      store = Hooked.new
      with_http_server(Server.new(store)) do |url|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        append(catalog.create_table("ns", "t", SCHEMA).try { catalog.open_table("ns", "t") }, pool, [1])
        store.once do |_, _|
          next false if catalog.table_exists?("ns", "t")
          catalog.create_table("ns", "t", SCHEMA)
          append(catalog.open_table("ns", "t"), pool, [2])
          true
        end
        catalog.drop_table("ns", "t", purge_requested: true)
        store.hook.should be_nil
        ids(catalog.open_table("ns", "t"), pool).should eq([2])
      end
    end
  end

  it "gives a table its own directory when a renamed one still has the usual one" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      with_http_server(Server.new(store)) do |url|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        catalog.create_table("ns", "t", SCHEMA)
        append(catalog.open_table("ns", "t"), pool, [1])
        catalog.rename_table("ns", "t", "ns", "old")
        catalog.create_table("ns", "t", SCHEMA)
        append(catalog.open_table("ns", "t"), pool, [2])
        catalog.open_table("ns", "t").remove_orphan_files(older_than: Time.utc + 1.hour)
        ids(catalog.open_table("ns", "old"), pool).should eq([1])
        catalog.drop_table("ns", "old", purge_requested: true)
        ids(catalog.open_table("ns", "t"), pool).should eq([2])
      end
    end
  end

  it "applies transactions of which the outcome was lost to all tables or none" do
    with_checked_pool do |pool|
      store = Hooked.new
      a, b = {"a", "b"}.map { |name| Ice::TableIdentifier.new(["ns"], name) }
      with_http_server(Server.new(store, state_path: "state.json")) do |url|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        {"a", "b"}.each { |name| append(catalog.create_table("ns", name, SCHEMA).try { catalog.open_table("ns", name) }, pool, [1]) }
        store.hook = ->(_operation : Symbol, path : String) { raise ObjectStore::Error.new("no connection") if path == "state.json" }
        expect_raises(Ice::CommitStateUnknownError) { catalog.commit_transaction([{a, NO_CHECKS, set("k", "1")}, {b, NO_CHECKS, set("k", "1")}]) }
        store.hook = nil
      end
      with_http_server(Server.new(store, state_path: "state.json")) do |url|
        catalog = client(url, store)
        catalog.commit_table("ns", "a", NO_CHECKS, set("own", "1"))
        {"a", "b"}.each do |name|
          catalog.load_table("ns", name).metadata.properties.has_key?("k").should be_false
        end
      end
    end
  end

  it "lets programs without the catalog see what transactions changed" do
    with_checked_pool do |pool|
      store = Hooked.new
      a, b = {"a", "b"}.map { |name| Ice::TableIdentifier.new(["ns"], name) }
      path = "warehouse/ns/a"
      with_http_server(Server.new(store, state_path: "state.json")) do |url|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        {"a", "b"}.each { |name| append(catalog.create_table("ns", name, SCHEMA).try { catalog.open_table("ns", name) }, pool, [1]) }
        path = catalog.load_table("ns", "a").metadata.location.partition("://")[2]
        2.times do |i|
          catalog.commit_transaction([{a, NO_CHECKS, set("k", i.to_s)}, {b, NO_CHECKS, set("k", i.to_s)}])
          Ice::IcebergTable.open(store, path).metadata.properties["k"].should eq(i.to_s)
        end
        # This time, the server stops before it gets to that.
        store.hook = ->(_operation : Symbol, file : String) { raise ObjectStore::Error.new("no connection") if file.ends_with?("/v5.metadata.json") }
        catalog.commit_transaction([{a, NO_CHECKS, set("k", "2")}, {b, NO_CHECKS, set("k", "2")}])
        store.hook = nil
        Ice::IcebergTable.open(store, path).metadata.properties["k"].should eq("1")
      end
      with_http_server(Server.new(store, state_path: "state.json")) do |url|
        catalog = client(url, store)
        catalog.commit_transaction([{a, NO_CHECKS, set("l", "3")}, {b, NO_CHECKS, set("l", "3")}])
        outside = Ice::IcebergTable.open(store, path)
        outside.metadata.properties.select("k", "l").should eq({"k" => "2", "l" => "3"})
        catalog.open_table("ns", "a").remove_orphan_files(older_than: Time.utc + 1.hour)
        # What they change is not overwritten, but found.
        append(Ice::IcebergTable.open(store, path), pool, [2])
        expect_raises(Ice::ConflictError) { catalog.commit_transaction([{a, NO_CHECKS, set("k", "4")}, {b, NO_CHECKS, set("k", "4")}]) }
        catalog.commit_transaction([{a, NO_CHECKS, set("k", "4")}, {b, NO_CHECKS, set("k", "4")}])
        ids(catalog.open_table("ns", "a"), pool).should eq([1, 2])
        ids(Ice::IcebergTable.open(store, path), pool).should eq([1, 2])
      end
    end
  end

  it "finds what others changed when a transaction concerns a single table" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      with_http_server(Server.new(store, state_path: "state.json")) do |url|
        catalog = client(url, store, timeout: 5.seconds)
        catalog.create_namespace("ns")
        catalog.create_table("ns", "a", SCHEMA)
        path = catalog.load_table("ns", "a").metadata.location.partition("://")[2]
        append(Ice::IcebergTable.open(store, path), pool, [1])
        change = [{Ice::TableIdentifier.new(["ns"], "a"), NO_CHECKS, set("k", "1")}]
        expect_raises(Ice::ConflictError) { catalog.commit_transaction(change) }
        catalog.commit_transaction(change)
        catalog.load_table("ns", "a").metadata.properties["k"].should eq("1")
        ids(catalog.open_table("ns", "a"), pool).should eq([1])
      end
    end
  end

  it "commits to one table while another one waits for the store" do
    with_checked_pool do |_|
      store = Hooked.new
      with_http_server(Server.new(store)) do |url|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        {"a", "b"}.each { |name| catalog.create_table("ns", name, SCHEMA) }
        entered = Channel(Nil).new(1)
        other = Channel(Nil).new
        waited = false
        store.hook = ->(operation : Symbol, path : String) do
          return unless operation == :create && path.includes?("/a/")
          store.hook = nil
          entered.send(nil)
          select
          when other.receive?
          when timeout(20.seconds)
            waited = true
          end
          nil
        end
        first = Channel(Exception?).new(1)
        spawn do
          catalog.commit_table("ns", "a", NO_CHECKS, set("k", "1"))
          first.send(nil)
        rescue ex
          first.send(ex)
        end
        entered.receive
        catalog.commit_table("ns", "b", NO_CHECKS, set("k", "1"))
        other.close
        first.receive.should be_nil
        waited.should be_false
      end
    end
  end

  it "loads another table while create_table waits for the store" do
    with_checked_pool do |_|
      store = Hooked.new
      with_http_server(Server.new(store)) do |url|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        catalog.create_table("ns", "b", SCHEMA)
        entered = Channel(Nil).new(1)
        other = Channel(Nil).new
        waited = false
        store.hook = ->(operation : Symbol, path : String) do
          return unless operation == :create && path.includes?("/a/")
          store.hook = nil
          entered.send(nil)
          select
          when other.receive?
          when timeout(20.seconds)
            waited = true
          end
          nil
        end
        first = Channel(Exception?).new(1)
        spawn do
          catalog.create_table("ns", "a", SCHEMA)
          first.send(nil)
        rescue ex
          first.send(ex)
        end
        entered.receive
        catalog.load_table("ns", "b").metadata.table_uuid.should_not be_empty
        other.close
        first.receive.should be_nil
        waited.should be_false
      end
    end
  end

  it "does not purge metadata of a table being created beneath a dropped table" do
    with_checked_pool do |_|
      store = Hooked.new
      with_http_server(Server.new(store)) do |url|
        catalog = client(url, store)
        catalog.create_namespace(["a"])
        catalog.create_namespace(["a", "b"])
        catalog.create_table(["a"], "b", SCHEMA)
        entered = Channel(Nil).new(1)
        other = Channel(Nil).new
        store.hook = ->(operation : Symbol, path : String) do
          return unless operation == :create && path.includes?("/a/b/c/")
          store.hook = nil
          entered.send(nil)
          select
          when other.receive?
          when timeout(20.seconds)
          end
          nil
        end
        first = Channel(Exception?).new(1)
        spawn do
          catalog.create_table(["a", "b"], "c", SCHEMA)
          first.send(nil)
        rescue ex
          first.send(ex)
        end
        entered.receive
        # Wait until v1.metadata.json is written? Actually hook fires before put_if_absent;
        # dropping a.b with purge must still keep a.b.c's pending path protected.
        catalog.drop_table(["a"], "b", purge_requested: true)
        other.close
        first.receive.should be_nil
        loaded = catalog.load_table(["a", "b"], "c")
        store.exists?(loaded.metadata_location.partition("://")[2]).should be_true
      end
    end
  end

  it "preserves a table whose metadata file is temporarily missing across unrelated writes" do
    with_checked_pool do |_|
      store = ObjectStore::MemoryObjectStore.new
      state_path = "state/catalog.json"
      meta_path = ""
      saved_bytes = Bytes.empty
      with_http_server(Server.new(store, state_path: state_path)) do |url|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        loaded = catalog.create_table("ns", "a", SCHEMA)
        meta_path = loaded.metadata_location.partition("://")[2]
        saved_bytes = store.get(meta_path)
      end
      # Hide table `a`'s metadata file, restart, perform an unrelated write
      store.delete(meta_path)
      with_http_server(Server.new(store, state_path: state_path)) do |url|
        catalog = client(url, store)
        catalog.create_namespace("other")
        expect_raises(Ice::NotFoundError) { catalog.load_table("ns", "a") }
      end
      # Restore table `a`'s metadata file and restart — entry must still be present
      store.put(meta_path, saved_bytes)
      with_http_server(Server.new(store, state_path: state_path)) do |url|
        catalog = client(url, store)
        catalog.load_table("ns", "a").metadata.table_uuid.should_not be_empty
      end
    end
  end

  it "protects a missing table's root directory from purge and default_location collisions" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      state_path = "state/catalog.json"
      meta_path = ""
      saved_bytes = Bytes.empty
      data_path = ""
      with_http_server(Server.new(store, state_path: state_path)) do |url|
        catalog = client(url, store)
        catalog.create_namespace(["a"])
        catalog.create_namespace(["a", "b"])
        catalog.create_table(["a"], "b", SCHEMA)
        loaded = catalog.create_table(["a", "b"], "c", SCHEMA)
        append(catalog.open_table(["a", "b"], "c"), pool, [1])
        reloaded = catalog.load_table(["a", "b"], "c")
        meta_path = reloaded.metadata_location.partition("://")[2]
        saved_bytes = store.get(meta_path)
        data_path = store.list("warehouse/a/b/c/data").first
      end
      # Hide a.b.c's metadata, restart, purge parent a.b — a.b.c's data file must survive
      store.delete(meta_path)
      with_http_server(Server.new(store, state_path: state_path)) do |url|
        catalog = client(url, store)
        catalog.drop_table(["a"], "b", purge_requested: true)
        store.exists?(data_path).should be_true
      end
      # Restore a.b.c and verify its rows are intact
      store.put(meta_path, saved_bytes)
      with_http_server(Server.new(store, state_path: state_path)) do |url|
        catalog = client(url, store)
        ids(catalog.open_table(["a", "b"], "c"), pool).should eq([1])
      end
    end
  end

  it "recovers from an interrupted purge and keeps live nested tables writable" do
    with_checked_pool do |_|
      store = ObjectStore::MemoryObjectStore.new
      state_path = "state/catalog.json"
      with_http_server(Server.new(store, state_path: state_path)) do |url|
        catalog = client(url, store)
        catalog.create_namespace(["a"])
        catalog.create_namespace(["a", "b"])
        catalog.create_table(["a", "b"], "c", SCHEMA)
      end
      # Inject an active purge marker for warehouse/a/b/ into the persisted state
      raw = JSON.parse(String.new(store.get(state_path))).as_h
      future = Time.utc.to_unix_ms + 60_000_i64
      raw["purging"] = JSON::Any.new({"stale" => JSON::Any.new("#{future}|warehouse/a/b/")})
      store.put(state_path, raw.to_json.to_slice)
      # In shared_state mode, live nested table a.b.c stays writable and new default-location creates succeed
      with_http_server(Server.new(store, state_path: state_path, shared_state: true)) do |url|
        catalog = client(url, store)
        catalog.commit_table(["a", "b"], "c", NO_CHECKS, set("k", "1"))
        created = catalog.create_table(["a", "b"], "d", SCHEMA)
        created.metadata.location.includes?("/a/b/").should be_false
      end
      # In single-server mode, restart clears stale purge markers immediately
      with_http_server(Server.new(store, state_path: state_path)) do |url|
        catalog = client(url, store)
        catalog.create_table(["a", "b"], "e", SCHEMA).metadata.table_uuid.should_not be_empty
      end
    end
  end

  it "retracts tentative transaction metadata without corrupting other tables on concurrent purge" do
    with_checked_pool do |pool|
      store = Hooked.new
      state_path = "state/catalog.json"
      with_http_server(Server.new(store, state_path: state_path, shared_state: true)) do |url_a|
        with_http_server(Server.new(store, state_path: state_path, shared_state: true)) do |url_b|
          cat_a = client(url_a, store)
          cat_b = client(url_b, store)
          cat_a.create_namespace(["a"])
          cat_a.create_namespace(["a", "b"])
          cat_a.create_namespace(["x"])
          cat_a.create_table(["a"], "b", SCHEMA)
          cat_a.create_table(["x"], "log", SCHEMA)
          append(cat_a.open_table(["x"], "log"), pool, [1])

          # Purge a.b right when server B writes its shared state file for the 2-table transaction
          purged = false
          store.hook = ->(op : Symbol, path : String) do
            return if purged || op != :create || !path.includes?("state/catalog.json.d/")
            purged = true
            store.hook = nil
            cat_a.drop_table(["a"], "b", purge_requested: true)
            nil
          end

          # Transaction: update x.log + create a.b.c under a.b
          expect_raises(Ice::ConflictError) do
            cat_b.commit_transaction([
              {Ice::TableIdentifier.new(["x"], "log"), NO_CHECKS, set("tx", "1")},
              {Ice::TableIdentifier.new(["a", "b"], "c"), [Ice::TableRequirement.assert_create], [
                Ice::TableUpdate.add_schema(Ice::IcebergSchema.from_arrow_schema(SCHEMA)),
                Ice::TableUpdate.set_current_schema(-1),
                Ice::TableUpdate.set_location("mem://warehouse/a/b/c"),
              ]},
            ])
          end

          # Subsequent append to x.log must succeed and never adopt retracted transaction metadata
          append(cat_a.open_table(["x"], "log"), pool, [2])
          ids(cat_a.open_table(["x"], "log"), pool).should eq([1, 2])
          cat_a.load_table(["x"], "log").metadata.properties["tx"]?.should be_nil
        end
      end
    end
  end

  it "allows dropping a missing view so its namespace can be deleted" do
    with_checked_pool do |_|
      store = ObjectStore::MemoryObjectStore.new
      state_path = "state/catalog.json"
      meta_path = ""
      with_http_server(Server.new(store, state_path: state_path)) do |url|
        catalog = client(url, store)
        catalog.create_namespace("vns")
        v = catalog.create_view("vns", "v1", SCHEMA, [Ice::ViewRepresentation.new("SELECT 1", "spark")])
        meta_path = v.metadata_location.partition("://")[2]
      end
      store.delete(meta_path)
      with_http_server(Server.new(store, state_path: state_path)) do |url|
        catalog = client(url, store)
        catalog.drop_view("vns", "v1")
        catalog.drop_namespace("vns")
      end
    end
  end

  it "rejects a transaction in share before publishing when a concurrent purge deleted its metadata" do
    with_checked_pool do |pool|
      store = Hooked.new
      state_path = "state/catalog.json"
      with_http_server(Server.new(store, state_path: state_path, shared_state: true)) do |url_a|
        with_http_server(Server.new(store, state_path: state_path, shared_state: true)) do |url_b|
          cat_a = client(url_a, store)
          cat_b = client(url_b, store)
          cat_a.create_namespace(["a"])
          cat_a.create_namespace(["a", "b"])
          cat_a.create_namespace(["x"])
          cat_a.create_table(["a"], "b", SCHEMA)
          cat_a.create_table(["x"], "log", SCHEMA)
          append(cat_a.open_table(["x"], "log"), pool, [1])

          purged = false
          appended = false
          store.hook = ->(op : Symbol, path : String) do
            return if purged || op != :create || !path.includes?("state/catalog.json.d/")
            purged = true
            store.hook = nil
            cat_a.drop_table(["a"], "b", purge_requested: true)
            # If B ever gets to publishing `state_path` after the purge, A appends to `x.log`.
            store.hook = ->(op2 : Symbol, path2 : String) do
              return if appended || op2 != :put || path2 != state_path
              appended = true
              store.hook = nil
              append(cat_a.open_table(["x"], "log"), pool, [2])
              nil
            end
            nil
          end

          begin
            expect_raises(Ice::ConflictError) do
              cat_b.commit_transaction([
                {Ice::TableIdentifier.new(["x"], "log"), NO_CHECKS, set("tx", "1")},
                {Ice::TableIdentifier.new(["a", "b"], "c"), [Ice::TableRequirement.assert_create], [
                  Ice::TableUpdate.add_schema(Ice::IcebergSchema.from_arrow_schema(SCHEMA)),
                  Ice::TableUpdate.set_current_schema(-1),
                  Ice::TableUpdate.set_location("mem://warehouse/a/b/c"),
                ]},
              ])
            end
          ensure
            store.hook = nil
          end

          # B's transaction was rejected in share before ever publishing `state_path`.
          appended.should be_false
          append(cat_a.open_table(["x"], "log"), pool, [3])
          ids(cat_a.open_table(["x"], "log"), pool).should eq([1, 3])
        end
      end
    end
  end

  it "answers repeated requests with the current state of a table" do
    store = ObjectStore::MemoryObjectStore.new
    with_http_server(Server.new(store)) do |url|
      catalog = client(url, store)
      catalog.create_namespace("ns")
      catalog.create_table("ns", "t", SCHEMA)
      headers = HTTP::Headers{"Idempotency-Key" => UUID.v7.to_s}
      body = %({"requirements": [], "updates": [{"action": "set-properties", "updates": {"a": "1"}}]})
      post(url, "/v1/namespaces/ns/tables/t", body, headers).status_code.should eq(200)
      latest = catalog.commit_table("ns", "t", NO_CHECKS, set("b", "2"))
      again = post(url, "/v1/namespaces/ns/tables/t", body, headers)
      again.status_code.should eq(200)
      JSON.parse(again.body)["metadata-location"].as_s.should eq(latest.metadata_location)
      catalog.drop_table("ns", "t")
      post(url, "/v1/namespaces/ns/tables/t", body, headers).status_code.should eq(404)
    end
  end

  it "bounds what it reads from strangers, and compares names of schemes without case" do
    store = ObjectStore::MemoryObjectStore.new
    with_http_server(Server.new(store, oauth_clients: {"id" => "secret"})) do |url|
      form = HTTP::Headers{"Content-Type" => "application/x-www-form-urlencoded"}
      grant = "grant_type=client_credentials"
      post(url, "/v1/oauth/tokens", "#{grant}&client_id=id&client_secret=secret&x=#{"x" * 70_000}", form).status_code.should eq(413)
      form["Authorization"] = "basic #{Base64.strict_encode("id:secret")}"
      token = JSON.parse(post(url, "/v1/oauth/tokens", grant, form).body)["access_token"].as_s
      {"Bearer", "bearer", "BEARER"}.each do |scheme|
        HTTP::Client.get("#{url}/v1/namespaces", HTTP::Headers{"Authorization" => "#{scheme} #{token}"}).status_code.should eq(200)
      end
      {"Basic #{token}", "Bearer", "Bearer x#{token}", token}.each do |header|
        HTTP::Client.get("#{url}/v1/namespaces", HTTP::Headers{"Authorization" => header}).status_code.should eq(401)
      end
    end
  end

  it "refuses names that are no directories, and metrics of tables that do not exist" do
    store = ObjectStore::MemoryObjectStore.new
    with_http_server(Server.new(store)) do |url|
      catalog = client(url, store)
      catalog.create_namespace("ns")
      catalog.create_table("ns", "t", SCHEMA)
      schema = %({"type": "struct", "fields": []})
      {"", ".", "..", "a\\u0000b"}.each do |name|
        post(url, "/v1/namespaces", %({"namespace": ["ns", "#{name}"]})).status_code.should eq(400)
        post(url, "/v1/namespaces/ns/tables", %({"name": "#{name}", "schema": #{schema}})).status_code.should eq(400)
        post(url, "/v1/tables/rename", %({"source": {"namespace": ["ns"], "name": "t"}, "destination": {"namespace": ["ns"], "name": "#{name}"}})).status_code.should eq(400)
      end
      post(url, "/v1/namespaces/ns/tables/t/metrics", "{}").status_code.should eq(204)
      missing = post(url, "/v1/namespaces/ns/tables/u/metrics", "{}")
      missing.status_code.should eq(404)
      error_type(missing).should eq("NoSuchTableException")
    end
  end
end

private def sharing(count : Int32, store = ObjectStore::MemoryObjectStore.new, urls = [] of String, **options, &block : Array(String) ->) : Nil
  return block.call(urls) if urls.size == count
  with_http_server(Server.new(store, **options, state_path: "wh/state.json", shared_state: true)) do |url|
    sharing(count, store, urls + [url], **options, &block)
  end
end

private def raw_plan(url, body = "{}")
  JSON.parse(post(url, "/v1/namespaces/ns/tables/t/plan", body).body)
end

private def paths(any : JSON::Any) : Array(String)
  any["file-scan-tasks"].as_a.map { |task| task["data-file"]["file-path"].as_s }
end

describe "Iceberg REST servers with a shared state" do
  it "change the catalog however many others do at the same time" do
    store = Hooked.new
    sharing(2, store) do |urls|
      a, b = urls.map { |url| client(url, store) }
      made = busy = 0
      store.hook = ->(operation : Symbol, path : String) do
        return unless operation == :create && path.includes?(".d/") && busy == 0 && made < 15
        busy = 1
        b.create_namespace("n#{made += 1}")
        busy = 0
      end
      a.create_namespace("ns")
      made.should eq(15)
      b.list_namespaces.size.should eq(16)
    end
  end

  it "do not promise to recognize requests that another one answered" do
    sharing(1) { |urls| JSON.parse(HTTP::Client.get("#{urls[0]}/v1/config").body)["idempotency-key-lifetime"]?.should be_nil }
    with_http_server(Server.new(ObjectStore::MemoryObjectStore.new)) do |url|
      JSON.parse(HTTP::Client.get("#{url}/v1/config").body)["idempotency-key-lifetime"].as_s.should_not be_empty
    end
  end

  it "continue scan plans of each other" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      sharing(2, store, plan_task_size: 2) do |urls|
        catalog = client(urls[0], store)
        catalog.create_namespace("ns")
        catalog.create_table("ns", "t", SCHEMA)
        7.times { |i| append(catalog.open_table("ns", "t"), pool, [i]) }

        plan = raw_plan(urls[0])
        id = plan["plan-id"].as_s
        tasks = plan["plan-tasks"].as_a.map(&.as_s)
        tasks.size.should eq(3)
        # The table changes in the meantime.
        append(catalog.open_table("ns", "t"), pool, [7])
        found = paths(plan) + tasks.flat_map do |task|
          paths(JSON.parse(post(urls[1], "/v1/namespaces/ns/tables/t/tasks", {"plan-task" => task}.to_json).body))
        end
        found.uniq.size.should eq(7)
        JSON.parse(HTTP::Client.get("#{urls[1]}/v1/namespaces/ns/tables/t/plan/#{id}").body)["status"].as_s.should eq("completed")

        # Tasks of other plans, or parts, are unknown.
        [tasks[0].sub("/7", "/8"), tasks[0].sub("/1/", "/9/"), tasks[0].sub("/1/", "/0/"), id, "#{UUID.v7}/1/7", "../../state", "x/1/7"].each do |task|
          refused = post(urls[1], "/v1/namespaces/ns/tables/t/tasks", {"plan-task" => task}.to_json)
          refused.status_code.should eq(404)
          error_type(refused).should eq("NoSuchPlanTaskException")
        end
        catalog.create_table("ns", "u", SCHEMA)
        HTTP::Client.get("#{urls[1]}/v1/namespaces/ns/tables/u/plan/#{id}").status_code.should eq(404)

        HTTP::Client.delete("#{urls[1]}/v1/namespaces/ns/tables/t/plan/#{id}").status_code.should eq(204)
        store.list("wh/state.json.plans/").should be_empty
        {id, "..%2F..%2Fstate"}.each do |gone|
          missing = HTTP::Client.get("#{urls[1]}/v1/namespaces/ns/tables/t/plan/#{gone}")
          missing.status_code.should eq(404)
          error_type(missing).should eq("NoSuchPlanIdException")
        end
      end
    end
  end

  it "serve one scan together, even if they plan in the background" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      sharing(3, store, plan_task_size: 2, planning_wait: Time::Span.zero, scan_planning_mode: "server") do |urls|
        turn = 0
        balancer = HTTP::Handler::HandlerProc.new do |context|
          request = context.request
          answer = HTTP::Client.exec(request.method, "#{urls[(turn += 1) % 3]}#{request.resource}", request.headers, request.body.try(&.gets_to_end))
          context.response.status_code = answer.status_code
          context.response.print(answer.body)
        end
        server = HTTP::Server.new(balancer)
        address = server.bind_unused_port("127.0.0.1")
        spawn { server.listen }
        catalog = client("http://127.0.0.1:#{address.port}", store)
        catalog.create_namespace("ns")
        catalog.create_table("ns", "t", SCHEMA)
        9.times { |i| append(catalog.open_table("ns", "t"), pool, [i]) }
        5.times { ids(catalog.open_table("ns", "t"), pool).should eq((0_i64..8_i64).to_a) }
        server.close
      end
    end
  end

  it "keep a commit that another one went on from before the first one was done" do
    with_checked_pool do |pool|
      store = Hooked.new
      sharing(2, store) do |urls|
        a, b = urls.map { |url| client(url, store) }
        a.create_namespace("ns")
        a.create_table("ns", "t", SCHEMA)
        first, second = a.open_table("ns", "t"), b.open_table("ns", "t")
        store.once do |operation, path|
          next false unless operation == :put && path.ends_with?("version-hint.text")
          append(second, pool, [2])
          # The first server hears of that, too.
          a.load_table("ns", "t").metadata.snapshots.size.should eq(2)
          true
        end
        append(first, pool, [1])
        store.hook.should be_nil
        {a, b}.each { |catalog| ids(catalog.open_table("ns", "t"), pool).should eq([1, 2]) }
      end
    end
  end

  it "report plans whose files are gone, so that clients ask again" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      sharing(2, store, plan_task_size: 1) do |urls|
        catalog = client(urls[0], store)
        catalog.create_namespace("ns")
        catalog.create_table("ns", "t", SCHEMA)
        3.times { |i| append(catalog.open_table("ns", "t"), pool, [i]) }
        task = raw_plan(urls[0])["plan-tasks"][0].as_s
        store.list("").select(&.ends_with?(".avro")).each { |path| store.delete(path) }
        refused = post(urls[1], "/v1/namespaces/ns/tables/t/tasks", {"plan-task" => task}.to_json)
        refused.status_code.should eq(404)
        error_type(refused).should eq("NoSuchPlanTaskException")
      end
    end
  end
end

describe "Iceberg REST client" do
  it "keeps the files of a commit that a server processed before it was replaced" do
    with_checked_pool do |pool|
      store = Hooked.new
      server = Server.new(store, state_path: "state.json")
      with_http_server(Forwarding.new(HTTP::Handler::HandlerProc.new { |context| server.call(context) })) do |url|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        catalog.create_table("ns", "t", SCHEMA)
        table = catalog.open_table("ns", "t")
        2.times do |i|
          store.once do |_, path|
            next false unless path == "state.json"
            server = Server.new(store, state_path: "state.json")
            raise IO::Error.new("the machine is gone")
          end
          append(table, pool, [i])
          store.hook.should_not be_nil
          store.hook = nil
          ids(catalog.open_table("ns", "t"), pool).should eq((0_i64..i).to_a)
        end
        table.metadata.snapshots.size.should eq(2)
      end
    end
  end

  it "keeps the files of a commit if nothing the server says about it can be read" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      server = Server.new(store)
      garbled = false
      handler = Intercepting.new(server) do |context|
        garbled ||= context.request.method == "POST" && context.request.path.ends_with?("/tables/t")
        next false unless garbled
        answered = context.request.method == "POST"
        server.call(HTTP::Server::Context.new(context.request, HTTP::Server::Response.new(IO::Memory.new))) if answered
        context.response.content_type = "application/json"
        context.response.print(%({"metadata-location":"mem://x","metadata":{"format-version":2,"location":7}}))
        true
      end
      with_http_server(handler) do |url|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        catalog.create_table("ns", "t", SCHEMA)
        table = catalog.open_table("ns", "t")
        expect_raises(Ice::CommitStateUnknownError) { append(table, pool, [1]) }
      end
      with_http_server(server) do |url|
        ids(client(url, store).open_table("ns", "t"), pool).should eq([1])
      end
    end
  end

  it "does not take a conflict for the answer to a commit whose first response got lost" do
    with_checked_pool do |pool|
      { {false, 409}, {true, 409}, {false, 400}, {true, 400} }.each do |(expired, status)|
        store = ObjectStore::MemoryObjectStore.new
        inner = Server.new(store)
        faults = 0
        meanwhile = -> { }
        server = Intercepting.new(inner) do |context|
          next false unless faults > 0 && context.request.method == "POST"
          faults -= 1
          if faults == 1
            inner.call(HTTP::Server::Context.new(context.request, HTTP::Server::Response.new(IO::Memory.new)))
            context.response.status_code = 504
          else
            meanwhile.call
            context.response.status_code = status
            context.response.print(%({"error": {"message": "changed", "type": "CommitFailedException", "code": #{status}}}))
          end
          true
        end
        with_http_server(server) do |url|
          catalog = client(url, store)
          catalog.create_namespace("ns")
          catalog.create_table("ns", "t", SCHEMA)
          table, other = catalog.open_table("ns", "t"), catalog.open_table("ns", "t")
          append(table, pool, [1])
          if expired
            meanwhile = -> do
              append(other, pool, [3])
              append(other, pool, [4])
              other.expire_snapshots(older_than: Time.utc + 1.hour, retain_last: 1)
              nil
            end
          end
          faults = 2
          if expired
            # Nothing tells that the commit is a part of the newest snapshot.
            expect_raises(Ice::CommitStateUnknownError) { append(table, pool, [2]) }
          else
            append(table, pool, [2])
          end
          ids(catalog.open_table("ns", "t"), pool).should eq(expired ? [1, 2, 3, 4] : [1, 2])
        end
      end
    end
  end

  it "asks again for scan plans that the catalog lost or cancelled" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      faults = [] of Symbol
      server = Intercepting.new(Server.new(store, plan_task_size: 1, scan_planning_mode: "server")) do |context|
        path = context.request.path
        case fault = faults.first?
        when :lost
          next false unless path.ends_with?("/tasks")
          context.response.status_code = 404
          context.response.print(%({"error": {"message": "gone", "type": "NoSuchPlanTaskException", "code": 404}}))
        when :cancelled
          next false unless path.ends_with?("/plan")
          context.response.print(%({"status": "cancelled", "plan-id": "x"}))
        else next false
        end
        faults.shift if fault
        true
      end
      with_http_server(server) do |url|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        catalog.create_table("ns", "t", SCHEMA)
        append(catalog.open_table("ns", "t"), pool, [1])
        append(catalog.open_table("ns", "t"), pool, [2])
        faults.concat([:lost, :cancelled])
        ids(catalog.open_table("ns", "t"), pool).should eq([1, 2])
        faults.should be_empty
        10.times { faults << :cancelled }
        expect_raises(Ice::CatalogError, /cancelled/) { catalog.open_table("ns", "t").plan_scan }
      end
    end
  end

  it "finds tables that an earlier version stored below the name of the bucket" do
    with_checked_pool do |pool|
      {false, true}.each do |managed|
        store = ObjectStore::S3ObjectStore.new("lake")
        with_http_server(Server.new(store, "s3://lake/wh", state_path: "state.json")) do |url|
          catalog = client(url, store)
          catalog.create_namespace("ns")
          {"t", "new"}.each do |name|
            catalog.create_table("ns", name, SCHEMA)
            append(catalog.open_table("ns", name), pool, [1])
          end
        end
        store.list("wh/ns/t/").each do |key|
          store.put("lake/#{key}", store.get(key))
          store.delete(key)
        end
        with_http_server(Server.new(store, "s3://lake/wh", state_path: "state.json")) do |url|
          factory = ->(_location : String, _settings : Hash(String, String)) { store.as(ObjectStore?) } if managed
          catalog = client(url, store, store_factory: factory)
          2.times { |i| append(catalog.open_table("ns", "t"), pool, [i + 2]) }
          ids(catalog.open_table("ns", "t"), pool).should eq([1, 2, 3])
          store.list("wh/ns/t/").should be_empty
          append(catalog.open_table("ns", "new"), pool, [2])
          ids(catalog.open_table("ns", "new"), pool).should eq([1, 2])
          store.list("lake/wh/ns/new/").should be_empty
        end
      end
    end
  end
end
