require "./spec_helper"
require "file_utils"

private alias Client = Arrow::Iceberg::RestClient
private alias Server = Arrow::Iceberg::RestServer
private alias DT = Arrow::DataType
private alias Pred = Arrow::Predicate

private SCHEMA = Arrow::Schema.new([Arrow::Field.new("id", DT.int64, nullable: false), Arrow::Field.new("v", DT.int64, nullable: true)])

# Loses responses of requests that were, or were not, processed.
private class Unreliable
  include HTTP::Handler

  # How to treat the next requests that change something.
  property script = [] of Symbol
  getter requests = [] of String

  def initialize(@next : HTTP::Handler::HandlerProc | HTTP::Handler)
  end

  def call(context)
    request = context.request
    @requests << "#{request.method} #{request.path}"
    fault = @script.shift? unless request.method.in?("GET", "HEAD") || request.path.includes?("oauth")
    case fault
    when :lost_request then context.response.respond_with_status(502)
    when :lost_response
      inner = HTTP::Server::Context.new(request, HTTP::Server::Response.new(IO::Memory.new))
      call_next(inner)
      inner.response.close
      context.response.respond_with_status(504)
    when :dropped
      call_next(HTTP::Server::Context.new(request, HTTP::Server::Response.new(IO::Memory.new)))
      context.response.@io.as(IO).close
    when :garbled
      inner = HTTP::Server::Context.new(request, HTTP::Server::Response.new(IO::Memory.new))
      call_next(inner)
      context.response.upgrade(&.close)
    else call_next(context)
    end
  end
end

private class Answering
  include HTTP::Handler

  def initialize(@answer : HTTP::Handler::HandlerProc)
  end

  def call(context)
    @answer.call(context)
  end
end

private def with_catalog(store = ObjectStore::MemoryObjectStore.new, **server_options, &)
  server = Server.new(store, **server_options)
  gate = Unreliable.new(server)
  with_http_server(gate) do |url|
    yield url, gate, server, store
  end
end

private def client(url, store, **options)
  registry = ObjectStore::ObjectStoreRegistry.new
  registry.register("mem", store)
  Client.new(url, **options, retry_delay: 1.millisecond, object_stores: registry)
end

private def append(table, pool, ids : Array(Int), v : Int64? = 1_i64, **options)
  batch = Arrow::RecordBatch.new(table.schema, [
    Arrow::Int64Array.from_values(ids.map(&.to_i64), pool: pool),
    Arrow::Int64Array.from_nullable(ids.map { v }, pool: pool),
  ] of Arrow::ColumnArray)
  table.append([batch], pool, **options)
ensure
  batch.try(&.release)
end

private def ids(table, pool)
  table_rows(table, pool, ["id"]).map(&.[0].as(Int64)).sort!
end

private def data_files(store)
  store.list.select { |path| path.ends_with?(".parquet") || path.ends_with?(".avro") }
end

describe "Iceberg tables of a REST catalog" do
  it "opens local tables by their absolute location without configuration" do
    with_checked_pool do |pool|
      dir = File.realpath(Dir.tempdir) + "/iceberg-catalog-#{Random::Secure.hex(6)}"
      begin
        server = Server.new(ObjectStore::LocalObjectStore.new("/"), warehouse_uri: "file://#{dir}")
        with_http_server(server) do |url|
          catalog = Client.new(url)
          catalog.create_namespace("ns")
          catalog.create_table("ns", "t", SCHEMA)
          append(catalog.open_table("ns", "t"), pool, [1, 2])
          ids(catalog.open_table("ns", "t"), pool).should eq([1, 2])
          Dir.exists?("#{dir}/ns/t/data").should be_true
        end
      ensure
        FileUtils.rm_rf(dir)
      end
    end
  end

  it "refuses malformed requests and responses" do
    with_catalog do |url, _, _, store|
      catalog = client(url, store)
      catalog.create_namespace("ns")
      headers = HTTP::Headers{"Content-Type" => "application/json"}
      [
        %({"name":"t","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"a","required":false,"type":7}]}}),
        %({"name":"t","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"a","required":false,"type":"nope"}]}}),
        %({"name":"t","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"a","required":false,"type":"timestamp_ns"}]}}),
        %({"name":"t","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"a","required":false,"type":"int"},{"id":1,"name":"b","required":false,"type":"int"}]}}),
        %({"name":"t","schema":{"type":"struct","schema-id":0,"fields":[]},"partition-spec":{"spec-id":0,"fields":[{"source-id":9,"field-id":1000,"name":"p","transform":"identity"}]}}),
        %({"name":"t"}), %([]), %({"name":),
      ].each do |body|
        HTTP::Client.post("#{url}/v1/namespaces/ns/tables", headers, body).status_code.should eq(400)
      end
      catalog.list_tables("ns").should be_empty
    end

    bodies = [%({"identifiers":[{"namespace":["ns"],"name":7}]}), %({"identifiers":[3]}), %(7), %([1]), "{", ""]
    answer = ""
    handler = HTTP::Handler::HandlerProc.new { |context| context.response.print(context.request.path == "/v1/config" ? "{}" : answer) }
    server = HTTP::Server.new([Answering.new(handler)] of HTTP::Handler)
    address = server.bind_unused_port("127.0.0.1")
    spawn { server.listen }
    catalog = Client.new("http://#{address}")
    bodies.each do |body|
      answer = body
      expect_raises(Arrow::Error) { catalog.list_tables("ns") }
      expect_raises(Arrow::Error) { catalog.open_table("ns", "t") }
    end
    server.close
  end

  it "removes properties that another client set since the table was loaded" do
    with_catalog do |url, _, _, store|
      catalog = client(url, store)
      catalog.create_namespace("ns")
      catalog.create_table("ns", "t", SCHEMA)
      first, second = catalog.open_table("ns", "t"), catalog.open_table("ns", "t")
      first.update_properties({"a" => "1", "b" => "1"})
      second.update_properties({"b" => "2"}, ["a"])
      first.refresh
      first.metadata.properties.select("a", "b").should eq({"b" => "2"})
      # Clients take the configuration for that of the storage.
      catalog.load_table("ns", "t").config.should be_empty
    end
  end

  {1, 2, 3}.each do |version|
    it "changes and evolves version #{version} tables through the catalog" do
      with_checked_pool do |pool|
        with_catalog do |url, _, _, store|
          catalog = client(url, store)
          catalog.create_namespace("ns")
          spec = Arrow::Iceberg::IcebergPartitionSpec.from_schema(SCHEMA, [{"id", "bucket[2]"}])
          catalog.create_table("ns", "t", SCHEMA, partition_spec: spec, properties: {"format-version" => version.to_s, "a" => "b"})
          table = catalog.open_table("ns", "t")
          other = client(url, store).open_table("ns", "t")
          table.metadata.format_version.should eq(version)
          table.metadata.properties["a"].should eq("b")

          append(table, pool, [1, 2, 3, 4])
          ids(other, pool).should eq([1, 2, 3, 4])
          other.delete_where(Pred.eq("id", 2_i64), pool: pool)
          # Based on an outdated state, which the catalog refuses at first.
          append(table, pool, [5])
          ids(other, pool).should eq([1, 3, 4, 5])
          table.update_where({"v" => 9_i64} of String => Arrow::PredicateValue, Pred.eq("id", 3_i64), pool: pool)

          table.add_column("w", DT.int32)
          table.rename_column("v", "value")
          table.replace_partition_spec([{"id", "truncate[2]"}])
          table.replace_sort_order([{"id", "identity", Arrow::Iceberg::SortDirection::Descending, Arrow::Iceberg::NullOrder::Last}])
          table.update_properties({"c" => "d"}, ["a"])
          table.create_tag("then")
          table.create_branch("dev", max_ref_age_ms: 1_000_000_000_i64)
          # Fields cannot be removed from version 1 specs.
          table.metadata.default_partition_spec.fields.map(&.transform).should eq(version == 1 ? ["void", "truncate[2]"] : ["truncate[2]"])
          other.refresh
          other.schema.fields.map(&.name).should eq(["id", "value", "w"])
          other.metadata.properties.has_key?("a").should be_false
          other.metadata.default_sort_order.fields.size.should eq(1)
          other.metadata.reference("dev").not_nil!.max_ref_age_ms.should eq(1_000_000_000_i64)
          rows = table_rows(other, pool).sort_by(&.[0].as(Int64))
          rows.should eq([[1, 1, nil], [3, 9, nil], [4, 1, nil], [5, 1, nil]])

          other.rewrite_data_files(rewrite_all: true, pool: pool)
          table.remove_ref("then")
          table.remove_ref("dev")
          table.expire_snapshots(older_than: Time.utc + 1.hour).snapshot_ids.should_not be_empty
          table.metadata.snapshots.size.should eq(1)
          table_rows(table, pool).sort_by(&.[0].as(Int64)).should eq(rows)
          table.remove_orphan_files(older_than: Time.utc + 1.hour).should be_empty
          # The files also form a table without the catalog.
          Arrow::Iceberg::IcebergTable.open(store, "warehouse/ns/t").metadata.table_uuid.should eq(table.metadata.table_uuid)

          catalog.rename_table("ns", "t", "ns", "renamed")
          ids(catalog.open_table("ns", "renamed"), pool).should eq([1, 3, 4, 5])
          expect_raises(Arrow::Iceberg::NotFoundError) { table.update_properties({"x" => "y"}) }
        end
      end
    end
  end

  it "deletes old metadata files if the table asks for it" do
    with_checked_pool do |pool|
      { {5.minutes, 7}, {0.seconds, 3} }.each do |grace, count|
        with_catalog(metadata_grace: grace) do |url, _, _, store|
          catalog = client(url, store)
          catalog.create_namespace("ns")
          catalog.create_table("ns", "t", SCHEMA, properties: {"write.metadata.delete-after-commit.enabled" => "true", "write.metadata.previous-versions-max" => "2"})
          table = catalog.open_table("ns", "t")
          6.times do |i|
            sleep 2.milliseconds
            append(table, pool, [i])
          end
          store.list("warehouse/ns/t/metadata/").count(&.ends_with?(".metadata.json")).should eq(count)
          ids(catalog.open_table("ns", "t"), pool).should eq([0, 1, 2, 3, 4, 5])
          table.remove_orphan_files(older_than: Time.utc + 1.day).should be_empty
        end
      end
    end
  end

  it "only deletes files of the table to purge" do
    with_checked_pool do |pool|
      with_catalog(state_path: "wh/a/catalog.json") do |url, _, _, store|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        catalog.create_table("ns", "outer", SCHEMA, location: "mem://wh/a")
        catalog.create_table("ns", "inner", SCHEMA, location: "mem://wh/a/b")
        catalog.create_table("ns", "beside", SCHEMA, location: "mem://wh/ab")
        {"outer" => 1, "inner" => 2, "beside" => 3}.each { |name, id| append(catalog.open_table("ns", name), pool, [id]) }
        catalog.drop_table("ns", "outer", purge_requested: true)
        store.list("wh/a/").reject(&.starts_with?("wh/a/b/")).should eq(["wh/a/catalog.json"])
        ids(catalog.open_table("ns", "inner"), pool).should eq([2])
        ids(catalog.open_table("ns", "beside"), pool).should eq([3])
      end
    end
  end

  it "keeps the current metadata file, whatever its name, when it removes orphans" do
    with_checked_pool do |pool|
      with_catalog do |url, _, _, store|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        catalog.create_table("ns", "t", SCHEMA)
        append(catalog.open_table("ns", "t"), pool, [1])
        path = catalog.load_table("ns", "t").metadata_location.partition("://")[2]
        catalog.drop_table("ns", "t")
        # Other catalogs choose such names.
        named = path.sub(/v\d+\.metadata\.json/, "00002-#{UUID.random}.metadata.json")
        store.put(named, store.get(path))
        catalog.register_table("ns", "t", "mem://#{named}")
        table = catalog.open_table("ns", "t")
        table.remove_orphan_files(older_than: Time.utc + 1.day).should_not contain(named)
        ids(catalog.open_table("ns", "t"), pool).should eq([1])
        append(table, pool, [2])
        table.remove_orphan_files(older_than: Time.utc + 1.day)
        ids(catalog.open_table("ns", "t"), pool).should eq([1, 2])
      end
    end
  end

  it "creates tables together with their contents" do
    with_checked_pool do |pool|
      with_catalog do |url, _, _, store|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        table = catalog.create_table("ns", "t", SCHEMA, properties: {"format-version" => "3"}) do |staged|
          append(staged, pool, [1, 2])
          staged.delete_where(Pred.eq("id", 1_i64), pool: pool, mode: Arrow::Iceberg::WriteMode::MergeOnRead)
          catalog.table_exists?("ns", "t").should be_false
        end
        ids(table, pool).should eq([2])
        table.metadata.next_row_id.should eq(2)
        table.metadata.snapshots.size.should eq(2)

        before = data_files(store)
        expect_raises(Exception, "stop") do
          catalog.create_table("ns", "u", SCHEMA) do |staged|
            append(staged, pool, [1])
            raise "stop"
          end
        end
        expect_raises(Arrow::Iceberg::AlreadyExistsError) do
          catalog.create_table("ns", "u", SCHEMA) do |staged|
            append(staged, pool, [1])
            catalog.create_table("ns", "u", SCHEMA)
          end
        end
        data_files(store).should eq(before)
      end
    end
  end

  it "commits changes of several tables at once" do
    with_checked_pool do |pool|
      with_catalog do |url, _, _, store|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        {"a", "b"}.each { |name| catalog.create_table("ns", name, SCHEMA) }
        a, b = catalog.open_table("ns", "a"), catalog.open_table("ns", "b")
        catalog.transaction do |tx|
          append(tx.table("ns", "a"), pool, [1])
          append(tx.table("ns", "b"), pool, [2])
          append(tx.table("ns", "a"), pool, [3])
          ids(tx.table("ns", "a"), pool).should eq([1, 3])
          ids(a, pool).should be_empty
        end
        ids(a, pool).should eq([1, 3])
        ids(b, pool).should eq([2])

        before = data_files(store)
        size = 0
        expect_raises(Arrow::Iceberg::ConflictError) do
          catalog.transaction do |tx|
            append(tx.table("ns", "a"), pool, [4])
            append(tx.table("ns", "b"), pool, [5])
            size = data_files(store).size
            append(b, pool, [6])
            size = data_files(store).size - size
          end
        end
        ids(a, pool).should eq([1, 3])
        ids(b, pool).should eq([2, 6])
        data_files(store).size.should eq(before.size + size)
      end
    end
  end

  {true, false}.each do |idempotent|
    it "applies changes once although responses get lost (idempotency keys: #{idempotent})" do
      with_checked_pool do |pool|
        with_catalog(idempotency_lifetime: idempotent ? 1.minute : nil) do |url, gate, _, store|
          catalog = client(url, store)
          gate.script = [:lost_response]
          catalog.create_namespace("ns", {"p" => "q"})
          catalog.create_table("ns", "t", SCHEMA)
          catalog.create_table("ns", "u", SCHEMA)
          table = catalog.open_table("ns", "t")
          [[:lost_response], [:dropped], [:lost_request], [:lost_request, :lost_response], [:dropped, :dropped], [:garbled]].each_with_index do |script, i|
            gate.script = script.dup
            append(table, pool, [i])
            # Without keys, the client looks at the table before it repeats a request.
            gate.script.size.should eq(!idempotent && script == [:dropped, :dropped] ? 1 : 0)
          end
          ids(table, pool).should eq([0, 1, 2, 3, 4, 5])
          table.metadata.snapshots.size.should eq(6)

          gate.script = [:lost_response]
          table.update_properties({"x" => "y"})
          gate.script.clear
          gate.script = [:dropped]
          table.add_column("n", DT.int64)
          table.metadata.schemas.size.should eq(2)

          gate.script = [:lost_response]
          catalog.transaction do |tx|
            append(tx.table("ns", "u"), pool, [1])
            tx.table("ns", "t").update_properties({"x" => "z"})
          end
          catalog.open_table("ns", "u").metadata.snapshots.size.should eq(1)

          gate.script = [:lost_response]
          catalog.rename_table("ns", "u", "ns", "w")
          gate.script = [:dropped]
          catalog.drop_table("ns", "w")
          catalog.list_tables("ns").should eq(["t"])

          # Other commits in between do not hide that the lost one succeeded.
          gate.script = [:lost_request] * 20
          expect_raises(Arrow::Iceberg::CommitStateUnknownError) { table.update_properties({"x" => "never"}) }
        end
      end
    end
  end

  it "lists names in pages" do
    with_catalog do |url, gate, _, store|
      catalog = client(url, store, page_size: 3)
      names = (1..8).map { |i| "n#{i}" }
      names.each { |n| catalog.create_namespace(n) }
      catalog.list_namespaces.should eq(names.map { |n| [n] })
      gate.requests.count("GET /v1/namespaces").should eq(3)
      7.times { |i| catalog.create_table("n1", "t#{i}", SCHEMA) }
      catalog.list_tables("n1").should eq((0..6).map { |i| "t#{i}" })
      catalog.create_namespace(["n1", "child"])
      catalog.list_namespaces("n1").should eq([["n1", "child"]])
      catalog.list_namespaces.size.should eq(8)
      client(url, store).list_namespaces.size.should eq(8)
      response = HTTP::Client.get("#{url}/v1/namespaces?pageToken=&pageSize=0")
      response.status_code.should eq(400)
    end
  end

  it "renews storage credentials before they expire" do
    with_checked_pool do |pool|
      issued = 0
      vendor = Server::Vendor.new do |location|
        issued += 1
        expires = Time.utc + (issued == 1 ? 30.seconds : 1.hour)
        [Arrow::Iceberg::StorageCredential.new("mem://", {"s3.access-key-id" => "wrong"}),
         Arrow::Iceberg::StorageCredential.new(location, {"s3.access-key-id" => "key#{issued}", "s3.session-token-expires-at-ms" => expires.to_unix_ms.to_s})]
      end
      with_catalog(vendor: vendor) do |url, gate, _, store|
        keys = [] of String?
        factory = Client::StoreFactory.new { |_location, config| keys << config["s3.access-key-id"]?; store }
        plain = client(url, store)
        plain.create_namespace("ns")
        plain.create_table("ns", "t", SCHEMA)
        issued.should eq(0)
        table = client(url, store, store_factory: factory, properties: {"region" => "x"}).open_table("ns", "t")
        append(table, pool, [1])
        ids(table, pool).should eq([1])
        keys.should eq(["key1", "key2"])
        gate.requests.should contain("GET /v1/namespaces/ns/tables/t/credentials")
      end
    end
  end

  it "does not renew credentials over and over that are only valid for a short time" do
    renewals = 0
    lease = ->(seconds : Int32) { Arrow::Iceberg::VendedStore::Lease.new({} of String => String, Time.utc + seconds.seconds) }
    store = Arrow::Iceberg::VendedStore.new(lease.call(10), -> { renewals += 1; lease.call(20) }, ->(_config : Hash(String, String)) { ObjectStore::MemoryObjectStore.new.as(ObjectStore) })
    5.times { store.exists?("a") }
    renewals.should eq(1)
  end

  it "authenticates with exchanged tokens and those given by the configuration" do
    with_catalog(oauth_clients: {"id" => "s3cret"}, token_ttl: 1.hour) do |url, _, server, store|
      expect_raises(Arrow::Iceberg::AuthError) { client(url, store) }
      expect_raises(Arrow::Iceberg::AuthError) { client(url, store, properties: {"credential" => "id:wrong"}) }
      first = client(url, store, properties: {"credential" => "id:s3cret", "scope" => "PRINCIPAL_ROLE:ALL"})
      token = first.current_oauth_token.not_nil!
      token.scope.should eq("PRINCIPAL_ROLE:ALL")
      second = client(url, store, token: token.access_token)
      second.exchange_token(token.access_token)
      second.current_oauth_token.not_nil!.access_token.should_not eq(token.access_token)
      second.create_namespace("ns")
      server.revoke_all_tokens!
      expect_raises(Arrow::Iceberg::AuthError) { second.create_namespace("other") }
      first.create_namespace("other")
      basic = HTTP::Client.post("#{url}/v1/oauth/tokens", HTTP::Headers{"Authorization" => "Basic #{Base64.strict_encode("id:s3cret")}"}, form: "grant_type=client_credentials")
      basic.status_code.should eq(200)
      HTTP::Client.post("#{url}/v1/oauth/tokens", form: "grant_type=client_credentials&client_id=id&client_secret=no").status_code.should eq(401)
    end
  end

  it "restores a catalog that keeps its state in the store" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      with_catalog(store, state_path: "warehouse/catalog.json") do |url, _, _, _|
        catalog = client(url, store)
        catalog.create_namespace("ns", {"a" => "1", "b" => "2"})
        catalog.update_namespace_properties("ns", {"c" => "3"}, ["a", "none"])
        expect_raises(Arrow::Iceberg::CatalogError) { catalog.update_namespace_properties("ns", {"c" => "3"}, ["c"]) }
        catalog.create_table("ns", "t", SCHEMA)
        append(catalog.open_table("ns", "t"), pool, [1])
      end
      with_catalog(store, state_path: "warehouse/catalog.json") do |url, _, _, _|
        catalog = client(url, store)
        catalog.load_namespace_metadata("ns").should eq({"b" => "2", "c" => "3"})
        ids(catalog.open_table("ns", "t"), pool).should eq([1])
        location = catalog.load_table("ns", "t").metadata_location
        catalog.drop_table("ns", "t")
        # The files are still there.
        catalog.register_table("ns", "again", location)
        table = catalog.open_table("ns", "again")
        append(table, pool, [2])
        ids(table, pool).should eq([1, 2])
        catalog.create_table("ns", "t", SCHEMA)
        fresh = catalog.open_table("ns", "t")
        append(fresh, pool, [3])
        ids(fresh, pool).should eq([3])
        ids(table, pool).should eq([1, 2])
      end
    end
  end
end

# Gives other fibers a turn, as a store on a network does.
private class Distant < ObjectStore::MemoryObjectStore
  # Called once, before the next state of a catalog is stored.
  property interruption : Proc(Nil)?

  {% for name in %w(list get_if_exists) %}
    def {{name.id}}(path : String)
      sleep rand(200).microseconds
      super
    end
  {% end %}

  def put_if_absent(path : String, data : Bytes) : Bool
    sleep rand(200).microseconds
    if path.includes?(".d/") && (block = @interruption)
      @interruption = nil
      block.call
    end
    super
  end
end

describe "Iceberg REST servers with a shared state" do
  it "offer one catalog, whichever of them is asked" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      with_catalog(store, state_path: "wh/state.json", shared_state: true, oauth_clients: {"id" => "secret"}) do |first_url, _, _, _|
        with_catalog(store, state_path: "wh/state.json", shared_state: true, oauth_clients: {"id" => "secret"}) do |second_url, _, _, _|
          a, b = client(first_url, store, oauth_credential: "id:secret"), client(second_url, store, oauth_credential: "id:secret")
          # A token of one is valid for the other.
          token = JSON.parse(HTTP::Client.post("#{first_url}/v1/oauth/tokens", form: {"grant_type" => "client_credentials", "client_id" => "id", "client_secret" => "secret"}).body)["access_token"].as_s
          HTTP::Client.get("#{second_url}/v1/namespaces", HTTP::Headers{"Authorization" => "Bearer #{token}"}).status_code.should eq(200)
          HTTP::Client.get("#{second_url}/v1/namespaces", HTTP::Headers{"Authorization" => "Bearer #{token}0"}).status_code.should eq(401)

          a.create_namespace("ns", {"k" => "v"})
          b.load_namespace_metadata("ns").should eq({"k" => "v"})
          b.create_table("ns", "t", SCHEMA)
          expect_raises(Arrow::Iceberg::AlreadyExistsError) { a.create_table("ns", "t", SCHEMA) }
          append(a.open_table("ns", "t"), pool, [1])
          append(b.open_table("ns", "t"), pool, [2])
          a.rename_table("ns", "t", "ns", "u")
          ids(b.open_table("ns", "u"), pool).should eq([1, 2])
          b.drop_table("ns", "u", purge_requested: true)
          a.table_exists?("ns", "u").should be_false
          b.drop_namespace("ns")
          a.list_namespaces.should be_empty
        end
      end
    end
  end

  it "accept a commit that another one was already based on" do
    with_checked_pool do |pool|
      store = Distant.new
      with_catalog(store, state_path: "wh/state.json", shared_state: true) do |first_url, _, _, _|
        with_catalog(store, state_path: "wh/state.json", shared_state: true) do |second_url, _, _, _|
          a, b = client(first_url, store), client(second_url, store)
          a.create_namespace("ns")
          a.create_table("ns", "t", SCHEMA)
          first, second = a.open_table("ns", "t"), b.open_table("ns", "t")
          # The other server finds the new metadata file before the catalog names it.
          store.interruption = -> { append(second, pool, [2]) }
          append(first, pool, [1])
          a.open_table("ns", "t").metadata.snapshots.size.should eq(2)
          {a, b}.each { |catalog| ids(catalog.open_table("ns", "t"), pool).should eq([1, 2]) }

          # A table that is gone cannot be changed.
          store.interruption = -> { b.drop_table("ns", "t") }
          expect_raises(Arrow::Error) { append(first.tap(&.refresh), pool, [3]) }
          a.table_exists?("ns", "t").should be_false
        end
      end
    end
  end

  it "do not lose changes made at the same time" do
    with_checked_pool do |pool|
      store = Distant.new
      servers = Array.new(3) { Server.new(store, state_path: "wh/state.json", shared_state: true) }
      with_http_server(servers[0]) do |first|
        with_http_server(servers[1]) do |second|
          with_http_server(servers[2]) do |third|
            clients = [first, second, third].map { |url| client(url, store) }
            clients[0].create_namespace("ns")
            clients[0].create_table("ns", "all", SCHEMA)
            done = Channel(Exception?).new
            clients.each_with_index do |catalog, i|
              spawn do
                8.times do |n|
                  catalog.create_table("ns", "t#{i}_#{n}", SCHEMA)
                  append(catalog.open_table("ns", "t#{i}_#{n}"), pool, [n])
                  table = catalog.open_table("ns", "all")
                  append(table, pool, [i * 100 + n], max_retries: 50)
                  catalog.drop_table("ns", "t#{i}_#{n}") if n.even?
                end
                done.send(nil)
              rescue ex
                done.send(ex)
              end
            end
            clients.each { done.receive.try { |ex| raise ex } }
            clients.each do |catalog|
              catalog.list_tables("ns").size.should eq(1 + 3 * 4)
              ids(catalog.open_table("ns", "all"), pool).size.should eq(24)
              ids(catalog.open_table("ns", "t2_7"), pool).should eq([7])
            end
          end
        end
      end
      # Only the latest states are kept, and a server on its own finds the last one.
      store.list("wh/state.json.d/").size.should be <= 20
      with_catalog(store, state_path: "wh/state.json") { |url, _, _, _| client(url, store).list_tables("ns").size.should eq(13) }
    end
  end
end
