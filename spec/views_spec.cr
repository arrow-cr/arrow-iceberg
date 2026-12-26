require "./spec_helper"

private alias Ice = Arrow::Iceberg

private def stores_with(store : ::ObjectStore) : ::ObjectStore::ObjectStoreRegistry
  registry = ::ObjectStore::ObjectStoreRegistry.new
  registry.register("mem", store)
  registry
end

private ORDERS = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("city", Arrow::DataType.utf8_view),
])

private def spark(sql : String) : Array(Ice::ViewRepresentation)
  [Ice::ViewRepresentation.new(sql, "spark")]
end

private def with_catalog(store : ::ObjectStore = ::ObjectStore::MemoryObjectStore.new, **options, &)
  server = Ice::RestServer.new(store, **options)
  with_http_server(server) do |url|
    client = Ice::RestClient.new(url, object_stores: stores_with(store), retry_delay: 1.millisecond)
    yield client, store, url
  end
end

# Closes the connection instead of sending the response to the first request that matches.
private class LostResponse
  include HTTP::Handler

  def initialize(@server : HTTP::Handler, @method : String, @path : String)
  end

  def call(context)
    lost = context.request.method == @method && context.request.path == @path && !@done
    return @server.call(context) unless lost
    @done = true
    quiet = HTTP::Server::Response.new(IO::Memory.new)
    @server.call(HTTP::Server::Context.new(context.request, quiet))
    context.response.status_code = 502
  end

  @done = false
end

describe "Arrow::Iceberg views" do
  it "creates, replaces, and drops views, keeping their history" do
    with_catalog do |client|
      client.create_namespace(["shop"])
      created = client.create_view(["shop"], "cities", ORDERS, spark("SELECT id, city FROM orders"), properties: {"comment" => "all"})
      created.metadata.current_version_id.should eq(1)
      created.metadata.current_version.sql("SPARK").should eq("SELECT id, city FROM orders")
      created.metadata.current_version.default_namespace.should eq(["shop"])
      created.metadata.schema.to_arrow_schema.should eq(ORDERS)
      created.metadata_location.should match(%r{/shop/cities/metadata/00000-.*\.metadata\.json\z})

      ids = Arrow::Schema.new([ORDERS.fields[0]])
      both = spark("SELECT id FROM orders") << Ice::ViewRepresentation.new("SELECT id FROM shop.orders", "duckdb")
      replaced = client.replace_view(["shop"], "cities", ids, both, default_namespace: ["other", "place"], default_catalog: "lake", summary: {"engine-name" => "spec"})
      view = client.load_view(["shop"], "cities").metadata
      replaced.metadata_location.should contain("/metadata/00001-")
      view.view_uuid.should eq(created.metadata.view_uuid)
      view.properties.should eq({"comment" => "all"})
      view.versions.map(&.version_id).should eq([1, 2])
      view.history.map(&.version_id).should eq([1, 2])
      view.schema.to_arrow_schema.should eq(ids)
      view.current_version.sql("duckdb").should eq("SELECT id FROM shop.orders")
      view.current_version.default_catalog.should eq("lake")
      view.current_version.default_namespace.should eq(["other", "place"])
      view.current_version.summary.should eq({"engine-name" => "spec"})

      # The definition of a former version becomes current again.
      again = client.replace_view(["shop"], "cities", ORDERS, spark("SELECT id, city FROM orders")).metadata
      again.current_version_id.should eq(1)
      again.versions.size.should eq(2)
      again.history.map(&.version_id).should eq([1, 2, 1])

      updates = [Ice::TableUpdate.set_properties({"owner" => "me"}), Ice::TableUpdate.remove_properties(["comment"]), Ice::TableUpdate.set_current_view_version(2)]
      changed = client.commit_view(["shop"], "cities", [] of Ice::TableRequirement, updates).metadata
      changed.properties.should eq({"owner" => "me"})
      changed.current_version_id.should eq(2)

      client.list_views(["shop"]).should eq(["cities"])
      client.list_tables(["shop"]).should be_empty
      client.drop_view(["shop"], "cities")
      client.view_exists?(["shop"], "cities").should be_false
      error = expect_raises(Ice::NotFoundError) { client.load_view(["shop"], "cities") }
      error.error_type.should eq("NoSuchViewException")
    end
  end

  it "keeps as many versions as a view asks for" do
    with_catalog do |client|
      client.create_namespace(["shop"])
      client.create_view(["shop"], "v", ORDERS, spark("SELECT 0"), properties: {"version.history.num-entries" => "3"})
      (1..5).each { |i| client.replace_view(["shop"], "v", ORDERS, spark("SELECT #{i}")) }
      view = client.load_view(["shop"], "v").metadata
      view.versions.map(&.version_id).should eq([4, 5, 6])
      view.history.map(&.version_id).should eq([4, 5, 6])
      view.current_version.sql("spark").should eq("SELECT 5")
    end
  end

  it "refuses names in use, unknown namespaces, wrong UUIDs, and invalid definitions" do
    with_catalog do |client|
      client.create_namespace(["shop"])
      client.create_table(["shop"], "orders", ORDERS)
      client.create_view(["shop"], "v", ORDERS, spark("SELECT 1"))
      expect_raises(Ice::AlreadyExistsError) { client.create_view(["shop"], "orders", ORDERS, spark("SELECT 1")) }
      expect_raises(Ice::AlreadyExistsError) { client.create_view(["shop"], "v", ORDERS, spark("SELECT 1")) }
      expect_raises(Ice::AlreadyExistsError) { client.create_table(["shop"], "v", ORDERS) }
      expect_raises(Ice::AlreadyExistsError) { client.rename_table(["shop"], "orders", ["shop"], "v") }
      expect_raises(Ice::AlreadyExistsError) { client.rename_view(["shop"], "v", ["shop"], "orders") }
      expect_raises(Ice::NotFoundError) { client.create_view(["none"], "v", ORDERS, spark("SELECT 1")) }
      expect_raises(Ice::ConflictError) do
        client.commit_view(["shop"], "v", [Ice::TableRequirement.assert_view_uuid("1")], [Ice::TableUpdate.set_properties({"a" => "b"})])
      end
      expect_raises(ArgumentError, /spark/) { client.create_view(["shop"], "w", ORDERS, spark("SELECT 1") + spark("SELECT 2")) }
      expect_raises(ArgumentError) { client.create_view(["shop"], "w", ORDERS, [] of Ice::ViewRepresentation) }
      expect_raises(Ice::CatalogError, /Unknown view version 9/) { client.commit_view(["shop"], "v", [] of Ice::TableRequirement, [Ice::TableUpdate.set_current_view_version(9)]) }

      client.drop_table(["shop"], "orders")
      error = expect_raises(Ice::ConflictError) { client.drop_namespace(["shop"]) }
      error.error_type.should eq("NamespaceNotEmptyException")
    end
  end

  it "renames views, registers them elsewhere, and keeps them in the state of the catalog" do
    store = ::ObjectStore::MemoryObjectStore.new
    location = ""
    with_catalog(store, state_path: "catalog.json") do |client|
      client.create_namespace(["shop"])
      client.create_namespace(["archive"])
      client.create_view(["shop"], "v", ORDERS, spark("SELECT 1"))
      client.rename_view(["shop"], "v", ["archive"], "w")
      client.view_exists?(["shop"], "v").should be_false
      location = client.load_view(["archive"], "w").metadata_location
    end
    with_catalog(store, state_path: "catalog.json") do |client|
      client.list_views(["archive"]).should eq(["w"])
      client.load_view(["archive"], "w").metadata.current_version.sql("spark").should eq("SELECT 1")
      client.register_view(["shop"], "again", location).metadata.view_uuid.should eq(client.load_view(["archive"], "w").metadata.view_uuid)
    end
  end

  it "finds out what became of requests whose response got lost" do
    store = ::ObjectStore::MemoryObjectStore.new
    server = Ice::RestServer.new(store, idempotency_lifetime: nil)
    {"POST /v1/namespaces/shop/views", "POST /v1/namespaces/shop/views/v", "POST /v1/views/rename", "DELETE /v1/namespaces/shop/views/w"}.each_with_index do |lost, step|
      method, _, path = lost.partition(' ')
      with_http_server(LostResponse.new(server, method, path)) do |url|
        client = Ice::RestClient.new(url, object_stores: stores_with(store), retry_delay: 1.millisecond)
        case step
        when 0
          client.create_namespace(["shop"])
          client.create_view(["shop"], "v", ORDERS, spark("SELECT 1")).metadata.current_version_id.should eq(1)
        when 1 then client.replace_view(["shop"], "v", ORDERS, spark("SELECT 2")).metadata.versions.size.should eq(2)
        when 2 then client.rename_view(["shop"], "v", ["shop"], "w")
        when 3 then client.drop_view(["shop"], "w")
        end
      end
    end
    with_http_server(server) { |url| Ice::RestClient.new(url).list_views(["shop"]).should be_empty }
  end

  it "keeps definitions of unknown kinds and rejects damaged metadata" do
    with_catalog do |client|
      client.create_namespace(["shop"])
      other = Ice::ViewRepresentation.from_json_any(JSON.parse(%({"type": "plan", "nodes": [1, 2]})))
      client.create_view(["shop"], "v", ORDERS, spark("SELECT 1") << other)
      view = client.load_view(["shop"], "v").metadata
      view.current_version.representations[1].to_json.should eq(%({"type":"plan","nodes":[1,2]}))
      good = JSON.build { |json| view.to_json(json) }
      Ice::ViewMetadata.from_json_any(JSON.parse(good)).current_version.should eq(view.current_version)
      [
        { %q("format-version":1), %q("format-version":2) },
        { %q("current-version-id":1), %q("current-version-id":7) },
        { %q("schema-id":0), %q("schema-id":5) },
      ].each do |from, to|
        good.should contain(from)
        expect_raises(ArgumentError) { Ice::ViewMetadata.from_json_any(JSON.parse(good.sub(from, to))) }
      end
    end
  end

  it "only uses what a catalog says it supports" do
    server = HTTP::Server.new do |context|
      context.response.content_type = "application/json"
      context.response.print(%({"defaults": {}, "overrides": {}, "endpoints": ["GET /v1/{prefix}/namespaces"]}))
    end
    address = server.bind_unused_port("127.0.0.1")
    spawn { server.listen }
    client = Ice::RestClient.new("http://#{address}")
    client.view_exists?(["a"], "b").should be_false
    expect_raises(Ice::CatalogError, /does not support views/) { client.list_views(["a"]) }
    expect_raises(Ice::CatalogError, /does not support unregistering/) { client.unregister_table(["a"], "b") }
    server.close
  end

  it "unregisters tables without deleting their files" do
    with_checked_pool do |pool|
      with_catalog do |client, store|
        client.create_namespace(["shop"])
        client.create_table(["shop"], "orders", ORDERS)
        batch = json_batch(Ice::IcebergSchema.from_arrow_schema(ORDERS), %([{"id": 1, "city": "Ulm"}]), pool)
        client.open_table(["shop"], "orders").append([batch], pool: pool)
        batch.release
        last = client.unregister_table(["shop"], "orders")
        client.table_exists?(["shop"], "orders").should be_false
        expect_raises(Ice::NotFoundError) { client.unregister_table(["shop"], "orders") }
        client.register_table(["shop"], "back", last.metadata_location)
        table_rows(client.open_table(["shop"], "back"), pool).should eq([[1_i64, "Ulm"]])
        store.list("").should_not be_empty
      end
    end
  end
end
