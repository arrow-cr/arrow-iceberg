require "./spec_helper"

private alias Ice = Arrow::Iceberg
private alias Pred = Arrow::Predicate

private def stores_with(store : ::ObjectStore) : ::ObjectStore::ObjectStoreRegistry
  registry = ::ObjectStore::ObjectStoreRegistry.new
  registry.register("mem", store)
  registry
end

private SCHEMA = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("city", Arrow::DataType.utf8_view),
  Arrow::Field.new("day", Arrow::DataType.date32),
])

# Counts the requests that are answered.
private class Recorder
  include HTTP::Handler

  getter seen = [] of String

  def initialize(@server : HTTP::Handler)
  end

  def call(context)
    @seen << "#{context.request.method} #{context.request.path.partition("/tables/")[2]}"
    @server.call(context)
  end

  def plans : Array(String)
    @seen.select(&.matches?(/plan|tasks/))
  end
end

private def with_planning(pool, format_version = 2, **options, &)
  store = ::ObjectStore::MemoryObjectStore.new
  recorder = Recorder.new(Ice::RestServer.new(store, **options))
  with_http_server(recorder) do |url|
    client = Ice::RestClient.new(url, object_stores: stores_with(store), retry_delay: 1.millisecond)
    client.create_namespace(["shop"])
    schema = Ice::IcebergSchema.from_arrow_schema(SCHEMA)
    spec = Ice::IcebergPartitionSpec.from_schema(SCHEMA, [{"day", "month"}])
    client.create_table(["shop"], "orders", SCHEMA, partition_spec: spec, properties: {"format-version" => format_version.to_s})
    table = client.open_table(["shop"], "orders")
    {
      %([{"id": 1, "city": "Ulm", "day": "2024-01-05"}, {"id": 2, "city": "Bonn", "day": "2024-02-05"}]),
      %([{"id": 3, "city": null, "day": "2024-02-06"}, {"id": 4, "city": "Köln", "day": null}]),
      %([{"id": 5, "city": "Trier", "day": "2024-01-07"}, {"id": 6, "city": "Ulm", "day": "2024-03-01"}]),
    }.each do |rows|
      batch = json_batch(schema, rows, pool)
      table.append([batch], pool: pool)
      batch.release
    end
    recorder.seen.clear
    yield client, table, recorder
  end
end

private def expression(json : String, schema = Ice::IcebergSchema.from_arrow_schema(SCHEMA), **options) : String
  Ice::Expressions.parse(JSON.parse(json), schema, **options).to_s
end

describe "Iceberg scan planning by a catalog" do
  it "reads tables whose catalog plans scans, including deletes" do
    {2, 3}.each do |version|
      with_checked_pool do |pool|
        with_planning(pool, version, scan_planning_mode: "server", plan_task_size: 2) do |_, table, recorder|
          all = (1_i64..6_i64).to_a
          table_rows(table, pool, columns: ["id"]).flatten.map(&.as(Int64)).sort!.should eq(all)
          recorder.plans.should eq(["POST orders/plan", "POST orders/tasks", "POST orders/tasks"])

          table.delete_where(Pred.eq("id", 2_i64), pool: pool)
          key = json_batch(Ice::IcebergSchema.from_arrow_schema(Arrow::Schema.new([SCHEMA.fields[1]])), %([{"city": "Ulm"}]), pool)
          table.write_equality_deletes([key], pool: pool)
          key.release
          # Equality deletes do not apply to rows that come later.
          later = json_batch(Ice::IcebergSchema.from_arrow_schema(SCHEMA), %([{"id": 7, "city": "Ulm", "day": "2024-01-05"}]), pool)
          table.append([later], pool: pool)
          later.release

          recorder.seen.clear
          rows = table_rows(table, pool, columns: ["id"]).flatten.map(&.as(Int64)).sort!
          rows.should eq([3, 4, 5, 7])
          recorder.plans.should_not be_empty

          # Pruning happens in the catalog.
          plan = table.plan_scan(predicates: [Pred.gte("day", "2024-03-01")])
          plan.file_count.should eq(1)
          plan.pruned_files.should eq(0)
          table_rows(table.at_snapshot(table.snapshots[0].snapshot_id), pool, columns: ["id"]).flatten.map(&.as(Int64)).sort!.should eq([1, 2])
        end
      end
    end
  end

  it "plans scans itself unless told otherwise, and refuses when the catalog cannot" do
    with_checked_pool do |pool|
      with_planning(pool) do |client, table, recorder|
        table_rows(table, pool).size.should eq(6)
        recorder.plans.should be_empty
        asked = Ice::RestClient.new(client.base_url, object_stores: stores_with(table.store), properties: {"scan-planning-mode" => "server"})
        table_rows(asked.open_table(["shop"], "orders"), pool).size.should eq(6)
        recorder.plans.should eq(["POST orders/plan"])
        # Without the list of endpoints from the server, it is not known to support plans.
        blind = Ice::RestClient.new(client.base_url, object_stores: stores_with(table.store), properties: {"scan-planning-mode" => "server"}, auto_fetch_config: false)
        expect_raises(Ice::CatalogError, /does not support/) { blind.open_table(["shop"], "orders").plan_scan }
      end
      with_planning(pool, scan_planning_mode: "client") do |client, table, recorder|
        asked = Ice::RestClient.new(client.base_url, object_stores: stores_with(table.store), properties: {"scan-planning-mode" => "server"})
        table_rows(asked.open_table(["shop"], "orders"), pool).size.should eq(6)
        recorder.plans.should be_empty
      end
    end
  end

  it "waits for plans that take long" do
    with_checked_pool do |pool|
      with_planning(pool, scan_planning_mode: "server", planning_wait: Time::Span.zero, plan_task_size: 3) do |_, table, recorder|
        table_rows(table, pool).size.should eq(6)
        plans = recorder.plans
        plans[0].should eq("POST orders/plan")
        plans[1].should start_with("GET orders/plan/")
        plans.last.should eq("POST orders/tasks")
      end
    end
  end

  it "returns tasks with statistics, partitions, and deletes" do
    with_checked_pool do |pool|
      with_planning(pool) do |client, table, _|
        found = client.plan_table_scan(["shop"], "orders", predicates: [Pred.eq("city", "Ulm").and(Pred.lt("day", "2024-02-01"))], stats_fields: ["id", "city", "day"])
        found.tasks.size.should eq(1)
        file = found.tasks[0].data_file
        local = table.active_files.find! { |f| f.file_path == file.file_path }
        file.partition.should eq({"day_month" => "2024-01"})
        file.lower_bounds.should eq(local.lower_bounds)
        file.upper_bounds.should eq(local.upper_bounds)
        file.null_value_counts.should eq(local.null_value_counts)
        file.value_counts.should eq(local.value_counts)
        file.file_size_in_bytes.should eq(local.file_size_in_bytes)
        file.partition_spec_id.should eq(local.partition_spec_id)
        client.plan_table_scan(["shop"], "orders").tasks.all?(&.data_file.lower_bounds.empty?).should be_true
        client.plan_table_scan(["shop"], "orders").tasks.all? { |task| task.residual == true }.should be_true
        found.tasks[0].residual.not_nil!["type"].should eq("and")

        client.plan_table_scan(["shop"], "orders", min_rows: 1_i64).tasks.size.should eq(1)
        more = json_batch(Ice::IcebergSchema.from_arrow_schema(SCHEMA), %([{"id": 8, "city": "A", "day": "2024-01-08"}, {"id": 9, "city": "B", "day": "2024-01-09"}]), pool)
        table.append([more], pool: pool)
        more.release
        table.delete_where(Pred.eq("id", 8_i64), pool: pool, mode: Ice::WriteMode::MergeOnRead)
        deleted = client.plan_table_scan(["shop"], "orders").tasks.reject(&.delete_files.empty?)
        deleted.map(&.data_file.partition).uniq!.should eq([{"day_month" => "2024-01"}])
        deleted.flat_map(&.delete_files).all?(&.position_deletes?).should be_true
      end
    end
  end

  it "reads what was appended between snapshots" do
    with_checked_pool do |pool|
      with_planning(pool) do |client, table, recorder|
        first, second, third = table.snapshots.map(&.snapshot_id)
        table.delete_where(Pred.eq("id", 4_i64), pool: pool)
        ids = ->(plan : Ice::ScanPlan) do
          stream = plan.open_stream(pool: pool)
          batches = [] of Arrow::RecordBatch
          while batch = stream.next_batch
            batches << batch
          end
          stream.close
          batch_rows(batches).map(&.[0].as(Int64)).sort!
        end
        ids.call(table.plan_incremental_scan(first)).should eq([3, 4, 5, 6])
        ids.call(table.plan_incremental_scan(first, second)).should eq([3, 4])
        ids.call(table.plan_incremental_scan(third)).should be_empty
        expect_raises(Ice::Error, /not an ancestor/) { table.plan_incremental_scan(third, first) }
        expect_raises(Ice::NotFoundError) { table.plan_incremental_scan(first, 1_i64) }
        recorder.plans.should be_empty

        asked = Ice::RestClient.new(client.base_url, object_stores: stores_with(table.store), properties: {"scan-planning-mode" => "server"})
        remote = asked.open_table(["shop"], "orders")
        ids.call(remote.plan_incremental_scan(first, columns: ["id"])).should eq([3, 4, 5, 6])
        ids.call(remote.plan_incremental_scan(first, second)).should eq([3, 4])
        recorder.plans.size.should eq(2)
        expect_raises(Ice::CatalogError, /not an ancestor/) { remote.plan_incremental_scan(third, first) }
      end
    end
  end

  it "uses the credentials that come with a plan" do
    with_checked_pool do |pool|
      vendor = Ice::RestServer::Vendor.new { |location| [Ice::StorageCredential.new(location, {"key" => "vended"})] }
      with_planning(pool, scan_planning_mode: "server", vendor: vendor) do |client, table, _|
        keys = [] of String?
        factory = Ice::RestClient::StoreFactory.new do |_, settings|
          keys << settings["key"]?
          table.store.as(::ObjectStore?)
        end
        opened = Ice::RestClient.new(client.base_url, store_factory: factory).open_table(["shop"], "orders")
        table_rows(opened, pool).size.should eq(6)
        keys.should eq(["vended", "vended"])
      end
    end
  end

  it "answers requests about plans it does not know" do
    with_checked_pool do |pool|
      with_planning(pool, plan_task_size: 2) do |client, _, _|
        http = HTTP::Client.new(URI.parse(client.base_url))
        post = ->(path : String, body : String) { http.post("/v1/namespaces/shop/tables/orders/#{path}", body: body) }
        type = ->(response : HTTP::Client::Response) { {response.status_code, JSON.parse(response.body)["error"]["type"].as_s} }
        type.call(http.get("/v1/namespaces/shop/tables/orders/plan/1")).should eq({404, "NoSuchPlanIdException"})
        type.call(http.delete("/v1/namespaces/shop/tables/orders/plan/1")).should eq({404, "NoSuchPlanIdException"})
        type.call(post.call("tasks", %({"plan-task": "1/1"}))).should eq({404, "NoSuchPlanTaskException"})
        type.call(http.post("/v1/namespaces/shop/tables/none/plan", body: "{}")).should eq({404, "NoSuchTableException"})
        plan = JSON.parse(post.call("plan", "{}").body)
        task = plan["plan-tasks"][0].as_s
        post.call("tasks", {"plan-task" => task}.to_json).status_code.should eq(200)
        {task + "0", task.sub(/\/.*/, "/0"), task.sub(/\/.*/, "/-1"), task.sub(/\/.*/, "/99999999")}.each do |wrong|
          type.call(post.call("tasks", {"plan-task" => wrong}.to_json))[0].should eq(404)
        end
        http.delete("/v1/namespaces/shop/tables/orders/plan/#{plan["plan-id"]}").status_code.should eq(204)
        type.call(post.call("tasks", {"plan-task" => task}.to_json)).should eq({404, "NoSuchPlanTaskException"})
        {
          %({"snapshot-id": 1}), %({"start-snapshot-id": 1}), %({"select": ["none"]}), %({"filter": {"type": "eq", "term": "none", "value": 1}}),
          %({"filter": {"type": "sum"}}), %({"filter": {"type": "eq", "term": "id", "value": "x"}}), %({"stats-fields": ["none"]}), %([]), %(1),
        }.each { |body| {body, post.call("plan", body).status_code}.should eq({body, 400}) }
        http.close
      end
    end
  end

  it "stops at plans that are damaged, fail, or never end" do
    with_checked_pool do |pool|
      with_planning(pool) do |client, _, _|
        metadata = client.load_table(["shop"], "orders").metadata
        file = %("data-file": {"content": "data", "file-path": "a", "file-format": "parquet", "spec-id": 0, "partition": [1], "file-size-in-bytes": 1, "record-count": 1})
        {
          { %({"status": "failed", "error": {"message": "too big", "type": "X", "code": 400}}), /too big/ },
          { %({"status": "cancelled"}), /cancelled/ },
          { %({"status": "submitted"}), /did not name/ },
          { %({"status": "submitted", "plan-id": "1"}), /did not finish/ },
          { %({"plan-id": "1"}), /Missing hash key/ },
          { %([]), /scan plan/ },
          { %({"status": "completed", "plan-id": "1", "plan-tasks": ["a"]}), /repeated/ },
          { %({"status": "completed", "file-scan-tasks": [{#{file}, "delete-file-references": [0]}]}), /delete file 0 of 0/ },
          { %({"status": "completed", "file-scan-tasks": [{#{file.sub("[1]", "[1, 2]")}}]}), /partition values/ },
          { %({"status": "completed", "file-scan-tasks": [{#{file.sub(%("spec-id": 0), %("spec-id": 9))}}]}), /partition spec 9/ },
          { %({"status": "completed", "file-scan-tasks": [{#{file.sub(%("content": "data"), %("content": "equality-deletes"))}}]}), /among the data files/ },
        }.each do |(answer, message)|
          cancelled = 0
          server = HTTP::Server.new do |context|
            context.response.content_type = "application/json"
            case {context.request.method, context.request.path}
            when {"GET", "/v1/config"}
              context.response.print(%({"defaults": {"scan-planning-mode": "server", "rest-scan-planning.poll-timeout-ms": "20"}, "overrides": {}}))
            when {"GET", "/v1/namespaces/shop/tables/orders"}
              context.response.print(%({"metadata": #{metadata.to_json_string}}))
            when {"DELETE", "/v1/namespaces/shop/tables/orders/plan/1"}
              cancelled += 1
              context.response.status_code = 204
            else context.response.print(answer)
            end
          end
          address = server.bind_unused_port("127.0.0.1")
          spawn { server.listen }
          caller = Ice::RestClient.new("http://#{address}", retry_delay: 1.millisecond)
          expect_raises(Ice::CatalogError, message) { caller.plan_table_scan(["shop"], "orders") }
          cancelled.should eq(answer.includes?("plan-id") ? 1 : 0)
          server.close
        end
      end
    end
  end

  it "exchanges predicates as Iceberg expressions" do
    schema = Ice::IcebergSchema.from_arrow_schema(SCHEMA)
    dump = ->(pred : Pred) { Ice::Expressions.dump([Ice::Literals.normalize(pred, SCHEMA)], schema).try(&.to_json) }
    dump.call(Pred.eq("id", 5_i64)).should eq(%({"type":"eq","term":"id","value":5}))
    dump.call(Pred.gt("day", "2024-03-01")).should eq(%({"type":"gt","term":"day","value":"2024-03-01"}))
    dump.call(Pred.eq("id", 5_i64).and(Pred.is_null("city")).not).should eq(%({"type":"or","left":{"type":"not-eq","term":"id","value":5},"right":{"type":"not-null","term":"city"}}))
    dump.call(Pred.in_list("city", ["a", nil])).should eq(%({"type":"in","term":"city","values":["a"]}))
    dump.call(Pred.always_false).should eq("false")
    # What cannot be expressed must not exclude anything.
    dump.call(Pred.gt("id", 1.5).and(Pred.eq("id", 1_i64))).should eq(%({"type":"eq","term":"id","value":1}))
    dump.call(Pred.gt("id", 1.5).or(Pred.eq("id", 1_i64))).should be_nil
    dump.call(Pred.gt("id", 1.5).and(Pred.eq("id", 1_i64)).not).should be_nil

    expression(%({"type": "eq", "term": "id", "value": 5})).should eq("id = 5")
    expression(%({"type": "eq", "left": {"type": "reference", "id": 1}, "right": {"type": "literal", "value": 5, "data-type": "long"}})).should eq("id = 5")
    expression(%({"type": "not", "child": {"type": "lt", "term": "id", "value": 5}})).should eq("(id >= 5 OR id IS NULL)")
    expression(%({"type": "not-eq", "term": "id", "value": 5})).should eq("(id != 5 OR id IS NULL)")
    expression(%({"type": "not", "child": {"type": "not-eq", "term": "id", "value": 5}})).should eq("id = 5")
    expression(%({"type": "in", "child": {"type": "reference", "name": "id"}, "values": {"type": "literals", "values": [1, 2], "data-type": "long"}})).should eq("id IN (1, 2)")
    expression(%({"type": "starts-with", "term": "city", "value": "Kö"})).should eq(%[(city >= "Kö" AND city < "K÷")])
    expression(%({"type": "not-starts-with", "term": "city", "value": "a"})).should eq(%[((city < "a" OR city IS NULL) OR city >= "b")])
    expression(%({"type": "eq", "term": "ID", "value": 5}), case_sensitive: false).should eq("id = 5")
    expression(%({"type": "gt", "term": "day", "value": 19783})).should eq("day > 19783")
    expression(%({"type": "eq", "term": "_file", "value": "a"})).should eq("")
    expression("true").should eq("")
    times = Ice::IcebergSchema.from_arrow_schema(Arrow::Schema.new([
      Arrow::Field.new("us", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC")),
      Arrow::Field.new("ms", Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond)),
    ]))
    expression(%({"type": "lt", "term": "us", "value": 1704211200000001}), times).should eq("us < 1704211200000001")
    expression(%({"type": "lt", "term": "us", "value": "2024-01-02T16:00:00.000001+00:00"}), times).should eq("us < 1704211200000001")
    expression(%({"type": "lt", "term": "ms", "value": 1704211200001000}), times).should eq("ms < 1704211200001")
    # Rows with 1704211200001 match, but would not if the value was rounded.
    expression(%({"type": "lt", "term": "ms", "value": 1704211200001001}), times).should eq("")
    expression(%({"type": "lt", "term": "us", "value": "2024-01-02T16:00:00.0000011+00:00"}), times).should eq("")
    expression(%({"type": "false"})).should eq("FALSE")
    bucket = %({"type": "eq", "term": {"type": "transform", "transform": "bucket[4]", "term": "id"}, "value": 1})
    expression(%({"type": "and", "left": #{bucket}, "right": {"type": "is-null", "term": "city"}})).should eq("city IS NULL")
    expression(%({"type": "not", "child": {"type": "and", "left": #{bucket}, "right": {"type": "is-null", "term": "city"}}})).should eq("")
    expect_raises(Ice::Expressions::InexpressibleError) { expression(bucket, strict: true) }
    deep = %({"type": "not", "child": ) * 300 + "true" + "}" * 300
    expect_raises(ArgumentError, /too deeply/) { expression(deep) }
  end
end
