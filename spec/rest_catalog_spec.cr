require "./spec_helper"

describe "Arrow::Iceberg REST Catalog (RestClient + RestServer)" do
  it "supports OAuth2 client_credentials, automatic Bearer refresh, /v1/config prefix discovery, nested namespaces, CRUD, OCC 409 conflict, and Arrow scans" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      registry = ObjectStore::ObjectStoreRegistry.new
      registry.register("mem", store)

      rest_server = Arrow::Iceberg::RestServer.new(
        store: store,
        warehouse_uri: "mem://iceberg-wh",
        prefix: "prod_lake",
        oauth_clients: {"svc-writer" => "s3cr3t-pass"},
      )

      with_http_server(rest_server) do |base_url|
        # 1. Invalid credentials raise AuthError
        expect_raises(Arrow::Iceberg::AuthError) do
          Arrow::Iceberg::RestClient.new(
            base_url: base_url,
            oauth_credential: "svc-writer:wrong-pass",
            object_stores: registry,
          )
        end

        # 2. Valid OAuth2 client discovers prefix & warehouse via GET /v1/config
        client = Arrow::Iceberg::RestClient.new(
          base_url: base_url,
          warehouse: "mem://iceberg-wh",
          oauth_credential: "svc-writer:s3cr3t-pass",
          object_stores: registry,
        )
        client.prefix.should eq("prod_lake")
        client.warehouse.should eq("mem://iceberg-wh")
        client.catalog_config.not_nil!.prefix.should eq("prod_lake")
        first_token = client.current_oauth_token.not_nil!.access_token

        # 3. Namespace CRUD including nested namespace encoding (\x1F -> %1F)
        client.create_namespace(["analytics"], {"owner" => "data-eng"})
        client.create_namespace(["corp"], {"tier" => "prod"})
        client.create_namespace(["corp", "finance"], {"region" => "us-east"})

        client.list_namespaces.should eq([["analytics"], ["corp"]])
        client.list_namespaces(parent: ["corp"]).should eq([["corp", "finance"]])
        client.load_namespace_metadata(["corp", "finance"]).should eq({"region" => "us-east"})
        client.namespace_exists?(["corp", "finance"]).should be_true
        client.namespace_exists?(["missing"]).should be_false

        # 4. Automatic OAuth2 Bearer refresh after token revocation
        rest_server.revoke_all_tokens!
        client.load_namespace_metadata(["analytics"]).should eq({"owner" => "data-eng"})
        refreshed_token = client.current_oauth_token.not_nil!.access_token
        refreshed_token.should_not eq(first_token)

        # 5. Create table with Iceberg schema & partition spec
        orders_schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
        ])
        part_spec = Arrow::Iceberg::PartitionSpec.identity(orders_schema, ["region"])

        client.table_exists?(["analytics"], "orders").should be_false
        created = client.create_table(["analytics"], "orders", orders_schema, partition_spec: part_spec)
        created.metadata_location.should end_with("/metadata/v1.metadata.json")
        created.metadata.table_uuid.should_not be_empty
        client.table_exists?(["analytics"], "orders").should be_true
        client.list_tables(["analytics"]).should eq(["orders"])
        client.list_table_identifiers(["analytics"]).map(&.name).should eq(["orders"])

        # Uniform Arrow::Dataset::Catalog conformance
        ds_catalog : Arrow::Dataset::Catalog = client
        ds_catalog.list_namespaces.should eq([["analytics"], ["corp"]])
        ds_catalog.list_tables(["analytics"]).should eq(["orders"])
        ds_catalog.table_exists?(["analytics"], "orders").should be_true
        ds_catalog.open_table(["analytics"], "orders").schema.should eq(orders_schema)

        # 6. Append two batches via REST atomic OCC commit
        b1 = Arrow::RecordBatch.new(orders_schema, [
          Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
          Arrow::Utf8ViewArray.from_values(["us", "us"], pool: pool),
          Arrow::Float64Array.from_values([100.0, 250.0], pool: pool),
        ] of Arrow::ColumnArray)

        b2 = Arrow::RecordBatch.new(orders_schema, [
          Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
          Arrow::Utf8ViewArray.from_values(["eu", "eu"], pool: pool),
          Arrow::Float64Array.from_values([400.0, 150.0], pool: pool),
        ] of Arrow::ColumnArray)

        begin
          snap1_resp = client.append_batches(["analytics"], "orders", [b1], pool, partition_values: {"region" => "us"}, timestamp_ms: 1_700_000_001_000_i64)
          snap1_id = snap1_resp.metadata.current_snapshot_id.not_nil!
          snap1_resp.metadata_location.should end_with("/metadata/v2.metadata.json")

          snap2_resp = client.append_batches(["analytics"], "orders", [b2], pool, partition_values: {"region" => "eu"}, timestamp_ms: 1_700_000_002_000_i64)
          snap2_id = snap2_resp.metadata.current_snapshot_id.not_nil!
          snap2_id.should_not eq(snap1_id)
          snap2_resp.metadata_location.should end_with("/metadata/v3.metadata.json")

          # 7. OCC conflict: stale assert-ref-snapshot-id -> HTTP 409 -> ConflictError!
          ex = expect_raises(Arrow::Iceberg::ConflictError) do
            client.commit_table(
              ["analytics"],
              "orders",
              requirements: [
                Arrow::Iceberg::TableRequirement.assert_table_uuid(created.metadata.table_uuid),
                Arrow::Iceberg::TableRequirement.assert_ref_snapshot_id("main", snap1_id),
              ],
              updates: [
                Arrow::Iceberg::TableUpdate.set_properties({"stale" => "true"}),
              ],
            )
          end
          ex.status_code.should eq(409)

          # Wrong table UUID -> HTTP 409 -> ConflictError!
          expect_raises(Arrow::Iceberg::ConflictError) do
            client.commit_table(
              ["analytics"],
              "orders",
              requirements: [
                Arrow::Iceberg::TableRequirement.assert_table_uuid("00000000-0000-0000-0000-000000000000"),
              ],
              updates: [
                Arrow::Iceberg::TableUpdate.set_properties({"bad" => "uuid"}),
              ],
            )
          end

          # 8. Open live Arrow-native IcebergTable via RestClient#open_table and read batches!
          tbl = client.open_table(["analytics"], "orders")
          batches = tbl.read_batches(pool: pool)
          begin
            by_region = Hash(String, {Float64, Int64}).new { {0.0, 0_i64} }
            batches.each do |b|
              rcol = b["region"].as(Arrow::Utf8ViewArray)
              acol = b["amount"].as(Arrow::Float64Array)
              b.row_count.times do |i|
                r = rcol[i].not_nil!
                sum, cnt = by_region[r]
                by_region[r] = {sum + acol.raw_value(i), cnt + 1_i64}
              end
            end
            by_region["eu"].should eq({550.0, 2_i64})
            by_region["us"].should eq({350.0, 2_i64})
          ensure
            batches.each(&.release)
          end

          # Time-travel open_table pinned to snap1
          tbl_s1 = client.open_table(["analytics"], "orders", snapshot_id: snap1_id)
          s1_batches = tbl_s1.read_batches(pool: pool)
          begin
            s1_batches.sum(&.row_count).should eq(2)
          ensure
            s1_batches.each(&.release)
          end

          # 9. Rename table across namespaces & verify open_table on new name
          client.rename_table(["analytics"], "orders", ["corp", "finance"], "orders_v2")
          client.list_tables(["analytics"]).should be_empty
          client.table_exists?(["analytics"], "orders").should be_false
          client.table_exists?(["corp", "finance"], "orders_v2").should be_true
          client.list_tables(["corp", "finance"]).should eq(["orders_v2"])
          client.list_table_identifiers(["corp", "finance"]).map(&.name).should eq(["orders_v2"])

          renamed_tbl = client.open_table(["corp", "finance"], "orders_v2")
          renamed_tbl.snapshots.size.should eq(2)

          # 10. Drop non-empty namespace fails with 409, drop table then namespace succeeds
          expect_raises(Arrow::Iceberg::ConflictError) do
            client.drop_namespace(["corp", "finance"])
          end
          client.drop_table(["corp", "finance"], "orders_v2", purge_requested: true)
          client.table_exists?(["corp", "finance"], "orders_v2").should be_false
          client.drop_namespace(["corp", "finance"])
          client.namespace_exists?(["corp", "finance"]).should be_false

          # Verify Arrow::Dataset::Catalog#drop_table works through the uniform interface
          client.create_table(["analytics"], "temp_tbl", orders_schema)
          ds_catalog.table_exists?(["analytics"], "temp_tbl").should be_true
          ds_catalog.drop_table(["analytics"], "temp_tbl")
          ds_catalog.table_exists?(["analytics"], "temp_tbl").should be_false
        ensure
          b1.release
          b2.release
        end
      end
    end
  end

  it "handles schema evolution commits, error mapping (404/409), nested namespace encoding, and concurrent OCC commits" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      registry = ObjectStore::ObjectStoreRegistry.new
      registry.register("mem", store)

      # Unit separator namespace encoding round-trip
      encoded = Arrow::Iceberg::RestEncoding.encode_namespace(["org", "team a", "prod"])
      encoded.should contain("%1F")
      Arrow::Iceberg::RestEncoding.decode_namespace(encoded).should eq(["org", "team a", "prod"])

      rest_server = Arrow::Iceberg::RestServer.new(store: store, warehouse_uri: "mem://occ-wh")
      with_http_server(rest_server) do |base_url|
        client = Arrow::Iceberg::RestClient.new(base_url: base_url, object_stores: registry)
        client.create_namespace(["ns"])

        # Duplicate namespace -> AlreadyExistsError
        expect_raises(Arrow::Iceberg::AlreadyExistsError) do
          client.create_namespace(["ns"])
        end

        # Missing namespace / table -> NotFoundError
        expect_raises(Arrow::Iceberg::NotFoundError) do
          client.load_namespace_metadata(["missing_ns"])
        end
        expect_raises(Arrow::Iceberg::NotFoundError) do
          client.load_table(["ns"], "missing_tbl")
        end

        s0 = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        ])
        created = client.create_table(["ns"], "events", s0)

        # Schema evolution via commit_table (add-schema + set-current-schema)
        evolved_iceberg_schema = created.metadata.current_schema.add_column("note", Arrow::DataType.utf8_view, nullable: true)
        evolved_resp = client.commit_table(
          ["ns"],
          "events",
          requirements: [
            Arrow::Iceberg::TableRequirement.assert_table_uuid(created.metadata.table_uuid),
            Arrow::Iceberg::TableRequirement.assert_current_schema_id(0),
            Arrow::Iceberg::TableRequirement.assert_last_assigned_field_id(1),
          ],
          updates: [
            Arrow::Iceberg::TableUpdate.add_schema(evolved_iceberg_schema),
            Arrow::Iceberg::TableUpdate.set_current_schema(evolved_iceberg_schema.schema_id),
          ],
        )
        evolved_resp.metadata.current_schema_id.should eq(1)
        evolved_resp.metadata.last_column_id.should eq(2)

        # Stale assert-current-schema-id fails with 409 Conflict
        expect_raises(Arrow::Iceberg::ConflictError) do
          client.commit_table(
            ["ns"],
            "events",
            requirements: [
              Arrow::Iceberg::TableRequirement.assert_current_schema_id(0),
            ],
            updates: [
              Arrow::Iceberg::TableUpdate.set_properties({"k" => "v"}),
            ],
          )
        end

        # Concurrent OCC race: 4 writers all assert snapshot_id=nil; exactly 1 wins, 3 get ConflictError
        wins = Atomic(Int32).new(0)
        conflicts = Atomic(Int32).new(0)
        done = Channel(Nil).new(4)

        4.times do |i|
          spawn do
            begin
              snap = Arrow::Iceberg::IcebergSnapshot.new(
                snapshot_id: 1000_i64 + i,
                sequence_number: 1_i64,
                timestamp_ms: 1_700_000_000_000_i64 + i,
                manifest_list: "metadata/snap-#{1000 + i}-manifest-list.avro",
                summary: {"operation" => "append"},
                schema_id: 1,
              )
              client.commit_table(
                ["ns"],
                "events",
                requirements: [
                  Arrow::Iceberg::TableRequirement.assert_table_uuid(created.metadata.table_uuid),
                  Arrow::Iceberg::TableRequirement.assert_ref_snapshot_id("main", nil),
                ],
                updates: [
                  Arrow::Iceberg::TableUpdate.add_snapshot(snap),
                  Arrow::Iceberg::TableUpdate.set_snapshot_ref("main", snap.snapshot_id),
                ],
              )
              wins.add(1)
            rescue Arrow::Iceberg::ConflictError
              conflicts.add(1)
            ensure
              done.send(nil)
            end
          end
        end

        4.times { done.receive }
        wins.get.should eq(1)
        conflicts.get.should eq(3)

        # Concurrent RestClient#append_batches with OCC.retry: all 3 concurrent writers succeed!
        client.create_table(["ns"], "concurrent_appends", s0)
        append_done = Channel(Exception?).new(3)
        3.times do |i|
          spawn do
            begin
              b = Arrow::RecordBatch.new(s0, [
                Arrow::Int64Array.from_values([i.to_i64 + 1_i64], pool: pool),
              ] of Arrow::ColumnArray)
              begin
                client.append_batches(["ns"], "concurrent_appends", [b], pool: pool)
              ensure
                b.release
              end
              append_done.send(nil)
            rescue ex
              append_done.send(ex)
            end
          end
        end
        3.times do
          err = append_done.receive
          err.should be_nil
        end

        conc_tbl = client.open_table(["ns"], "concurrent_appends")
        conc_batches = conc_tbl.read_batches(pool: pool)
        begin
          ids = conc_batches.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.sort!
          ids.should eq([1_i64, 2_i64, 3_i64])
        ensure
          conc_batches.each(&.release)
        end
      end
    end
  end

  it "trusts the catalog for the current metadata and keeps refs and sort orders" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      registry = ObjectStore::ObjectStoreRegistry.new
      registry.register("mem", store)
      server = Arrow::Iceberg::RestServer.new(store: store, warehouse_uri: "mem://wh")
      with_http_server(server) do |base_url|
        client = Arrow::Iceberg::RestClient.new(base_url: base_url, object_stores: registry)
        client.create_namespace(["ns"])
        schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
        client.create_table(["ns"], "t", schema)
        batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64], pool: pool)] of Arrow::ColumnArray)
        snapshot = client.append_batches(["ns"], "t", [batch], pool).metadata.current_snapshot.not_nil!
        batch.release
        snapshot.manifest_list.should start_with("mem://wh/ns/t/metadata/")

        # Metadata that was never committed to the catalog, and a hint pointing at it.
        store.put("wh/ns/t/metadata/v7.metadata.json", "{}".to_slice)
        store.put("wh/ns/t/metadata/version-hint.text", "7".to_slice)
        client.open_table(["ns"], "t").snapshots.size.should eq(1)

        post = ->(updates : String) {
          HTTP::Client.post("#{base_url}/v1/namespaces/ns/tables/t", body: %({"requirements":[],"updates":[#{updates}]}))
        }
        post.call(%({"action":"set-snapshot-ref","ref-name":"v1","type":"tag","snapshot-id":#{snapshot.snapshot_id}})).status_code.should eq(200)
        order = %({"order-id":1,"fields":[{"transform":"identity","source-id":1,"direction":"asc","null-order":"nulls-first"}]})
        post.call(%({"action":"add-sort-order","sort-order":#{order}},{"action":"set-default-sort-order","sort-order-id":-1})).status_code.should eq(200)
        post.call(%({"action":"remove-snapshots","snapshot-ids":[#{snapshot.snapshot_id}]})).status_code.should eq(400)
        post.call(%({"action":"set-snapshot-ref","ref-name":"main","type":"branch","snapshot-id":5})).status_code.should eq(400)
        post.call(%({"action":"frobnicate"})).status_code.should eq(400)
        HTTP::Client.post("#{base_url}/v1/namespaces/ns/tables/t", body: %({"requirements":[{"type":"assert-frob"}],"updates":[]})).status_code.should eq(400)

        meta = client.load_table(["ns"], "t").metadata
        meta.refs["v1"]["type"].as_s.should eq("tag")
        meta.extra["default-sort-order-id"].as_i.should eq(1)
        meta.extra["sort-orders"].as_a.size.should eq(2)
      end
    end
  end
end
