require "file_utils"
require "./spec_helper"

describe Arrow::Iceberg do
  it "creates an Iceberg v2 table, appends partitioned data, and prunes files via partitions and min/max stats" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
      ])

      spec = Arrow::Iceberg::PartitionSpec.identity(schema, ["region"])
      table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/orders", schema, partition_spec: spec)

      table.metadata.format_version.should eq(2)
      table.metadata.metadata_version.should eq(1)
      store.exists?("warehouse/orders/metadata/v1.metadata.json").should be_true
      store.exists?("warehouse/orders/metadata/version-hint.text").should be_true
      String.new(store.get("warehouse/orders/metadata/version-hint.text")).should eq("1")
      table.snapshots.should be_empty
      table.active_files.should be_empty

      b_us = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["us", "us"], pool: pool),
        Arrow::Float64Array.from_values([10.0, 25.0], pool: pool),
      ] of Arrow::ColumnArray)

      b_eu = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["eu", "eu"], pool: pool),
        Arrow::Float64Array.from_values([200.0, 350.0], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        snap1 = table.append_snapshot([b_us], pool, partition_values: {"region" => "us"}, timestamp_ms: 1_700_000_001_000_i64)
        snap1.sequence_number.should eq(1_i64)
        snap1.parent_snapshot_id.should be_nil
        store.exists?("warehouse/orders/#{snap1.manifest_list}").should be_true
        snap1.manifest_list.ends_with?(".avro").should be_true
        raw_list = store.get("warehouse/orders/#{snap1.manifest_list}")
        Arrow::Iceberg::BoundsCodec.ocf?(raw_list).should be_true
        manifests = Arrow::Iceberg::ManifestList.parse(raw_list).manifests
        manifests.size.should eq(1)
        Arrow::Iceberg::BoundsCodec.ocf?(store.get("warehouse/orders/#{manifests[0].manifest_path}")).should be_true
        store.exists?("warehouse/orders/metadata/v2.metadata.json").should be_true
        String.new(store.get("warehouse/orders/metadata/version-hint.text")).should eq("2")

        snap2 = table.append_snapshot([b_eu], pool, partition_values: {"region" => "eu"}, timestamp_ms: 1_700_000_002_000_i64)
        snap2.sequence_number.should eq(2_i64)
        snap2.parent_snapshot_id.should eq(snap1.snapshot_id)
        store.exists?("warehouse/orders/metadata/v3.metadata.json").should be_true
        String.new(store.get("warehouse/orders/metadata/version-hint.text")).should eq("3")

        all_files = table.active_files
        all_files.size.should eq(2)
        all_files.map { |f| f.partition["region"] }.sort.should eq(["eu", "us"])

        # Verify column bounds were recorded using Iceberg field IDs (1=id, 2=region, 3=amount)
        us_file = all_files.find! { |f| f.partition["region"] == "us" }
        us_file.record_count.should eq(2_i64)
        us_file.lower_bounds[1].should eq("1")
        us_file.upper_bounds[1].should eq("2")
        us_file.lower_bounds[3].should eq("10.0")
        us_file.upper_bounds[3].should eq("25.0")

        # Partition pruning with Arrow::Parquet::RowGroupPredicate: region = 'us' skips the EU file
        us_only = table.active_files(predicates: [Arrow::Parquet::RowGroupPredicate.eq("region", "us")])
        us_only.size.should eq(1)
        us_only[0].partition["region"].should eq("us")

        # Partition pruning: region = 'ap' skips all files
        ap_only = table.active_files(predicates: [Arrow::Iceberg::FilePredicate.eq("region", "ap")])
        ap_only.should be_empty

        # Min/Max stats pruning: amount > 100.0 skips the US file (max 25.0)
        high_amt = table.active_files(predicates: [Arrow::Parquet::RowGroupPredicate.gt("amount", 100.0)])
        high_amt.size.should eq(1)
        high_amt[0].partition["region"].should eq("eu")

        # Min/Max stats pruning: id <= 2 skips the EU file (min 3)
        low_ids = table.active_files(predicates: [Arrow::Iceberg::FilePredicate.lte("id", 2_i64)])
        low_ids.size.should eq(1)
        low_ids[0].partition["region"].should eq("us")

        # Scan plan verifies pruned_files count and reads only the EU file
        plan = table.plan_scan(predicates: [Arrow::Parquet::RowGroupPredicate.eq("region", "eu")])
        plan.active_files.size.should eq(1)
        plan.pruned_files.should eq(1)
        batches = plan.read_batches(pool: pool)
        begin
          ids = batches.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.sort!
          ids.should eq([3_i64, 4_i64])
        ensure
          batches.each(&.release)
        end
      ensure
        b_us.release
        b_eu.release
      end
    end
  end

  it "supports snapshot time-travel (snapshot_id and as_of_timestamp_ms), ACID delete_files, and Arrow BatchStream scans" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
      ])

      spec = Arrow::Iceberg::PartitionSpec.identity(schema, ["region"])
      table = Arrow::Iceberg::IcebergTable.create(store, "lake/sales", schema, partition_spec: spec)

      b_us = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["us", "us"], pool: pool),
        Arrow::Float64Array.from_values([100.0, 150.0], pool: pool),
      ] of Arrow::ColumnArray)

      b_eu = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["eu", "eu"], pool: pool),
        Arrow::Float64Array.from_values([200.0, 250.0], pool: pool),
      ] of Arrow::ColumnArray)

      b_us2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([5_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["us"], pool: pool),
        Arrow::Float64Array.from_values([50.0], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        t1 = 1_700_000_010_000_i64
        t2 = 1_700_000_020_000_i64
        t3 = 1_700_000_030_000_i64
        t4 = 1_700_000_040_000_i64

        snap1 = table.append_snapshot([b_us], pool, partition_values: {"region" => "us"}, timestamp_ms: t1)
        snap2 = table.append_snapshot([b_eu], pool, partition_values: {"region" => "eu"}, timestamp_ms: t2)
        snap3 = table.append_snapshot([b_us2], pool, partition_values: {"region" => "us"}, timestamp_ms: t3)

        table.snapshots.size.should eq(3)
        table.snapshot(snapshot_id: snap1.snapshot_id).try(&.snapshot_id).should eq(snap1.snapshot_id)
        table.snapshot(as_of_timestamp_ms: t2 + 500_i64).try(&.snapshot_id).should eq(snap2.snapshot_id)
        table.snapshot(as_of_timestamp_ms: t1 - 1_i64).should be_nil

        # ACID delete of the EU file in snap4 (historical snapshots stay intact!)
        eu_file = table.active_files(snapshot_id: snap2.snapshot_id).find! { |f| f.partition["region"] == "eu" }
        snap4 = table.delete_files([eu_file.file_path], timestamp_ms: t4)
        snap4.summary["operation"].should eq("delete")
        snap4.summary["deleted-data-files"].should eq("1")
        table.active_files.size.should eq(2)
        table.active_files(snapshot_id: snap3.snapshot_id).size.should eq(3)

        # Latest (snap4): EU file deleted -> only US rows (1, 2, 5), total = 300.0
        latest = Arrow::Iceberg::IcebergTable.open(store, "lake/sales")
        res_latest = latest.read_batches(columns: ["id", "amount"], pool: pool)
        begin
          ids_latest = res_latest.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.sort!
          amts_latest = res_latest.flat_map { |b| b["amount"].as(Arrow::Float64Array).to_a.compact }
          ids_latest.should eq([1_i64, 2_i64, 5_i64])
          amts_latest.sum.should eq(300.0)
        ensure
          res_latest.each(&.release)
        end

        # Time-travel by snapshot_id (snap1): only rows 1, 2
        t_snap1 = Arrow::Iceberg::IcebergTable.open(store, "lake/sales", snapshot_id: snap1.snapshot_id)
        res_s1 = t_snap1.read_batches(columns: ["id"], pool: pool)
        begin
          ids_s1 = res_s1.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.sort!
          ids_s1.should eq([1_i64, 2_i64])
        ensure
          res_s1.each(&.release)
        end

        # Time-travel by as_of_timestamp_ms (t3): all 5 rows across US and EU
        t_asof3 = latest.as_of(t3 + 1_000_i64)
        res_t3 = t_asof3.read_batches(pool: pool)
        begin
          by_region = Hash(String, {Float64, Int64}).new { {0.0, 0_i64} }
          res_t3.each do |b|
            rcol = b["region"].as(Arrow::Utf8ViewArray)
            acol = b["amount"].as(Arrow::Float64Array)
            b.row_count.times do |i|
              r = rcol[i].not_nil!
              sum, cnt = by_region[r]
              by_region[r] = {sum + acol.raw_value(i), cnt + 1_i64}
            end
          end
          by_region["eu"].should eq({450.0, 2_i64})
          by_region["us"].should eq({300.0, 3_i64})
        ensure
          res_t3.each(&.release)
        end

        # Filtered + limit scan with partition pruning and early stream stop
        res_lim = t_asof3.read_batches(
          columns: ["id"],
          predicates: [Arrow::Iceberg::FilePredicate.eq("region", "us")],
          limit: 2_i64,
          pool: pool,
        )
        begin
          res_lim.sum(&.row_count).should eq(2)
        ensure
          res_lim.each(&.release)
        end
      ensure
        b_us.release
        b_eu.release
        b_us2.release
      end
    end
  end

  it "supports Iceberg v2 position-delete files and filters deleted rows cleanly with zero leaks" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: false),
      ])

      table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/pos_deletes", schema)
      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64, 40_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["a", "b", "c", "d"], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        s1 = table.append_snapshot([b1], pool, timestamp_ms: 1_700_000_001_000_i64)
        data_file = table.active_files.first

        # Delete row positions 1 (id=20) and 3 (id=40), passing unsorted duplicates to verify dedup/sort
        s2 = table.write_position_deletes({data_file.file_path => [3_i64, 1_i64, 3_i64, 1_i64]}, pool: pool, timestamp_ms: 1_700_000_002_000_i64)
        s2.summary["added-delete-files"].should eq("1")
        s2.summary["added-position-deletes"].should eq("2")
        table.active_delete_files.size.should eq(1)
        table.active_delete_files[0].position_deletes?.should be_true

        # Latest snapshot sees only rows 0 (id=10) and 2 (id=30)
        batches = table.read_batches(pool: pool)
        begin
          ids = [] of Int64
          names = [] of String
          batches.each do |b|
            sel = b.selection
            id_col = b["id"].as(Arrow::Int64Array)
            name_col = b["name"].as(Arrow::Utf8ViewArray)
            b.row_count.times do |i|
              phys = sel ? sel[i].to_i32 : i
              ids << id_col.raw_value(phys)
              names << String.new(name_col.raw_bytes(phys))
            end
          end
          ids.should eq([10_i64, 30_i64])
          names.should eq(["a", "c"])
        ensure
          batches.each(&.release)
        end

        # Time-travel to s1 still sees all 4 rows
        s1_batches = table.at_snapshot(s1.snapshot_id).read_batches(pool: pool)
        begin
          s1_batches.sum(&.row_count).should eq(4)
        ensure
          s1_batches.each(&.release)
        end
      ensure
        b1.release
      end
    end
  end

  it "supports Iceberg schema evolution across old and new Parquet data files with zero leaks" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema_v0 = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: false),
      ])

      table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/users", schema_v0)

      preview = table.metadata.current_schema.add_column("score", Arrow::DataType.float64, nullable: true)
      preview.schema_id.should eq(1)
      preview.field_by_name("id").not_nil!.id.should eq(1)
      preview.field_by_name("score").not_nil!.id.should eq(3)

      b0 = Arrow::RecordBatch.new(schema_v0, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["alice", "bob"], pool: pool),
      ] of Arrow::ColumnArray)

      schema_v1 = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("tier", Arrow::DataType.utf8_view, nullable: true),
      ])

      b1 = Arrow::RecordBatch.new(schema_v1, [
        Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["carol", "dave"], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["gold", nil], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        snap1 = table.append_snapshot([b0], pool, timestamp_ms: 1_700_000_100_000_i64)
        evolved_meta = table.evolve_schema(schema_v1)

        evolved_meta.current_schema_id.should eq(1)
        evolved_meta.schemas.size.should eq(2)
        evolved_meta.current_schema.field_by_name("id").not_nil!.id.should eq(1)
        evolved_meta.current_schema.field_by_name("name").not_nil!.id.should eq(2)
        evolved_meta.current_schema.field_by_name("tier").not_nil!.id.should eq(3)
        evolved_meta.last_column_id.should eq(3)

        table.append([b1], pool, timestamp_ms: 1_700_000_200_000_i64)

        # Read across both old file (missing `tier` -> NULL) and new file (has `tier`)
        res = table.read_batches(pool: pool)
        begin
          rows = [] of {Int64, String, String?}
          res.each do |b|
            id_c = b["id"].as(Arrow::Int64Array)
            name_c = b["name"].as(Arrow::Utf8ViewArray)
            tier_c = b["tier"].as(Arrow::Utf8ViewArray)
            b.row_count.times do |i|
              rows << {id_c.raw_value(i), name_c[i].not_nil!, tier_c[i]}
            end
          end
          rows.sort_by!(&.[0])
          rows.should eq([
            {1_i64, "alice", nil},
            {2_i64, "bob", nil},
            {3_i64, "carol", "gold"},
            {4_i64, "dave", nil},
          ])
        ensure
          res.each(&.release)
        end

        # Query selecting ONLY the newly evolved column (triggers null-only batch for old file)
        res_tier = table.read_batches(columns: ["tier"], pool: pool)
        begin
          all_tiers = res_tier.flat_map { |b| b["tier"].as(Arrow::Utf8ViewArray).to_a }
          all_tiers.size.should eq(4)
          all_tiers.count("gold").should eq(1)
          all_tiers.count(nil).should eq(3)
        ensure
          res_tier.each(&.release)
        end

        # Time-travel to pre-evolution snapshot retains original 2-column schema
        v0_tbl = table.at_snapshot(snap1.snapshot_id)
        v0_tbl.schema.column_names.should eq(["id", "name"])
      ensure
        b0.release
        b1.release
      end
    end
  end

  it "supports partition transforms (year, month, day, bucket[N], truncate[N]) and transform-aware pruning" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("event_day", Arrow::DataType.date32, nullable: false),
        Arrow::Field.new("tenant", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("user_id", Arrow::DataType.int64, nullable: false),
      ])

      spec = Arrow::Iceberg::PartitionSpec.from_schema(
        schema,
        [
          {"event_day", "day"},
          {"tenant", "truncate[3]"},
          {"user_id", "bucket[8]"},
        ]
      )
      spec.fields.map(&.transform).should eq(["day", "truncate[3]", "bucket[8]"])

      # Unit-check year/month/day/truncate/bucket transforms
      d_2025 = 20_160_i32 # 2025-03-13
      Arrow::Iceberg::PartitionTransform.apply("year", d_2025, Arrow::DataType.date32).should eq("2025")
      Arrow::Iceberg::PartitionTransform.apply("month", d_2025, Arrow::DataType.date32).should eq("2025-03")
      Arrow::Iceberg::PartitionTransform.apply("day", d_2025, Arrow::DataType.date32).should eq("2025-03-13")
      Arrow::Iceberg::PartitionTransform.apply("truncate[3]", "acme_corp", Arrow::DataType.utf8_view).should eq("acm")

      bucket_a = Arrow::Iceberg::PartitionTransform.apply("bucket[8]", 42_i64, Arrow::DataType.int64).not_nil!
      bucket_a.to_i.should be >= 0
      bucket_a.to_i.should be < 8

      table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/events", schema, partition_spec: spec)

      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int32Array.from_values([20_160_i32, 20_160_i32], pool: pool, data_type: Arrow::DataType.date32),
        Arrow::Utf8ViewArray.from_values(["acme_alpha", "acme_omega"], pool: pool),
        Arrow::Int64Array.from_values([42_i64, 42_i64], pool: pool),
      ] of Arrow::ColumnArray)

      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int32Array.from_values([20_200_i32], pool: pool, data_type: Arrow::DataType.date32),
        Arrow::Utf8ViewArray.from_values(["zeta_inc"], pool: pool),
        Arrow::Int64Array.from_values([99_i64], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        # Auto-derives partition values via transforms when partition_values is omitted!
        table.append([b1], pool, timestamp_ms: 1_700_000_001_000_i64)
        table.append([b2], pool, timestamp_ms: 1_700_000_002_000_i64)

        files = table.active_files
        files.size.should eq(2)
        f1 = files.find! { |f| f.partition["tenant_truncate_3"] == "acm" }
        f1.partition["event_day_day"].should eq("2025-03-13")
        f1.partition["user_id_bucket_8"].should eq(bucket_a)

        # Truncate transform pruning: tenant = 'acme_labs' keeps only "acm" partition
        pruned_t = table.active_files(predicates: [Arrow::Iceberg::FilePredicate.eq("tenant", "acme_labs")])
        pruned_t.size.should eq(1)
        pruned_t[0].partition["tenant_truncate_3"].should eq("acm")

        # Min/max stats pruning on top of matching truncate prefix: 'acme_zzz' > 'acme_omega' prunes f1 too
        pruned_both = table.active_files(predicates: [Arrow::Iceberg::FilePredicate.eq("tenant", "acme_zzz")])
        pruned_both.should be_empty

        # Day transform pruning: event_day = 2025-03-13 keeps only f1
        pruned_d = table.active_files(predicates: [Arrow::Iceberg::FilePredicate.eq("event_day", d_2025)])
        pruned_d.size.should eq(1)
        pruned_d[0].file_path.should eq(f1.file_path)

        # Bucket transform pruning: user_id = 42 keeps only f1
        pruned_b = table.active_files(predicates: [Arrow::Iceberg::FilePredicate.eq("user_id", 42_i64)])
        pruned_b.size.should eq(1)
        pruned_b[0].file_path.should eq(f1.file_path)

        # Verify metadata discovery works even if version-hint.text is deleted
        store.delete("warehouse/events/metadata/version-hint.text")
        reopened = Arrow::Iceberg::IcebergTable.open(store, "warehouse/events")
        reopened.metadata.metadata_version.should eq(3)
        reopened.active_files.size.should eq(2)
      ensure
        b1.release
        b2.release
      end
    end
  end

  it "supports add_column and ScanPlan#describe output" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("price", Arrow::DataType.float64, nullable: false),
      ])

      table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/items", schema)

      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Float64Array.from_values([10.0, 20.0], pool: pool),
      ] of Arrow::ColumnArray)

      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
        Arrow::Float64Array.from_values([100.0, 200.0], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        table.append([b1], pool, timestamp_ms: 1_700_000_001_000_i64)
        table.append([b2], pool, timestamp_ms: 1_700_000_002_000_i64)

        pred = Arrow::Parquet::RowGroupPredicate.gt("price", 50.0)
        kept = table.active_files(predicates: [pred])
        kept.size.should eq(1)
        kept[0].lower_bounds[2].should eq("100.0")

        plan = table.plan_scan(projection: [0], predicates: [pred], limit: 5_i64)
        desc = plan.describe
        desc.should contain("IcebergScan:")
        desc.should contain("files=1")
        desc.should contain("pruned_files=1")
        desc.should contain("projection=[id]")
        desc.should contain("limit=5")

        meta = table.add_column("sku", Arrow::DataType.utf8_view, nullable: true, doc: "Stock keeping unit")
        meta.current_schema.field_by_name("sku").not_nil!.id.should eq(3)
        meta.current_schema.field_by_name("sku").not_nil!.doc.should eq("Stock keeping unit")
        table.schema.column_names.should eq(["id", "price", "sku"])
      ensure
        b1.release
        b2.release
      end
    end
  end

  it "writes Iceberg v2 Avro OCF manifests via Arrow::Avro, name-mapping metadata, delete manifest rewrites, and retains JSON fallback" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: true),
      ])

      table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/spec_check", schema)
      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["a", nil], pool: pool),
      ] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([3_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["c"], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        s1 = table.append_snapshot([b1], pool, timestamp_ms: 1_700_000_001_000_i64)
        f1 = table.active_files(snapshot_id: s1.snapshot_id).first.file_path
        s2 = table.append_snapshot([b2], pool, timestamp_ms: 1_700_000_002_000_i64)
        s3 = table.delete_files([f1], timestamp_ms: 1_700_000_003_000_i64)

        # Verify v2 metadata JSON includes required sort-orders, refs, and schema.name-mapping.default
        meta_json = JSON.parse(String.new(store.get("warehouse/spec_check/metadata/v4.metadata.json")))
        meta_json["default-sort-order-id"].as_i.should eq(0)
        meta_json["sort-orders"].as_a.size.should eq(1)
        meta_json["refs"]["main"]["snapshot-id"].as_i64.should eq(s3.snapshot_id)
        nm_raw = meta_json["properties"]["schema.name-mapping.default"].as_s
        nm = JSON.parse(nm_raw).as_a
        nm.size.should eq(2)
        nm[0]["field-id"].as_i.should eq(1)
        nm[0]["names"].as_a.map(&.as_s).should eq(["id"])

        # Verify delete_files rewrote manifest in-place so no manifest in s3 keeps f1 as Added/Existing
        s3_mlist = Arrow::Iceberg::ManifestList.parse(store.get("warehouse/spec_check/#{s3.manifest_list}"))
        live_in_s3 = [] of String
        s3_mlist.manifests.each do |mf|
          entries = Arrow::Iceberg::ManifestFile.parse_entries(store.get("warehouse/spec_check/#{mf.manifest_path}"), table.iceberg_schema)
          entries.each do |e|
            live_in_s3 << e.data_file.file_path unless e.status.deleted?
          end
        end
        live_in_s3.size.should eq(1)
        live_in_s3.includes?(f1).should be_false

        # Historical snapshot s2 still sees both files (time-travel preserved)
        table.active_files(snapshot_id: s2.snapshot_id).size.should eq(2)

        # Backward compatibility: legacy JSON manifest & manifest list still parse cleanly
        legacy_df = Arrow::Iceberg::DataFile.new("data/legacy.parquet", 5_i64, 100_i64)
        legacy_entry = Arrow::Iceberg::ManifestEntry.new(Arrow::Iceberg::ManifestEntryStatus::Added, 1_i64, legacy_df, 1_i64)
        legacy_mf, legacy_json = Arrow::Iceberg::ManifestFile.build("metadata/legacy.json", 0, 1_i64, 1_i64, [legacy_entry])
        parsed_entries = Arrow::Iceberg::ManifestFile.parse_entries(legacy_json.to_slice)
        parsed_entries.size.should eq(1)
        parsed_entries[0].data_file.file_path.should eq("data/legacy.parquet")

        legacy_list_json = Arrow::Iceberg::ManifestList.new([legacy_mf]).to_json_string
        parsed_list = Arrow::Iceberg::ManifestList.parse(legacy_list_json.to_slice)
        parsed_list.manifests.size.should eq(1)
      ensure
        b1.release
        b2.release
      end
    end
  end

  it "round-trips Iceberg v2 Appendix D binary column bounds and Avro OCF codecs (Null, Deflate, Snappy)" do
    [
      {"boolean", "true"},
      {"boolean", "false"},
      {"int", "-12345"},
      {"date", "20160"},
      {"long", "9876543210"},
      {"timestamp", "1700000000000000"},
      {"timestamptz", "1700000000000000"},
      {"float", "1.5"},
      {"double", "42.25"},
      {"string", "hello"},
      {"binary", "raw-bytes"},
    ].each do |(itype, val)|
      enc = Arrow::Iceberg::BoundsCodec.encode_bound(val, itype).not_nil!
      Arrow::Iceberg::BoundsCodec.decode_bound(enc, itype).should eq(val)
    end

    Arrow::Iceberg::BoundsCodec.encode_bound("x", "unknown").should be_nil
    Arrow::Iceberg::BoundsCodec.decode_bound(Bytes[1_u8], "int").should be_nil
    Arrow::Iceberg::BoundsCodec.decode_bound(Bytes[1_u8], "long").should be_nil
    Arrow::Iceberg::BoundsCodec.decode_bound(Bytes.empty, "boolean").should be_nil
    Arrow::Iceberg::BoundsCodec.decode_bound(Bytes[1_u8], "unknown").should be_nil

    # Round-trip Avro manifest & manifest list across all 3 Arrow::Avro OCF codecs
    schema = Arrow::Iceberg::IcebergSchema.from_arrow_schema(Arrow::Schema.new([
      Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
    ]))
    ps = Arrow::Iceberg::PartitionSpec.unpartitioned
    df = Arrow::Iceberg::DataFile.new("data/f.parquet", 10_i64, 512_i64, lower_bounds: {1 => "1"}, upper_bounds: {1 => "10"})
    entry = Arrow::Iceberg::ManifestEntry.new(Arrow::Iceberg::ManifestEntryStatus::Added, 1_i64, df, 1_i64)

    [Arrow::Avro::OcfCodec::Null, Arrow::Avro::OcfCodec::Deflate, Arrow::Avro::OcfCodec::Snappy].each do |codec|
      mf, manifest_bytes = Arrow::Iceberg::ManifestFile.build_avro("metadata/m.avro", schema, ps, 1_i64, 1_i64, [entry], codec: codec)
      Arrow::Iceberg::BoundsCodec.ocf?(manifest_bytes).should be_true
      entries = Arrow::Iceberg::ManifestFile.parse_entries(manifest_bytes, schema)
      entries.size.should eq(1)
      entries[0].data_file.lower_bounds[1].should eq("1")
      entries[0].data_file.upper_bounds[1].should eq("10")

      mlist_bytes = Arrow::Iceberg::ManifestList.new([mf]).to_avro_ocf(snapshot_id: 1_i64, sequence_number: 1_i64, codec: codec)
      parsed_list = Arrow::Iceberg::ManifestList.parse(mlist_bytes)
      parsed_list.manifests.size.should eq(1)
      parsed_list.manifests[0].manifest_path.should eq("metadata/m.avro")
    end
  end

  it "round-trips IcebergSchema across all Arrow data types, identifier_field_ids, and rejects duplicate/unsupported types" do
    a_schema = Arrow::Schema.new([
      Arrow::Field.new("b", Arrow::DataType.boolean, nullable: false),
      Arrow::Field.new("i8", Arrow::DataType.int8, nullable: true),
      Arrow::Field.new("i16", Arrow::DataType.int16, nullable: false),
      Arrow::Field.new("i32", Arrow::DataType.int32, nullable: true),
      Arrow::Field.new("i64", Arrow::DataType.int64, nullable: false, metadata: {"doc" => "pk"}),
      Arrow::Field.new("u8", Arrow::DataType.uint8, nullable: true),
      Arrow::Field.new("u16", Arrow::DataType.uint16, nullable: true),
      Arrow::Field.new("u32", Arrow::DataType.uint32, nullable: true),
      Arrow::Field.new("u64", Arrow::DataType.uint64, nullable: true),
      Arrow::Field.new("f32", Arrow::DataType.float32, nullable: true),
      Arrow::Field.new("f64", Arrow::DataType.float64, nullable: false),
      Arrow::Field.new("s", Arrow::DataType.utf8_view, nullable: true),
      Arrow::Field.new("bin", Arrow::DataType.binary_view, nullable: true),
      Arrow::Field.new("d", Arrow::DataType.date32, nullable: false),
      Arrow::Field.new("ts_utc", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC"), nullable: true),
      Arrow::Field.new("ts_ntz", Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, nil), nullable: true),
      Arrow::Field.new("dur", Arrow::DataType.duration(Arrow::TimeUnit::Second), nullable: true),
    ])

    ischema = Arrow::Iceberg::IcebergSchema.from_arrow_schema(a_schema, schema_id: 2)
    with_ids = Arrow::Iceberg::IcebergSchema.new(ischema.schema_id, ischema.fields, [5])
    rt = Arrow::Iceberg::IcebergSchema.from_json_any(JSON.parse(with_ids.to_json_string))
    rt.should eq(with_ids)
    rt.identifier_field_ids.should eq([5])
    rt.field_by_id(5).not_nil!.doc.should eq("pk")

    restored_a = rt.to_arrow_schema
    a_schema.fields.each_with_index do |orig, idx|
      restored_a[idx].name.should eq(orig.name)
      restored_a[idx].data_type.should eq(orig.data_type)
      restored_a[idx].nullable?.should eq(orig.nullable?)
    end

    expect_raises(Arrow::SchemaError, /already exists/) do
      rt.add_column("i64", Arrow::DataType.int64)
    end

    bad_field = Arrow::Iceberg::IcebergField.new(99, "x", false, "polygon")
    expect_raises(Arrow::UnsupportedError) { bad_field.to_arrow_type }
  end

  it "validates PartitionTransform specs, evaluates void/date/timestamp/bucket/truncate transforms, and round-trips PartitionSpec JSON" do
    Arrow::Iceberg::PartitionTransform.monotonic?("identity").should be_true
    Arrow::Iceberg::PartitionTransform.monotonic?("year").should be_true
    Arrow::Iceberg::PartitionTransform.monotonic?("month").should be_true
    Arrow::Iceberg::PartitionTransform.monotonic?("day").should be_true
    Arrow::Iceberg::PartitionTransform.monotonic?("truncate[4]").should be_true
    Arrow::Iceberg::PartitionTransform.monotonic?("bucket[8]").should be_false
    Arrow::Iceberg::PartitionTransform.monotonic?("void").should be_false

    expect_raises(ArgumentError) { Arrow::Iceberg::PartitionTransform.validate!("bucket[0]") }
    expect_raises(ArgumentError) { Arrow::Iceberg::PartitionTransform.validate!("truncate[0]") }
    expect_raises(ArgumentError) { Arrow::Iceberg::PartitionTransform.validate!("quarter") }

    # Null scalar and void transform return nil
    Arrow::Iceberg::PartitionTransform.apply("identity", nil, Arrow::DataType.int64).should be_nil
    Arrow::Iceberg::PartitionTransform.apply("void", 42_i64, Arrow::DataType.int64).should be_nil

    # Timestamp transforms across time units (2025-03-13T00:00:00Z = 1_741_824_000s)
    epoch_s = 1_741_824_000_i64
    [
      {Arrow::TimeUnit::Second, epoch_s},
      {Arrow::TimeUnit::Millisecond, epoch_s * 1_000_i64},
      {Arrow::TimeUnit::Microsecond, epoch_s * 1_000_000_i64},
      {Arrow::TimeUnit::Nanosecond, epoch_s * 1_000_000_000_i64},
    ].each do |(unit, raw)|
      dt = Arrow::DataType.timestamp(unit, "UTC")
      Arrow::Iceberg::PartitionTransform.apply("year", raw, dt).should eq("2025")
      Arrow::Iceberg::PartitionTransform.apply("month", raw, dt).should eq("2025-03")
      Arrow::Iceberg::PartitionTransform.apply("day", raw, dt).should eq("2025-03-13")
    end

    # Signed (including negative) & unsigned integer truncate[10]
    Arrow::Iceberg::PartitionTransform.apply("truncate[10]", 27_i64, Arrow::DataType.int64).should eq("20")
    Arrow::Iceberg::PartitionTransform.apply("truncate[10]", -1_i64, Arrow::DataType.int64).should eq("-10")
    Arrow::Iceberg::PartitionTransform.apply("truncate[10]", 27_u64, Arrow::DataType.uint64).should eq("20")
    Arrow::Iceberg::PartitionTransform.apply("truncate[5]", "hi", Arrow::DataType.utf8_view).should eq("hi")

    # Deterministic MurmurHash3 bucket[16] for int, string, bool
    b_str1 = Arrow::Iceberg::PartitionTransform.apply("bucket[16]", "alpha-key", Arrow::DataType.utf8_view).not_nil!
    b_str2 = Arrow::Iceberg::PartitionTransform.apply("bucket[16]", "alpha-key", Arrow::DataType.utf8_view).not_nil!
    b_str1.should eq(b_str2)
    b_bool = Arrow::Iceberg::PartitionTransform.apply("bucket[16]", true, Arrow::DataType.boolean).not_nil!
    (0...16).includes?(b_bool.to_i).should be_true

    # PartitionSpec JSON round-trip & missing source column error
    schema = Arrow::Schema.new([
      Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
    ])
    ps = Arrow::Iceberg::PartitionSpec.from_schema(schema, [{"k", "truncate[100]"}], spec_id: 3)
    ps.unpartitioned?.should be_false
    ps.max_field_id.should eq(1000)
    json_ps = JSON.build { |j| ps.to_json(j) }
    Arrow::Iceberg::PartitionSpec.from_json_any(JSON.parse(json_ps)).should eq(ps)

    expect_raises(Arrow::SchemaError, /not found/) do
      Arrow::Iceberg::PartitionSpec.from_schema(schema, [{"missing_col", "identity"}])
    end
  end

  it "collects min/max/null stats across all columnar types, NaN floats, and SelectionVector batches" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([
        Arrow::Field.new("i8", Arrow::DataType.int8, nullable: true),
        Arrow::Field.new("i32", Arrow::DataType.int32, nullable: true),
        Arrow::Field.new("u32", Arrow::DataType.uint32, nullable: true),
        Arrow::Field.new("f64", Arrow::DataType.float64, nullable: true),
        Arrow::Field.new("flag", Arrow::DataType.boolean, nullable: true),
        Arrow::Field.new("txt", Arrow::DataType.utf8_view, nullable: true),
      ])
      ischema = Arrow::Iceberg::IcebergSchema.from_arrow_schema(schema)

      raw = Arrow::RecordBatch.new(schema, [
        Arrow::Int8Array.from_nullable([-100_i8, 5_i8, nil, 100_i8], pool: pool),
        Arrow::Int32Array.from_nullable([1_i32, 20_i32, 30_i32, 400_i32], pool: pool),
        Arrow::UInt32Array.from_nullable([999_u32, 10_u32, 50_u32, 1_u32], pool: pool),
        Arrow::Float64Array.from_nullable([Float64::NAN, 1.5, nil, 9.5], pool: pool),
        Arrow::BooleanArray.from_nullable([true, false, nil, true], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["aaa", "zeta-outline-string-value", nil, "mid"], pool: pool),
      ] of Arrow::ColumnArray)

      # Select rows [0, 1, 2] so row 3 (i8=100, i32=400, u32=1, f64=9.5) is excluded!
      sel = Arrow::SelectionVector.from_indices([0_u32, 1_u32, 2_u32], pool: pool)
      filtered = raw.with_selection(sel)
      sel.release
      raw.release

      begin
        stats = Arrow::Iceberg::StatsCollector.collect([filtered], ischema)
        stats.record_count.should eq(3_i64)
        stats.lower_bounds[1].should eq("-100")
        stats.upper_bounds[1].should eq("5")
        stats.null_value_counts[1].should eq(1_i64)
        stats.lower_bounds[2].should eq("1")
        stats.upper_bounds[2].should eq("30")
        stats.lower_bounds[3].should eq("10")
        stats.upper_bounds[3].should eq("999")
        stats.lower_bounds[4].should eq("1.5")
        stats.upper_bounds[4].should eq("1.5")
        stats.null_value_counts[4].should eq(1_i64)
        stats.lower_bounds[5].should eq("false")
        stats.upper_bounds[5].should eq("true")
        stats.null_value_counts[5].should eq(1_i64)
        stats.lower_bounds[6].should eq("aaa")
        stats.upper_bounds[6].should eq("zeta-outline-string-value")
        stats.null_value_counts[6].should eq(1_i64)
      ensure
        filtered.release
      end
    end
  end

  it "prunes DataFiles accurately across identity, numeric truncate, bucket, all-null, neq, IN, AND, OR, and null predicates" do
    schema = Arrow::Schema.new([
      Arrow::Field.new("bucket_id", Arrow::DataType.int64, nullable: false),
      Arrow::Field.new("grp", Arrow::DataType.int64, nullable: false),
      Arrow::Field.new("flag", Arrow::DataType.boolean, nullable: false),
      Arrow::Field.new("all_null", Arrow::DataType.utf8_view, nullable: true),
      Arrow::Field.new("const_col", Arrow::DataType.int64, nullable: false),
    ])
    ischema = Arrow::Iceberg::IcebergSchema.from_arrow_schema(schema)
    ps = Arrow::Iceberg::PartitionSpec.from_schema(ischema, [
      {"bucket_id", "bucket[8]"},
      {"grp", "truncate[10]"},
      {"flag", "identity"},
    ])

    b_for_5 = Arrow::Iceberg::PartitionTransform.apply("bucket[8]", 5_i64, Arrow::DataType.int64).not_nil!
    df = Arrow::Iceberg::DataFile.new(
      file_path: "data/p.parquet",
      record_count: 10_i64,
      file_size_in_bytes: 512_i64,
      partition: {
        "bucket_id_bucket_8" => b_for_5,
        "grp_truncate_10"    => "20",
        "flag"               => "true",
      },
      lower_bounds: {5 => "7"},
      upper_bounds: {5 => "7"},
      null_value_counts: {4 => 10_i64},
    )

    # Numeric truncate[10] monotonic range pruning (grp = 20..29)
    Arrow::Iceberg::FilePruner.can_prune?(df, ischema, ps, [Arrow::Iceberg::FilePredicate.lt("grp", 15_i64)]).should be_true
    Arrow::Iceberg::FilePruner.can_prune?(df, ischema, ps, [Arrow::Iceberg::FilePredicate.gt("grp", 35_i64)]).should be_true
    Arrow::Iceberg::FilePruner.can_prune?(df, ischema, ps, [Arrow::Iceberg::FilePredicate.eq("grp", 25_i64)]).should be_false

    # Bucket partition does NOT prune on range predicates (<, >), only on =
    Arrow::Iceberg::FilePruner.can_prune?(df, ischema, ps, [Arrow::Iceberg::FilePredicate.gt("bucket_id", 999_i64)]).should be_false

    # Identity boolean partition pruning
    Arrow::Iceberg::FilePruner.can_prune?(df, ischema, ps, [Arrow::Iceberg::FilePredicate.eq("flag", false)]).should be_true
    Arrow::Iceberg::FilePruner.can_prune?(df, ischema, ps, [Arrow::Iceberg::FilePredicate.eq("flag", true)]).should be_false

    # All-null column pruning
    Arrow::Iceberg::FilePruner.can_prune?(df, ischema, ps, [Arrow::Iceberg::FilePredicate.eq("all_null", "anything")]).should be_true

    # Constant min==max!=val pruning on !=
    Arrow::Iceberg::FilePruner.can_prune?(df, ischema, ps, [Arrow::Iceberg::FilePredicate.neq("const_col", 7_i64)]).should be_true
    Arrow::Iceberg::FilePruner.can_prune?(df, ischema, ps, [Arrow::Iceberg::FilePredicate.neq("const_col", 8_i64)]).should be_false

    # IN list pruning
    Arrow::Iceberg::FilePruner.can_prune?(df, ischema, ps, [Arrow::Iceberg::FilePredicate.in_list("const_col", [1_i64, 2_i64] of Arrow::Iceberg::ScalarValue)]).should be_true
    Arrow::Iceberg::FilePruner.can_prune?(df, ischema, ps, [Arrow::Iceberg::FilePredicate.in_list("const_col", [1_i64, 7_i64] of Arrow::Iceberg::ScalarValue)]).should be_false

    # AND conjunction prunes if either side prunes
    conj = Arrow::Iceberg::FilePredicate.eq("flag", true).and(Arrow::Iceberg::FilePredicate.gt("const_col", 10_i64))
    Arrow::Iceberg::FilePruner.can_prune?(df, ischema, ps, [conj]).should be_true

    # OR disjunction prunes only when BOTH sides prune
    disj_prune = Arrow::Iceberg::FilePredicate.eq("flag", false).or(Arrow::Iceberg::FilePredicate.gt("const_col", 10_i64))
    Arrow::Iceberg::FilePruner.can_prune?(df, ischema, ps, [disj_prune]).should be_true
    disj_keep = Arrow::Iceberg::FilePredicate.eq("flag", true).or(Arrow::Iceberg::FilePredicate.gt("const_col", 10_i64))
    Arrow::Iceberg::FilePruner.can_prune?(df, ischema, ps, [disj_keep]).should be_false

    # Null literal comparison never prunes
    null_cmp = Arrow::Iceberg::FilePredicate.eq("const_col", nil)
    Arrow::Iceberg::FilePruner.can_prune?(df, ischema, ps, [null_cmp]).should be_false
  end

  it "round-trips Avro OCF manifests with typed partition fields and rejects unsupported TableMetadata format versions" do
    schema = Arrow::Schema.new([
      Arrow::Field.new("p_bool", Arrow::DataType.boolean, nullable: true),
      Arrow::Field.new("p_int", Arrow::DataType.int32, nullable: true),
      Arrow::Field.new("p_long", Arrow::DataType.int64, nullable: true),
      Arrow::Field.new("p_flt", Arrow::DataType.float32, nullable: true),
      Arrow::Field.new("p_dbl", Arrow::DataType.float64, nullable: true),
      Arrow::Field.new("p_str", Arrow::DataType.utf8_view, nullable: true),
    ])
    ischema = Arrow::Iceberg::IcebergSchema.from_arrow_schema(schema)
    ps = Arrow::Iceberg::PartitionSpec.identity(ischema, ["p_bool", "p_int", "p_long", "p_flt", "p_dbl", "p_str"])

    df = Arrow::Iceberg::DataFile.new(
      file_path: "data/typed.parquet",
      record_count: 5_i64,
      file_size_in_bytes: 2048_i64,
      partition: {
        "p_bool" => "true",
        "p_int"  => "42",
        "p_long" => "9000000000",
        "p_flt"  => "1.5",
        "p_dbl"  => "3.25",
      },
      lower_bounds: {2 => "10", 6 => "a"},
      upper_bounds: {2 => "50", 6 => "z"},
      null_value_counts: {6 => 2_i64},
    )
    entry = Arrow::Iceberg::ManifestEntry.new(Arrow::Iceberg::ManifestEntryStatus::Added, 100_i64, df, 1_i64)
    mf, avro_bytes = Arrow::Iceberg::ManifestFile.build_avro(
      "metadata/snap-100-m0.avro",
      ischema,
      ps,
      1_i64,
      100_i64,
      [entry],
    )
    mf.added_files_count.should eq(1)
    mf.added_rows_count.should eq(5_i64)

    decoded = Arrow::Iceberg::ManifestFile.parse_entries(avro_bytes, ischema)
    decoded.size.should eq(1)
    ddf = decoded[0].data_file
    ddf.partition["p_bool"].should eq("true")
    ddf.partition["p_int"].should eq("42")
    ddf.partition["p_long"].should eq("9000000000")
    ddf.partition["p_flt"].should eq("1.5")
    ddf.partition["p_dbl"].should eq("3.25")
    ddf.partition.has_key?("p_str").should be_false
    ddf.lower_bounds[2].should eq("10")
    ddf.upper_bounds[6].should eq("z")
    ddf.null_value_counts[6].should eq(2_i64)

    mlist_bytes = Arrow::Iceberg::ManifestList.new([mf]).to_avro_ocf(snapshot_id: 100_i64, sequence_number: 1_i64)
    rt_list = Arrow::Iceberg::ManifestList.parse(mlist_bytes)
    rt_list.manifests.size.should eq(1)
    rt_list.manifests[0].manifest_path.should eq("metadata/snap-100-m0.avro")

    # Reject format versions this library does not know.
    {0, 4}.each do |version|
      json = %({"format-version":#{version},"table-uuid":"u","location":"loc","schemas":[]})
      expect_raises(Arrow::Error, /Unsupported Iceberg format-version #{version}/) do
        Arrow::Iceberg::IcebergTableMetadata.from_json_string(json)
      end
    end
  end

  it "tracks renamed column histories in schema.name-mapping.default and supports dropping columns via evolve_schema" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      s0 = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("legacy_col", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
      ])
      table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/evolve_drop", s0)

      b0 = Arrow::RecordBatch.new(s0, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["old1", "old2"], pool: pool),
        Arrow::Float64Array.from_values([10.0, 20.0], pool: pool),
      ] of Arrow::ColumnArray)

      s1 = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
      ])
      b1 = Arrow::RecordBatch.new(s1, [
        Arrow::Int64Array.from_values([3_i64], pool: pool),
        Arrow::Float64Array.from_values([30.0], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        table.append([b0], pool, timestamp_ms: 1_700_000_001_000_i64)
        evolved = table.evolve_schema(s1)
        evolved.current_schema.field_by_name("id").not_nil!.id.should eq(1)
        evolved.current_schema.field_by_name("amount").not_nil!.id.should eq(3)
        evolved.current_schema.field_by_name("legacy_col").should be_nil
        table.append([b1], pool, timestamp_ms: 1_700_000_002_000_i64)

        res = table.read_batches(columns: ["id", "amount"], pool: pool)
        begin
          rows = [] of {Int64, Float64}
          res.each do |b|
            id_c = b["id"].as(Arrow::Int64Array)
            am_c = b["amount"].as(Arrow::Float64Array)
            b.row_count.times { |i| rows << {id_c.raw_value(i), am_c.raw_value(i)} }
          end
          rows.sort_by!(&.[0])
          rows.should eq([{1_i64, 10.0}, {2_i64, 20.0}, {3_i64, 30.0}])
        ensure
          res.each(&.release)
        end
      ensure
        b0.release
        b1.release
      end

      # Verify TableMetadata name-mapping preserves both old & renamed names for the same field-id
      is0 = Arrow::Iceberg::IcebergSchema.new(0, [
        Arrow::Iceberg::IcebergField.new(1, "user_name", true, "string"),
      ])
      is1 = Arrow::Iceberg::IcebergSchema.new(1, [
        Arrow::Iceberg::IcebergField.new(1, "full_name", true, "string"),
      ])
      tm = Arrow::Iceberg::IcebergTableMetadata.new("uuid-1", "warehouse/renamed", [is0, is1], current_schema_id: 1)
      parsed = JSON.parse(tm.to_json_string)
      nm = JSON.parse(parsed["properties"]["schema.name-mapping.default"].as_s).as_a
      nm.size.should eq(1)
      nm[0]["field-id"].as_i.should eq(1)
      nm[0]["names"].as_a.map(&.as_s).should eq(["user_name", "full_name"])
    end
  end

  it "synthesizes typed NULL columns across all primitive/date/timestamp/boolean/utf8/binary types for pre-evolution Parquet files" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      s0 = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      ])
      table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/null_synth", s0)

      b0 = Arrow::RecordBatch.new(s0, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
      ] of Arrow::ColumnArray)

      s1 = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("c_bool", Arrow::DataType.boolean, nullable: true),
        Arrow::Field.new("c_i8", Arrow::DataType.int8, nullable: true),
        Arrow::Field.new("c_i16", Arrow::DataType.int16, nullable: true),
        Arrow::Field.new("c_i32", Arrow::DataType.int32, nullable: true),
        Arrow::Field.new("c_u8", Arrow::DataType.uint8, nullable: true),
        Arrow::Field.new("c_u16", Arrow::DataType.uint16, nullable: true),
        Arrow::Field.new("c_u32", Arrow::DataType.uint32, nullable: true),
        Arrow::Field.new("c_u64", Arrow::DataType.uint64, nullable: true),
        Arrow::Field.new("c_f32", Arrow::DataType.float32, nullable: true),
        Arrow::Field.new("c_f64", Arrow::DataType.float64, nullable: true),
        Arrow::Field.new("c_date", Arrow::DataType.date32, nullable: true),
        Arrow::Field.new("c_ts", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC"), nullable: true),
        Arrow::Field.new("c_str", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("c_bin", Arrow::DataType.binary_view, nullable: true),
      ])

      begin
        table.append([b0], pool, timestamp_ms: 1_700_000_001_000_i64)
        table.evolve_schema(s1)

        res = table.read_batches(pool: pool)
        begin
          res.size.should eq(1)
          b = res[0]
          b.row_count.should eq(2)
          b["id"].as(Arrow::Int64Array).to_a.should eq([1_i64, 2_i64])
          (1...s1.size).each do |ci|
            b[ci].null?(0).should be_true
            b[ci].null?(1).should be_true
          end
        ensure
          res.each(&.release)
        end
      ensure
        b0.release
      end
    end
  end

  it "scans empty Iceberg tables cleanly, validates delete_files errors, and rewrites manifests on basename delete" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      ])
      table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/empty_and_del", schema)

      empty_res = table.read_batches(pool: pool)
      empty_res.should be_empty

      empty_plan = table.plan_scan
      empty_desc = empty_plan.describe
      empty_desc.should contain("snapshot=none")
      empty_desc.should contain("files=0")

      expect_raises(Arrow::Error, /with no snapshots/) do
        table.delete_files(["data/missing.parquet"])
      end

      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64], pool: pool),
      ] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([2_i64], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        table.append([b1], pool, timestamp_ms: 1_700_000_001_000_i64)
        table.append([b2], pool, timestamp_ms: 1_700_000_002_000_i64)

        expect_raises(Arrow::Error, /No active data files matched/) do
          table.delete_files(["data/does-not-exist.parquet"])
        end

        f1_path = table.active_files.find! { |f| f.lower_bounds[1] == "1" }.file_path
        del_snap = table.delete_files([File.basename(f1_path)], timestamp_ms: 1_700_000_003_000_i64)
        del_snap.summary["deleted-data-files"].should eq("1")
        del_snap.summary["total-data-files"].should eq("1")
        table.active_files.size.should eq(1)
      ensure
        b1.release
        b2.release
      end
    end
  end

  it "caches TableMetadata via version-hint.text on #refresh, detects OCC conflicts, and raises NotFoundError when missing" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new

      expect_raises(Arrow::Iceberg::NotFoundError, /metadata not found/) do
        Arrow::Iceberg::IcebergTable.open(store, "warehouse/nonexistent")
      end

      schema = Arrow::Schema.new([
        Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
      ])
      writer = Arrow::Iceberg::IcebergTable.create(store, "warehouse/cache_test", schema)
      reader = Arrow::Iceberg::IcebergTable.open(store, "warehouse/cache_test")

      # Creating at the same path raises ConflictError via put_if_absent OCC
      expect_raises(Arrow::Iceberg::ConflictError) do
        Arrow::Iceberg::IcebergTable.create(store, "warehouse/cache_test", schema)
      end

      # Unchanged version-hint.text returns the exact same IcebergTableMetadata instance
      meta_before = reader.metadata
      reader.refresh.should be(meta_before)

      b = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([42_i64], pool: pool),
      ] of Arrow::ColumnArray)
      begin
        writer.append([b], pool, timestamp_ms: 1_700_000_010_000_i64)
        meta_after = reader.refresh
        meta_after.should_not be(meta_before)
        meta_after.metadata_version.should eq(2)
        reader.active_files.size.should eq(1)
      ensure
        b.release
      end
    end
  end

  it "supports LocalObjectStore Zstd Parquet round-trips and multi-file limit slicing with zero leaks" do
    with_checked_pool do |pool|
      tmp_dir = File.join(Dir.tempdir, "arrow_iceberg_spec_#{UUID.random}")
      Dir.mkdir_p(tmp_dir)

      begin
        local_store = ObjectStore::LocalObjectStore.new(tmp_dir)
        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("val", Arrow::DataType.float64, nullable: true),
        ])

        table = Arrow::Iceberg::IcebergTable.create(local_store, "local_tbl", schema)
        opts = Arrow::Parquet::WriterOptions.new(compression: Arrow::Parquet::Compression::Zstd)

        b1 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
          Arrow::Float64Array.from_nullable([1.0, nil, 3.0], pool: pool),
        ] of Arrow::ColumnArray)
        b2 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([4_i64, 5_i64, 6_i64], pool: pool),
          Arrow::Float64Array.from_nullable([4.0, 5.0, nil], pool: pool),
        ] of Arrow::ColumnArray)

        begin
          s1 = table.append_snapshot([b1], pool, timestamp_ms: 1_700_000_001_000_i64, options: opts)
          s2 = table.append_snapshot([b2], pool, timestamp_ms: 1_700_000_002_000_i64, options: opts)
          s2.parent_snapshot_id.should eq(s1.snapshot_id)
          s2.summary["total-records"].should eq("6")

          reopened = Arrow::Iceberg::IcebergTable.open(local_store, "local_tbl")

          # Multi-file limit=4 slices across b1 (3 rows) + b2 (1 row) cleanly with zero leaks
          got = reopened.read_batches(limit: 4_i64, pool: pool)
          begin
            got.sum(&.row_count).should eq(4)
          ensure
            got.each(&.release)
          end
        ensure
          b1.release
          b2.release
        end
      ensure
        FileUtils.rm_rf(tmp_dir)
      end
    end
  end

  it "executes multi-file parallel scans with zero leaks on full read, repeated cached scans, and early stream close" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("val", Arrow::DataType.int64, nullable: false),
      ])

      table = Arrow::Iceberg::IcebergTable.create(store, "lake/parallel_ice", schema)
      4.times do |fidx|
        base = fidx.to_i64 * 100_i64
        b = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values(Array(Int64).new(10) { |i| base + i.to_i64 }, pool: pool),
          Arrow::Int64Array.from_values(Array(Int64).new(10) { |i| (base + i.to_i64) * 3_i64 }, pool: pool),
        ] of Arrow::ColumnArray)
        begin
          table.append([b], pool, timestamp_ms: 1_700_000_000_000_i64 + fidx.to_i64 * 1_000_i64)
        ensure
          b.release
        end
      end

      # Repeated scans hit cached snapshot files + cached Parquet metadata cleanly
      2.times do
        batches = table.read_batches(pool: pool)
        begin
          ids = batches.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.sort!
          ids.size.should eq(40)
          ids.first.should eq(0_i64)
          ids.last.should eq(309_i64)
        ensure
          batches.each(&.release)
        end
      end

      # Early close mid-stream leaks zero pool bytes
      early_stream = table.scan(pool: pool)
      begin
        if b = early_stream.next_batch
          b.release
        end
      ensure
        early_stream.close
      end
    end
  end

  it "conforms to Arrow::Dataset::WritableTable, Arrow::Dataset::Table, and Arrow::Dataset::ScanPlan with zero leaks" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("note", Arrow::DataType.utf8_view, nullable: true),
      ])

      spec = Arrow::Iceberg::PartitionSpec.identity(schema, ["region"])
      iceberg_table = Arrow::Iceberg::IcebergTable.create(store, "warehouse/dataset_iface", schema, partition_spec: spec)

      # Type-erased through Arrow::Dataset::WritableTable and Arrow::Dataset::Table
      writable : Arrow::Dataset::WritableTable = iceberg_table
      readable : Arrow::Dataset::Table = iceberg_table

      readable.schema.should eq(schema)

      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["us", "us", "us"], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["first", nil, "third"], pool: pool),
      ] of Arrow::ColumnArray)

      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([4_i64, 5_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["eu", "eu"], pool: pool),
        Arrow::Utf8ViewArray.from_nullable([nil, nil], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        snap_id_1 = writable.append([b1], pool)
        snap_id_1.should be > 0_i64

        snap_id_2 = writable.append([b2], pool)
        snap_id_2.should be > snap_id_1

        # Generic Arrow::Dataset::ScanPlan with Arrow::Predicate pruning (partition + IS NOT NULL)
        plan : Arrow::Dataset::ScanPlan = readable.plan_scan(
          projection: [0, 1],
          predicates: [Arrow::Predicate.eq("region", "us")],
        )
        plan.full_schema.should eq(schema)
        plan.schema.column_names.should eq(["id", "region"])
        plan.file_count.should eq(1)
        plan.pruned_files.should eq(1)
        plan.describe.should contain("IcebergScan:")

        # Read via ScanPlan#read_batches (sequential and parallel)
        [false, true].each do |par|
          batches = plan.read_batches(pool: pool, parallel: par)
          begin
            ids = batches.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.sort!
            ids.should eq([1_i64, 2_i64, 3_i64])
          ensure
            batches.each(&.release)
          end
        end

        # IS NOT NULL prunes the all-null `note` file (b2)
        not_null_plan : Arrow::Dataset::ScanPlan = readable.plan_scan(
          predicates: [Arrow::Predicate.is_not_null("note")],
        )
        not_null_plan.file_count.should eq(1)
        not_null_plan.pruned_files.should eq(1)

        # Apply position delete on row 1 (id=2) and read through Arrow::Dataset::Table#read_batches
        us_file = iceberg_table.active_files(predicates: [Arrow::Predicate.eq("region", "us")]).first
        iceberg_table.write_position_deletes({us_file.file_path => [1_i64]}, pool: pool)

        all_batches = readable.read_batches(projection: [0], pool: pool)
        begin
          ids = [] of Int64
          all_batches.each do |b|
            sel = b.selection
            col = b["id"].as(Arrow::Int64Array)
            b.row_count.times do |i|
              phys = sel ? sel[i].to_i32 : i
              ids << col.raw_value(phys)
            end
          end
          ids.sort!.should eq([1_i64, 3_i64, 4_i64, 5_i64])
        ensure
          all_batches.each(&.release)
        end

        # Limit pushdown through Arrow::Dataset::Table#scan
        stream = readable.scan(projection: [0], limit: 2_i64, pool: pool)
        begin
          limited = stream.collect_batches
          begin
            limited.sum(&.row_count).should eq(2)
          ensure
            limited.each(&.release)
          end
        ensure
          stream.close
        end

        # WritableTable#append_stream round-trip with zero leaks
        dest_tbl = Arrow::Iceberg::IcebergTable.create(store, "warehouse/dataset_dest", schema)
        dest_writable : Arrow::Dataset::WritableTable = dest_tbl
        dest_snap = dest_writable.append_stream(readable.scan(pool: pool), pool: pool)
        dest_snap.should be > 0_i64
        dest_batches = dest_tbl.read_batches(pool: pool)
        begin
          dest_batches.sum(&.row_count).should eq(4)
        ensure
          dest_batches.each(&.release)
        end
      ensure
        b1.release
        b2.release
      end
    end
  end

  it "conforms to Arrow::Dataset::VersionedTable, wires metrics/bloom_cache, normalizes ISO date predicates, and includes error markers" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("event_date", Arrow::DataType.date32, nullable: false),
      ])

      d_jan = Arrow::Predicate.parse_partition_value("2025-01-15", Arrow::DataType.date32).as(Int32)
      d_aug = Arrow::Predicate.parse_partition_value("2025-08-20", Arrow::DataType.date32).as(Int32)

      tbl = Arrow::Iceberg::IcebergTable.create(store, "warehouse/versioned_iface", schema)
      vt : Arrow::Dataset::VersionedTable = tbl
      vt.current_snapshot_id.should be_nil
      vt.pinned_snapshot_id.should be_nil
      vt.pinned?.should be_false
      vt.snapshot_history.should be_empty

      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Int32Array.from_values([d_jan, d_jan], pool: pool, data_type: Arrow::DataType.date32),
      ] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
        Arrow::Int32Array.from_values([d_aug, d_aug], pool: pool, data_type: Arrow::DataType.date32),
      ] of Arrow::ColumnArray)

      begin
        t1 = 1_700_000_010_000_i64
        t2 = 1_700_000_020_000_i64
        sid1 = tbl.append([b1], pool, timestamp_ms: t1)
        sid2 = tbl.append([b2], pool, timestamp_ms: t2)

        vt.current_snapshot_id.should eq(sid2)
        vt.pinned?.should be_false
        hist = vt.snapshot_history
        hist.size.should eq(2)
        hist[0].id.should eq(sid1)
        hist[0].timestamp_ms.should eq(t1)
        hist[0].parent_id.should be_nil
        hist[0].operation.should eq("append")
        hist[1].id.should eq(sid2)
        hist[1].parent_id.should eq(sid1)

        pinned_id = vt.at_snapshot(sid1)
        pinned_id.pinned?.should be_true
        pinned_id.pinned_snapshot_id.should eq(sid1)
        pinned_id.current_snapshot_id.should eq(sid1)

        pinned_ts = vt.as_of(t1 + 500_i64)
        pinned_ts.pinned?.should be_true
        pinned_ts.pinned_snapshot_id.should eq(sid1)
        pinned_ts.current_snapshot_id.should eq(sid1)

        # ISO-8601 date string predicate normalization + ReadMetrics + BloomFilterCache wiring
        metrics = Arrow::Stats::ReadMetrics.new
        bloom_cache = Arrow::Stats::BloomFilterCache.new
        plan = tbl.plan_scan(
          predicates: [Arrow::Predicate.gte("event_date", "2025-06-01")],
          columns: ["id"],
          metrics: metrics,
          bloom_cache: bloom_cache,
        )
        plan.file_count.should eq(1)
        plan.pruned_files.should eq(1)
        metrics.files_total.should eq(2_i64)
        metrics.files_pruned.should eq(1_i64)

        batches = plan.read_batches(pool: pool, metrics: metrics, bloom_cache: bloom_cache)
        begin
          ids = batches.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.sort!
          ids.should eq([3_i64, 4_i64])
          metrics.files_read.should eq(1_i64)
          metrics.row_groups_read.should eq(1_i64)
          metrics.rows_read.should eq(2_i64)
        ensure
          batches.each(&.release)
        end

        # Error marker modules: rescue uniformly via Arrow::Dataset markers
        caught_not_found = false
        begin
          Arrow::Iceberg::IcebergTable.open(store, "warehouse/does_not_exist")
        rescue Arrow::Dataset::NotFoundError
          caught_not_found = true
        end
        caught_not_found.should be_true

        caught_conflict = false
        begin
          Arrow::Iceberg::IcebergTable.create(store, "warehouse/versioned_iface", schema)
        rescue Arrow::Dataset::ConflictError
          caught_conflict = true
        end
        caught_conflict.should be_true

        caught_exists = false
        begin
          raise Arrow::Iceberg::AlreadyExistsError.new("dup")
        rescue Arrow::Dataset::AlreadyExistsError
          caught_exists = true
        end
        caught_exists.should be_true
      ensure
        b1.release
        b2.release
      end
    end
  end

  it "shares all 4 caches across at_snapshot and as_of handles" do
    with_checked_pool do |pool|
      base_store = ObjectStore::MemoryObjectStore.new
      get_counts = Hash(String, Int32).new(0)
      counting_store = CountingObjectStore.new(base_store, get_counts)

      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      ])

      tbl = Arrow::Iceberg::IcebergTable.create(counting_store, "warehouse/cache_share", schema)
      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
      ] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        t1 = 1_700_000_010_000_i64
        t2 = 1_700_000_020_000_i64
        s1 = tbl.append([b1], pool, timestamp_ms: t1)
        tbl.append([b2], pool, timestamp_ms: t2)

        pinned_snap = tbl.at_snapshot(s1)
        pinned_ts = tbl.as_of(t1 + 100_i64)

        # ParquetMetaCache is the exact same shared instance across parent and pinned views
        pinned_snap.parquet_meta_cache.same?(tbl.parquet_meta_cache).should be_true
        pinned_ts.parquet_meta_cache.same?(tbl.parquet_meta_cache).should be_true

        # First read through pinned_snap populates shared snapshot_data/delete/parquet_meta caches
        get_counts.clear
        r1 = pinned_snap.read_batches(pool: pool)
        begin
          r1.sum(&.row_count).should eq(2)
        ensure
          r1.each(&.release)
        end
        manifest_reads_first = get_counts.select { |k, _| k.ends_with?(".avro") }.values.sum
        manifest_reads_first.should be > 0
        tbl.parquet_meta_cache.size.should eq(1)

        # Second read through pinned_ts (same snapshot s1) hits shared caches -> 0 manifest reads!
        get_counts.clear
        r2 = pinned_ts.read_batches(pool: pool)
        begin
          r2.sum(&.row_count).should eq(2)
        ensure
          r2.each(&.release)
        end
        manifest_reads_second = get_counts.select { |k, _| k.ends_with?(".avro") }.values.sum
        manifest_reads_second.should eq(0)
        tbl.parquet_meta_cache.size.should eq(1)
      ensure
        b1.release
        b2.release
      end
    end
  end

  it "forbids mutating operations on pinned at_snapshot and as_of handles" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      ])
      evolved_schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("extra", Arrow::DataType.utf8_view, nullable: true),
      ])

      tbl = Arrow::Iceberg::IcebergTable.create(store, "warehouse/pinned_guard", schema)
      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        t1 = 1_700_000_010_000_i64
        s1 = tbl.append([b1], pool, timestamp_ms: t1)
        data_file = tbl.active_files.first
        dummy_del = Arrow::Iceberg::DataFile.new(
          file_path: "data/del.parquet",
          record_count: 1_i64,
          file_size_in_bytes: 64_i64,
          content: Arrow::Iceberg::DataFile::CONTENT_POSITION_DELETES,
        )

        # Test at_snapshot, as_of matching a snapshot, and as_of predating all snapshots
        pinned_handles = [
          tbl.at_snapshot(s1),
          tbl.as_of(t1 + 500_i64),
          tbl.as_of(t1 - 10_000_i64),
        ]

        pinned_handles.each do |pinned|
          pinned.pinned?.should be_true

          expect_raises(Arrow::Iceberg::Error, /pinned/) { pinned.append([b1], pool) }
          expect_raises(Arrow::Iceberg::Error, /pinned/) { pinned.append_snapshot([b1], pool) }
          expect_raises(Arrow::Iceberg::Error, /pinned/) { pinned.delete_files([data_file.file_path]) }
          expect_raises(Arrow::Iceberg::Error, /pinned/) { pinned.add_delete_file(dummy_del) }
          expect_raises(Arrow::Iceberg::Error, /pinned/) { pinned.write_position_deletes({data_file.file_path => [0_i64]}, pool: pool) }
          expect_raises(Arrow::Iceberg::Error, /pinned/) { pinned.evolve_schema(evolved_schema) }
          expect_raises(Arrow::Iceberg::Error, /pinned/) { pinned.add_column("extra", Arrow::DataType.utf8_view) }
        end

        # Verify no extra metadata versions were written by rejected mutations
        tbl.refresh
        tbl.metadata.metadata_version.should eq(2)
      ensure
        b1.release
      end
    end
  end

  it "retries transient OCC conflicts automatically on IcebergTable commits" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      ])

      t1 = Arrow::Iceberg::IcebergTable.create(store, "warehouse/occ_retry", schema)
      t2 = Arrow::Iceberg::IcebergTable.open(store, "warehouse/occ_retry")

      # Pre-populate v2.metadata.json behind t2's back by having t1 commit first,
      # AND inject a stale version-hint.text to simulate a racing writer between
      # put_if_absent and version-hint update!
      b1 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64], pool: pool)] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([2_i64], pool: pool)] of Arrow::ColumnArray)

      begin
        t1.append([b1], pool, timestamp_ms: 1_700_000_001_000_i64)
        # Simulate lagging version-hint.text still at "1" while v2.metadata.json exists
        store.put("warehouse/occ_retry/metadata/version-hint.text", "1".to_slice)

        # With max_retries: 0, conflict propagates as Arrow::Dataset::ConflictError
        expect_raises(Arrow::Dataset::ConflictError) do
          t2.append([b2], pool, timestamp_ms: 1_700_000_002_000_i64, max_retries: 0)
        end

        # With default OCC retries, t2 discovers v2 via bypass_hint refresh and commits v3 cleanly
        sid2 = t2.append([b2], pool, timestamp_ms: 1_700_000_002_000_i64)
        sid2.should be > 0_i64
        t2.metadata.metadata_version.should eq(3)

        all = t2.read_batches(pool: pool)
        begin
          ids = all.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.sort!
          ids.should eq([1_i64, 2_i64])
        ensure
          all.each(&.release)
        end
      ensure
        b1.release
        b2.release
      end
    end
  end
end

private class CountingObjectStore
  include ObjectStore

  def initialize(@inner : ObjectStore::MemoryObjectStore, @get_counts : Hash(String, Int32))
  end

  def put(path : String, data : Bytes) : Nil
    @inner.put(path, data)
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    @inner.put_if_absent(path, data)
  end

  def get(path : String) : Bytes
    @get_counts[path] += 1
    @inner.get(path)
  end

  def get_if_exists(path : String) : Bytes?
    @inner.get_if_exists(path)
  end

  def get_range(path : String, offset : Int64, length : Int64) : Bytes
    @inner.get_range(path, offset, length)
  end

  def head(path : String) : ObjectStore::ObjectMeta
    @inner.head(path)
  end

  def head_size(path : String) : Int64
    @inner.head_size(path)
  end

  def exists?(path : String) : Bool
    @inner.exists?(path)
  end

  def delete(path : String) : Nil
    @inner.delete(path)
  end

  def list(prefix : String = "") : Array(String)
    @inner.list(prefix)
  end
end
