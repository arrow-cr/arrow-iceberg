require "./spec_helper"

private alias Table = Arrow::Iceberg::IcebergTable
private alias DT = Arrow::DataType
private alias Pred = Arrow::Predicate
private alias Mode = Arrow::Iceberg::WriteMode
private alias Level = Arrow::Iceberg::IsolationLevel

private SCHEMA = Arrow::Schema.new([Arrow::Field.new("id", DT.int64, nullable: false), Arrow::Field.new("v", DT.int64, nullable: true)])

private def with_rows(pool, ids : Array(Int32), & : Arrow::RecordBatch -> T) : T forall T
  batch = Arrow::RecordBatch.new(SCHEMA, [
    Arrow::Int64Array.from_values(ids.map(&.to_i64), pool: pool),
    Arrow::Int64Array.from_values(ids.map { 0_i64 }, pool: pool),
  ] of Arrow::ColumnArray)
  begin
    yield batch
  ensure
    batch.release
  end
end

private def append(table, pool, *ids, **options)
  with_rows(pool, ids.to_a) { |batch| table.append([batch], pool, **options) }
end

private def ids(table, pool)
  table_rows(table, pool, ["id"]).map(&.[0].as(Int64)).sort!
end

private def delete_keys(table, pool, *ids)
  keys = Arrow::RecordBatch.new(SCHEMA.project([0]), [Arrow::Int64Array.from_values(ids.to_a.map(&.to_i64), pool: pool)] of Arrow::ColumnArray)
  begin
    table.write_equality_deletes([keys], pool: pool)
  ensure
    keys.release
  end
end

# Runs another commit right before the metadata of the next one is written.
private class InterruptedStore < ObjectStore::MemoryObjectStore
  property interruption : (-> Nil)?

  # The same for what happens right before a manifest list is read.
  property before_read : (-> Nil)?

  def get(path : String) : Bytes
    if (action = @before_read) && path.includes?("/snap-")
      @before_read = nil
      action.call
    end
    super
  end

  # The same for what happens right after files were listed.
  property after_list : (-> Nil)?

  def list(prefix : String = "") : Array(String)
    super.tap do
      action = @after_list
      @after_list = nil
      action.try(&.call)
    end
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    if (action = @interruption) && path.ends_with?(".metadata.json")
      @interruption = nil
      action.call
    end
    super
  end
end

private def contested(pool, version = 2, spec : Array({String, String})? = nil) : {InterruptedStore, Table, Table}
  store = InterruptedStore.new
  schema = Arrow::Iceberg::IcebergSchema.from_arrow_schema(SCHEMA)
  table = Table.create(store, "t", SCHEMA, format_version: version, partition_spec: spec.try { |fields| Arrow::Iceberg::IcebergPartitionSpec.from_schema(schema, fields) })
  append(table, pool, 1, 2)
  append(table, pool, 3, 4)
  {store, table, Table.open(store, "t")}
end

private def with_catalog(pool, &)
  store = ObjectStore::MemoryObjectStore.new
  with_http_server(Arrow::Iceberg::RestServer.new(store)) do |url|
    stores = ObjectStore::ObjectStoreRegistry.new
    stores.register("mem://", store)
    client = Arrow::Iceberg::RestClient.new(url, object_stores: stores, default_store: store, retry_delay: 1.millisecond)
    client.create_namespace("ns")
    client.create_table("ns", "t", SCHEMA)
    append(client.open_table("ns", "t"), pool, 1, 2)
    yield client
  end
end

describe "Iceberg tables that others changed in the meantime" do
  it "are changed in their current state if a catalog has them" do
    with_checked_pool do |pool|
      with_catalog(pool) do |client|
        stale = -> do
          table = client.open_table("ns", "t")
          other = client.open_table("ns", "t")
          {table, other}
        end
        table, other = stale.call
        append(other, pool, 3)
        table.delete_where(Pred.eq("id", 3_i64), pool: pool).should_not be_nil
        ids(client.open_table("ns", "t"), pool).should eq([1, 2])

        table, other = stale.call
        append(other, pool, 4)
        table.update_where({"v" => 9_i64} of String => Arrow::PredicateValue, Pred.eq("id", 4_i64), pool: pool).should_not be_nil

        table, other = stale.call
        append(other, pool, 5)
        with_rows(pool, [5]) { |batch| table.merge([batch], ["id"], insert: false, pool: pool).should_not be_nil }
        ids(client.open_table("ns", "t"), pool).should eq([1, 2, 4, 5])

        table, other = stale.call
        5.times { |i| append(other, pool, 10 + i) }
        table.rewrite_data_files(rewrite_all: true, pool: pool).rewritten_files.should be > 5

        table, other = stale.call
        4.times { |i| append(other, pool, 20 + i) }
        table.rewrite_manifests.should_not be_nil

        table, other = stale.call
        staged = append(other, pool, 30, staged: true)
        table.cherry_pick(staged)
        ids(client.open_table("ns", "t"), pool).should contain(30)

        # Columns and branches that were added are known as well.
        table, other = stale.call
        other.add_column("w", DT.int64)
        other.create_branch("dev")
        append(table, pool, 40, branch: "dev")
        table, other = stale.call
        other.add_column("x", DT.int64)
        table.delete_where(Pred.eq("x", 1_i64), pool: pool).should be_nil
        table, other = stale.call
        other.add_column("y", DT.int64)
        row = Arrow::RecordBatch.new(Arrow::Schema.new([SCHEMA[0], Arrow::Field.new("y", DT.int64, nullable: true)]), [
          Arrow::Int64Array.from_values([50_i64], pool: pool), Arrow::Int64Array.from_values([7_i64], pool: pool),
        ] of Arrow::ColumnArray)
        table.append([row], pool)
        row.release
        table_rows(client.open_table("ns", "t"), pool, ["id", "y"]).should contain([50_i64, 7_i64])
      end
    end
  end

  it "are changed in their current state if the version hint was not written" do
    with_checked_pool do |pool|
      store, table, other = contested(pool)
      hint = store.get("t/metadata/version-hint.text").dup
      append(other, pool, 5)
      store.put("t/metadata/version-hint.text", hint)
      table.delete_where(Pred.eq("id", 5_i64), pool: pool).should_not be_nil
      ids(table, pool).should eq([1, 2, 3, 4])

      hint = store.get("t/metadata/version-hint.text").dup
      other.refresh
      other.add_column("w", DT.int64)
      store.put("t/metadata/version-hint.text", hint)
      row = Arrow::RecordBatch.new(Arrow::Schema.new([SCHEMA[0], Arrow::Field.new("w", DT.int64, nullable: true)]), [
        Arrow::Int64Array.from_values([6_i64], pool: pool), Arrow::Int64Array.from_values([7_i64], pool: pool),
      ] of Arrow::ColumnArray)
      table.append([row], pool)
      row.release
      table_rows(Table.open(store, "t"), pool, ["id", "w"]).should contain([6_i64, 7_i64])
    end
  end

  it "are not mistaken for others at the same place" do
    with_checked_pool do |pool|
      store, table, _ = contested(pool)
      store.list("t/").each { |path| store.delete(path) }
      Table.create(store, "t", SCHEMA)
      expect_raises(Arrow::Iceberg::Error, /another table/) { table.refresh }
      expect_raises(Arrow::Iceberg::Error, /another table/) { append(table, pool, 9) }
      store.list("t/data/").should be_empty
      Table.open(store, "t").metadata.snapshots.should be_empty
    end
  end

  it "of format version 1 need no identifier" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      Table.create(store, "t", SCHEMA, format_version: 1)
      text = String.new(store.get("t/metadata/v1.metadata.json")).sub(/"table-uuid":"[^"]+",/, "")
      store.put("t/metadata/v1.metadata.json", text.to_slice)
      table, other = Table.open(store, "t"), Table.open(store, "t")
      table.refresh(force: true)
      append(other, pool, 1)
      append(table, pool, 2)
      ids(other, pool).should eq([1, 2])
    end
  end
end

describe "Concurrent changes of an Iceberg table" do
  it "insert a row whose match is deleted at the same time" do
    {Mode::CopyOnWrite, Mode::MergeOnRead}.each do |mode|
      {2, 3}.each do |version|
        with_checked_pool do |pool|
          store, table, other = contested(pool, version)
          store.interruption = -> { other.delete_where(Pred.eq("id", 3_i64), pool: pool, mode: mode); nil }
          with_rows(pool, [3, 5]) { |batch| table.merge([batch], ["id"], pool: pool, when_matched: :keep) }
          ids(table, pool).should eq([1, 2, 3, 4, 5])
          # Snapshot isolation only looks at what is changed.
          store.interruption = -> { other.delete_where(Pred.eq("id", 3_i64), pool: pool, mode: mode); nil }
          with_rows(pool, [3, 6]) { |batch| table.merge([batch], ["id"], pool: pool, when_matched: :keep, isolation: Level::Snapshot) }
          ids(table, pool).should eq([1, 2, 4, 5, 6])
        end
      end
    end
  end

  it "keep equality deletes of a partition whose files move to another spec" do
    with_checked_pool do |pool|
      {2, 3}.each do |version|
        store, table, other = contested(pool, version, [{"id", "identity"}])
        table.replace_partition_spec([{"id", "bucket[2]"}])
        other.refresh
        store.interruption = -> { delete_keys(other, pool, 2); nil }
        table.rewrite_data_files(rewrite_all: true, pool: pool)
        ids(Table.open(store, "t"), pool).should eq([1, 3, 4])

        # Deletes in the partitions of the new files still apply without another attempt.
        store.interruption = -> { delete_keys(other, pool, 3); nil }
        table.rewrite_data_files(rewrite_all: true, pool: pool, max_retries: 1)
        ids(Table.open(store, "t"), pool).should eq([1, 4])
      end
    end
  end

  it "do not add position deletes to a table that got format version 3" do
    with_checked_pool do |pool|
      store, table, other = contested(pool)
      # A deletion vector hides position delete files.
      store.interruption = -> do
        other.upgrade_format_version(3)
        other.delete_where(Pred.eq("id", 1_i64), pool: pool, mode: Mode::MergeOnRead)
        nil
      end
      table.delete_where(Pred.eq("id", 2_i64), pool: pool, mode: Mode::MergeOnRead, isolation: Level::Snapshot)
      ids(Table.open(store, "t"), pool).should eq([3, 4])
      table.active_delete_files.all?(&.deletion_vector?).should be_true

      store, table, other = contested(pool)
      store.interruption = -> { other.upgrade_format_version(3); nil }
      table.delete_where(Pred.eq("id", 2_i64), pool: pool, mode: Mode::MergeOnRead)
      table.active_delete_files.all?(&.deletion_vector?).should be_true
    end
  end

  it "repeat an operation whose columns were renamed or whose base was rolled back" do
    with_checked_pool do |pool|
      store, table, other = contested(pool)
      # `id` is another column now, and the new file only matches by that.
      store.interruption = -> do
        other.rename_column("id", "old")
        other.rename_column("v", "id")
        batch = Arrow::RecordBatch.new(other.schema, [Arrow::Int64Array.from_values([100_i64], pool: pool), Arrow::Int64Array.from_values([2_i64], pool: pool)] of Arrow::ColumnArray)
        other.append([batch], pool)
        batch.release
        nil
      end
      table.delete_where(Pred.eq("id", 2_i64), pool: pool)
      table_rows(Table.open(store, "t"), pool, ["old"]).map(&.[0]).to_set.should eq(Set{1_i64, 2_i64, 3_i64, 4_i64})

      store, table, other = contested(pool)
      first = table.metadata.snapshots.first.snapshot_id
      store.interruption = -> { other.rollback_to(first); nil }
      table.delete_where(Pred.eq("id", 1_i64), pool: pool, isolation: Level::Snapshot)
      ids(Table.open(store, "t"), pool).should eq([2])
      table.metadata.current_snapshot.not_nil!.parent_snapshot_id.should eq(first)
    end
  end
end

describe Arrow::Iceberg::IcebergTable do
  it "removes orphans while others commit" do
    with_checked_pool do |pool|
      store, table, other = contested(pool)
      store.put("t/data/orphan.parquet", Bytes[1])
      store.after_list = -> { append(other, pool, 5); nil }
      table.remove_orphan_files(older_than: Time.utc + 1.day).should eq(["t/data/orphan.parquet"])
      ids(table, pool).should eq([1, 2, 3, 4, 5])
    end
  end

  it "goes on when others expire the snapshot that it reads" do
    with_checked_pool do |pool|
      store, _, other = contested(pool)
      expire = -> do
        append(other, pool, 5)
        other.expire_snapshots(older_than: Time.utc + 1.hour, retain_last: 1)
        nil
      end
      store.before_read = expire
      Table.open(store, "t").delete_where(Pred.gte("id", 4_i64), pool: pool)
      ids(Table.open(store, "t"), pool).should eq([1, 2, 3])
      store.before_read = expire
      Table.open(store, "t").remove_orphan_files(older_than: Time.utc + 1.hour).should be_empty
      ids(Table.open(store, "t"), pool).should eq([1, 2, 3, 5])
      # The same while the files of expired snapshots are looked for.
      last = Table.open(store, "t")
      append(last, pool, 6)
      append(last, pool, 7)
      last = Table.open(store, "t")
      oldest = last.snapshots.first.snapshot_id
      store.before_read = expire
      last.expire_snapshots(snapshot_ids: [oldest]).snapshot_ids.should eq([oldest])
      ids(Table.open(store, "t"), pool).should eq([1, 2, 3, 5, 5, 6, 7])
      Table.open(store, "t").remove_orphan_files(older_than: Time.utc + 1.hour).reject(&.ends_with?(".metadata.json")).should be_empty
      # A file that is really missing is an error.
      store.list("t/metadata/snap-").each { |path| store.delete(path) }
      expect_raises(Arrow::Iceberg::NotFoundError) { Table.open(store, "t").delete_where(Pred.eq("id", 1_i64), pool: pool) }
      expect_raises(Arrow::Iceberg::NotFoundError) { Table.open(store, "t").remove_orphan_files(older_than: Time.utc + 1.hour) }
    end
  end

  it "names the position column in the blobs of deletion vectors" do
    with_checked_pool do |pool|
      store, table, _ = contested(pool, 3)
      table.delete_where(Pred.eq("id", 1_i64), pool: pool, mode: Mode::MergeOnRead)
      puffin = store.list("t/data/").find!(&.ends_with?(".puffin"))
      # Reserved id of `_pos`.
      Arrow::Iceberg::Puffin.read_metadata(store.get(puffin)).map(&.fields).should eq([[2147483645]])
    end
  end

  it "keeps what it committed if old metadata files are out of reach" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      table = Table.create(store, "t", SCHEMA)
      append(table, pool, 1)
      # As if the table had been moved here from another store.
      path = "t/metadata/v2.metadata.json"
      metadata = JSON.parse(String.new(store.get(path))).as_h
      metadata["properties"] = JSON.parse(%({"write.metadata.delete-after-commit.enabled": "true", "write.metadata.previous-versions-max": "1"}))
      metadata["metadata-log"] = JSON.parse(%([{"timestamp-ms": 1, "metadata-file": "s3://old/t/metadata/00000-a.metadata.json"}]))
      store.put(path, metadata.to_json.to_slice)
      append(Table.open(store, "t"), pool, 2)
      append(Table.open(store, "t"), pool, 3)
      ids(Table.open(store, "t"), pool).should eq([1, 2, 3])
    end
  end

  it "deletes nothing if the metadata lacks a snapshot that a branch or tag refers to" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      table = Table.create(store, "t", SCHEMA)
      append(table, pool, 1)
      append(table, pool, 2)
      path = "t/metadata/v3.metadata.json"
      raw = String.new(store.get(path))
      id = table.metadata.current_snapshot_id
      store.put(path, raw.sub(%({"snapshot-id":#{id},"parent-), %({"snapshot-id":7,"parent-)).to_slice)
      files = store.list("t/")
      expect_raises(Arrow::Iceberg::Error, "refers to") { Table.open(store, "t").expire_snapshots(older_than: Time.utc + 1.hour) }
      expect_raises(Arrow::Iceberg::Error, "refers to") { Table.open(store, "t").remove_orphan_files(older_than: Time.utc + 1.hour) }
      store.list("t/").should eq(files)
      store.put(path, raw.to_slice)
      ids(Table.open(store, "t"), pool).should eq([1, 2])
    end
  end

  it "leaves tables below its own directory alone when it removes orphans" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      table = Table.create(store, "ns/t", SCHEMA)
      append(table, pool, 1)
      below = Table.create(store, "ns/t/x", SCHEMA)
      append(below, pool, 2)
      store.put("ns/t/data/left.parquet", Bytes[1])
      table.remove_orphan_files(older_than: Time.utc + 1.day).should eq(["ns/t/data/left.parquet"])
      ids(Table.open(store, "ns/t/x"), pool).should eq([2])
      ids(table, pool).should eq([1])
    end
  end

  it "rejects manifests and lists whose counts exceed their data" do
    zigzag = ->(io : IO, value : Int64) { Arrow::Avro::BinaryEncoder.write_zigzag_long(io, value) }
    file = ->(schema : String, count : Int64, payload : Bytes) do
      io = IO::Memory.new
      Arrow::Avro::OcfWriter.open(io, Arrow::Avro::Schema.parse(schema)) { |writer| writer.write_raw_block(count, payload) }
      io.to_slice
    end
    empty = %({"type":"record","name":"manifest_file","fields":[]})
    expect_raises(Arrow::Error) { Arrow::Iceberg::ManifestList.parse(file.call(empty, 1_i64 << 40, Bytes.empty)) }
    summaries = %({"type":"record","name":"manifest_file","fields":[{"name":"partitions","type":{"type":"array","items":{"type":"record","name":"r508","fields":[]}}}]})
    payload = IO::Memory.new
    zigzag.call(payload, 1_i64 << 40)
    zigzag.call(payload, 0_i64)
    expect_raises(Arrow::Error) { Arrow::Iceberg::ManifestList.parse(file.call(summaries, 1_i64, payload.to_slice)) }
  end
end
