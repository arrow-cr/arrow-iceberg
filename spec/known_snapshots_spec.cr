require "./spec_helper"

private alias Metadata = Arrow::Iceberg::IcebergTableMetadata
private alias Snapshot = Arrow::Iceberg::IcebergSnapshot

private SCHEMA = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])

private def snapshots(ids : Enumerable(Int32), note = "x") : Array(Snapshot)
  ids.map { |i| Snapshot.new(i.to_i64, i.to_i64, 1000_i64 + i, "s3://b/t/metadata/snap-#{i}.avro", {"operation" => "append", "note" => %(#{note} "snapshots":[{} \\ ü)}, i > 1 ? i.to_i64 - 1 : nil) }.to_a
end

private def metadata(snapshots, version = 2, properties = {} of String => String) : Metadata
  base = Arrow::Iceberg::IcebergTable.create(ObjectStore::MemoryObjectStore.new, "t", SCHEMA, format_version: version, location: "s3://b/t").metadata
  base.next_version(snapshots: snapshots, current_snapshot_id: snapshots.last?.try(&.snapshot_id), last_sequence_number: 100_i64, last_updated_ms: 5000_i64, properties: properties)
end

describe "Iceberg metadata of a known table" do
  it "is parsed the same as that of an unknown one" do
    known = metadata(snapshots(1..40))
    others = {
      metadata(snapshots(1..40)),
      metadata(snapshots(1..45)),
      metadata(snapshots(1..30)),
      metadata(snapshots(5..50)),
      metadata(snapshots(1..20) + snapshots(22..50)),
      metadata(snapshots(1..20) + snapshots(21..41, note: "y")),
      metadata(snapshots(1..41), version: 1),
      metadata(snapshots(1..41), version: 3),
      metadata([] of Snapshot),
      metadata(snapshots(1..41), properties: {"a" => %("snapshots":[), "b" => %(\\"snapshots":[{"snapshot-id":1)}),
    }
    others.each do |other|
      text = other.to_json_string
      parsed = Metadata.from_json_string(text, 7, known)
      parsed.to_json_string.should eq(Metadata.from_json_string(text, 7).to_json_string)
      parsed.snapshots.map(&.snapshot_id).should eq(other.snapshots.map(&.snapshot_id))
      parsed.metadata_version.should eq(7)
    end
    Metadata.from_json_string(others[1].to_json_string, 7, known).snapshots[39].should be(known.snapshots[39])
    # Snapshots that start like known ones, and damaged texts.
    text = others[1].to_json_string
    longer = text.sub(%("snapshot-id":40,), %("snapshot-id":400,))
    Metadata.from_json_string(longer, 7, known).snapshots[39].snapshot_id.should eq(400)
    start = text.index!(%("snapshots":[))
    (start..text.size).step(611) { |i| expect_raises(Arrow::Error) { Metadata.from_json_string(text[0, i], 7, known) } }
    expect_raises(Arrow::Error) { Metadata.from_json_string(text.sub(%(},{"snapshot-id":3,), %(}{"snapshot-id":3,)), 7, known) }
  end

  it "does not have to be parsed again after commits through a catalog" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      with_http_server(Arrow::Iceberg::RestServer.new(store)) do |url|
        registry = ObjectStore::ObjectStoreRegistry.new
        registry.register("mem", store)
        client = Arrow::Iceberg::RestClient.new(url, object_stores: registry)
        client.create_namespace("n")
        client.create_table("n", "t", SCHEMA)
        table, other = client.open_table("n", "t"), client.open_table("n", "t")
        batch = Arrow::RecordBatch.new(SCHEMA, [Arrow::Int64Array.from_values([1_i64], pool: pool)] of Arrow::ColumnArray)
        20.times { table.append([batch], pool) }
        first = table.snapshots[0]
        3.times { table.append([batch], pool) }
        table.snapshots[0].should be(first)
        other.refresh
        other.append([batch], pool)
        table.refresh
        table.snapshots.size.should eq(24)
        table.snapshots[0].should be(first)
        table_rows(table, pool).size.should eq(24)
        batch.release
      end
    end
  end
end
