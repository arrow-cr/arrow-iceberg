require "./spec_helper"
require "base64"
require "compress/zlib"
require "digest/crc32"

private alias Iceberg = Arrow::Iceberg
private alias Table = Arrow::Iceberg::IcebergTable
private alias DT = Arrow::DataType
private alias Pred = Arrow::Predicate
private alias Memory = ObjectStore::MemoryObjectStore

# Tables written by Spark 4.1 with Iceberg 1.12: rows are deleted and updated, a column is
# renamed, one promoted, and one added. Named by format version and file format.
private def spark_table(name : String) : {Memory, Table}
  store = Memory.new
  root = "#{__DIR__}/fixtures/spark/#{name}/"
  Dir.glob("#{root}**/*") { |f| store.put("moved/#{f.lchop(root)}", File.read(f).to_slice) if File.file?(f) }
  {store, Table.open(store, "moved")}
end

private SPARK_ROWS = [
  [1_i64, "one", 1.5, true, 19_782, 1_709_208_000_123_456_i64, 0, nil],
  [3_i64, "three", -0.5, false, -1, -1_000_000_i64, 1, nil],
  [4_i64, "FOUR", 2.0, true, 10_957, 946_684_800_000_000_i64, 0, nil],
  [5_i64, "five", 5.0, nil, nil, nil, 1, 55],
]

private def sorted(table, pool, columns = nil)
  table_rows(table, pool, columns).sort_by!(&.[0].as(Int64))
end

private def positions_blob(bitmap : Bytes) : Bytes
  body = IO::Memory.new
  body.write(Bytes[0xD1, 0xD3, 0x39, 0x64])
  body.write(bitmap)
  io = IO::Memory.new
  io.write_bytes(body.size.to_u32, IO::ByteFormat::BigEndian)
  io.write(body.to_slice)
  io.write_bytes(Digest::CRC32.checksum(body.to_slice), IO::ByteFormat::BigEndian)
  io.to_slice
end

describe "Iceberg format versions" do
  %w(v1_avro v1_orc v2_avro v2_orc v3_avro v3_parquet).each do |name|
    it "reads and continues the #{name} table of another implementation" do
      with_checked_pool do |pool|
        store, table = spark_table(name)
        table.metadata.format_version.should eq(name[1].to_i)
        sorted(table, pool).should eq(SPARK_ROWS)
        table.metadata.snapshots.first(1).each do |first|
          old = table.at_snapshot(first.snapshot_id)
          old.schema.column_names.should eq(%w(id s f b d ts p))
          sorted(old, pool, ["id", "f"]).should eq([[1_i64, 1.5_f32], [2_i64, nil], [3_i64, -0.5_f32], [4_i64, 2_f32]])
        end

        # Deletes and updates apply to files of any format.
        table.delete_where(Pred.eq("id", 3_i64), pool: pool, mode: name.starts_with?("v1") ? Iceberg::WriteMode::CopyOnWrite : Iceberg::WriteMode::MergeOnRead)
        table.update_where({"n" => 7} of String => Arrow::PredicateValue, Pred.eq("id", 1_i64), pool: pool)
        want = SPARK_ROWS.reject(&.[0].== 3).map(&.dup)
        want[0][7] = 7
        sorted(Table.open(store, "moved"), pool).should eq(want)
        table.rewrite_data_files(rewrite_all: true, pool: pool)
        sorted(Table.open(store, "moved"), pool).should eq(want)
        # The table's property says what new files are.
        table.active_files.map(&.file_format).uniq!.should eq([name.split('_')[1].upcase])

        if name == "v1_orc"
          table.upgrade_format_version(2)
          table.upgrade_format_version(3)
          sorted(Table.open(store, "moved"), pool).should eq(want)
        end
      end
    end
  end

  it "reads the row ids another implementation assigned" do
    with_checked_pool do |pool|
      %w(v3_avro v3_parquet).each do |name|
        _, table = spark_table(name)
        plan = table.plan_scan(columns: ["id"], metadata_columns: [Iceberg::MetadataColumns::ROW_ID, Iceberg::MetadataColumns::LAST_UPDATED_SEQUENCE_NUMBER])
        rows = batch_rows(plan.read_batches(pool: pool)).sort_by!(&.[0].as(Int64))
        rows.should eq([[1_i64, 0_i64, 1_i64], [3_i64, 3_i64, 1_i64], [4_i64, 2_i64, 4_i64], [5_i64, 4_i64, 3_i64]])
      end
    end
  end

  it "stores nanoseconds in version 3 tables only" do
    with_checked_pool do |pool|
      nanos = DT.timestamp(Arrow::TimeUnit::Nanosecond)
      zoned = DT.timestamp(Arrow::TimeUnit::Nanosecond, "UTC")
      schema = Arrow::Schema.new([Arrow::Field.new("t", nanos), Arrow::Field.new("z", zoned)])
      values = [1_709_208_000_123_456_789_i64, -1_i64, nil]
      store = Memory.new
      spec = Iceberg::IcebergPartitionSpec.from_schema(Iceberg::IcebergSchema.from_arrow_schema(schema, format_version: 3), [{"t", "day"}])
      table = Table.create(store, "t", schema, partition_spec: spec, format_version: 3)
      batch = Arrow::RecordBatch.new(schema, [nanos, zoned].map { |type| Arrow::Int64Array.from_nullable(values, pool: pool, data_type: type).as(Arrow::ColumnArray) })
      table.append([batch], pool)
      batch.release
      table = Table.open(store, "t")
      table.iceberg_schema.fields.map(&.type).should eq(%w(timestamp_ns timestamptz_ns))
      table_rows(table, pool).sort_by! { |r| r[0].as(Int64?) || 0_i64 }.should eq([[-1_i64] * 2, [nil] * 2, [values[0]] * 2])
      table.active_files.map(&.partition["t_day"]?).should contain("1969-12-31")
      table.plan_scan(predicates: [Pred.gt("t", 0_i64)]).active_files.size.should eq(1)
    end
  end

  it "keeps transforms with several arguments and unknown ones, without using them to prune" do
    with_checked_pool do |pool|
      store = Memory.new
      schema = Arrow::Schema.new([Arrow::Field.new("a", DT.int64), Arrow::Field.new("b", DT.int64)])
      table = Table.create(store, "t", schema, format_version: 3)
      batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64], pool: pool), Arrow::Int64Array.from_values([2_i64], pool: pool)] of Arrow::ColumnArray)
      table.append([batch], pool)

      json = JSON.parse(table.metadata.to_json_string).as_h
      json["partition-specs"].as_a << JSON.parse(%({"spec-id":1,"fields":[{"source-ids":[1,2],"field-id":1000,"name":"ab","transform":"zorder[2]"}]}))
      json["default-spec-id"] = JSON::Any.new(1_i64)
      json["last-partition-id"] = JSON::Any.new(1000_i64)
      store.put("t/metadata/v3.metadata.json", json.to_json.to_slice)
      store.put("t/metadata/version-hint.text", "3".to_slice)
      table = Table.open(store, "t")
      table_rows(table, pool).should eq([[1_i64, 2_i64]])
      # Nothing can be written with a transform whose values are not known.
      expect_raises(Arrow::Error, /zorder/) { table.append([batch], pool) }
      table.update_properties({"k" => "v"})
      JSON.parse(table.metadata.to_json_string)["partition-specs"][1]["fields"][0]["source-ids"].as_a.map(&.as_i).should eq([1, 2])
      table.replace_partition_spec([] of {String, String})
      table.append([batch], pool)
      table_rows(table, pool).size.should eq(2)
      batch.release
    end
  end

  it "keeps partition values of types that have no Arrow counterpart here" do
    uuids = {"f0000000-0000-4000-8000-000000000001", "10000000-0000-4000-8000-000000000002"}
    {
      {"uuid", uuids[0], uuids[1], {"type" => "fixed", "size" => 16, "logicalType" => "uuid"}, # ordered as signed numbers, like Java does
       UUID.new(uuids[0]).bytes.to_slice, UUID.new(uuids[1]).bytes.to_slice},
      {"fixed[3]", String.new(Bytes[0xff, 0, 1]), "abc", {"type" => "fixed", "size" => 3}, "abc".to_slice, Bytes[0xff, 0, 1]},
      {"time", "86399999999", "5", {"type" => "long", "logicalType" => "time-micros"}, Bytes[5, 0, 0, 0, 0, 0, 0, 0], Bytes[0xff, 0x5f, 0xd7, 0x1d, 0x14, 0, 0, 0]},
    }.each do |(type, high, low, avro, lower, upper)|
      schema = Iceberg::IcebergSchema.new(0, [Iceberg::IcebergField.new(1, "k", false, type)])
      spec = Iceberg::IcebergPartitionSpec.new(0, [Iceberg::PartitionField.new(1, 1000, "k", "identity")])
      entries = [high, low].map_with_index do |value, i|
        Iceberg::ManifestEntry.new(Iceberg::ManifestEntryStatus::Added, 1_i64, Iceberg::DataFile.new("data/#{i}.parquet", 10_i64, 1_i64, partition: {"k" => value}))
      end
      manifest, raw = Iceberg::ManifestFile.build_avro("m.avro", schema, spec, 1_i64, 1_i64, entries)

      header = JSON.parse(Arrow::Avro::OcfReader.new(IO::Memory.new(raw)).metadata["avro.schema"].try { |bytes| String.new(bytes) })
      partition = header["fields"].as_a.find!(&.["name"].==("data_file"))["type"]["fields"].as_a.find!(&.["name"].==("partition"))
      stored = partition["type"]["fields"][0]["type"][1]
      avro.each { |key, value| stored[key].should eq(value) }
      # Java takes a missing bound for "all values are null", and would skip the manifest.
      summary = manifest.partitions.not_nil![0]
      summary.lower_bound.should eq(lower)
      summary.upper_bound.should eq(upper)
      Iceberg::ManifestFile.parse_entries(raw, schema).map(&.data_file.partition["k"]).should eq([high, low])

      damaged = [Iceberg::ManifestEntry.new(Iceberg::ManifestEntryStatus::Added, 1_i64, Iceberg::DataFile.new("data/x.parquet", 10_i64, 1_i64, partition: {"k" => "x"}))]
      expect_raises(Arrow::SchemaError) { Iceberg::ManifestFile.build_avro("m.avro", schema, spec, 1_i64, 1_i64, damaged) }
    end
  end

  it "keeps UUIDs that others order differently in separate manifests" do
    store = Memory.new
    table = Table.create(store, "t", Arrow::Schema.new([Arrow::Field.new("k", DT.utf8_view), Arrow::Field.new("v", DT.int64)]))
    json = JSON.parse(table.metadata.to_json_string).as_h
    json["schemas"][0]["fields"][0].as_h["type"] = JSON::Any.new("uuid")
    json["partition-specs"].as_a << JSON.parse(%({"spec-id":1,"fields":[{"source-id":1,"field-id":1000,"name":"k","transform":"identity"}]}))
    json["default-spec-id"] = JSON::Any.new(1_i64)
    json["last-partition-id"] = JSON::Any.new(1000_i64)
    store.put("t/metadata/v1.metadata.json", json.to_json.to_slice)
    table = Table.open(store, "t")
    values = %w(f0000000-0000-4000-8000-000000000001 10000000-0000-4000-8000-000000000002 80000000-0000-4000-8000-000000000003 70000000-0000-4000-8000-000000000004)
    file = ->(value : String?, i : Int32) { Iceberg::DataFile.new("data/#{i}.parquet", 10_i64, 1_i64, partition: value ? {"k" => value} : {} of String => String) }
    table.append_files(values.map_with_index { |value, i| file.call(value, i) })
    values.each_with_index { |value, i| table.append_files([file.call(value, i + 10)]) }
    table.append_files([file.call(nil, 20)])

    ranges = -> {
      list = table.snapshot.not_nil!.manifest_list
      Iceberg::ManifestList.parse(store.get("t/#{list[/metadata.*/]}")).manifests.map do |m|
        summary = m.partitions.not_nil![0]
        {summary.lower_bound.try(&.[0]), summary.upper_bound.try(&.[0]), m.live_files_count}
      end
    }
    ranges.call.last(2).to_set.should eq(Set{ {0x80_u8, 0xf0_u8, 2}, {0x10_u8, 0x70_u8, 2} })
    table.rewrite_manifests
    ranges.call.to_set.should eq(Set{ {0x80_u8, 0xf0_u8, 4}, {0x10_u8, 0x70_u8, 4}, {nil, nil, 1} })
    # There is nothing left to combine.
    table.rewrite_manifests.should be_nil
    table.delete_files(["data/0.parquet"])
    table.active_files.size.should eq(8)
  end

  it "has columns of unknown type and recognises variants" do
    with_checked_pool do |pool|
      store = Memory.new
      schema = Arrow::Schema.new([Arrow::Field.new("a", DT.int64), Arrow::Field.new("nothing", DT.null)])
      expect_raises(Arrow::Error) { Table.create(Memory.new, "t", schema, format_version: 2) }
      table = Table.create(store, "t", schema, format_version: 3)
      batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64], pool: pool), Arrow::NullColumnArray.new(1)] of Arrow::ColumnArray)
      table.append([batch], pool)
      batch.release
      table.iceberg_schema.fields[1].type.should eq("unknown")
      table_rows(table, pool).should eq([[1_i64, nil]])
      # It may become any other type.
      table.update_column("nothing", data_type: DT.utf8_view)
      table_rows(Table.open(store, "t"), pool).should eq([[1_i64, nil]])

      variant = Iceberg::IcebergSchema.from_json_any(JSON.parse(%({"type":"struct","schema-id":0,"fields":[{"id":1,"name":"v","required":false,"type":"variant"}]})))
      variant.to_arrow_schema.fields[0].data_type.kind.struct?.should be_true
      variant.to_json_string.should contain(%("type":"variant"))
    end
  end
end

describe Iceberg::DeletionVector do
  it "decodes every kind of container another library writes, and encodes what it reads" do
    packed = "eNrtx7ENgzAARNGzKdJiZQQWoA5zsAEDIMoswNo4SpEdwnvS1+lqfpa5piTTs6RmyNl3629vR3u3FeBvBQAAAAAAAG6j9F7zdz/G3iMX46OjDQ=="
    bitmap = Compress::Zlib::Reader.open(IO::Memory.new(Base64.decode(packed)), &.getb_to_end)
    positions = Iceberg::DeletionVector.decode(positions_blob(bitmap), limit: 1_i64 << 40)
    positions.should eq((100_i64...5000_i64).to_a + [70_000_i64, 70_002_i64, 70_010_i64] + Array.new(5000) { |i| 196_608_i64 + 2 * i } + [(1_i64 << 32) + 7])
    # The same choice of containers.
    Iceberg::DeletionVector.encode(positions).should eq(positions_blob(bitmap))
    Iceberg::DeletionVector.decode(Iceberg::DeletionVector.encode([] of Int64), limit: 0_i64).should be_empty
  end

  it "refuses damaged vectors" do
    blob = Iceberg::DeletionVector.encode([1_i64, 5_i64, 90_000_i64])
    expect_raises(Arrow::Error, /beyond/) { Iceberg::DeletionVector.decode(blob, limit: 90_000_i64) }
    blob.size.times do |i|
      damaged = blob.dup
      damaged[i] ^= 0x55
      expect_raises(Arrow::Error) { Iceberg::DeletionVector.decode(damaged, limit: 100_000_i64) }
      expect_raises(Arrow::Error) { Iceberg::DeletionVector.decode(blob[0, i], limit: 100_000_i64) }
    end
    expect_raises(ArgumentError) { Iceberg::DeletionVector.encode([2_i64, 1_i64]) }
  end
end

describe Iceberg::Puffin do
  it "round-trips blobs and reads compressed ones" do
    plain = "{\"blobs\":[]}" * 30 + String.new(Bytes.new(64, &.to_u8))
    linked = "04224d186840a8010000000000003853000000cf7b22626c6f6273223a5b5d7d0c00ff4af031000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f00000000"
    checked = "04224d187c40a8010000000000004153000000cf7b22626c6f6273223a5b5d7d0c00ff4af031000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f8e8f0bc400000000b3695da6"
    blobs = [linked, checked].map { |hex| Iceberg::Puffin::Blob.new("sketch", [1, 2], hex.hexbytes, {"ndv" => "3"}, 5_i64, 6_i64) }
    data, entries = Iceberg::Puffin.write(blobs)
    Iceberg::Puffin.read_blobs(data).map(&.data).should eq(blobs.map(&.data))
    entries.map(&.offset).should eq([4_i64, 4_i64 + blobs[0].data.size])

    # The same file, but stating that its blobs are compressed.
    size = IO::ByteFormat::LittleEndian.decode(Int32, data[-12, 4])
    footer = String.new(data[data.size - 12 - size, size]).gsub(%("offset"), %("compression-codec":"lz4","offset"))
    io = IO::Memory.new
    io.write(data[0, data.size - 12 - size])
    io << footer
    io.write_bytes(footer.bytesize.to_i32, IO::ByteFormat::LittleEndian)
    io.write(Bytes.new(4))
    io << "PFA1"
    read = Iceberg::Puffin.read_blobs(io.to_slice)
    read.map { |blob| String.new(blob.data) }.should eq([plain, plain])
    read[0].properties.should eq({"ndv" => "3"})
    data.size.times { |i| expect_raises(Arrow::Error) { Iceberg::Puffin.read_blobs(data[0, i]) } }
  end

  it "refuses footers of another shape" do
    [%([]), %(5), %({"blobs":[5]}), %({"blobs":[[]]}), %({"blobs":{}}), %({})].each do |footer|
      io = IO::Memory.new
      io << "PFA1PFA1" << footer
      io.write_bytes(footer.bytesize.to_i32, IO::ByteFormat::LittleEndian)
      io.write(Bytes.new(4))
      io << "PFA1"
      expect_raises(Arrow::Error, "Puffin") { Iceberg::Puffin.read_metadata(io.to_slice) }
    end
  end
end

describe "Damaged Iceberg JSON" do
  it "is refused whatever values it has in place of others" do
    {JSON::Any.new(5_i64), JSON::Any.new("x"), JSON::Any.new([JSON::Any.new(1_i64)]), JSON::Any.new(nil)}.each do |json|
      expect_raises(Arrow::Error) { Iceberg::SnapshotRef.from_json_any(json) }
      expect_raises(Arrow::Error) { Iceberg::IcebergSnapshot.from_json_any(json) }
      expect_raises(Arrow::Error) { Iceberg::IcebergSchema.from_json_any(json) }
      expect_raises(Arrow::Error) { Iceberg::IcebergField.from_json_any(json) }
      expect_raises(Arrow::Error) { Iceberg::IcebergPartitionSpec.from_json_any(json) }
      expect_raises(Arrow::Error) { Iceberg::PartitionField.from_json_any(json) }
      expect_raises(Arrow::Error) { Iceberg::DataFile.from_json_any(json) }
      expect_raises(Arrow::Error) { Iceberg::ManifestEntry.from_json_any(json) }
      expect_raises(Arrow::Error) { Iceberg::ManifestFile.from_json_any(json) }
      expect_raises(Arrow::Error) { Iceberg::ManifestList.from_json_string(json.to_json) }
      expect_raises(Arrow::Error) { Iceberg::NameMapping.parse("[#{json.to_json}]") }
      {"metadata-log", "sort-orders", "statistics", "encryption-keys"}.each do |key|
        text = %({"format-version":2,"table-uuid":"u","location":"l","schemas":[],"#{key}":[#{json.to_json}]})
        expect_raises(Arrow::Error) { Iceberg::TableMetadata.from_json_string(text) }
      end
      text = %({"format-version":2,"table-uuid":"u","location":"l","schemas":[],"refs":{"a":#{json.to_json}}})
      expect_raises(Arrow::Error) { Iceberg::TableMetadata.from_json_string(text) }
    end
  end

  it "releases variant columns without metadata" do
    with_checked_pool do |pool|
      column = Arrow::StructArray.new(["value", "typed_value"], [Arrow::Int64Array.from_values([1_i64], pool: pool), Arrow::Int64Array.from_values([2_i64], pool: pool)] of Arrow::ColumnArray)
      expect_raises(Arrow::Error) { Iceberg::Variants.plain(column, Iceberg::IcebergField.new(1, "v", false, "variant").to_arrow_type, pool) }
      column.release
    end
  end
end

describe "Data files of Iceberg tables" do
  it "applies equality deletes of a spec that lost all of its fields to all partitions" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([Arrow::Field.new("id", DT.int64), Arrow::Field.new("p", DT.int64)])
      row = ->(id : Int64) { Arrow::RecordBatch.new(schema, [id, 1_i64].map { |value| Arrow::Int64Array.from_values([value], pool: pool).as(Arrow::ColumnArray) }) }
      spec = Iceberg::IcebergPartitionSpec.from_schema(Iceberg::IcebergSchema.from_arrow_schema(schema), [{"p", "identity"}])
      table = Table.create(store, "t", schema, partition_spec: spec, format_version: 1)
      {1_i64, 2_i64}.each { |id| row.call(id).tap { |batch| table.append([batch], pool) }.release }
      table.replace_partition_spec([] of {String, String})
      table.metadata.default_partition_spec.fields.map(&.transform).should eq(["void"])
      table.upgrade_format_version(2)
      # As Flink writes them; the file itself is that of another table.
      other = Table.create(store, "other", schema)
      keys = row.call(2_i64)
      key = keys.project([0])
      row.call(2_i64).tap { |batch| other.append([batch], pool) }.release
      other.write_equality_deletes([key], pool: pool)
      key.release
      keys.release
      source = other.active_delete_files.first
      store.put("t/data/eq.parquet", store.get("other/#{source.file_path.lchop(other.metadata.location).lstrip('/')}"))
      table.add_delete_file(Iceberg::DataFile.new("data/eq.parquet", 1_i64, source.file_size_in_bytes, content: 2, equality_ids: [1], partition_spec_id: table.metadata.default_spec_id))
      table_rows(Table.open(store, "t"), pool, ["id"]).should eq([[1_i64]])
    end
  end

  it "reads a null partition value as null, not as the default of the column" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([Arrow::Field.new("id", DT.int64)])
      batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64], pool: pool)] of Arrow::ColumnArray)
      size = Arrow::Dataset::ParquetIO.write_batches(store, "t/data/bare.parquet", schema, [batch], pool: pool)
      batch.release
      table = Table.create(store, "t", schema, format_version: 3)
      table.add_column("p", DT.int64, initial_default: 7_i64)
      table.replace_partition_spec([{"p", "identity"}])
      table.append_files([Iceberg::DataFile.new("data/bare.parquet", 1_i64, size, partition_spec_id: table.metadata.default_spec_id)])
      table_rows(table, pool).should eq([[1_i64, nil]])
      plan = table.plan_scan(metadata_columns: [Iceberg::MetadataColumns::POS])
      batch_rows(plan.read_batches(pool: pool)).should eq([[1_i64, nil, 0_i64]])
    end
  end
end
