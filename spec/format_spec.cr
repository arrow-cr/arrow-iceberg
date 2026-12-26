require "./spec_helper"
require "file_utils"

private alias Table = Arrow::Iceberg::IcebergTable
private alias Transform = Arrow::Iceberg::PartitionTransform
private alias DT = Arrow::DataType
private alias Pred = Arrow::Predicate

private MICROS = Arrow::TimeUnit::Microsecond

# Table written by pyiceberg 0.12: partitioned by year(ts), later by bucket[4](a), with a
# renamed, a dropped, a re-added, and two promoted columns, a row-level delete, and a tag.
private def pyiceberg_store : ObjectStore::MemoryObjectStore
  store = ObjectStore::MemoryObjectStore.new
  root = "#{__DIR__}/fixtures/pyiceberg/"
  Dir.glob("#{root}**/*") { |f| store.put("wh/#{f.lchop(root)}", File.read(f).to_slice) if File.file?(f) }
  store
end

private def pyiceberg_metadata(store) : String
  store.list("wh/events/metadata/").find!(&.ends_with?(".metadata.json"))
end

private def rows(table : Table, pool, predicates = [] of Pred, columns : Array(String)? = nil) : Array(Array(Arrow::PredicateValue))
  batches = table.read_batches(predicates: predicates, columns: columns, pool: pool)
  out = [] of Array(Arrow::PredicateValue)
  batches.each do |b|
    b.row_count.times do |i|
      row = b.selection.try(&.[i].to_i32) || i
      out << b.columns.map { |c| Arrow::Iceberg::StatsCollector.extract_value(c, row).as(Arrow::PredicateValue) }
    end
    b.release
  end
  out
end

private def schema(*fields : {String, DT}) : Arrow::Schema
  Arrow::Schema.new(fields.map { |(n, t)| Arrow::Field.new(n, t, nullable: true) }.to_a)
end

private def longs(pool, values : Array(Int64?), type = DT.int64)
  Arrow::Int64Array.from_nullable(values, pool: pool, data_type: type)
end

private def append(table : Table, pool, columns : Array(Arrow::ColumnArray), schema = table.schema, **options)
  batch = Arrow::RecordBatch.new(schema, columns)
  table.append([batch], pool, **options)
ensure
  batch.try(&.release)
end

private def write_deletes(store, table : Table, name : String, ids : Array(Int32), column : Arrow::ColumnArray, field : String, pool, partition = {} of String => String)
  batch = Arrow::RecordBatch.new(schema({field, column.data_type}), [column] of Arrow::ColumnArray)
  size = Arrow::Dataset::ParquetIO.write_batches(store, "#{table.table_path}/data/#{name}", batch.schema, [batch], pool: pool)
  table.add_delete_file(Arrow::Iceberg::DataFile.new("data/#{name}", batch.row_count.to_i64, size, content: 2, equality_ids: ids, partition: partition))
ensure
  batch.try(&.release)
end

private def with_tmp_store(&)
  dir = File.tempname("arrow-iceberg-format")
  Dir.mkdir_p(dir)
  begin
    yield ObjectStore::LocalObjectStore.new(root: dir), File.expand_path(dir)
  ensure
    FileUtils.rm_rf(dir)
  end
end

# Lets other fibers run in the middle of every commit, like a store doing network I/O.
private class YieldingStore < ObjectStore::MemoryObjectStore
  @calls = 0

  def put_if_absent(path : String, data : Bytes) : Bool
    (@calls = @calls + 1).remainder(5).times { Fiber.yield }
    super
  end
end

describe "Iceberg table format" do
  it "reads tables written by pyiceberg" do
    with_checked_pool do |pool|
      store = pyiceberg_store
      table = Table.open_metadata(store, "wh/events", pyiceberg_metadata(store))
      table.schema.column_names.should eq(%w[a z ts dc y x])
      rows(table, pool).sort_by!(&.[0].as(Int64)).should eq([
        [1_i64, "one", -1_i64, -125_i128, nil, nil],
        [3_i64, "three", 1_709_208_000_000_000_i64, 375_i128, nil, nil],
        [4_i64, "four", nil, 0_i128, nil, nil],
        [1_i64 << 40, "five", -18_489_600_000_000_i64, 500_i128, "why", 99_i64],
      ])
      first = table.at_snapshot(table.metadata.refs["first"]["snapshot-id"].as_i64)
      first.schema.column_names.should eq(%w[a x y ts dc])
      rows(first, pool, columns: ["y"]).flatten.compact.map(&.as(Int64)).sort!.should eq([10_i64, 20_i64, 30_i64, 40_i64])
    end
  end

  it "prunes with the partition spec each file was written with" do
    with_checked_pool do |pool|
      store = pyiceberg_store
      table = Table.open_metadata(store, "wh/events", pyiceberg_metadata(store))
      rows(table, pool, [Pred.eq("a", 3_i64)]).map(&.[1]).should contain("three")
      rows(table, pool, [Pred.lt("ts", 0_i64)]).map(&.[1]).should contain("one")
      table.plan_scan(predicates: [Pred.lt("ts", 0_i64)]).pruned_files.should be >= 1
      table.active_files.compact_map(&.partition["ts year"]?).sort!.should eq(["1969", "2024"])
    end
  end

  it "implements the transform test vectors of the specification" do
    ts = DT.timestamp(MICROS)
    {
      {34, DT.int32, 2_017_239_379}, {34_i64, DT.int64, 2_017_239_379},
      {17_486, DT.date32, -653_330_422}, {1_510_871_468_000_000_i64, ts, -2_047_944_441},
      {1_510_871_468_000_000_000_i64, DT.timestamp(Arrow::TimeUnit::Nanosecond), -2_047_944_441},
      {"iceberg", DT.utf8_view, 1_210_000_089}, {Bytes[0, 1, 2, 3], DT.binary_view, -188_683_207},
      {1420_i128, DT.decimal128(4, 2), -500_754_589},
    }.each do |(value, type, hash)|
      Transform.apply("bucket[#{Int32::MAX}]", value, type).should eq(((hash & Int32::MAX) % Int32::MAX).to_s)
    end

    before = -1_i64
    {"year" => {"1969", -1}, "month" => {"1969-12", -1}, "day" => {"1969-12-31", -1}, "hour" => {"1969-12-31-23", -1}}.each do |transform, (label, ordinal)|
      Transform.apply(transform, before, ts).should eq(label)
      Transform.temporal_ordinal(transform, label).should eq(ordinal)
      Transform.temporal_label(transform, ordinal).should eq(label)
    end
    Transform.temporal_label("day", -719_528).should eq("0000-01-01")
    Transform.temporal_ordinal("day", "10000-01-01").should eq(2_932_897)
    Transform.apply("truncate[50]", 1065_i128, DT.decimal128(9, 2)).should eq("10.50")
    Transform.apply("truncate[2]", Bytes[1, 2, 3], DT.binary_view).should eq("\u0001\u0002")
  end

  it "stores temporal partitions as integers and splits batches by partition" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      s = schema({"ts", DT.timestamp(MICROS)}, {"v", DT.decimal128(9, 2)})
      table = Table.create(store, "t", s, partition_spec: Arrow::Iceberg::PartitionSpec.from_schema(s, [{"ts", "month"}]))
      append(table, pool, [
        longs(pool, [-1_i64, 0_i64, nil, -5_i64] of Int64?, s[0].data_type),
        Arrow::Decimal128Array.from_nullable([1_i128, 2_i128, nil, -150_i128], pool: pool, data_type: s[1].data_type),
      ] of Arrow::ColumnArray)
      files = table.active_files
      files.map(&.partition["ts_month"]?).to_set.should eq(Set{"1969-12", "1970-01", nil})
      files.find! { |f| f.partition["ts_month"]? == "1969-12" }.lower_bounds[2].should eq("-1.50")
      rows(table, pool, [Pred.lt("ts", 0_i64)]).size.should eq(2)

      manifest = store.get(store.list("t/metadata/").find!(&.ends_with?("m0.avro")))
      Arrow::Avro::OcfReader.new(IO::Memory.new(manifest)).schema.to_json.should contain(%("name":"ts_month","type":["null","int"]))

      expect_raises(Arrow::SchemaError, /1970-01/) do
        append(table, pool, [longs(pool, [0_i64] of Int64?, s[0].data_type), Arrow::Decimal128Array.from_nullable([nil] of Int128?, pool: pool, data_type: s[1].data_type)] of Arrow::ColumnArray, partition_values: {"ts_month" => "1999-01"})
      end
    end
  end

  it "keeps partition values from escaping the table directory" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      s = schema({"k", DT.utf8_view})
      table = Table.create(store, "t", s, partition_spec: Arrow::Iceberg::PartitionSpec.identity(s, ["k"]))
      append(table, pool, [Arrow::Utf8ViewArray.from_values(["../../x", "a/b"], pool: pool)] of Arrow::ColumnArray)
      store.list("").all?(&.starts_with?("t/")).should be_true
      store.list("t/data/").all? { |f| f.count('/') == 3 }.should be_true
      rows(table, pool).flatten.map(&.as(String)).sort!.should eq(["../../x", "a/b"])
    end
  end

  it "applies equality deletes to older files only" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      table = Table.create(store, "t", schema({"id", DT.int64}, {"n", DT.int64}))
      append(table, pool, [longs(pool, [1_i64, 2_i64, 3_i64] of Int64?), longs(pool, [nil, 7_i64, 8_i64] of Int64?)] of Arrow::ColumnArray)
      write_deletes(store, table, "a.parquet", [1], longs(pool, [2_i64] of Int64?), "id", pool)
      append(table, pool, [longs(pool, [2_i64] of Int64?), longs(pool, [9_i64] of Int64?)] of Arrow::ColumnArray)
      # Parallel scans return files in no particular order.
      rows(table, pool).to_set.should eq([[1_i64, nil], [2_i64, 9_i64], [3_i64, 8_i64]].to_set)

      # Null equals null.
      write_deletes(store, table, "b.parquet", [2], longs(pool, [nil] of Int64?), "n", pool)
      rows(table, pool, columns: ["id"]).map(&.first).to_set.should eq(Set{2_i64, 3_i64})
    end
  end

  it "limits equality deletes to their partition" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      s = schema({"id", DT.int64}, {"n", DT.int64})
      table = Table.create(store, "t", s, partition_spec: Arrow::Iceberg::PartitionSpec.identity(s, ["id"]))
      append(table, pool, [longs(pool, [1_i64, 2_i64] of Int64?), longs(pool, [5_i64, 5_i64] of Int64?)] of Arrow::ColumnArray)
      write_deletes(store, table, "a.parquet", [2], longs(pool, [5_i64] of Int64?), "n", pool, partition: {"id" => "1"})
      rows(table, pool).should eq([[2_i64, 5_i64]])
    end
  end

  it "matches position deletes by full path and rejects unknown files" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      table = Table.create(store, "t", schema({"id", DT.int64}))
      append(table, pool, [longs(pool, [1_i64, 2_i64] of Int64?)] of Arrow::ColumnArray)
      file = table.active_files[0]

      Arrow::Dataset::PositionalDeletes.write_parquet_delete_file(store, "t/data/other.parquet", {"elsewhere/#{File.basename(file.file_path)}" => [0_i64]}, pool: pool)
      table.add_delete_file(Arrow::Iceberg::DataFile.new("data/other.parquet", 1_i64, store.head("t/data/other.parquet").size, content: 1))
      rows(table, pool).size.should eq(2)

      expect_raises(Arrow::Iceberg::Error, /not an active data file/) { table.write_position_deletes({"data/none.parquet" => [0_i64]}, pool) }
      table.write_position_deletes({file.file_path => [0_i64]}, pool)
      rows(table, pool).should eq([[2_i64]])

      store.delete(store.list("t/data/").find!(&.includes?("pos-delete")))
      expect_raises(Arrow::Iceberg::NotFoundError, /delete file/) { rows(Table.open(store, "t"), pool) }
    end
  end

  it "resolves columns by field id across schema changes" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      table = Table.create(store, "t", schema({"a", DT.int32}, {"b", DT.int64}))
      append(table, pool, [Arrow::Int32Array.from_values([1], pool: pool), longs(pool, [10_i64] of Int64?)] of Arrow::ColumnArray)
      table.evolve_schema(schema({"a", DT.int64}))
      table.evolve_schema(schema({"b", DT.int64}, {"a", DT.int64}))
      append(table, pool, [longs(pool, [20_i64] of Int64?), longs(pool, [1_i64 << 33] of Int64?)] of Arrow::ColumnArray)
      rows(table, pool).sort_by(&.last.as(Int64)).should eq([[nil, 1_i64], [20_i64, 1_i64 << 33]])
      rows(table, pool, [Pred.eq("a", 1_i64)]).should contain([nil, 1_i64])

      expect_raises(Arrow::SchemaError, /Cannot change/) { table.evolve_schema(schema({"b", DT.utf8_view}, {"a", DT.int64})) }
      expect_raises(Arrow::SchemaError, /does not exist/) { append(table, pool, [longs(pool, [1_i64] of Int64?)] of Arrow::ColumnArray, schema: schema({"zzz", DT.int64})) }
      expect_raises(Arrow::SchemaError, /holds int64/i) { append(table, pool, [Arrow::Utf8ViewArray.from_values(["x"], pool: pool)] of Arrow::ColumnArray, schema: schema({"a", DT.utf8_view})) }

      mapping = JSON.parse(table.metadata.to_json_string)["properties"]["schema.name-mapping.default"].as_s
      names = JSON.parse(mapping).as_a.flat_map(&.["names"].as_a.map(&.as_s))
      names.should eq(names.uniq)
    end
  end

  it "records field ids, absolute locations, and microseconds" do
    with_checked_pool do |pool|
      with_tmp_store do |store, dir|
        ns = DT.timestamp(Arrow::TimeUnit::Nanosecond)
        table = Table.create(store, "wh/t", schema({"t", ns}))
        append(table, pool, [longs(pool, [-1_500_i64, 2_500_i64] of Int64?, ns)] of Arrow::ColumnArray)
        table.metadata.location.should eq("file://#{dir}/wh/t")
        file = table.active_files[0]
        file.file_path.should start_with("file://#{dir}/wh/t/data/")
        {file.lower_bounds[1], file.upper_bounds[1]}.should eq({"-2000", "3000"})
        columns = Arrow::Iceberg::ParquetFooter.read_columns(store, file.file_path.lchop("file://#{dir}/"), file.file_size_in_bytes, nil)
        columns.map(&.field_id).should eq([1])

        # The table keeps working after being moved.
        File.rename("#{dir}/wh", "#{dir}/moved")
        rows(Table.open(store, "moved/t"), pool).should eq([[-1_500_i64], [2_500_i64]])
      end
    end
  end

  it "keeps metadata it does not interpret when committing" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      table = Table.create(store, "t", schema({"id", DT.int64}))
      append(table, pool, [longs(pool, [1_i64] of Int64?)] of Arrow::ColumnArray)
      path = "t/metadata/v2.metadata.json"
      json = JSON.parse(String.new(store.get(path))).as_h
      id = json["current-snapshot-id"]
      json["refs"] = JSON.parse(%({"main":{"snapshot-id":#{id},"type":"branch","max-ref-age-ms":5},"v1":{"snapshot-id":#{id},"type":"tag"}}))
      json["sort-orders"] = JSON.parse(%([{"order-id":1,"fields":[{"transform":"identity","source-id":1,"direction":"asc","null-order":"nulls-first"}]}]))
      json["default-sort-order-id"] = JSON::Any.new(1_i64)
      json["statistics"] = JSON.parse(%([{"snapshot-id":#{id}}]))
      json["snapshot-log"] = JSON.parse(%([{"timestamp-ms":5,"snapshot-id":#{id}}]))
      store.put(path, json.to_json.to_slice)

      table = Table.open(store, "t")
      append(table, pool, [longs(pool, [2_i64] of Int64?)] of Arrow::ColumnArray)
      after = JSON.parse(table.metadata.to_json_string)
      {"sort-orders", "default-sort-order-id", "statistics"}.each { |k| after[k].should eq(json[k]) }
      after["refs"]["v1"].should eq(json["refs"]["v1"])
      after["refs"]["main"]["max-ref-age-ms"].as_i.should eq(5)
      after["snapshot-log"].as_a.size.should eq(2)
      after["metadata-log"].as_a.last["metadata-file"].as_s.should end_with("v2.metadata.json")
      table.metadata.snapshot_as_of(6_i64).try(&.snapshot_id).should eq(id.as_i64)
    end
  end

  it "finds the newest version despite a stale hint and reports missing snapshots" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      table = Table.create(store, "t", schema({"id", DT.int64}))
      append(table, pool, [longs(pool, [1_i64] of Int64?)] of Arrow::ColumnArray)
      store.put("t/metadata/version-hint.text", "1".to_slice)
      rows(Table.open(store, "t"), pool).should eq([[1_i64]])

      expect_raises(Arrow::Iceberg::NotFoundError, /no snapshot 42/) { table.at_snapshot(42_i64) }
      expect_raises(Arrow::Iceberg::NotFoundError, /no snapshot 42/) { Table.open(store, "t", snapshot_id: 42_i64).plan_scan }
      raw = String.new(store.get("t/metadata/v2.metadata.json")).sub(/"current-snapshot-id":\d+/, %("current-snapshot-id":42))
      store.put("t/metadata/v2.metadata.json", raw.to_slice)
      expect_raises(Arrow::Iceberg::Error, /no snapshot 42/) { rows(Table.open(store, "t"), pool) }
    end
  end

  it "never overwrites the manifests of a concurrent writer" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      Table.create(store, "t", schema({"id", DT.int64}))
      writers = Array.new(8) { Table.open(store, "t") }
      done = Channel(Exception?).new
      writers.each_with_index do |writer, i|
        spawn do
          append(writer, pool, [longs(pool, [i.to_i64] of Int64?)] of Arrow::ColumnArray, timestamp_ms: 1_000_i64, max_retries: 50)
          done.send(nil)
        rescue ex
          done.send(ex)
        end
      end
      writers.size.times { done.receive.try { |ex| raise ex } }
      rows(Table.open(store, "t"), pool).flatten.map(&.as(Int64)).sort!.should eq((0_i64...8_i64).to_a)
    end
  end

  it "ignores deleted manifest entries regardless of manifest order" do
    entry = ->(status : Arrow::Iceberg::ManifestEntryStatus) {
      Arrow::Iceberg::ManifestEntry.new(status, 7_i64, Arrow::Iceberg::DataFile.new("data/f.parquet", 1_i64, 10_i64), 1_i64)
    }
    ischema = Arrow::Iceberg::IcebergSchema.from_arrow_schema(schema({"id", DT.int64}))
    spec = Arrow::Iceberg::PartitionSpec.unpartitioned
    store = ObjectStore::MemoryObjectStore.new
    list = [Arrow::Iceberg::ManifestEntryStatus::Existing, Arrow::Iceberg::ManifestEntryStatus::Deleted].map_with_index do |status, i|
      mf, avro = Arrow::Iceberg::ManifestFile.build_avro("metadata/#{i}.avro", ischema, spec, 1_i64, 7_i64, [entry.call(status)])
      store.put("t/metadata/#{i}.avro", avro)
      mf
    end
    store.put("t/metadata/l.avro", Arrow::Iceberg::ManifestList.new(list).to_avro_ocf)
    snapshot = Arrow::Iceberg::IcebergSnapshot.new(7_i64, 1_i64, 1_i64, "metadata/l.avro")
    meta = Arrow::Iceberg::IcebergTableMetadata.new("u", "t", [ischema], snapshots: [snapshot], current_snapshot_id: 7_i64)
    store.put("t/metadata/v1.metadata.json", meta.to_json_string.to_slice)
    Table.open(store, "t").active_files.map(&.file_path).should eq(["data/f.parquet"])
  end

  it "raises clean errors for damaged or unsupported files" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      table = Table.create(store, "t", schema({"id", DT.int64}))
      append(table, pool, [longs(pool, [1_i64] of Int64?)] of Arrow::ColumnArray)
      store.list("t/metadata/").select(&.ends_with?(".avro")).each do |path|
        intact = store.get(path)
        [intact.size - 1, intact.size // 2, 40, 5].each do |size|
          store.put(path, intact[0, size])
          expect_raises(Arrow::Error) { rows(Table.open(store, "t"), pool) }
        end
        store.put(path, intact)
      end
      raw = String.new(store.get("t/metadata/v2.metadata.json"))
      ["", "[]", raw[0, 90], raw.sub(%("format-version":2), %("format-version":3)), raw.sub(%("type":"long"), %("type":"uuid"))].each do |json|
        store.put("t/metadata/v2.metadata.json", json.to_slice)
        expect_raises(Arrow::Error) { rows(Table.open(store, "t"), pool) }
      end
      store.put("t/metadata/v2.metadata.json", raw.to_slice)

      table = Table.open(store, "t")
      table.add_delete_file(Arrow::Iceberg::DataFile.new("data/x.avro", 1_i64, 1_i64, file_format: "LANCE", content: 1))
      expect_raises(Arrow::UnsupportedError, /LANCE/) { rows(table, pool) }
    end
  end

  it "keeps every commit of fibers sharing one table" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
      table = Arrow::Iceberg::IcebergTable.create(YieldingStore.new, "t", schema)
      done = Channel(Exception?).new
      8.times do |i|
        spawn do
          batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([i.to_i64], pool: pool)] of Arrow::ColumnArray)
          begin
            table.append([batch], pool: pool, max_retries: 100)
            table.refresh
          ensure
            batch.release
          end
          done.send(nil)
        rescue ex
          done.send(ex)
        end
      end
      8.times { done.receive.try { |ex| raise ex } }

      ids = [] of Int64
      table.read_batches(pool: pool).each do |batch|
        ids.concat(batch["id"].as(Arrow::Int64Array).to_a.compact)
        batch.release
      end
      ids.sort.should eq((0_i64..7_i64).to_a)
      table.snapshots.size.should eq(8)
    end
  end

  it "releases everything when a required column turns out to hold nulls" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: true)])
      store = ObjectStore::MemoryObjectStore.new
      table = Table.create(store, "t", schema)
      batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_nullable([1_i64, nil, 3_i64], pool: pool)] of Arrow::ColumnArray)
      begin
        table.append([batch], pool: pool)
      ensure
        batch.release
      end
      table.write_position_deletes({table.active_files.first.file_path => [0_i64]}, pool: pool)
      path = "t/metadata/v3.metadata.json"
      store.put(path, String.new(store.get(path)).gsub(%("required":false), %("required":true)).to_slice)
      expect_raises(Arrow::SchemaError) { rows(Table.open(store, "t"), pool) }
    end
  end
end
