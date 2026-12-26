require "./spec_helper"

private alias Iceberg = Arrow::Iceberg
private alias Table = Arrow::Iceberg::IcebergTable
private alias DT = Arrow::DataType
private alias Pred = Arrow::Predicate
private alias Memory = ObjectStore::MemoryObjectStore

private def field(name : String, type : DT, nullable = true, metadata : Hash(String, String)? = nil) : Arrow::Field
  Arrow::Field.new(name, type, nullable: nullable, metadata: metadata)
end

private UUID_FIELD    = field("u", DT.fixed_size_binary(16), metadata: {"ARROW:extension:name" => "arrow.uuid"})
private VARIANT_FIELD = field("v", DT.struct_type([field("metadata", DT.binary_view, false), field("value", DT.binary_view)]), metadata: {"ARROW:extension:name" => "arrow.parquet.variant"})

private def all_types : Arrow::Schema
  Arrow::Schema.new([
    field("id", DT.int32, false), UUID_FIELD, field("f", DT.fixed_size_binary(3)), field("t", DT.time64(Arrow::TimeUnit::Microsecond)),
    field("b", DT.binary_view), field("n", DT.timestamp(Arrow::TimeUnit::Nanosecond)), field("z", DT.timestamp(Arrow::TimeUnit::Nanosecond, "UTC")),
    VARIANT_FIELD, field("nothing", DT.null), field("s", DT.struct_type([UUID_FIELD.with_name("inner"), field("at", DT.time64(Arrow::TimeUnit::Microsecond))])),
  ])
end

private ROWS = [
  %({"id":1,"u":"f79c3e09-677c-4bbd-a479-3f349cb785e7","f":"000102","t":"22:31:08.000000","b":"00ff","n":"2024-02-29T12:00:00.123456789","z":"1969-12-31T23:59:59.999999999+00:00","v":{"a":[1,null,"x"]},"nothing":null,"s":{"inner":"00000000-0000-0000-0000-000000000001","at":"00:00:00.000001"}}),
  %({"id":2,"u":null,"f":null,"t":null,"b":null,"n":null,"z":null,"v":null,"nothing":null,"s":null}),
  %({"id":3,"u":"0a9c3e09-677c-4bbd-a479-3f349cb785e7","f":"ffffff","t":"00:00:00.000000","b":"","n":"1970-01-01T00:00:00.000000000","z":"2262-01-01T00:00:00.000000000+00:00","v":7,"nothing":null,"s":{"inner":null,"at":null}}),
]

private def new_table(format : String, schema = all_types, **options) : Table
  Table.create(Memory.new, "t", schema, **options, format_version: 3, properties: {"write.format.default" => format})
end

private def append(table : Table, rows : Array(String), pool) : Nil
  batch = json_batch(table.iceberg_schema, "[#{rows.join(',')}]", pool)
  table.append([batch], pool)
ensure
  batch.try(&.release)
end

private def reopened(table : Table) : Table
  Table.open(table.store, "t")
end

private def files(table : Table, predicate : Pred) : Int32
  table.plan_scan(predicates: [predicate]).active_files.size
end

describe "Iceberg column types" do
  %w(parquet orc avro).each do |format|
    it "stores every type of version 3 in #{format} files" do
      with_checked_pool do |pool|
        table = new_table(format)
        table.iceberg_schema.fields.map(&.type).should eq(%w(int uuid fixed[3] time binary timestamp_ns timestamptz_ns variant unknown struct))
        ROWS.each { |row| append(table, [row], pool) }
        table = reopened(table)
        json_rows(table, pool).map { |row| JSON.parse(row) }.should eq(ROWS.map { |row| JSON.parse(row) })

        table.delete_where(Pred.eq("u", "f79c3e09-677c-4bbd-a479-3f349cb785e7"), pool: pool)
        table.update_where({"t" => "01:02:03", "f" => "0a0b0c"} of String => Arrow::PredicateValue, Pred.eq("t", "00:00:00"), pool: pool)
        want = [ROWS[1], ROWS[2].sub("00:00:00.000000", "01:02:03.000000").sub("ffffff", "0a0b0c")]
        json_rows(reopened(table), pool).map { |row| JSON.parse(row) }.should eq(want.map { |row| JSON.parse(row) })
        table.delete_where(Pred.is_not_null("s.inner"), pool: pool)
        table.delete_where(Pred.is_null("s"), pool: pool)
        json_rows(reopened(table), pool, ["id"]).should eq([%({"id":3})])
      end
    end
  end

  it "prunes by the bounds of these types" do
    with_checked_pool do |pool|
      table = new_table("parquet")
      ROWS.each { |row| append(table, [row], pool) }
      table = reopened(table)
      files(table, Pred.eq("u", "f79c3e09-677c-4bbd-a479-3f349cb785e7")).should eq(1)
      files(table, Pred.gt("t", "12:00:00")).should eq(1)
      files(table, Pred.eq("f", Bytes[0, 1, 2])).should eq(1)
      files(table, Pred.gt("n", 5_i64)).should eq(1)
      files(table, Pred.eq("s.at", "00:00:00.000001")).should eq(1)
      files(table, Pred.is_not_null("v")).should eq(2)
    end
  end

  it "partitions by times, UUIDs, and binary values" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new(all_types.fields[0..4])
      %w(identity bucket[7]).each do |transform|
        names = %w(u t b).map { |name| {name, transform} }
        spec = Iceberg::IcebergPartitionSpec.from_schema(Iceberg::IcebergSchema.from_arrow_schema(schema, format_version: 3), names)
        table = new_table("parquet", schema, partition_spec: spec)
        rows = ROWS.map { |row| JSON.parse(row).as_h.select(schema.column_names).to_json }
        append(table, rows, pool)
        table = reopened(table)
        table.active_files.size.should eq(3)
        json_rows(table, pool).should eq(rows)
        files(table, Pred.eq("u", "f79c3e09-677c-4bbd-a479-3f349cb785e7")).should eq(1)
        files(table, Pred.eq("t", "22:31:08")).should eq(1)
      end
    end
  end

  it "hashes as the Iceberg specification says" do
    transform = Iceberg::PartitionTransform
    bucket = "bucket[2147483647]"
    {
      {81_068_000_000_i64, DT.time64(Arrow::TimeUnit::Microsecond), "time"}                                   => -662762989,
      {UUID.new("f79c3e09-677c-4bbd-a479-3f349cb785e7").bytes.to_slice.dup, DT.fixed_size_binary(16), "uuid"} => 1488055340,
      {Bytes[0, 1, 2, 3], DT.fixed_size_binary(4), "fixed[4]"}                                                => -188683207,
    }.each { |(value, type, name), hash| transform.apply(bucket, value, type, name).should eq(((hash & Int32::MAX) % 2147483647).to_s) }
  end

  it "fills columns added later with defaults of any type" do
    with_checked_pool do |pool|
      %w(parquet orc avro).each do |format|
        table = new_table(format, Arrow::Schema.new([field("id", DT.int32)]))
        append(table, [%({"id":1})], pool)
        text = ->(json : String) { JSON.parse(json) }
        table.add_column(UUID_FIELD)
        table.add_column("t", DT.time64(Arrow::TimeUnit::Microsecond), initial_default: "10:00:00")
        table.add_column("f", DT.fixed_size_binary(2), initial_default: Bytes[1, 2])
        table.add_column("d", DT.decimal128(5, 2), initial_default: text.call(%("1.50")))
        table.add_column("l", DT.list(field("element", DT.int32)), initial_default: text.call("[1,null]"))
        table.add_column("m", DT.map(field("key", DT.utf8_view, false), field("value", DT.int64)), initial_default: text.call(%({"keys":["a"],"values":[2]})))
        table.add_column("s", DT.struct_type([field("x", DT.int32)]), initial_default: text.call("{}"))
        table.add_column("s.y", DT.int32, initial_default: 9)
        expect_raises(Arrow::SchemaError) { table.add_column("w", DT.list(field("element", DT.int32)), initial_default: text.call("3")) }
        expect_raises(Arrow::SchemaError) { table.add_column("w", DT.struct_type([field("x", DT.int32)]), initial_default: text.call(%({"x":1}))) }
        json_rows(reopened(table), pool).should eq([%({"id":1,"u":null,"t":"10:00:00.000000","f":"0102","d":"1.50","l":[1,null],"m":[["a",2]],"s":{"x":null,"y":9}})])
      end
    end
  end

  it "compares decimals with floating-point numbers by value" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([field("d", DT.decimal128(9, 2))])
      rows = %w(0.01 1.25 1.50 -2.00).map { |value| %({"d":"#{value}"}) }
      table = new_table("parquet", schema)
      append(table, rows, pool)
      table.delete_where(Pred.gt("d", 1.25), pool: pool)
      json_rows(reopened(table), pool).should eq((rows - [rows[2]]).sort)
      table.delete_where(Pred.eq("d", 1.25), pool: pool)
      json_rows(reopened(table), pool).should eq([rows[0], rows[3]].sort)
      table.delete_where(Pred.lt("d", -1.5), pool: pool)
      json_rows(reopened(table), pool).should eq([rows[0]])
    end
  end

  it "reads UUID bounds in either order" do
    with_checked_pool do |pool|
      # As signed halves, the second one is the smaller.
      low, high = %w(10000000-0000-4000-8000-000000000000 f0000000-0000-4000-8000-000000000000)
      schema = Arrow::Schema.new([UUID_FIELD])
      table = new_table("parquet", schema)
      append(table, [low, high].map { |text| %({"u":"#{text}"}) }, pool)
      file = reopened(table).active_files[0]
      # Bounds that readers of the other order would misunderstand are not written.
      file.lower_bounds.should be_empty
      { {low, high, 0}, {high, low, 1} }.each do |(lower, upper, outside)|
        claimed = Iceberg::DataFile.new(file.file_path, file.record_count, file.file_size_in_bytes, lower_bounds: {1 => lower}, upper_bounds: {1 => upper}, null_value_counts: {1 => 0_i64})
        copy = new_table("parquet", schema)
        copy.append_files([claimed])
        [low, high].each { |text| files(reopened(copy), Pred.eq("u", text)).should eq(1) }
        files(reopened(copy), Pred.eq("u", "00000000-0000-4000-8000-000000000000")).should eq(outside)
      end
    end
  end

  it "truncates the bounds of long text and bytes" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([field("s", DT.utf8_view), field("b", DT.binary_view)])
      table = Table.create(Memory.new, "t", schema, properties: {"write.metadata.metrics.default" => "truncate(4)", "write.metadata.metrics.column.b" => "counts"})
      append(table, [%({"s":"abcdefgh","b":"0011"}), %({"s":"xyzz9","b":"0012"})], pool)
      file = reopened(table).active_files[0]
      {file.lower_bounds, file.upper_bounds}.should eq({ {1 => "abcd"}, {1 => "xyz{"} })
      file.null_value_counts.should eq({1 => 0, 2 => 0})
      files(reopened(table), Pred.eq("s", "xyzz9")).should eq(1)
      files(reopened(table), Pred.gt("s", "xyz{")).should eq(0)
    end
  end

  it "uses Bloom filters of files from before a promotion correctly" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([field("i", DT.int32), field("f", DT.float32)])
      table = new_table("parquet", schema)
      batch = json_batch(table.iceberg_schema, %([{"i":1,"f":0.5},{"i":5,"f":1.5},{"i":9,"f":2.5}]), pool)
      table.append([batch], pool, options: Arrow::Parquet::WriterOptions.new(bloom_filter_columns: ["i", "f"]))
      batch.release
      table.update_column("i", data_type: DT.int64)
      table.update_column("f", data_type: DT.float64)
      { {Pred.eq("i", 5_i64), 3}, {Pred.eq("f", 1.5), 3}, {Pred.eq("i", 6_i64), 0} }.each do |(predicate, count)|
        rows = json_rows(reopened(table), pool, predicates: [predicate], bloom_cache: Arrow::Stats::BloomFilterCache.new)
        rows.size.should eq(count)
      end
    end
  end

  it "finds rows by the bounds and partitions of files from before a type changed" do
    with_checked_pool do |pool|
      day, tenth = 86_400_000_000_i64, 0.1_f32.to_f64
      ms, us = DT.timestamp(Arrow::TimeUnit::Millisecond), DT.timestamp(Arrow::TimeUnit::Microsecond)
      schema = Arrow::Schema.new([field("id", DT.int32), field("d", DT.date32), field("f", DT.float32), field("t", ms)])
      by_float = Iceberg::IcebergPartitionSpec.new(0, [Iceberg::PartitionField.new(3, 1000, "f", "identity"), Iceberg::PartitionField.new(2, 1001, "m", "month"), Iceberg::PartitionField.new(4, 1002, "t", "identity")])
      {Iceberg::IcebergPartitionSpec.unpartitioned, by_float}.each do |spec|
        table = Table.create(Memory.new, "t", schema, partition_spec: spec, format_version: 3)
        append(table, [%({"id":1,"d":"2022-01-08","f":0.1,"t":"2022-01-08T00:00:01.500"})], pool)
        append(table, [%({"id":2,"d":"2023-01-08","f":0.7,"t":"2023-01-08T00:00:01.500"})], pool)
        before = table.current_snapshot_id.not_nil!
        # Fills the caches.
        files(table, Pred.eq("id", 1_i64)).should eq(1)
        table.update_column("d", data_type: us)
        table.update_column("f", data_type: DT.float64)
        table.update_column("t", data_type: us)
        check = -> do
          {table, reopened(table)}.each do |view|
            first, second = 19_000_i64 * day, 19_365_i64 * day
            {
              Pred.eq("d", first) => 1, Pred.eq("d", first + 1) => 0, Pred.gte("d", second) => 1, Pred.lt("d", first) => 0,
              Pred.eq("f", tenth) => 1, Pred.eq("f", 0.1) => 0, Pred.gte("f", 0.7_f32.to_f64) => 1,
              Pred.eq("t", first + 1_500_000) => 1, Pred.eq("t", 1_500_i64) => 0, Pred.gt("t", first + 1_500_000) => 1,
            }.each { |predicate, count| {predicate.to_s, files(view, predicate)}.should eq({predicate.to_s, count}) }
            old = view.at_snapshot(before)
            old.schema.fields.map(&.data_type).should eq(schema.fields.map(&.data_type))
            {Pred.eq("d", 19_000_i64) => 1, Pred.eq("d", 19_001_i64) => 0, Pred.eq("f", 0.1_f32) => 1, Pred.eq("t", 19_000_i64 * 86_400_000 + 1_500) => 1, Pred.eq("t", 1_500_i64) => 0}.each do |predicate, count|
              {predicate.to_s, files(old, predicate)}.should eq({predicate.to_s, count})
            end
          end
        end
        check.call
        # Manifests written now describe the same files by the new types.
        table.rewrite_manifests.not_nil!
        check.call
        # The delete file belongs to the partition of the row.
        table.delete_where(Pred.eq("f", tenth), pool: pool, mode: Iceberg::WriteMode::MergeOnRead)
        json_rows(reopened(table), pool, columns: ["id"]).should eq([%({"id":2})])
        table.delete_where(Pred.eq("t", 19_365_i64 * day + 1_500_000), pool: pool)
        json_rows(reopened(table), pool).should be_empty
      end
    end
  end

  it "describes files by the types that a concurrent change gave their columns" do
    with_checked_pool do |pool|
      table = Table.create(Memory.new, "t", Arrow::Schema.new([field("f", DT.float32), field("d", DT.date32)]), format_version: 3)
      append(table, [%({"f":0.1,"d":"2022-01-08"})], pool)
      file = reopened(table).active_files[0]
      stale = reopened(table)
      table.update_column("f", data_type: DT.float64)
      table.update_column("d", data_type: DT.timestamp(Arrow::TimeUnit::Microsecond))
      stale.append_files([file.dup])
      {table.tap(&.refresh), reopened(table)}.each do |view|
        files(view, Pred.eq("f", 0.1_f32.to_f64)).should eq(1)
        files(view, Pred.eq("d", 19_000_i64 * 86_400_000_000)).should eq(1)
      end
    end
  end

  it "refuses types that do not have all values of the column" do
    int, us = Arrow::DataType.int32, DT.timestamp(Arrow::TimeUnit::Microsecond)
    partitions = Iceberg::IcebergPartitionSpec.new(0, [Iceberg::PartitionField.new(3, 1000, "p", "bucket[4]"), Iceberg::PartitionField.new(4, 1001, "q", "day")])
    table = Table.create(Memory.new, "t", Arrow::Schema.new([field("i", int), field("t", us), field("d", DT.date32), field("e", DT.date32), field("s", DT.int16)]), partition_spec: partitions, format_version: 3)
    {DT.int16, DT.uint8, DT.uint32, DT.uint64}.each { |type| expect_raises(Arrow::SchemaError, "values") { table.update_column("i", data_type: type) } }
    expect_raises(Arrow::SchemaError, "values") { table.update_column("t", data_type: DT.timestamp(Arrow::TimeUnit::Second)) }
    table.update_column("s", data_type: int)
    table.replace_partition_spec([] of {String, String})
    # Files may still be partitioned by it.
    expect_raises(Arrow::SchemaError, "partition") { table.update_column("d", data_type: us) }
    table.update_column("e", data_type: us)
  end
end
