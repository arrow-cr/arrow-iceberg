require "./spec_helper"

private alias Iceberg = Arrow::Iceberg
private alias Table = Arrow::Iceberg::IcebergTable
private alias DT = Arrow::DataType
private alias Pred = Arrow::Predicate
private alias Memory = ObjectStore::MemoryObjectStore

private FORMATS = %w(parquet orc avro)

private def field(name : String, type : DT, nullable = true) : Arrow::Field
  Arrow::Field.new(name, type, nullable: nullable)
end

# id, address{city, geo{lat, zip}}, tags[string], people[{name, age}], scores{string: {n, d}}
private def people_schema : Arrow::Schema
  geo = DT.struct_type([field("lat", DT.float32), field("zip", DT.int32)])
  person = DT.struct_type([field("name", DT.utf8_view), field("age", DT.int32)])
  score = DT.struct_type([field("n", DT.int32), field("d", DT.decimal128(9, 2))])
  Arrow::Schema.new([
    field("id", DT.int64, nullable: false),
    field("address", DT.struct_type([field("city", DT.utf8_view), field("geo", geo)])),
    field("tags", DT.list(field("element", DT.utf8_view))),
    field("people", DT.list(field("element", person))),
    field("scores", DT.map(field("key", DT.utf8_view, nullable: false), field("value", score))),
  ])
end

private PEOPLE = [
  %({"id":1,"address":{"city":"Oslo","geo":{"lat":1.5,"zip":150}},"tags":["a",null,"b"],"people":[{"name":"Ann","age":30},null],"scores":[["x",{"n":1,"d":"1.25"}]]}),
  %({"id":2,"address":{"city":null,"geo":null},"tags":[],"people":[],"scores":[]}),
  %({"id":3,"address":null,"tags":null,"people":null,"scores":null}),
  %({"id":4,"address":{"city":"Rome","geo":{"lat":null,"zip":187}},"tags":["c"],"people":[{"name":null,"age":null},{"name":"Bo","age":7}],"scores":[["y",null],["z",{"n":null,"d":"-3.00"}]]}),
]

private def new_table(format : String, version = 2, spec : Iceberg::IcebergPartitionSpec? = nil, schema = people_schema, store = Memory.new) : Table
  Table.create(store, "t", schema, partition_spec: spec, format_version: version, properties: {"write.format.default" => format})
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

private def ids(table, pool, predicate : Pred) : Array(Int32)
  table.plan_scan(predicates: [predicate]).active_files.map(&.record_count.to_i).sort!
end

describe "Iceberg nested types" do
  it "gives every level its field ids" do
    schema = Iceberg::IcebergSchema.from_arrow_schema(people_schema)
    # Those of a level come before those of the levels below, as in other implementations.
    schema.fields.map(&.id).should eq([1, 2, 3, 4, 5])
    {"address.city" => 6, "address.geo" => 7, "address.geo.lat" => 8, "address.geo.zip" => 9, "tags.element" => 10,
     "people.element" => 11, "people.element.name" => 12, "people.element.age" => 13,
     "scores.key" => 14, "scores.value" => 15, "scores.value.n" => 16, "scores.value.d" => 17}.each do |name, id|
      schema.field_by_name(name).try(&.id).should eq(id)
      schema.name_of(id).should eq(name)
    end
    schema.max_field_id.should eq(17)
    Iceberg::IcebergSchema.from_json_any(JSON.parse(schema.to_json_string)).should eq(schema)
    schema.to_arrow_schema.should eq(people_schema)
  end

  FORMATS.each do |format|
    it "writes, reads, and projects nested columns of #{format} files" do
      with_checked_pool do |pool|
        table = new_table(format)
        append(table, PEOPLE, pool)
        table = reopened(table)
        table.active_files.map(&.file_format).should eq([format.upcase])
        json_rows(table, pool).should eq(PEOPLE)
        json_rows(table, pool, ["id", "address.geo.zip", "people.element.name"]).should eq([
          %({"id":1,"address":{"geo":{"zip":150}},"people":[{"name":"Ann"},null]}),
          %({"id":2,"address":{"geo":null},"people":[]}),
          %({"id":3,"address":null,"people":null}),
          %({"id":4,"address":{"geo":{"zip":187}},"people":[{"name":null},{"name":"Bo"}]}),
        ])
      end
    end

    it "evolves every level of tables with #{format} files" do
      with_checked_pool do |pool|
        table = new_table(format, version: 3)
        append(table, PEOPLE, pool)
        before = table.metadata.current_snapshot_id.not_nil!
        table.rename_column("address.city", "town")
        table.update_column("address.geo.zip", data_type: DT.int64)
        table.update_column("address.geo.lat", data_type: DT.float64)
        table.update_column("scores.value.d", data_type: DT.decimal128(20, 2))
        table.update_column("people.element.age", data_type: DT.int64)
        table.drop_column("people.element.name")
        # The same name again, which is another field.
        table.add_column("people.element.name", DT.utf8_view)
        table.add_column("address.geo.lon", DT.float64, initial_default: 9.5)
        table.add_column("scores.value.ok", DT.boolean, initial_default: true, write_default: false)
        table.reorder_columns(["geo", "town"], parent: "address")

        want = [
          %({"id":1,"address":{"geo":{"lat":1.5,"zip":150,"lon":9.5},"town":"Oslo"},"tags":["a",null,"b"],"people":[{"age":30,"name":null},null],"scores":[["x",{"n":1,"d":"1.25","ok":true}]]}),
          %({"id":2,"address":{"geo":null,"town":null},"tags":[],"people":[],"scores":[]}),
          %({"id":3,"address":null,"tags":null,"people":null,"scores":null}),
          %({"id":4,"address":{"geo":{"lat":null,"zip":187,"lon":9.5},"town":"Rome"},"tags":["c"],"people":[{"age":null,"name":null},{"age":7,"name":null}],"scores":[["y",null],["z",{"n":null,"d":"-3.00","ok":true}]]}),
        ]
        json_rows(reopened(table), pool).should eq(want)
        fifth = %({"id":5,"address":{"geo":{"lat":0.1,"zip":5000000000,"lon":null},"town":"Bonn"},"tags":["d"],"people":[{"age":1,"name":"Cy"}],"scores":[["w",{"n":2,"d":"123456789012.50","ok":null}]]})
        append(table, [fifth], pool)
        table = reopened(table)
        json_rows(table, pool).should eq(want + [fifth])
        json_rows(table.at_snapshot(before), pool).should eq(PEOPLE)
        table.rewrite_data_files(rewrite_all: true, pool: pool)
        json_rows(reopened(table), pool).should eq(want + [fifth])
      end
    end

    it "prunes by, partitions by, deletes by, and updates nested fields of #{format} files" do
      with_checked_pool do |pool|
        schema = Iceberg::IcebergSchema.from_arrow_schema(people_schema)
        spec = Iceberg::IcebergPartitionSpec.from_schema(schema, [{"address.city", "truncate[1]"}])
        table = new_table(format, spec: spec)
        PEOPLE.each { |row| append(table, [row], pool) }
        table = reopened(table)
        table.metadata.default_partition_spec.fields[0].source_id.should eq(6)
        table.active_files.map(&.partition.values.first?).to_set.should eq(Set{"O", "R", nil})
        table.plan_scan(predicates: [Pred.eq("address.city", "Oslo")]).active_files.size.should eq(1)
        table.plan_scan(predicates: [Pred.gt("address.geo.zip", 160)]).active_files.size.should eq(1) if format == "parquet"

        table.update_where({"address.city" => "Lima", "address.geo.zip" => 1} of String => Arrow::PredicateValue, Pred.eq("address.city", "Rome"), pool: pool)
        table.delete_where(Pred.eq("address.geo.zip", 150), pool: pool)
        rome = PEOPLE[3].sub("Rome", "Lima").sub("187", "1")
        json_rows(reopened(table), pool).should eq([PEOPLE[1], PEOPLE[2], rome])

        # An equality delete on fields of structs, with a null among the values.
        keys = Iceberg::IcebergSchema.new(0, [schema.select(["address.city"]).fields[0]])
        gone = json_batch(keys, %([{"address":{"city":"Lima"}}]), pool)
        table.write_equality_deletes([gone], pool: pool)
        gone.release
        table = reopened(table)
        table.active_delete_files.count(&.equality_ids.== [6]).should eq(1)
        json_rows(table, pool).should eq([PEOPLE[1], PEOPLE[2]])
        gone = json_batch(keys, %([{"address":{"city":null}}]), pool)
        table.write_equality_deletes([gone], pool: pool)
        gone.release
        json_rows(reopened(table), pool).should be_empty
      end
    end
  end

  it "keeps bounds and counts of the fields of structs" do
    with_checked_pool do |pool|
      table = new_table("parquet")
      append(table, PEOPLE, pool)
      file = reopened(table).active_files[0]
      {file.lower_bounds[9]?, file.upper_bounds[9]?}.should eq({"150", "187"})
      {file.lower_bounds[6]?, file.upper_bounds[6]?}.should eq({"Oslo", "Rome"})
      {file.null_value_counts[6]?, file.null_value_counts[9]?}.should eq({2, 2})
      # Elements have no bounds: nothing refers to a single one.
      file.lower_bounds.keys.should_not contain(10)
    end
  end

  it "identifies rows by fields of required structs" do
    with_checked_pool do |_|
      key = DT.struct_type([field("a", DT.int32, nullable: false), field("b", DT.utf8_view), field("f", DT.float64, nullable: false)])
      schema = Arrow::Schema.new([
        field("k", key, nullable: false), field("o", key), field("l", DT.list(field("element", key, nullable: false)), nullable: false),
      ])
      table = Table.create(Memory.new, "t", schema)
      table.set_identifier_fields(["k.a"])
      reopened(table).iceberg_schema.identifier_field_ids.should eq([4])
      %w(k k.b k.f o.a l.element.a nope).each { |name| expect_raises(Arrow::SchemaError) { table.set_identifier_fields([name]) } }
      expect_raises(Arrow::SchemaError, /identifies/) { table.drop_column("k") }
      expect_raises(Arrow::SchemaError, /identifies/) { table.drop_column("k.a") }
      table.rename_column("k.a", "id")
      table.iceberg_schema.identifier_field_ids.should eq([4])
    end
  end

  it "refuses changes that would break nested columns" do
    table = new_table("parquet", version: 3)
    with_checked_pool { |pool| append(table, PEOPLE, pool) }
    expect_raises(Arrow::SchemaError) { table.drop_column("tags.element") }
    expect_raises(Arrow::SchemaError) { table.rename_column("scores.value", "v") }
    expect_raises(Arrow::SchemaError) { table.rename_column("address.city", "geo") }
    expect_raises(Arrow::SchemaError) { table.add_column("address.city", DT.int32) }
    expect_raises(Arrow::SchemaError) { table.add_column("address.need", DT.int32, nullable: false) }
    expect_raises(Arrow::SchemaError) { table.update_column("address.city", data_type: DT.int32) }
    expect_raises(Arrow::SchemaError) { table.update_column("scores.key", data_type: DT.int32) }
    expect_raises(Arrow::SchemaError) { table.replace_partition_spec([{"tags.element", "identity"}]) }
    expect_raises(Arrow::SchemaError) { table.replace_partition_spec([{"address", "identity"}]) }
    expect_raises(Arrow::SchemaError) { table.plan_scan(columns: ["address.nope"]) }
    table.iceberg_schema.schema_id.should eq(0)
  end

  it "requires what nested fields require" do
    with_checked_pool do |pool|
      inner = DT.struct_type([field("a", DT.int32, nullable: false)])
      schema = Arrow::Schema.new([field("s", inner), field("l", DT.list(field("element", inner)))])
      table = Table.create(Memory.new, "t", schema)
      loose = Arrow::Schema.new([field("s", DT.struct_type([field("a", DT.int32)])), field("l", DT.list(field("item", DT.struct_type([field("a", DT.int32)]))))])
      source = Iceberg::IcebergSchema.from_arrow_schema(loose)
      good = json_batch(source, %([{"s":null,"l":[null,{"a":1}]},{"s":{"a":2},"l":null}]), pool)
      table.append([good], pool)
      good.release
      [%([{"s":{"a":null},"l":null}]), %([{"s":null,"l":[{"a":null}]}])].each do |rows|
        bad = json_batch(source, rows, pool)
        expect_raises(Arrow::Error, /required|null/i) { table.append([bad], pool) }
        bad.release
      end
      json_rows(reopened(table), pool).should eq([%({"s":null,"l":[null,{"a":1}]}), %({"s":{"a":2},"l":null})])
    end
  end

  it "finds nested fields of files without ids by name" do
    with_checked_pool do |pool|
      table = new_table("parquet")
      bare = json_batch(Iceberg::IcebergSchema.from_arrow_schema(people_schema), "[#{PEOPLE.join(',')}]", pool)
      plain = Arrow::RecordBatch.new(people_schema, bare.columns.map(&.retain.as(Arrow::ColumnArray)))
      size = Arrow::Dataset::ParquetIO.write_batches(table.store, "t/data/bare.parquet", people_schema, [plain], pool: pool)
      bare.release
      plain.release
      table.append_files([Iceberg::DataFile.new("data/bare.parquet", 4_i64, size)])
      json_rows(reopened(table), pool).should eq(PEOPLE)
      table.rename_column("address.city", "town")
      table.rename_column("tags", "labels")
      want = PEOPLE.map(&.sub(%("city"), %("town")).sub(%("tags"), %("labels")))
      json_rows(reopened(table), pool).should eq(want)
      # As the specification has it, names lead to the field that the mapping gives them to,
      # which is the last one to have them.
      table.add_column("address.city", DT.utf8_view)
      json_rows(reopened(table), pool, ["id", "address.city", "address.town"])[0].should eq(%({"id":1,"address":{"town":null,"city":"Oslo"}}))
    end
  end

  it "finds the parts of lists of files without ids whatever they are called there" do
    with_checked_pool do |pool|
      batch = json_batch(Iceberg::IcebergSchema.from_arrow_schema(people_schema), "[#{PEOPLE.join(',')}]", pool)
      plain = Arrow::RecordBatch.new(people_schema, batch.columns.map(&.retain.as(Arrow::ColumnArray)))
      batch.release
      table = new_table("parquet")
      # ORC has no names for them, and those in Parquet files depend on the writer.
      orc = Arrow::ORC::Writer.write_batches([plain], people_schema, pool: pool)
      plain.release
      table.store.put("t/data/bare.orc", orc)
      again = Arrow::ORC::Reader.read_all(IO::Memory.new(orc), pool: pool)
      again[0].schema.fields[2].data_type.child_field.name.should_not eq("element")
      Arrow::Dataset::ParquetIO.write_batches(table.store, "t/data/bare.parquet", again[0].schema, again, pool: pool)
      again.each(&.release)
      {"parquet", "orc"}.each do |format|
        path = "data/bare.#{format}"
        table.append_files([Iceberg::DataFile.new(path, 4_i64, table.store.head_size("t/#{path}"), file_format: format.upcase)])
        json_rows(reopened(table), pool).should eq(PEOPLE)
        table.overwrite([] of Arrow::RecordBatch, pool: pool)
      end
    end
  end

  it "sorts by and merges on fields of structs" do
    with_checked_pool do |pool|
      table = new_table("parquet")
      table.replace_sort_order([{"address.city", "identity", Iceberg::SortDirection::Descending, Iceberg::NullOrder::Last}])
      append(table, PEOPLE, pool)
      zips = reopened(table).read_batches(columns: ["address.city"], pool: pool).flat_map do |batch|
        batch.row_count.times.map { |i| Iceberg::Nested.leaf(batch, "address.city").not_nil!.value(i) }.to_a.tap { batch.release }
      end
      zips.should eq(["Rome", "Oslo", nil, nil])

      source = json_batch(table.iceberg_schema, "[#{PEOPLE[0].sub("150", "151")},#{PEOPLE[3].sub("Rome", "Bern").sub(%("id":4), %("id":5))}]", pool)
      table.merge([source], ["address.city"], pool: pool)
      source.release
      want = [PEOPLE[0].sub("150", "151"), PEOPLE[1], PEOPLE[2], PEOPLE[3], PEOPLE[3].sub("Rome", "Bern").sub(%("id":4), %("id":5))]
      json_rows(reopened(table), pool).should eq(want)
    end
  end

  it "takes lists in any Arrow layout" do
    with_checked_pool do |pool|
      views = DT.list_view(field("item", DT.int32))
      fixed = DT.fixed_size_list(DT.int32, 2)
      schema = Arrow::Schema.new([field("v", views), field("f", fixed)])
      table = Table.create(Memory.new, "t", schema)
      builder = Arrow::ListViewArrayBuilder.new(pool: pool)
      builder.append_view(2, 1)
      builder.append_null
      builder.append_view(0, 2)
      view = builder.finish(Arrow::Int32Array.from_values([1, 2, 3], pool: pool), views)
      fixed_values = Arrow::Int32Array.from_values([1, 2, 3, 4, 5, 6], pool: pool)
      batch = Arrow::RecordBatch.new(schema, [view, Arrow::FixedSizeListArray.new(fixed_values, 2, 3, nil, fixed)] of Arrow::ColumnArray)
      table.append([batch], pool)
      batch.release
      json_rows(reopened(table), pool).should eq([%({"v":[1,2],"f":[5,6]}), %({"v":[3],"f":[1,2]}), %({"v":null,"f":[3,4]})])
    end
  end
end
