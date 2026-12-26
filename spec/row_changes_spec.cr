require "./spec_helper"

private alias Table = Arrow::Iceberg::IcebergTable
private alias DT = Arrow::DataType
private alias Pred = Arrow::Predicate
private alias Mode = Arrow::Iceberg::WriteMode
private alias Row = {Int64, String?, Int32?}

private SCHEMA = Arrow::Schema.new([
  Arrow::Field.new("id", DT.int64, nullable: false),
  Arrow::Field.new("name", DT.utf8_view, nullable: true),
  Arrow::Field.new("part", DT.int32, nullable: true),
])

private def batch(pool, rows : Array(Row)) : Arrow::RecordBatch
  Arrow::RecordBatch.new(SCHEMA, [
    Arrow::Int64Array.from_values(rows.map(&.[0]), pool: pool),
    Arrow::Utf8ViewArray.from_nullable(rows.map(&.[1]), pool: pool),
    Arrow::Int32Array.from_nullable(rows.map(&.[2]), pool: pool),
  ] of Arrow::ColumnArray)
end

private def with_batch(pool, rows : Array(Row), & : Arrow::RecordBatch -> T) : T forall T
  b = batch(pool, rows)
  begin
    yield b
  ensure
    b.release
  end
end

private def append(table, pool, rows : Array(Row), **options)
  with_batch(pool, rows) { |b| table.append([b], pool, **options) }
end

private def contents(table, pool) : Array(Row)
  table_rows(table, pool).map { |r| {r[0].as(Int64), r[1].as(String?), r[2].as(Int32?)} }.sort_by!(&.[0])
end

private def new_table(store, version = 2, partitioned = false, properties = {} of String => String)
  spec = Arrow::Iceberg::IcebergPartitionSpec.identity(SCHEMA, ["part"]) if partitioned
  Table.create(store, "t", SCHEMA, partition_spec: spec, format_version: version, properties: properties)
end

private def base_rows : Array(Row)
  (1_i64..10_i64).map { |i| {i, i % 4 == 0 ? nil : "n#{i}", i % 5 == 0 ? nil : (i % 3).to_i32} }
end

describe "Iceberg row-level changes" do
  {1, 2, 3}.each do |version|
    {Mode::CopyOnWrite, Mode::MergeOnRead}.each do |mode|
      next if version == 1 && mode.merge_on_read?

      it "deletes, updates, and merges rows (v#{version}, #{mode})" do
        with_checked_pool do |pool|
          store = ObjectStore::MemoryObjectStore.new
          table = new_table(store, version, partitioned: true)
          append(table, pool, base_rows)

          # Rows for which the condition is unknown stay.
          snapshot = table.delete_where(Pred.neq("name", "n1"), pool: pool, mode: mode).not_nil!
          contents(table, pool).map(&.[0]).should eq([1, 4, 8])
          snapshot.summary["operation"].should eq(mode.merge_on_read? ? "delete" : "overwrite")
          table.delete_where(Pred.eq("id", 100_i64), pool: pool, mode: mode).should be_nil

          append(table, pool, [{20_i64, "x", 1}, {21_i64, "y", 2}] of Row)
          table.update_where({"name" => "changed", "part" => 7} of String => Arrow::PredicateValue, Pred.gt("id", 7_i64), pool: pool, mode: mode)
          contents(table, pool).should eq([{1, "n1", 1}, {4, nil, 1}, {8, "changed", 7}, {20, "changed", 7}, {21, "changed", 7}])
          # The files moved to the partition of their rows.
          table.active_files(predicates: [Pred.eq("part", 7)]).sum(&.record_count).should be >= 3

          with_batch(pool, [{4_i64, "merged", 1}, {99_i64, "new", nil}] of Row) do |source|
            table.merge([source], ["id"], pool: pool, mode: mode)
          end
          contents(table, pool).should eq([{1, "n1", 1}, {4, "merged", 1}, {8, "changed", 7}, {20, "changed", 7}, {21, "changed", 7}, {99, "new", nil}])

          with_batch(pool, [{4_i64, nil, nil}, {99_i64, nil, nil}, {50_i64, nil, nil}] of Row) do |source|
            table.merge([source], ["id"], pool: pool, mode: mode, when_matched: Arrow::Iceberg::MergeAction::Delete, insert: false)
            contents(table, pool).map(&.[0]).should eq([1, 8, 20, 21])
            table.merge([source], ["id"], pool: pool, mode: mode, delete_unmatched: true, update_columns: ["name"])
            contents(table, pool).map(&.[0]).should eq([4, 50, 99])
          end

          reopened = Table.open(store, "t")
          contents(reopened, pool).should eq(contents(table, pool))
          files = table.active_delete_files
          files.empty?.should be_true if mode.copy_on_write?
          files.all?(&.deletion_vector?).should eq(true) if version == 3
        end
      end
    end

    it "replaces rows by filter and by partition (v#{version})" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        table = new_table(store, version, partitioned: true)
        append(table, pool, base_rows)
        with_batch(pool, [{6_i64, "six", 0}] of Row) { |b| table.overwrite([b], Pred.eq("part", 0), pool: pool) }
        contents(table, pool).select { |r| r[2] == 0 }.should eq([{6, "six", 0}])
        contents(table, pool).size.should eq(8)

        with_batch(pool, [{70_i64, "p", nil}, {71_i64, "q", 1}] of Row) { |b| table.overwrite_partitions([b], pool: pool) }
        contents(table, pool).select { |r| r[2].nil? || r[2] == 1 }.should eq([{70, "p", nil}, {71, "q", 1}])

        # The filter does not follow the partitions.
        with_batch(pool, [{1_i64, "one", 1}] of Row) { |b| table.overwrite([b], Pred.lt("id", 8_i64), pool: pool) }
        contents(table, pool).map(&.[0]).should eq([1, 8, 70, 71])
        with_batch(pool, [{2_i64, "all", 1}] of Row) { |b| table.overwrite([b], pool: pool) }
        contents(table, pool).should eq([{2, "all", 1}])
      end
    end
  end

  it "tracks rows of version 3 tables across changes" do
    with_checked_pool do |pool|
      {Mode::CopyOnWrite, Mode::MergeOnRead}.each do |mode|
        store = ObjectStore::MemoryObjectStore.new
        table = new_table(store, 3)
        append(table, pool, base_rows[0, 4])
        append(table, pool, base_rows[4, 2])
        lineage(table, pool).should eq({1 => {0, 1}, 2 => {1, 1}, 3 => {2, 1}, 4 => {3, 1}, 5 => {4, 2}, 6 => {5, 2}})
        table.update_where({"name" => "u"} of String => Arrow::PredicateValue, Pred.eq("id", 2_i64), pool: pool, mode: mode)
        table.delete_where(Pred.eq("id", 5_i64), pool: pool, mode: mode)
        lineage(table, pool).should eq({1 => {0, 1}, 2 => {1, 3}, 3 => {2, 1}, 4 => {3, 1}, 6 => {5, 2}})
        table.rewrite_data_files(rewrite_all: true, pool: pool)
        lineage(table, pool).should eq({1 => {0, 1}, 2 => {1, 3}, 3 => {2, 1}, 4 => {3, 1}, 6 => {5, 2}})
        table.active_delete_files.should be_empty
        append(table, pool, base_rows[8, 1])
        ids = lineage(table, pool)
        ids[9][1].should eq(6)
        ids.values.map(&.[0]).uniq!.size.should eq(6)
        table.metadata.next_row_id.should be > ids[9][0].not_nil!
      end
    end
  end

  it "gives rows ids when a table is upgraded" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      table = new_table(store, 1, partitioned: true)
      append(table, pool, base_rows[0, 4])
      expect_raises(Arrow::Error, /version/) { table.write_position_deletes({table.active_files[0].file_path => [0_i64]}, pool: pool) }
      table.upgrade_format_version(2)
      append(table, pool, base_rows[4, 2])
      table.delete_where(Pred.eq("id", 1_i64), pool: pool, mode: Mode::MergeOnRead)
      table.active_delete_files.map(&.deletion_vector?).should eq([false])
      table.upgrade_format_version(3)
      lineage(table, pool).values.map(&.[0]).should eq([nil] * 5)
      # Position deletes of version 2 are merged into the vectors that replace them.
      table.delete_where(Pred.in_list("id", [3_i64, 4_i64] of Arrow::PredicateValue), pool: pool, mode: Mode::MergeOnRead)
      contents(table, pool).map(&.[0]).should eq([2, 5, 6])
      ids = lineage(table, pool).values.map(&.[0])
      ids.compact.uniq!.size.should eq(3)
      expect_raises(Arrow::Error, /version/) { table.upgrade_format_version(2) }
    end
  end

  it "deletes and replaces rows by key" do
    with_checked_pool do |pool|
      {2, 3}.each do |version|
        store = ObjectStore::MemoryObjectStore.new
        table = new_table(store, version)
        append(table, pool, base_rows)
        keys = Arrow::RecordBatch.new(SCHEMA.project([0]), [Arrow::Int64Array.from_values([1_i64, 2_i64, 55_i64], pool: pool)] of Arrow::ColumnArray)
        with_batch(pool, [{2_i64, "again", 1}] of Row) { |b| table.write_equality_deletes([keys], [b], pool: pool) }
        keys.release
        found = contents(table, pool)
        found.map(&.[0]).should eq([2, 3, 4, 5, 6, 7, 8, 9, 10])
        found[0].should eq({2, "again", 1})
        table.rewrite_data_files(pool: pool, rewrite_all: true)
        contents(table, pool).should eq(found)
      end
    end
  end

  it "deletes by key in files of all partition specs" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      table = new_table(store, 2)
      delete = ->(id : Int64) do
        keys = Arrow::RecordBatch.new(SCHEMA.project([0]), [Arrow::Int64Array.from_values([id], pool: pool)] of Arrow::ColumnArray)
        snapshot = table.write_equality_deletes([keys], pool: pool)
        keys.release
        snapshot.summary["added-delete-files"]
      end
      left = -> { contents(table, pool).map(&.[0]) }
      append(table, pool, base_rows)
      table.replace_partition_spec([{"id", "bucket[4]"}])
      append(table, pool, [{11_i64, "k", 0}, {12_i64, "l", 1}] of Row)
      # One file for all partitions, as the first file is in none of the buckets.
      delete.call(3_i64).should eq("1")
      left.call.should eq([1, 2, 4, 5, 6, 7, 8, 9, 10, 11, 12])

      # One file for each spec that the key tells the partition of.
      table.rewrite_data_files(rewrite_all: true, pool: pool)
      table.replace_partition_spec([{"id", "truncate[5]"}])
      append(table, pool, [{13_i64, "m", 0}] of Row)
      delete.call(4_i64).should eq("2")
      delete.call(13_i64)
      left.call.should eq([1, 2, 5, 6, 7, 8, 9, 10, 11, 12])
    end
  end

  it "agrees with a simple model for random changes" do
    seed = 20261225
    {1, 2, 3}.each do |version|
      2.times do |round|
        run_model(version, seed + round)
      end
    end
  end
end

private def lineage(table, pool) : Hash(Int64, {Int64?, Int64?})
  plan = table.plan_scan(columns: ["id"], metadata_columns: [Arrow::Iceberg::MetadataColumns::ROW_ID, Arrow::Iceberg::MetadataColumns::LAST_UPDATED_SEQUENCE_NUMBER])
  batch_rows(plan.read_batches(pool: pool)).map { |r| {r[0].as(Int64), {r[1].as(Int64?), r[2].as(Int64?)}} }.sort_by!(&.[0]).to_h
end

private def run_model(version : Int32, seed : Int32) : Nil
  random = Random.new(seed)
  with_checked_pool do |pool|
    store = ObjectStore::MemoryObjectStore.new
    table = new_table(store, version, partitioned: seed.odd?)
    model = {} of Int64 => Row
    random_rows = ->(count : Int32) { Array(Row).new(count) { {random.rand(60).to_i64, random.rand(4) == 0 ? nil : "v#{random.rand(9)}", random.rand(5) == 0 ? nil : random.rand(4)} }.uniq!(&.[0]) }
    30.times do |step|
      mode = version == 1 || random.rand(2) == 0 ? Mode::CopyOnWrite : Mode::MergeOnRead
      case action = random.rand(12)
      when 0, 1, 2
        rows = random_rows.call(12).reject { |r| model.has_key?(r[0]) }
        next if rows.empty?
        append(table, pool, rows)
        rows.each { |r| model[r[0]] = r }
      when 3
        low = random.rand(60).to_i64
        table.delete_where(Pred.and(Pred.gte("id", low), Pred.lt("id", low + 8)), pool: pool, mode: mode)
        model.reject! { |id, _| low <= id < low + 8 }
      when 4
        part = random.rand(4)
        table.delete_where(Pred.eq("part", part), pool: pool, mode: mode)
        model.reject! { |_, r| r[2] == part }
      when 5
        name = "v#{random.rand(9)}"
        part = random.rand(4)
        table.update_where({"part" => part} of String => Arrow::PredicateValue, Pred.eq("name", name), pool: pool, mode: mode)
        model.transform_values! { |r| r[1] == name ? {r[0], r[1], part.as(Int32?)} : r }
      when 6, 7
        rows = random_rows.call(10)
        with_batch(pool, rows) { |b| table.merge([b], ["id"], pool: pool, mode: mode, delete_unmatched: action == 7 && random.rand(3) == 0 && !!model.reject! { |id, _| rows.none? { |r| r[0] == id } }) }
        rows.each { |r| model[r[0]] = r }
      when 8
        table.rewrite_data_files(pool: pool, rewrite_all: random.rand(2) == 0, min_input_files: 2)
      when 9
        table.rewrite_manifests
      when 10
        definitions = [[{"part", "identity"}], [{"id", "bucket[3]"}], [] of {String, String}, [{"name", "truncate[2]"}, {"part", "identity"}]]
        table.replace_partition_spec(definitions[random.rand(definitions.size)])
      else
        table.expire_snapshots(older_than: Time.utc + 1.hour, retain_last: 2)
        table.remove_orphan_files(older_than: Time.utc + 1.hour).should be_empty if random.rand(2) == 0
      end
      expected = model.values.sort_by!(&.[0])
      actual = contents(table, pool)
      fail "v#{version} seed #{seed} step #{step} action #{action} #{mode}: #{expected - actual} missing, #{actual - expected} extra" unless actual == expected
    end
    contents(Table.open(store, "t"), pool).should eq(model.values.sort_by!(&.[0]))
  end
end
