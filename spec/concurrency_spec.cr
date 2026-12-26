require "./spec_helper"

private alias Table = Arrow::Iceberg::IcebergTable
private alias DT = Arrow::DataType
private alias Pred = Arrow::Predicate
private alias Mode = Arrow::Iceberg::WriteMode
private alias Level = Arrow::Iceberg::IsolationLevel

private SCHEMA = Arrow::Schema.new([Arrow::Field.new("id", DT.int64, nullable: false), Arrow::Field.new("v", DT.int64, nullable: true)])

private def with_rows(pool, rows : Array({Int64, Int64}), & : Arrow::RecordBatch -> T) : T forall T
  batch = Arrow::RecordBatch.new(SCHEMA, [
    Arrow::Int64Array.from_values(rows.map(&.[0]), pool: pool),
    Arrow::Int64Array.from_values(rows.map(&.[1]), pool: pool),
  ] of Arrow::ColumnArray)
  begin
    yield batch
  ensure
    batch.release
  end
end

private def append(table, pool, ids : Array(Int64), **options)
  with_rows(pool, ids.map { |id| {id, 0_i64} }) { |b| table.append([b], pool, **options) }
end

private def ids(table, pool)
  table_rows(table, pool, ["id"]).map(&.[0].as(Int64)).sort!
end

# Runs another commit right before the metadata of the next one is written.
private class InterruptedStore < ObjectStore::MemoryObjectStore
  property interruption : (-> Nil)?

  def put_if_absent(path : String, data : Bytes) : Bool
    if (action = @interruption) && path.ends_with?(".metadata.json")
      @interruption = nil
      action.call
    end
    super
  end
end

# A table with files `[1, 2]` and `[3, 4]`, and another handle to it.
private def contested(pool, version = 2) : {InterruptedStore, Table, Table}
  store = InterruptedStore.new
  table = Table.create(store, "t", SCHEMA, format_version: version)
  append(table, pool, [1_i64, 2_i64])
  append(table, pool, [3_i64, 4_i64])
  {store, table, Table.open(store, "t")}
end

describe "Concurrent changes of an Iceberg table" do
  {2, 3}.each do |version|
    it "repeats deletes and updates whose rows changed underneath (v#{version})" do
      with_checked_pool do |pool|
        {Mode::CopyOnWrite, Mode::MergeOnRead}.each do |mode|
          store, table, other = contested(pool, version)
          store.interruption = -> { other.delete_where(Pred.eq("id", 1_i64), pool: pool, mode: mode); nil }
          table.delete_where(Pred.eq("id", 2_i64), pool: pool, mode: mode)
          ids(table, pool).should eq([3, 4])

          store.interruption = -> { other.delete_where(Pred.eq("id", 3_i64), pool: pool, mode: mode); nil }
          table.update_where({"v" => 5_i64} of String => Arrow::PredicateValue, Pred.gt("id", 2_i64), pool: pool, mode: mode)
          # A deleted row does not come back.
          table_rows(table, pool).should eq([[4_i64, 5_i64]])
          Table.open(store, "t").remove_orphan_files(older_than: Time.utc + 1.day, dry_run: true).should be_empty
        end
      end
    end
  end

  it "treats rows added meanwhile according to the isolation level" do
    with_checked_pool do |pool|
      store, table, other = contested(pool)
      store.interruption = -> { append(other, pool, [5_i64]); nil }
      table.delete_where(Pred.gt("id", 3_i64), pool: pool, isolation: Level::Snapshot)
      ids(table, pool).should eq([1, 2, 3, 5])

      store.interruption = -> { append(other, pool, [6_i64]); nil }
      table.delete_where(Pred.gt("id", 3_i64), pool: pool, isolation: Level::Serializable)
      ids(table, pool).should eq([1, 2, 3])

      # Without a retry the conflict is reported.
      store.interruption = -> { append(other, pool, [7_i64]); nil }
      expect_raises(Arrow::Iceberg::ConflictError) { table.delete_where(Pred.lt("id", 2_i64), pool: pool, max_retries: 0) }
      ids(table, pool).should eq([1, 2, 3, 7])

      # Files that cannot hold matching rows are no reason to repeat the delete itself.
      store.interruption = -> { append(other, pool, [8_i64]); nil }
      version = table.metadata.metadata_version
      table.delete_where(Pred.lt("id", 2_i64), pool: pool, max_retries: 1)
      ids(table, pool).should eq([2, 3, 7, 8])
      table.metadata.metadata_version.should eq(version + 2)
    end
  end

  it "deletes by key in files that another partition spec got meanwhile" do
    with_checked_pool do |pool|
      store, table, other = contested(pool)
      table.replace_partition_spec([{"id", "identity"}])
      table.rewrite_data_files(rewrite_all: true, pool: pool)
      store.interruption = -> do
        other.replace_partition_spec([] of {String, String})
        append(other, pool, [2_i64, 9_i64])
        nil
      end
      keys = Arrow::RecordBatch.new(SCHEMA.project([0]), [Arrow::Int64Array.from_values([2_i64], pool: pool)] of Arrow::ColumnArray)
      table.write_equality_deletes([keys], pool: pool)
      keys.release
      ids(table, pool).should eq([1, 3, 4, 9])
      Table.open(store, "t").remove_orphan_files(older_than: Time.utc + 1.day, dry_run: true).should be_empty
    end
  end

  it "keeps deletes that arrive while files are compacted" do
    with_checked_pool do |pool|
      {2, 3}.each do |version|
        store, table, other = contested(pool, version)
        store.interruption = -> { other.delete_where(Pred.eq("id", 1_i64), pool: pool, mode: Mode::MergeOnRead); nil }
        table.rewrite_data_files(rewrite_all: true, pool: pool)
        ids(table, pool).should eq([2, 3, 4])

        store.interruption = -> do
          keys = Arrow::RecordBatch.new(SCHEMA.project([0]), [Arrow::Int64Array.from_values([2_i64], pool: pool)] of Arrow::ColumnArray)
          other.write_equality_deletes([keys], pool: pool)
          keys.release
          nil
        end
        table.rewrite_data_files(rewrite_all: true, pool: pool)
        ids(table, pool).should eq([3, 4])
      end
    end
  end

  it "applies schema, property, and data changes that do not conflict" do
    with_checked_pool do |pool|
      store, table, other = contested(pool)
      store.interruption = -> { other.add_column("w", DT.int32); nil }
      append(table, pool, [5_i64])
      store.interruption = -> { other.update_properties({"a" => "1"}); nil }
      table.update_properties({"b" => "2"})
      store.interruption = -> { other.add_column("x", DT.int32); nil }
      table.rename_column("v", "value")
      store.interruption = -> { other.create_tag("t1"); nil }
      table.create_branch("dev")
      final = Table.open(store, "t")
      final.schema.column_names.should eq(%w(id value w x))
      final.metadata.properties.select("a", "b").should eq({"a" => "1", "b" => "2"})
      final.metadata.references.keys.sort!.should eq(%w(dev main t1))
      ids(final, pool).should eq([1, 2, 3, 4, 5])
    end
  end

  it "never duplicates merged rows nor loses appended ones" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      Table.create(store, "t", SCHEMA, format_version: 3, properties: {"commit.manifest.min-count-to-merge" => "4"})
      done = Channel(Exception?).new
      4.times do |worker|
        spawn do
          table = Table.open(store, "t")
          random = Random.new(worker)
          12.times do |round|
            mode = random.rand(2) == 0 ? Mode::CopyOnWrite : Mode::MergeOnRead
            case random.rand(6)
            when 0..2 then with_rows(pool, (0_i64..5_i64).to_a.sample(2, random).map { |id| {id, worker.to_i64} }) { |b| table.merge([b], ["id"], pool: pool, mode: mode, max_retries: 100) }
            when 3    then table.delete_where(Pred.eq("id", random.rand(6).to_i64), pool: pool, mode: mode, max_retries: 100)
            when 4    then table.rewrite_data_files(min_input_files: 2, pool: pool, max_retries: 100)
            else           table.rewrite_manifests(max_retries: 100)
            end
            append(table, pool, [100_i64 * (worker + 1) + round], max_retries: 100)
            Fiber.yield
          end
          done.send(nil)
        rescue ex
          done.send(ex)
        end
      end
      4.times { done.receive.try { |ex| raise ex } }
      table = Table.open(store, "t")
      found = ids(table, pool)
      found.uniq.size.should eq(found.size)
      found.count(&.>=(100)).should eq(48)
      table.remove_orphan_files(older_than: Time.utc + 1.day, dry_run: true).reject(&.ends_with?(".metadata.json")).should be_empty
    end
  end
end
