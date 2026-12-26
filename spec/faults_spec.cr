require "./spec_helper"

private alias Table = Arrow::Iceberg::IcebergTable
private alias DT = Arrow::DataType
private alias Pred = Arrow::Predicate
private alias Mode = Arrow::Iceberg::WriteMode
private alias Rows = Array({Int64, Int32?})

private SCHEMA = Arrow::Schema.new([Arrow::Field.new("id", DT.int64, nullable: false), Arrow::Field.new("v", DT.int32, nullable: true)])

# Store that fails at a chosen request, either before or after it took effect, or from then on.
private class FaultyStore
  include ObjectStore

  enum Fault
    Lost
    Unconfirmed
    Down
  end

  getter inner = ObjectStore::MemoryObjectStore.new
  getter requests = 0
  getter hits = 0
  # Paths that listings do not show yet.
  getter unlisted = Set(String).new

  @fault : Fault = Fault::Lost
  @at : Int32 = -1

  def inject(@fault : Fault, @at : Int32) : Nil
    @requests = @hits = 0
  end

  def heal : Nil
    @at = -1
  end

  private def request(& : -> T) : T forall T
    @requests += 1
    return yield if @at < 0 || @requests < @at || (@requests > @at && !@fault.down?)
    @hits += 1
    yield if @fault.unconfirmed? || (@fault.down? && @requests == @at && @at.even?)
    raise ObjectStore::Error.new("connection reset")
  end

  def get(path : String) : Bytes
    request { @inner.get(path) }
  end

  def put(path : String, data : Bytes) : Nil
    request { @inner.put(path, data) }
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    request { @inner.put_if_absent(path, data) }
  end

  def list(prefix : String = "") : Array(String)
    request { @inner.list(prefix).reject { |path| @unlisted.includes?(path) } }
  end

  def exists?(path : String) : Bool
    request { @inner.exists?(path) }
  end

  def head(path : String) : ObjectStore::ObjectMeta
    request { @inner.head(path) }
  end

  def delete(path : String) : Nil
    request { @inner.delete(path) }
  end
end

private def with_rows(ids : Array(Int32), pool, v : Int32? = 1, &)
  batch = Arrow::RecordBatch.new(SCHEMA, [
    Arrow::Int64Array.from_values(ids.map(&.to_i64), pool: pool),
    Arrow::Int32Array.from_nullable(ids.map { v }, pool: pool),
  ] of Arrow::ColumnArray)
  yield batch
ensure
  batch.try(&.release)
end

private def append(table, pool, ids : Array(Int32), v : Int32? = 1, **options)
  with_rows(ids, pool, v) { |batch| table.append([batch], pool, **options) }
end

private def contents(store, pool) : Rows
  table_rows(Table.open(store, "t"), pool, ["id", "v"]).map { |r| {r[0].as(Int64), r[1].as(Int32?)} }.sort! { |a, b| a[0] <=> b[0] }
end

private OPERATIONS = {
  "append"         => ->(table : Table, pool : Arrow::MemoryPool) { append(table, pool, [7, 8]); nil },
  "delete"         => ->(table : Table, pool : Arrow::MemoryPool) { table.delete_where(Pred.lt("id", 3_i64), pool: pool, mode: Mode::MergeOnRead); nil },
  "update"         => ->(table : Table, pool : Arrow::MemoryPool) { table.update_where({"v" => 9} of String => Arrow::PredicateValue, Pred.in_list("id", [3_i64, 4_i64]), pool: pool, mode: Mode::CopyOnWrite); nil },
  "merge"          => ->(table : Table, pool : Arrow::MemoryPool) { with_rows([3, 4, 8], pool) { |batch| table.merge([batch], ["id"], pool: pool, mode: Mode::MergeOnRead) }; nil },
  "copying merge"  => ->(table : Table, pool : Arrow::MemoryPool) { with_rows([3, 4, 8], pool) { |batch| table.merge([batch], ["id"], pool: pool, mode: Mode::CopyOnWrite) }; nil },
  "overwrite"      => ->(table : Table, pool : Arrow::MemoryPool) { with_rows([8], pool) { |batch| table.overwrite([batch], Pred.lt("id", 3_i64), pool: pool) }; nil },
  "copying delete" => ->(table : Table, pool : Arrow::MemoryPool) { table.delete_where(Pred.in_list("id", [2_i64, 4_i64]), pool: pool, mode: Mode::CopyOnWrite); nil },
  "delete by key"  => ->(table : Table, pool : Arrow::MemoryPool) { with_rows([3], pool) { |batch| table.write_equality_deletes([batch], pool: pool) }; nil },
  "evolve"         => ->(table : Table, _pool : Arrow::MemoryPool) { table.add_column("w", DT.int32); nil },
  "compact"        => ->(table : Table, pool : Arrow::MemoryPool) { table.rewrite_data_files(rewrite_all: true, pool: pool); nil },
  "manifest"       => ->(table : Table, _pool : Arrow::MemoryPool) { table.rewrite_manifests; nil },
  "expire"         => ->(table : Table, _pool : Arrow::MemoryPool) { table.expire_snapshots(older_than: Time.utc + 1.day); nil },
}

private def prepared(pool, second = [4, 5]) : {FaultyStore, Table}
  store = FaultyStore.new
  table = Table.create(store, "t", SCHEMA, format_version: 3)
  append(table, pool, [1, 2, 3])
  append(table, pool, second)
  table.delete_where(Pred.eq("id", 5_i64), pool: pool, mode: Mode::MergeOnRead)
  {store, Table.open(store, "t")}
end

describe "Iceberg tables on failing stores" do
  OPERATIONS.each do |name, operation|
    it "stays intact when a request of #{name} fails" do
      with_checked_pool do |pool|
        store, table = prepared(pool, [4, 5, 9])
        before = contents(store, pool)
        store.inject(FaultyStore::Fault::Lost, -1)
        operation.call(table, pool)
        requests = store.requests
        after = contents(store, pool)
        requests.should be > 2

        FaultyStore::Fault.each do |fault|
          (1..requests).each do |at|
            store, table = prepared(pool, [4, 5, 9])
            store.inject(fault, at)
            error = nil
            begin
              operation.call(table, pool)
            rescue ex : Arrow::Error
              error = ex
            end
            store.hits.should be > 0
            # Now, not once the garbage collector finds it.
            pool.used_bytes.should eq(0)
            store.heal

            found = contents(store, pool)
            case error
            when nil                                     then found.should eq(after)
            when Arrow::Iceberg::CommitStateUnknownError then {before, after}.should contain(found)
            else                                              found.should eq(before)
            end
            newest = Table.open(store, "t")
            newest.metadata.snapshots.each { |s| table_rows(newest.at_snapshot(s.snapshot_id), pool, ["id"]) }
            # A failed operation cleans up while the store works.
            if error && !error.is_a?(Arrow::Iceberg::CommitStateUnknownError) && fault.lost?
              newest.remove_orphan_files(older_than: Time.utc + 1.day, dry_run: true).should be_empty
            end

            # The table goes on working, also through the handle that saw the failure.
            append(table, pool, [100])
            newest.remove_orphan_files(older_than: Time.utc + 1.day)
            contents(store, pool).should eq((found + [{100_i64, 1}]).sort_by(&.[0]))
          end
        end
      end
    end
  end

  it "raises its own errors for failing reads" do
    with_checked_pool do |pool|
      store, table = prepared(pool)
      store.inject(FaultyStore::Fault::Lost, -1)
      contents(store, pool)
      requests = store.requests
      (1..requests).each do |at|
        store.inject(FaultyStore::Fault::Down, at)
        expect_raises(Arrow::Error) { contents(store, pool) }
      end
      store.heal
      file = table.active_files[0]
      path = store.inner.list.find!(&.ends_with?(File.basename(file.file_path)))
      store.inner.delete(path)
      expect_raises(Arrow::Iceberg::NotFoundError) { contents(store, pool) }
    end
  end

  it "does not rely on current listings or a current version hint" do
    with_checked_pool do |pool|
      store, table = prepared(pool)
      files = store.inner.list
      hint = store.inner.get("t/metadata/version-hint.text").dup
      append(table, pool, [6])
      store.unlisted.concat(store.inner.list - files)
      contents(store, pool).map(&.[0]).should eq([1, 2, 3, 4, 6])
      store.inner.put("t/metadata/version-hint.text", hint)
      contents(store, pool).map(&.[0]).should eq([1, 2, 3, 4, 6])
      store.inner.delete("t/metadata/version-hint.text")
      other = Table.open(store, "t")
      append(other, pool, [7])
      append(table, pool, [8])
      contents(store, pool).map(&.[0]).should eq([1, 2, 3, 4, 6, 7, 8])
    end
  end

  it "keeps no files of commits that lose against others" do
    with_checked_pool do |pool|
      store, table = prepared(pool)
      stale = Table.open(store, "t")
      append(table, pool, [6])
      store.inner.put("t/metadata/version-hint.text", stale.metadata.metadata_version.to_s.to_slice)
      append(stale, pool, [7], max_retries: 3)
      expect_raises(Arrow::Iceberg::ConflictError) do
        handle = Table.open(store, "t")
        append(table, pool, [8])
        store.inner.put("t/metadata/version-hint.text", handle.metadata.metadata_version.to_s.to_slice)
        append(handle, pool, [9], max_retries: 0)
      end
      contents(store, pool).map(&.[0]).should eq([1, 2, 3, 4, 6, 7, 8])
      Table.open(store, "t").remove_orphan_files(older_than: Time.utc + 1.day, dry_run: true).should be_empty
    end
  end
end

describe "Iceberg tables that delete old metadata" do
  it "leads handles that fell far behind to the newest version" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      table = Table.create(store, "t", SCHEMA, properties: {"write.metadata.delete-after-commit.enabled" => "true", "write.metadata.previous-versions-max" => "2"})
      reader = Table.open(store, "t")
      writer = Table.open(store, "t")
      slow = Table.open(store, "t")
      old = Time.utc.to_unix_ms - 600_000
      6.times { |i| append(table, pool, [i], timestamp_ms: old + i) }
      # The last ones were not written recently according to their timestamps.
      store.list("t/metadata/").count(&.ends_with?(".metadata.json")).should eq(3)
      table_rows(reader, pool, ["id"]).size.should eq(6)
      append(writer, pool, [6])
      contents(store, pool).size.should eq(7)

      # Versions of the last minutes stay whatever the table asks for.
      3.times { |i| append(table, pool, [10 + i]) }
      store.list("t/metadata/").count(&.ends_with?(".metadata.json")).should eq(4)

      # The handle takes its version for the current one while its successor is already gone.
      hint = store.get("t/metadata/version-hint.text").dup
      expect_raises(Arrow::Iceberg::ConflictError, /before/) do
        Table.commit_stale(store, slow)
      end
      store.get("t/metadata/version-hint.text").should eq(hint)
      contents(store, pool).size.should eq(10)
    end
  end
end

class Arrow::Iceberg::IcebergTable
  # Commits the version after the one `table` has loaded, without looking for newer ones.
  def self.commit_stale(store, table) : Nil
    commit_metadata(store, table.table_path, table.metadata.next_version, table.metadata)
  end
end
