require "./spec_helper"
require "file_utils"

private alias Table = Arrow::Iceberg::IcebergTable
private alias DT = Arrow::DataType
private alias Pred = Arrow::Predicate
private alias Mode = Arrow::Iceberg::WriteMode
private alias Memory = ObjectStore::MemoryObjectStore

private SCHEMA = Arrow::Schema.new([Arrow::Field.new("id", DT.int64, nullable: false), Arrow::Field.new("v", DT.int32, nullable: true)])

private def append(table, pool, ids : Array(Int), v : Int32? = 1, **options)
  batch = Arrow::RecordBatch.new(SCHEMA, [
    Arrow::Int64Array.from_values(ids.map(&.to_i64), pool: pool),
    Arrow::Int32Array.from_nullable(ids.map { v }, pool: pool),
  ] of Arrow::ColumnArray)
  table.append([batch], pool, **options)
ensure
  batch.try(&.release)
end

private def new_table(store, version = 2, **options)
  Table.create(store, "t", SCHEMA, **options, format_version: version)
end

private def ids(table, pool, **options)
  table_rows(table, pool, ["id"], **options).map(&.[0].as(Int64)).sort!
end

# Paths in the store that the table does not use.
private def orphans(table)
  table.remove_orphan_files(older_than: Time.utc + 1.day, dry_run: true)
end

describe "Iceberg schema changes" do
  it "renames, reorders, widens, drops, and adds columns of existing files" do
    with_checked_pool do |pool|
      table = new_table(Memory.new)
      append(table, pool, [1, 2], 7)
      table.rename_column("v", "w")
      table.reorder_columns(["w", "id"])
      table.update_column("w", data_type: DT.int64, doc: "wide")
      table_rows(table, pool).should eq([[7_i64, 1_i64], [7_i64, 2_i64]])
      table.schema.fields.map(&.name).should eq(%w(w id))
      table.schema.fields[0].data_type.should eq(DT.int64)

      # A new column of an old name is another one.
      table.drop_column("w")
      table.add_column("w", DT.int64)
      table_rows(table, pool, ["id", "w"]).should eq([[1_i64, nil], [2_i64, nil]])
      # Snapshots keep the schema they were written with.
      table.at_snapshot(table.metadata.snapshots[0].snapshot_id).schema.fields.map(&.name).should eq(%w(id v))

      expect_raises(Arrow::SchemaError) { table.rename_column("id", "w") }
      expect_raises(Arrow::SchemaError) { table.rename_column("nope", "x") }
      expect_raises(Arrow::SchemaError) { table.update_column("w", data_type: DT.int32) }
      expect_raises(Arrow::SchemaError) { table.reorder_columns(["w"]) }
      expect_raises(Arrow::SchemaError) { table.add_column("must", DT.int32, nullable: false) }
      table.set_identifier_fields(["id"])
      expect_raises(Arrow::SchemaError) { table.drop_column("id") }
    end
  end

  it "applies defaults of columns that files lack, and of columns that are not written" do
    with_checked_pool do |pool|
      store = Memory.new
      expect_raises(Arrow::UnsupportedError) { new_table(Memory.new, 2).add_column("d", DT.int32, initial_default: 5) }
      table = new_table(store, 3)
      append(table, pool, [1])
      table.add_column("d", DT.int32, nullable: false, initial_default: 5)
      table.add_column("s", DT.utf8_view, initial_default: "old", write_default: "new")
      append(table, pool, [2])
      table.set_write_default("d", 6)
      append(table, pool, [3])
      reopened = Table.open(store, "t")
      table_rows(reopened, pool, ["id", "d", "s"]).sort_by!(&.[0].as(Int64)).should eq([[1_i64, 5, "old"], [2_i64, 5, "new"], [3_i64, 6, "new"]])
      # Files that may lack the column cannot be told from ones without statistics.
      reopened.plan_scan(predicates: [Pred.gt("d", 5)]).active_files.size.should eq(2)
      reopened.plan_scan(predicates: [Pred.eq("s", "old")]).active_files.size.should eq(1)
    end
  end

  {1, 2, 3}.each do |version|
    it "changes how version #{version} tables are partitioned and sorted" do
      with_checked_pool do |pool|
        store = Memory.new
        table = new_table(store, version, partition_spec: Arrow::Iceberg::IcebergPartitionSpec.identity(SCHEMA, ["v"]))
        append(table, pool, [3, 1, 2], 1)
        table.replace_partition_spec([{"id", "bucket[4]"}])
        table.replace_sort_order([{"id", "identity", Arrow::Iceberg::SortDirection::Descending, Arrow::Iceberg::NullOrder::Last}])
        append(table, pool, [4, 6, 5, 8], 2)
        ids(table, pool).should eq([1, 2, 3, 4, 5, 6, 8])
        # Both specs prune.
        table.plan_scan(predicates: [Pred.eq("v", 2)]).active_files.all?(&.partition.keys.includes?("id_bucket_4")).should be_true
        table.plan_scan(predicates: [Pred.eq("id", 1_i64)]).active_files.map(&.partition).should eq([{"v" => "1"}])

        table.replace_partition_spec([] of {String, String})
        append(table, pool, [7, 9], 3)
        table_rows(table, pool, ["id"], predicates: [Pred.eq("v", 3)]).should eq([[9_i64], [7_i64]])
        # A spec that existed before is used again.
        specs = table.metadata.partition_specs.size
        table.replace_partition_spec([{"id", "bucket[4]"}])
        table.metadata.partition_specs.size.should eq(specs)
        fields = table.metadata.partition_specs.flat_map(&.fields)
        fields.group_by(&.field_id).each_value { |same| same.map(&.source_ids).uniq!.size.should eq(1) }

        table.rewrite_data_files(rewrite_all: true, pool: pool).added_files.should be >= 2
        table.active_files.map(&.partition_spec_id).uniq!.should eq([table.metadata.default_spec_id])
        ids(Table.open(store, "t"), pool).should eq([1, 2, 3, 4, 5, 6, 7, 8, 9])
      end
    end
  end
end

describe "Iceberg branches and tags" do
  it "writes to branches, fast-forwards, and rolls back" do
    with_checked_pool do |pool|
      store = Memory.new
      table = new_table(store)
      first = append(table, pool, [1])
      table.create_tag("v1")
      table.create_branch("dev", min_snapshots_to_keep: 2)
      append(table, pool, [2], branch: "dev")
      table.delete_where(Pred.eq("id", 1_i64), pool: pool, mode: Mode::MergeOnRead, branch: "dev")
      ids(table, pool).should eq([1])
      ids(table.at_ref("dev"), pool).should eq([2])

      table.fast_forward("main", "dev")
      ids(Table.open(store, "t"), pool).should eq([2])
      ids(table.at_ref("v1"), pool).should eq([1])

      append(table, pool, [3])
      # The branch is behind main now, and not the other way round.
      expect_raises(Arrow::Iceberg::Error) { table.fast_forward("main", "dev") }
      other = append(table, pool, [4], branch: "dev")
      expect_raises(Arrow::Iceberg::Error) { table.rollback_to(other) }
      table.set_current_snapshot(other)
      ids(table, pool).should eq([2, 4])
      table.rollback_to(first)
      ids(table, pool).should eq([1])
      append(table, pool, [5])
      ids(table, pool).should eq([1, 5])

      expect_raises(Arrow::Iceberg::Error, /tag/) { append(table, pool, [9], branch: "v1") }
      expect_raises(Arrow::Iceberg::NotFoundError) { append(table, pool, [9], branch: "nope") }
      expect_raises(Arrow::Iceberg::Error) { table.create_branch("dev") }
      expect_raises(Arrow::Iceberg::Error) { table.remove_ref("main") }
      table.remove_ref("dev")
      Table.open(store, "t").metadata.references.keys.sort!.should eq(%w(main v1))
      # Nothing of the refused appends is left.
      orphans(table).should be_empty
    end
  end

  it "applies staged and foreign snapshots once" do
    with_checked_pool do |pool|
      store = Memory.new
      table = new_table(store)
      append(table, pool, [1])
      staged = append(table, pool, [2], staged: true)
      ids(table, pool).should eq([1])
      # Directly on top of the head, so that the snapshot itself is used.
      table.cherry_pick(staged).snapshot_id.should eq(staged)

      staged = append(table, pool, [3], staged: true)
      append(table, pool, [4])
      picked = table.cherry_pick(staged)
      picked.summary["source-snapshot-id"].should eq(staged.to_s)
      ids(table, pool).should eq([1, 2, 3, 4])
      expect_raises(Arrow::Iceberg::Error, /already/) { table.cherry_pick(staged) }

      # Replaced files are only replaced if nothing else happened to them.
      table.create_branch("dev")
      change = table.delete_where(Pred.eq("id", 2_i64), pool: pool, mode: Mode::CopyOnWrite, branch: "dev").not_nil!
      append(table, pool, [5])
      table.cherry_pick(change.snapshot_id)
      ids(table, pool).should eq([1, 3, 4, 5])
      table.create_branch("dev2")
      change = table.delete_where(Pred.eq("id", 5_i64), pool: pool, mode: Mode::CopyOnWrite, branch: "dev2").not_nil!
      table.delete_where(Pred.eq("id", 5_i64), pool: pool)
      expect_raises(Arrow::Iceberg::ValidationError) { table.cherry_pick(change.snapshot_id) }
    end
  end

  it "publishes every write-audit-publish id once" do
    with_checked_pool do |pool|
      store = Memory.new
      table = new_table(store)
      append(table, pool, [1])
      staged = [2, 3, 4].map { |id| append(table, pool, [id], staged: true) }
      append(table, pool, [5])
      # Another writer staged the first two as one unit of work.
      version = Table.open(store, "t").metadata.metadata_version
      path = "t/metadata/v#{version}.metadata.json"
      json = JSON.parse(String.new(store.get(path)))
      json["snapshots"].as_a.each do |snapshot|
        index = staged.index(snapshot["snapshot-id"].as_i64) || next
        snapshot["summary"].as_h["wap.id"] = JSON::Any.new(index < 2 ? "audit" : "other")
      end
      store.put(path, json.to_json.to_slice)

      table = Table.open(store, "t")
      table.cherry_pick(staged[0]).summary["published-wap-id"].should eq("audit")
      expect_raises(Arrow::Iceberg::Error, /audit.*already/) { table.cherry_pick(staged[1]) }
      table.cherry_pick(staged[2])
      ids(table, pool).should eq([1, 2, 4, 5])
    end
  end
end

describe "Iceberg table maintenance" do
  it "expires snapshots that no branch or tag needs, with their files" do
    with_checked_pool do |pool|
      store = Memory.new
      table = new_table(store)
      append(table, pool, [1, 2])
      tagged = append(table, pool, [3])
      table.create_tag("keep")
      table.create_branch("dev", min_snapshots_to_keep: 2)
      append(table, pool, [10], branch: "dev")
      table.delete_where(Pred.lt("id", 4_i64), pool: pool)
      append(table, pool, [4])
      append(table, pool, [5])

      table.expire_snapshots.snapshot_ids.should be_empty
      result = table.expire_snapshots(older_than: Time.utc + 1.day)
      result.snapshot_ids.size.should eq(3)
      result.deleted_files.count(&.ends_with?(".parquet")).should eq(0)
      ids(table.at_ref("keep"), pool).should eq([1, 2, 3])
      ids(table.at_ref("dev"), pool).should eq([1, 2, 3, 10])
      ids(table, pool).should eq([4, 5])

      expect_raises(Arrow::Iceberg::Error, /refers/) { table.expire_snapshots(snapshot_ids: [tagged]) }
      table.remove_ref("keep")
      table.remove_ref("dev")
      result = table.expire_snapshots(older_than: Time.utc + 1.day)
      result.deleted_files.count(&.ends_with?(".parquet")).should eq(3)
      ids(Table.open(store, "t"), pool).should eq([4, 5])
      table.metadata.snapshots.size.should eq(1)
      store.list("t/").count(&.ends_with?(".parquet")).should eq(2)
      orphans(table).should be_empty
    end
  end

  it "expires by the table's properties and drops old tags" do
    with_checked_pool do |pool|
      table = new_table(Memory.new, properties: {"history.expire.max-snapshot-age-ms" => "1", "history.expire.min-snapshots-to-keep" => "2"})
      3.times { |i| append(table, pool, [i]) }
      table.create_tag("old", max_ref_age_ms: 1_i64, snapshot_id: table.metadata.snapshots[0].snapshot_id)
      sleep 5.milliseconds
      result = table.expire_snapshots
      result.refs.should eq(["old"])
      table.metadata.snapshots.size.should eq(2)

      table.update_properties({"gc.enabled" => "false"})
      expect_raises(Arrow::Iceberg::Error) { table.expire_snapshots(older_than: Time.utc) }
      expect_raises(Arrow::Iceberg::Error) { table.remove_orphan_files }
    end
  end

  it "removes only files that nothing refers to" do
    with_checked_pool do |pool|
      store = Memory.new
      table = new_table(store, 3)
      append(table, pool, [1, 2, 3])
      table.delete_where(Pred.eq("id", 1_i64), pool: pool, mode: Mode::MergeOnRead)
      append(table, pool, [4], staged: true)
      store.put("t/data/lost.parquet", "x".to_slice)
      store.put("t/metadata/lost.avro", "x".to_slice)
      store.put("t2/data/other.parquet", "x".to_slice)
      table.remove_orphan_files.should be_empty
      table.remove_orphan_files(older_than: Time.utc + 1.hour).sort.should eq(["t/data/lost.parquet", "t/metadata/lost.avro"])
      store.list("t2/").size.should eq(1)
      ids(Table.open(store, "t"), pool).should eq([2, 3])
      table.metadata.snapshots.each { |s| ids(table.at_snapshot(s.snapshot_id), pool) }
    end
  end

  it "knows used files by all names a store has for them" do
    with_checked_pool do |pool|
      root = File.join(Dir.tempdir, "iceberg-names-#{Random::Secure.hex(8)}")
      Dir.mkdir_p(root)
      begin
        local = ObjectStore::LocalObjectStore
        {
          {local.new("/"), "#{root}/a"}, {local.new(root), "x//y"}, {local.new(root), "./w"}, {local.new(root), "#{root}/v"}, {local.new(""), "#{root}/e"},
          {Memory.new, "m//n"}, {Memory.new, "/k"},
        }.each do |store, path|
          table = Table.create(store, path, SCHEMA)
          2.times { |i| append(table, pool, [i]) }
          orphans(table).should be_empty
          store.put("#{path}/data/lost.parquet", "x".to_slice)
          table.remove_orphan_files(older_than: Time.utc + 1.day).map { |name| File.basename(name) }.should eq(["lost.parquet"])
          ids(Table.open(store, path), pool).should eq([0, 1])
        end
      ensure
        FileUtils.rm_rf(root)
      end
    end
  end

  it "combines data files, deletes, and manifests" do
    with_checked_pool do |pool|
      store = Memory.new
      table = new_table(store, properties: {"commit.manifest-merge.enabled" => "false"})
      6.times { |i| append(table, pool, [i * 2, i * 2 + 1], i) }
      table.delete_where(Pred.eq("id", 3_i64), pool: pool, mode: Mode::MergeOnRead)
      table.rewrite_manifests.not_nil!
      table.metadata_table("manifests", pool: pool).tap(&.row_count.should eq(2)).release
      table.rewrite_manifests.should be_nil

      result = table.rewrite_data_files(pool: pool)
      {result.rewritten_files, result.added_files}.should eq({6, 1})
      table.active_delete_files.should be_empty
      ids(table, pool).should eq([0, 1, 2, 4, 5, 6, 7, 8, 9, 10, 11])
      result.snapshot.not_nil!.operation.should eq("replace")
      table.rewrite_data_files(pool: pool).snapshot.should be_nil
      # Older snapshots stay readable.
      ids(table.at_snapshot(table.metadata.snapshots[-2].snapshot_id), pool).size.should eq(11)
      orphans(table).should be_empty
    end
  end

  it "describes itself in tables" do
    with_checked_pool do |pool|
      table = new_table(Memory.new, 3, partition_spec: Arrow::Iceberg::IcebergPartitionSpec.identity(SCHEMA, ["v"]))
      Table::METADATA_TABLES.each { |name| table.metadata_table(name, pool: pool).release }
      first = append(table, pool, [1, 2], 1)
      append(table, pool, [3], 2)
      table.delete_where(Pred.eq("id", 1_i64), pool: pool, mode: Mode::MergeOnRead)
      table.create_tag("x", snapshot_id: first)

      read = ->(name : String, columns : Array(String), id : Int64?) do
        batch = table.metadata_table(name, snapshot_id: id, pool: pool)
        names = batch.schema.fields.map(&.name)
        batch_rows([batch]).map { |row| columns.map { |column| row[names.index!(column)] } }
      end
      read.call("snapshots", ["snapshot_id", "operation"], nil).map(&.[1]).should eq(%w(append append delete))
      read.call("history", ["is_current_ancestor"], nil).should eq([[true]] * 3)
      read.call("refs", ["name", "type"], nil).sort_by!(&.[0].to_s).should eq([%w(main BRANCH), %w(x TAG)])
      read.call("metadata_log_entries", ["file"], nil).size.should eq(5)
      read.call("data_files", ["partition", "record_count"], nil).should eq([["v=1", 2_i64], ["v=2", 1_i64]])
      read.call("delete_files", ["file_format", "record_count"], nil).should eq([["PUFFIN", 1_i64]])
      read.call("files", ["content"], first).should eq([[0]])
      read.call("entries", ["status"], first).should eq([[1]])
      read.call("partitions", ["partition", "record_count", "position_delete_record_count"], nil).should eq([["v=1", 2_i64, 1_i64], ["v=2", 1_i64, 0_i64]])
      expect_raises(Arrow::Iceberg::Error) { table.metadata_table("nope", pool: pool) }
      expect_raises(Arrow::Iceberg::NotFoundError) { table.metadata_table("files", snapshot_id: 1_i64, pool: pool) }
    end
  end
end
