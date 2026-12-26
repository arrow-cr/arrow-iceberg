require "./spec_helper"
require "./bucket_stores"

private alias Ice = Arrow::Iceberg

private SCHEMA = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])

private def rows(pool, *ids : Int64)
  Arrow::RecordBatch.new(SCHEMA, [Arrow::Int64Array.from_values(ids.to_a, pool: pool)] of Arrow::ColumnArray)
end

describe "Iceberg tables in stores of a single bucket" do
  it "tells the locations of keys and the keys of locations" do
    roots = Ice::StoreRoots
    s3 = ObjectStore::S3ObjectStore.new("lake")
    roots.uri(s3).should eq("s3://lake")
    roots.key(s3, "s3://lake/db/t").should eq("db/t")
    roots.key(s3, "s3a://lake/db/t/").should eq("db/t")
    roots.key(s3, "s3://lake").should eq("")
    roots.key(s3, "mem://lake/db").should be_nil
    expect_raises(Ice::Error, /outside/) { roots.key(s3, "s3://lakes/db/t") }
    roots.key(ObjectStore::CachingObjectStore.new(s3), "s3://lake/a").should eq("a")
    azure = ObjectStore::AzureObjectStore.new("acc", "box", "in")
    roots.uri(azure).should eq("abfss://box@acc.dfs.core.windows.net/in")
    roots.key(azure, "abfs://box@acc.dfs.core.windows.net/in/t").should eq("t")
    roots.key(azure, "wasbs://box@acc.blob.core.windows.net/in").should eq("")
    expect_raises(Ice::Error, /outside/) { roots.key(azure, "abfs://box@acc.dfs.core.windows.net/inner/t") }
    expect_raises(Ice::Error, /outside/) { roots.key(azure, "abfs://box@other.dfs.core.windows.net/in/t") }
    roots.uri(ObjectStore::MemoryObjectStore.new).should be_nil
  end

  it "knows the names of Azure containers in other clouds and of other protocols" do
    roots = Ice::StoreRoots
    china = ObjectStore::AzureObjectStore.new("acc", "box", endpoint: "https://acc.blob.core.chinacloudapi.cn")
    roots.uri(china).should eq("abfss://box@acc.dfs.core.chinacloudapi.cn")
    emulator = ObjectStore::AzureObjectStore.new("devstoreaccount1", "box", endpoint: "http://127.0.0.1:10000/devstoreaccount1")
    roots.uri(emulator).should eq("abfss://box@devstoreaccount1.dfs.core.windows.net")
    {"abfs", "abfss", "wasb", "wasbs"}.each do |scheme|
      roots.key(china, "#{scheme}://box@acc.blob.core.chinacloudapi.cn/db/t").should eq("db/t")
      roots.key(emulator, "#{scheme}://box@devstoreaccount1.dfs.core.windows.net/a%20b/c d").should eq("a%20b/c d")
    end
    {"az", "azure", "abfs"}.each { |scheme| roots.key(china, "#{scheme}://box/db/t").should eq("db/t") }
    expect_raises(Ice::Error, /outside/) { roots.key(china, "abfss://boxes@acc.dfs.core.chinacloudapi.cn/db") }
    roots.key(china, "s3://box/db").should be_nil
  end

  it "reads tables in Azure whose files are recorded with another protocol" do
    with_checked_pool do |pool|
      store = ObjectStore::AzureObjectStore.new("acc", "box")
      location = "wasbs://box@acc.blob.core.windows.net/db/t"
      table = Ice::IcebergTable.create(store, "db/t", SCHEMA, location: location)
      batch = rows(pool, 1_i64, 2_i64)
      table.append([batch], pool: pool)
      batch.release
      # Tools that move to the other endpoint only change the location.
      name = "db/t/metadata/v2.metadata.json"
      text = String.new(store.get(name)).sub(%("location":"#{location}"), %("location":"abfss://box@acc.dfs.core.windows.net/db/t"))
      store.put(name, text.to_slice)
      moved = Ice::IcebergTable.open(store, "db/t")
      moved.metadata.location.should start_with("abfss://")
      moved.active_files[0].file_path.should start_with("wasbs://")
      table_rows(moved, pool).size.should eq(2)
      moved.delete_where(Arrow::Predicate.eq("id", 1_i64), pool: pool)
      table_rows(moved, pool).should eq([[2_i64]])
      moved.remove_orphan_files(older_than: Time.utc + 1.hour).should be_empty

      with_http_server(Ice::RestServer.new(store, "abfss://box@acc.dfs.core.windows.net/wh")) do |url|
        registry = ObjectStore::ObjectStoreRegistry.new
        registry.register("abfs", store)
        catalog = Ice::RestClient.new(url, object_stores: registry)
        catalog.create_namespace(["n"])
        catalog.create_table(["n"], "t", SCHEMA)
        batch = rows(pool, 5_i64)
        catalog.open_table(["n"], "t").append([batch], pool: pool)
        batch.release
        table_rows(catalog.open_table(["n"], "t"), pool).should eq([[5_i64]])
        store.list("wh/n/t/data/").size.should eq(1)
        catalog.register_table(["n"], "u", "wasbs://box@acc.blob.core.windows.net/db/t/metadata/v3.metadata.json")
        table_rows(catalog.open_table(["n"], "u"), pool).should eq([[2_i64]])
      end
    end
  end

  it "records locations that others can open" do
    with_checked_pool do |pool|
      {ObjectStore::S3ObjectStore.new("lake") => "s3://lake/db/t", ObjectStore::GCSObjectStore.new("lake", "raw") => "gs://lake/raw/db/t"}.each do |store, location|
        table = Ice::IcebergTable.create(store, "db/t", SCHEMA)
        batch = rows(pool, 1_i64)
        table.append([batch], pool: pool)
        batch.release
        table.metadata.location.should eq(location)
        table.active_files[0].file_path.should start_with("#{location}/data/")
        store.exists?("db/t/metadata/v2.metadata.json").should be_true
        table_rows(Ice::IcebergTable.open(store, "db/t"), pool).should eq([[1_i64]])
      end
    end
  end

  it "keeps the tables of a catalog where their location says" do
    with_checked_pool do |pool|
      store = ObjectStore::S3ObjectStore.new("lake")
      registry = ObjectStore::ObjectStoreRegistry.new
      registry.register("s3", store)
      state = "state.json"
      with_http_server(Ice::RestServer.new(store, "s3://lake/wh", state_path: state)) do |url|
        factory = ->(_location : String, _settings : Hash(String, String)) { store.as(ObjectStore?) }
        {Ice::RestClient.new(url, object_stores: registry), Ice::RestClient.new(url, store_factory: factory)}.each_with_index do |client, i|
          client.create_namespace(["n#{i}"])
          client.create_table(["n#{i}"], "t", SCHEMA)
          batch = rows(pool, 5_i64)
          client.open_table(["n#{i}"], "t").append([batch], pool: pool)
          batch.release
          table_rows(client.open_table(["n#{i}"], "t"), pool).should eq([[5_i64]])
          client.load_table(["n#{i}"], "t").metadata.location.should eq("s3://lake/wh/n#{i}/t")
        end
      end
      store.list("").reject { |key| key.starts_with?("wh/") || key.starts_with?(state) }.should be_empty
      with_http_server(Ice::RestServer.new(store, "s3://lake/wh", state_path: state)) do |url|
        table_rows(Ice::RestClient.new(url, object_stores: registry).open_table(["n1"], "t"), pool).should eq([[5_i64]])
      end
    end
  end

  it "maps the warehouse of a catalog to its prefix, but finds what earlier versions stored elsewhere" do
    with_checked_pool do |_|
      store = ObjectStore::MemoryObjectStore.new
      with_http_server(Ice::RestServer.new(store, "s3://lake/wh", warehouse_prefix: "copy", state_path: "state.json")) do |url|
        client = Ice::RestClient.new(url, auto_fetch_config: true)
        client.create_namespace(["n"])
        client.create_table(["n"], "t", SCHEMA)
      end
      store.exists?("copy/n/t/metadata/v1.metadata.json").should be_true
      store.put("lake/wh/n/t/metadata/v1.metadata.json", store.get("copy/n/t/metadata/v1.metadata.json"))
      store.delete("copy/n/t/metadata/v1.metadata.json")
      with_http_server(Ice::RestServer.new(store, "s3://lake/wh", warehouse_prefix: "copy", state_path: "state.json")) do |url|
        client = Ice::RestClient.new(url)
        client.load_table(["n"], "t").metadata.location.should eq("s3://lake/wh/n/t")
        client.commit_table(["n"], "t", [] of Ice::TableRequirement, [Ice::TableUpdate.set_properties({"a" => "b"})])
      end
      store.list("copy/").reject(&.ends_with?("version-hint.text")).should be_empty
      store.exists?("lake/wh/n/t/metadata/v2.metadata.json").should be_true
    end
  end

  it "keeps the files of a table where its location says, whatever its directory is called" do
    with_checked_pool do |pool|
      names = ["data", "metadata", "50%", "a%20b", "é", "a b", "data/metadata", "t/data/data", "metadata/metadata", "a+b=c"]
      names.each do |path|
        {"mem://lake/wh", nil}.each do |root|
          store = ObjectStore::MemoryObjectStore.new
          tables = [path, "#{path}/inner", "#{path}2"].to_h do |name|
            table = Ice::IcebergTable.create(store, name, SCHEMA, location: root.try { |uri| "#{uri}/#{name}" })
            2.times { |i| rows(pool, i.to_i64).tap { |batch| table.append([batch], pool: pool) }.release }
            {name, table}
          end
          store.put("#{path}/data/left.parquet", Bytes[1])
          tables.each do |name, table|
            files = table.active_files.map(&.file_path) + table.snapshots.map(&.manifest_list)
            files.size.should eq(4)
            files.each { |file| store.exists?("#{name}/#{root ? file.lchop("#{root}/#{name}/") : file}").should be_true }
          end
          store.list.reject(&.matches?(/\A(?:#{Regex.escape(path)}|#{Regex.escape(path)}\/inner|#{Regex.escape(path)}2)\/(?:data|metadata)\/[^\/]+\z/)).should be_empty
          Ice::IcebergTable.open(store, path).remove_orphan_files(older_than: Time.utc + 1.hour).should eq(["#{path}/data/left.parquet"])
          tables.each_key { |name| table_rows(Ice::IcebergTable.open(store, name), pool).size.should eq(2) }
        end
      end
    end
  end

  it "keeps the files of a table that has another one in its directory for data or metadata" do
    with_checked_pool do |pool|
      { {"data", "data/data"}, {"db/data", "db/data/metadata"}, {"t", "t/data/x"} }.each do |outer, inner|
        store = ObjectStore::MemoryObjectStore.new
        tables = [outer, inner].map do |path|
          table = Ice::IcebergTable.create(store, path, SCHEMA)
          2.times { |i| rows(pool, i.to_i64).tap { |batch| table.append([batch], pool: pool) }.release }
          store.put("#{path}/data/left.parquet", Bytes[1])
          store.put("#{path}/metadata/left.avro", Bytes[1])
          table
        end
        before = tables.map(&.metadata)
        tables[1].remove_orphan_files(older_than: Time.utc + 1.hour).sort.should eq(["#{inner}/data/left.parquet", "#{inner}/metadata/left.avro"])
        tables[0].remove_orphan_files(older_than: Time.utc + 1.hour)
        tables.each_with_index do |table, i|
          opened = Ice::IcebergTable.open(store, table.table_path)
          opened.metadata.metadata_version.should eq(before[i].metadata_version)
          table_rows(opened, pool).size.should eq(2)
        end
      end
    end
  end

  it "resolves paths from the root of the store that others record" do
    {"data", "metadata", "db/t", "db/data"}.each do |table|
      store = ObjectStore::MemoryObjectStore.new
      {"data/x.parquet", "metadata/x.avro"}.each do |file|
        relative = Ice::Locations.new(store, table, table)
        relative.resolve(file).should eq("#{table}/#{file}")
        relative.resolve("#{table}/#{file}").should eq("#{table}/#{file}")
        absolute = Ice::Locations.new(store, table, "mem://lake/wh/#{table}/")
        absolute.resolve("mem://lake/wh/#{table}/#{file}").should eq("#{table}/#{file}")
        absolute.resolve("mem://lake/wh/other/#{file}").should eq("other/#{file}")
      end
    end
  end

  it "reads tables called data or metadata that earlier versions wrote" do
    with_checked_pool do |pool|
      {"data", "metadata"}.each do |path|
        {"mem://lake/#{path}", nil}.each do |location|
          store = ObjectStore::MemoryObjectStore.new
          table = Ice::IcebergTable.create(store, path, SCHEMA, location: location)
          2.times { |i| rows(pool, i.to_i64).tap { |batch| table.append([batch], pool: pool) }.release }
          # They left out the directory that has the same name.
          store.list("#{path}/#{path}/").each do |key|
            store.put(key.lchop("#{path}/"), store.get(key))
            store.delete(key)
          end
          old = Ice::IcebergTable.open(store, path)
          table_rows(old, pool).flatten.map(&.as(Int64)).sort!.should eq([0, 1])
          rows(pool, 2_i64).tap { |batch| old.append([batch], pool: pool) }.release
          other = Ice::IcebergTable.open(store, path)
          rows(pool, 3_i64).tap { |batch| other.append([batch], pool: pool) }.release
          other.remove_orphan_files(older_than: Time.utc + 1.hour)
          old.refresh
          {old, other, Ice::IcebergTable.open(store, path)}.each { |handle| table_rows(handle, pool).flatten.map(&.as(Int64)).sort!.should eq([0, 1, 2, 3]) }
        end
      end
    end
  end
end
