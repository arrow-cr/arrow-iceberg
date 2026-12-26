require "./spec_helper"
require "./bucket_stores"

# What is reported about a commit has to be true, or to say that it is not known, as the files
# of commits that failed are deleted.

private alias Ice = Arrow::Iceberg
private alias Table = Arrow::Iceberg::IcebergTable
private alias Pred = Arrow::Predicate

private SCHEMA = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])

private class Broken < Exception
end

# A store without latency, whose errors count as final, that fails from a chosen request on.
private class Failing < ObjectStore::MemoryObjectStore
  enum Fault
    # Not an error that belongs to stores, after the request took effect.
    Odd
    # The request takes effect, but it and those after it fail.
    Down
    # Reads return nothing of use.
    Garbage
  end

  getter requests = 0
  @fault : Fault = Fault::Odd
  @at = Int32::MAX
  @until = 0
  @only : String?

  # Fails with request number `at` of those for paths that include `only`.
  def inject(@fault : Fault, @at : Int32, count : Int32 = 1, @only : String? = nil) : Nil
    @requests = 0
    @until = @at + count
  end

  def heal : Nil
    @at = Int32::MAX
  end

  private def request(path : String, change : Bool, & : -> T) : T forall T
    if (only = @only) && @requests < @at && !path.includes?(only)
      return yield
    end
    @requests += 1
    return yield unless @at <= @requests < @until
    result = yield if @requests == @at || @fault.garbage?
    case @fault
    when .odd?  then raise Broken.new("Unsupported HTTP version")
    when .down? then raise ObjectStore::Error.new("connection reset")
    else
      return result.as(T) if change
      {% if T == Bytes %} "<html>".to_slice {% elsif T == Bytes? %} result.nil? ? nil : "<html>".to_slice {% else %} result.as(T) {% end %}
    end
  end

  def get(path : String) : Bytes
    request(path, false) { super }
  end

  def put(path : String, data : Bytes) : Nil
    request(path, true) { super }
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    request(path, true) { super }
  end

  def list(prefix : String = "") : Array(String)
    request(prefix, false) { super }
  end

  def exists?(path : String) : Bool
    request(path, false) { super }
  end

  def delete(path : String) : Nil
    request(path, true) { super }
  end
end

# Sends requests for the state of a catalog to another store.
private class Split
  include ObjectStore

  def initialize(@files : ObjectStore::MemoryObjectStore, @states : Failing)
  end

  private def store(path : String) : ObjectStore::MemoryObjectStore
    path.starts_with?("state.json") ? @states : @files
  end

  def get(path : String) : Bytes
    store(path).get(path)
  end

  def put(path : String, data : Bytes) : Nil
    store(path).put(path, data)
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    store(path).put_if_absent(path, data)
  end

  def list(prefix : String = "") : Array(String)
    store(prefix).list(prefix)
  end

  def exists?(path : String) : Bool
    store(path).exists?(path)
  end

  def head(path : String) : ObjectStore::ObjectMeta
    store(path).head(path)
  end

  def delete(path : String) : Nil
    store(path).delete(path)
  end
end

# Runs `hook` before a file is created.
private class Hooked < ObjectStore::MemoryObjectStore
  property hook : Proc(String, Nil)?

  def put_if_absent(path : String, data : Bytes) : Bool
    @hook.try(&.call(path))
    super
  end
end

# Lets the server process a request, and answers something else if the block does.
private class Garbling
  include HTTP::Handler

  def initialize(@server : HTTP::Handler, &@answer : HTTP::Request, HTTP::Server::Response, HTTP::Client::Response -> Bool)
  end

  def call(context)
    text = context.request.body.try(&.gets_to_end) || ""
    context.request.body = text
    sink = IO::Memory.new
    response = HTTP::Server::Response.new(sink)
    @server.call(HTTP::Server::Context.new(context.request, response))
    response.close
    real = HTTP::Client::Response.from_io(sink.rewind, ignore_body: context.request.method == "HEAD")
    return if @answer.call(context.request, context.response, real)
    context.response.status_code = real.status_code
    real.headers.each { |name, values| context.response.headers[name] = values unless name == "Content-Length" }
    context.response.print(real.body) unless context.request.method == "HEAD" || real.status_code.in?(204, 304)
  end
end

private def client(url, store, **options)
  stores = ObjectStore::ObjectStoreRegistry.new.tap(&.register("mem", store))
  Ice::RestClient.new(url, **options, retry_delay: 1.millisecond, object_stores: stores)
end

private def append(table, pool, ids : Array(Int), **options)
  batch = Arrow::RecordBatch.new(table.schema, [Arrow::Int64Array.from_values(ids.map(&.to_i64), pool: pool)] of Arrow::ColumnArray)
  table.append([batch], pool, **options)
ensure
  batch.try(&.release)
end

private def ids(table, pool)
  table_rows(table, pool).flatten.map(&.as(Int64)).sort!
end

private OPERATIONS = {
  "append"  => ->(table : Table, pool : Arrow::MemoryPool) { append(table, pool, [7]); nil },
  "delete"  => ->(table : Table, pool : Arrow::MemoryPool) { table.delete_where(Pred.eq("id", 1_i64), pool: pool); nil },
  "compact" => ->(table : Table, pool : Arrow::MemoryPool) { table.rewrite_data_files(rewrite_all: true, pool: pool); nil },
  "expire"  => ->(table : Table, _pool : Arrow::MemoryPool) { table.expire_snapshots(older_than: Time.utc + 1.day); nil },
}

private def state(store, pool)
  table = Table.open(store, "t")
  {ids(table, pool), table.snapshots.map { |s| ids(table.at_snapshot(s.snapshot_id), pool) }}
end

private def filled(pool) : Failing
  store = Failing.new
  table = Table.create(store, "t", SCHEMA)
  append(table, pool, [1, 2])
  append(table, pool, [3])
  store
end

describe "Outcome of Iceberg commits" do
  OPERATIONS.each do |name, operation|
    it "is true for #{name} whatever a request ends with" do
      with_checked_pool do |pool|
        store = filled(pool)
        before = state(store, pool)
        table = Table.open(store, "t")
        store.inject(Failing::Fault::Odd, Int32::MAX - 1)
        operation.call(table, pool)
        requests = store.requests
        after = state(store, pool)
        requests.should be > 4
        [{Failing::Fault::Odd, 1}, {Failing::Fault::Down, 3}, {Failing::Fault::Garbage, 1}].each do |(fault, count)|
          (1..requests).each do |at|
            store = filled(pool)
            table = Table.open(store, "t")
            store.inject(fault, at, count)
            error = nil
            begin
              operation.call(table, pool)
            rescue ex : Broken | Arrow::Error
              error = ex
            end
            store.heal
            found = state(store, pool)
            case error
            when Ice::CommitStateUnknownError then [before, after].should contain(found)
            when nil                          then found.should eq(after)
            else                                   found.should eq(before)
            end
          end
        end
      end
    end
  end

  it "is not guessed from responses that no catalog gives" do
    with_checked_pool do |pool|
      answers = {
        "404"    => ->(response : HTTP::Server::Response) { response.status_code = 404; response.print("<html>"); nil },
        "400"    => ->(response : HTTP::Server::Response) { response.status_code = 400; nil },
        "200"    => ->(response : HTTP::Server::Response) { response.print("<html>"); nil },
        "length" => ->(response : HTTP::Server::Response) { response.headers["Content-Length"] = "abc"; nil },
      }
      answers.each do |_, answer|
        store = ObjectStore::MemoryObjectStore.new
        garbled = 0
        server = Garbling.new(Ice::RestServer.new(store)) do |request, response|
          next false unless garbled > 0 && request.method == "POST" && !request.path.ends_with?("/tables")
          garbled -= 1
          answer.call(response)
          true
        end
        with_http_server(server) do |url|
          catalog = client(url, store)
          catalog.create_namespace("ns")
          catalog.create_table("ns", "t", SCHEMA)
          table = catalog.open_table("ns", "t")
          garbled = 1
          append(table, pool, [1])
          ids(catalog.open_table("ns", "t"), pool).should eq([1])
          garbled = 1
          catalog.create_table("ns", "new", SCHEMA) { |created| append(created, pool, [2]) }
          ids(catalog.open_table("ns", "new"), pool).should eq([2])
          garbled = 1
          catalog.transaction do |tx|
            append(tx.table("ns", "t"), pool, [3])
            append(tx.table("ns", "new"), pool, [4])
          end
          ids(catalog.open_table("ns", "t"), pool).should eq([1, 3])
          ids(catalog.open_table("ns", "new"), pool).should eq([2, 4])
          garbled = 1
          catalog.rename_table("ns", "new", "ns", "old")
          catalog.table_exists?("ns", "old").should be_true
        end
      end
    end
  end

  it "is known from errors of catalogs that leave out their type" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      rejected = 0
      server = Garbling.new(Ice::RestServer.new(store)) do |_request, response, real|
        next false unless real.status_code == 409
        rejected += 1
        response.status_code = 409
        response.print(%({"error":{"message":"stale","code":409}}))
        true
      end
      with_http_server(server) do |url|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
        catalog.create_table("ns", "t", schema)
        table = catalog.open_table("ns", "t")
        stale = catalog.open_table("ns", "t")
        append(table, pool, [1])
        append(stale, pool, [2])
        rejected.should eq(1)
        stale.snapshots.size.should eq(2)
      end
    end
  end

  it "deletes nothing for a response that left out the snapshots" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      damaged = false
      server = Garbling.new(Ice::RestServer.new(store)) do |request, response, real|
        next false unless damaged && request.path.ends_with?("/tables/t") && real.status_code == 200
        response.print(real.body.sub(%("snapshots":), %("snaps":)))
        true
      end
      with_http_server(server) do |url|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        catalog.create_table("ns", "t", Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)]))
        table = catalog.open_table("ns", "t")
        3.times { |i| append(table, pool, [i]) }
        files = store.list.reject(&.includes?("/metadata/v")).sort!
        damaged = true
        table.expire_snapshots(older_than: Time.utc + 1.hour).deleted_files.should be_empty
        expect_raises(Ice::Error, "refers to the unknown snapshot") { catalog.open_table("ns", "t").remove_orphan_files(older_than: Time.utc + 1.hour) }
        damaged = false
        (files - store.list).should be_empty
        table_rows(catalog.open_table("ns", "t"), pool).size.should eq(3)
      end
    end
  end

  it "is unknown when a table cannot be found any more" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      plain = Ice::RestServer.new(store)
      renamed = nil
      with_http_server(plain) do |direct|
        server = Garbling.new(plain) do |request, response|
          next false unless request.method == "POST" && (rename = renamed)
          renamed = nil
          rename.call
          response.status_code = 502
          true
        end
        with_http_server(server) do |url|
          catalog = client(url, store)
          catalog.create_namespace("ns")
          catalog.create_table("ns", "t", SCHEMA)
          table = catalog.open_table("ns", "t")
          renamed = -> { client(direct, store).rename_table("ns", "t", "ns", "u") }
          expect_raises(Ice::CommitStateUnknownError) { append(table, pool, [1]) }
          ids(catalog.open_table("ns", "u"), pool).should eq([1])
        end
      end
    end
  end

  it "is unknown if other errors keep it from being found out" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      answers = [] of Int32
      server = Garbling.new(Ice::RestServer.new(store)) do |request, response|
        next false if answers.empty? || request.path.ends_with?("/namespaces")
        response.status_code = answers.shift
        response.print(%({"error": {"message": "no", "type": "NotAuthorizedException", "code": 401}}))
        true
      end
      with_http_server(server) do |url|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        catalog.create_table("ns", "t", SCHEMA)
        table = catalog.open_table("ns", "t")
        answers.concat([502, 403, 403])
        expect_raises(Ice::CommitStateUnknownError) { append(table, pool, [1]) }
        ids(catalog.open_table("ns", "t"), pool).should eq([1])
      end
    end
  end

  it "is unknown to clients of a server that fails after it stored a change" do
    with_checked_pool do |pool|
      [{Failing::Fault::Down, 8}, {Failing::Fault::Garbage, 8}, {Failing::Fault::Odd, 8}].each do |(fault, count)|
        {false, true}.each do |shared|
          files = ObjectStore::MemoryObjectStore.new
          states = Failing.new
          restrictor = nil.as(Exception?)
          store = Split.new(files, states)
          server = Ice::RestServer.new(store, warehouse_uri: "mem://wh", state_path: "state.json", shared_state: shared,
            restrictor: ->(_table : Ice::TableIdentifier, _request : HTTP::Request) { restrictor.try { |ex| raise ex }; nil.as(Ice::ReadRestrictions?) })
          with_http_server(server) do |url|
            catalog = client(url, store)
            catalog.create_namespace("ns")
            catalog.create_table("ns", "t", SCHEMA)
            append(catalog.open_table("ns", "t"), pool, [1])
            table = catalog.open_table("ns", "t")
            (1..6).each do |at|
              states.inject(fault, at, count, "state.json")
              id = 10 * at + fault.value
              known = begin
                append(table, pool, [id])
                true
              rescue Ice::CommitStateUnknownError
                nil
              rescue Arrow::Error
                false
              end
              states.heal
              found = ids(catalog.open_table("ns", "t"), pool).includes?(id)
              found.should eq(known) unless known.nil?
            end
            before = ids(catalog.open_table("ns", "t"), pool)
            table = catalog.open_table("ns", "t")
            restrictor = ArgumentError.new("no such user")
            expect_raises(Arrow::Error) { append(table, pool, [2]) }
            restrictor = nil
            ids(catalog.open_table("ns", "t"), pool).should eq((before + [2]).sort!)
          end
        end
      end
    end
  end

  it "is unknown when another server renames the table during a commit" do
    with_checked_pool do |pool|
      store = Hooked.new
      first = Ice::RestServer.new(store, warehouse_uri: "mem://wh", state_path: "state.json", shared_state: true)
      second = Ice::RestServer.new(store, warehouse_uri: "mem://wh", state_path: "state.json", shared_state: true)
      with_http_server(first) do |url|
        with_http_server(second) do |other_url|
          catalog, other = client(url, store), client(other_url, store)
          catalog.create_namespace("ns")
          catalog.create_table("ns", "t", SCHEMA)
          append(catalog.open_table("ns", "t"), pool, [1])
          table = catalog.open_table("ns", "t")
          # The metadata file is written, but not known to the catalog.
          store.hook = ->(path : String) do
            if path.includes?("state.json.d/")
              store.hook = nil
              other.rename_table("ns", "t", "ns", "u")
              append(other.open_table("ns", "u"), pool, [3])
            end
            nil
          end
          expect_raises(Ice::CommitStateUnknownError) { append(table, pool, [2]) }
          store.hook.should be_nil
          ids(catalog.open_table("ns", "u"), pool).should eq([1, 2, 3])
        end
      end
    end
  end

  it "only deletes files that a failed transaction wrote" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      with_http_server(Ice::RestServer.new(store)) do |url|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        catalog.create_table("ns", "t", SCHEMA)
        table = catalog.open_table("ns", "t")
        append(table, pool, [1])
        staged = append(table, pool, [2], staged: true)
        catalog.create_table("ns", "source", SCHEMA)
        append(catalog.open_table("ns", "source"), pool, [3])
        borrowed = catalog.open_table("ns", "source").active_files
        catalog.open_table("ns", "t").expire_snapshots(retain_last: 5)

        # Files that belong to others, or to a staged snapshot.
        expect_raises(Broken) do
          catalog.transaction do |tx|
            tx.table("ns", "t").append_files(borrowed)
            tx.table("ns", "t").cherry_pick(staged)
            raise Broken.new
          end
        end
        ids(catalog.open_table("ns", "source"), pool).should eq([3])
        ids(catalog.open_table("ns", "t").at_snapshot(staged), pool).should eq([1, 2])

        # Files that only expired snapshots need, if these had been expired.
        files = store.list
        append(table, pool, [4])
        table.overwrite([] of Arrow::RecordBatch, pool: pool)
        old = table.snapshots.first.snapshot_id
        expect_raises(Broken) do
          catalog.transaction do |tx|
            tx.table("ns", "t").expire_snapshots(older_than: Time.utc + 1.day)
            raise Broken.new
          end
        end
        (files - store.list).should be_empty
        ids(catalog.open_table("ns", "t").at_snapshot(old), pool).should eq([1])
        catalog.transaction { |tx| tx.table("ns", "t").expire_snapshots(older_than: Time.utc + 1.day) }
        (files - store.list).should_not be_empty
        catalog.open_table("ns", "t").snapshots.each { |s| ids(table.at_snapshot(s.snapshot_id), pool) }
        append(table, pool, [5])
        ids(catalog.open_table("ns", "t"), pool).should eq([5])
      end
    end
  end

  it "is a failure for tables whose directory holds another one by now" do
    with_checked_pool do |pool|
      {"none", "gzip"}.each do |codec|
        store = ObjectStore::MemoryObjectStore.new
        properties = {"write.metadata.compression-codec" => codec}
        stale = Table.create(store, "t", SCHEMA, properties: properties)
        append(stale, pool, [1])
        store.delete_many(store.list("t/"))
        append(Table.create(store, "t", SCHEMA, properties: properties), pool, [2])
        expect_raises(Ice::Error, /replaced by another table/) { append(stale, pool, [3]) }
        ids(Table.open(store, "t"), pool).should eq([2])
      end
    end
  end

  it "saves loading a table again after a commit" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      loads = [] of Int32
      server = Garbling.new(Ice::RestServer.new(store)) do |request|
        loads << (request.headers["If-None-Match"]? ? 304 : 200) if request.method == "GET" && request.path.ends_with?("/tables/t")
        false
      end
      with_http_server(server) do |url|
        catalog = client(url, store)
        catalog.create_namespace("ns")
        catalog.create_table("ns", "t", SCHEMA)
        table = catalog.open_table("ns", "t")
        append(table, pool, [1])
        loads.clear
        ids(table, pool).should eq([1])
        loads.uniq.should eq([304])
      end
    end
  end

  it "signs tokens with a key that takes long to guess" do
    store = ObjectStore::MemoryObjectStore.new
    server = Ice::RestServer.new(store, oauth_clients: {"me" => "secret"}, state_path: "state.json", shared_state: true)
    with_http_server(server) do |url|
      catalog = client(url, store, oauth_credential: "me:secret")
      _, _, rest = catalog.authenticate!.access_token.partition('_')
      claims, _, signature = rest.partition('.')
      signature.size.should eq(64)
      signature.should_not eq(OpenSSL::HMAC.hexdigest(:sha256, "secret", claims))
    end
  end

  it "does not believe that a namespace was changed if the response is none of a catalog" do
    store = ObjectStore::MemoryObjectStore.new
    lost = false
    server = Ice::RestServer.new(store)
    proxy = Garbling.new(server) do |request, response|
      next false unless lost && request.path.ends_with?("/properties")
      response.print("<html>")
      true
    end
    with_http_server(proxy) do |url|
      catalog = client(url, store)
      catalog.create_namespace("ns")
      lost = true
      expect_raises(Ice::CommitStateUnknownError) { catalog.update_namespace_properties("ns", {"a" => "b"}) }
    end
  end
end
