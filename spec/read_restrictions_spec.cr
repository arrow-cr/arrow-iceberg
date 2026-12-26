require "./spec_helper"

private alias Ice = Arrow::Iceberg
private alias Pred = Arrow::Predicate

private def ice_field(id, name, type, required = false, children = [] of Ice::IcebergField)
  Ice::IcebergField.new(id, name, required, type, children: children)
end

private SCHEMA = Ice::IcebergSchema.new(0, [
  ice_field(1, "id", "long", true),
  ice_field(2, "card", "string"),
  ice_field(3, "born", "date"),
  ice_field(4, "seen", "timestamptz"),
  ice_field(5, "address", "struct", children: [ice_field(6, "city", "string"), ice_field(7, "zip", "string", true)]),
  ice_field(8, "tags", "list", children: [ice_field(9, "element", "string")]),
  ice_field(10, "limits", "map", children: [ice_field(11, "key", "string", true), ice_field(12, "value", "int")]),
  ice_field(13, "score", "double"),
  ice_field(14, "raw", "binary"),
  ice_field(15, "level", "int"),
])

private ROWS = <<-JSON
  [{"id": 1, "card": "4111-1111-1111-4444", "born": "2024-07-15", "seen": "2024-07-15T10:11:12+00:00", "address": {"city": "Ulm", "zip": "89073"}, "tags": ["a1", null], "limits": {"day": 5}, "score": 1.5, "raw": "abcd", "level": 3},
   {"id": 2, "card": "abc", "born": "1969-12-31", "seen": "1969-12-31T23:59:59+00:00", "address": {"city": "Bonn", "zip": "53111"}, "tags": [], "limits": null, "score": null, "raw": "", "level": -1},
   {"id": 3, "card": null, "born": null, "seen": null, "address": null, "tags": null, "limits": {}, "score": -2.0, "raw": null, "level": null}]
  JSON

private def restrictions(json : String) : Ice::ReadRestrictions
  Ice::ReadRestrictions.from_json_any(JSON.parse(json))
end

# Ids as the table gets them.
private def id_of(name : String) : Int32
  Ice::IcebergSchema.from_arrow_schema(SCHEMA.to_arrow_schema).field_by_name(name).not_nil!.id
end

private def ref(name : String) : String
  %({"type": "reference", "id": #{id_of(name)}})
end

private def projections(*pairs : {String, String}) : Ice::ReadRestrictions
  Ice::ReadRestrictions.new(pairs.map { |(name, action)| Ice::ReadRestrictions::Projection.new(id_of(name), action) }.to_a)
end

private def filtered(json : String) : Ice::ReadRestrictions
  restrictions(%({"required-row-filter": #{json}}))
end

private class Policy
  property current : Ice::ReadRestrictions? = nil
end

private def with_restricted(pool, mode : String? = nil, &)
  store = ::ObjectStore::MemoryObjectStore.new
  registry = ::ObjectStore::ObjectStoreRegistry.new
  registry.register("mem", store)
  policy = Policy.new
  restrictor = Ice::RestServer::Restrictor.new { |_table, _request| policy.current }
  with_http_server(Ice::RestServer.new(store, scan_planning_mode: mode, restrictor: restrictor)) do |url|
    client = Ice::RestClient.new(url, object_stores: registry, retry_delay: 1.millisecond)
    client.create_namespace(["shop"])
    client.create_table(["shop"], "people", SCHEMA.to_arrow_schema)
    table = client.open_table(["shop"], "people")
    batch = json_batch(table.iceberg_schema, ROWS, pool)
    table.append([batch], pool: pool)
    batch.release
    yield table, policy, client
  end
end

private def column(table, pool, name) : Array(String)
  json_rows(table, pool, columns: [name]).map { |line| JSON.parse(line)[name].to_json }.sort!
end

private def ids(table, pool, **options) : Array(Int64)
  table_rows(table, pool, ["id"], **options).map(&.[0].as(Int64)).sort!
end

describe Arrow::Iceberg::ReadRestrictions do
  it "changes the values of columns as the catalog requires" do
    with_checked_pool do |pool|
      with_restricted(pool) do |table, policy|
        {
          {"card", "mask-alphanum", "card", [%("nnnn-nnnn-nnnn-nnnn"), %("xxx"), "null"]},
          {"card", "show-first-4", "card", [%("4111-nnnn-nnnn-nnnn"), %("abc"), "null"]},
          {"card", "show-last-4", "card", [%("nnnn-nnnn-nnnn-4444"), %("abc"), "null"]},
          {"card", "mask-to-fixed-value", "card", [%("XXXXXXXX")] * 3},
          {"card", "replace-with-null", "card", ["null"] * 3},
          {"card", "sha-256-global", "card", [%("#{Digest::SHA256.hexdigest("4111-1111-1111-4444")}"), %("#{Digest::SHA256.hexdigest("abc")}"), "null"]},
          {"born", "truncate-to-year", "born", [%("2024-01-01"), %("1969-01-01"), "null"]},
          {"born", "truncate-to-month", "born", [%("2024-07-01"), %("1969-12-01"), "null"]},
          {"address", "mask-to-fixed-value", "address", [%({"city":"XXXXXXXX","zip":"XXXXXXXX"})] * 3},
          {"address", "replace-with-null", "address", ["null"] * 3},
          {"tags", "mask-to-fixed-value", "tags", ["[]"] * 3},
          {"limits", "mask-to-fixed-value", "limits", ["[]"] * 3},
          {"score", "mask-to-fixed-value", "score", ["0.0"] * 3},
          {"address.city", "mask-alphanum", "address", [%({"city":"xxx","zip":"89073"}), %({"city":"xxxx","zip":"53111"}), "null"]},
          {"tags.element", "mask-alphanum", "tags", [%(["xn",null]), "[]", "null"]},
          {"limits.value", "mask-to-fixed-value", "limits", [%([["day",0]]), "null", "[]"]},
        }.each do |(path, action, name, expected)|
          policy.current = projections({path, action})
          column(table, pool, name).should eq(expected.sort), "#{action} of #{name}"
        end
        policy.current = projections({"seen", "truncate-to-year"})
        table_rows(table, pool, ["seen"]).map(&.[0]).should eq([1_704_067_200_000_000, -31_536_000_000_000, nil])
        policy.current = nil
        column(table, pool, "card").should contain(%("abc"))
      end
    end
  end

  it "hashes numbers, text, and bytes, with a salt for each scan if required" do
    with_checked_pool do |pool|
      with_restricted(pool) do |table, policy|
        digest = ->(bytes : Bytes) { Digest::SHA256.digest(bytes) }
        policy.current = projections({"id", "sha-256-global"}, {"raw", "sha-256-global"}, {"level", "sha-256-global"})
        rows = table_rows(table, pool, ["id", "raw", "level"])
        rows[1][0].should eq(IO::ByteFormat::LittleEndian.decode(Int64, digest.call(Bytes[2, 0, 0, 0, 0, 0, 0, 0])))
        rows[0][2].should eq(IO::ByteFormat::LittleEndian.decode(Int32, digest.call(Bytes[3, 0, 0, 0])))
        rows[1][1].should eq(digest.call(Bytes.empty))
        rows[2][1].should be_nil

        policy.current = projections({"card", "sha-256-query-local"})
        first, second = column(table, pool, "card"), column(table, pool, "card")
        first.should_not eq(second)
        first[0].size.should eq(66)
        first.last.should eq("null")
      end
    end
  end

  it "returns only the rows that the filter of the catalog holds for" do
    with_checked_pool do |pool|
      with_restricted(pool) do |table, policy|
        {
          %({"type": "eq", "left": #{ref("address.city")}, "right": {"type": "literal", "value": "Ulm"}})                                   => [1],
          %({"type": "not-eq", "left": #{ref("address.city")}, "right": "Ulm"})                                                             => [2, 3],
          %({"type": "not", "child": {"type": "lt", "left": #{ref("level")}, "right": 0}})                                                  => [1, 3],
          %({"type": "gt", "left": 0, "right": #{ref("level")}})                                                                            => [2],
          %({"type": "in", "child": #{ref("id")}, "values": [1, 3]})                                                                        => [1, 3],
          %({"type": "not-in", "child": #{ref("level")}, "values": {"type": "literals", "values": [3], "data-type": "int"}})                => [2, 3],
          %({"type": "starts-with", "left": #{ref("card")}, "right": "4111"})                                                               => [1],
          %({"type": "not-starts-with", "left": #{ref("card")}, "right": "4111"})                                                           => [2, 3],
          %({"type": "or", "left": {"type": "is-null", "child": #{ref("address")}}, "right": {"type": "eq", "term": "id", "value": 2}})     => [2, 3],
          %({"type": "and", "left": {"type": "not-nan", "child": #{ref("score")}}, "right": {"type": "not-null", "child": #{ref("born")}}}) => [1, 2],
          %({"type": "is-nan", "child": #{ref("score")}})                                                                                   => [] of Int32,
          %({"type": "eq", "term": {"type": "transform", "transform": "year", "term": "born"}, "value": 54})                                => [1],
          %({"type": "lt", "term": {"type": "transform", "transform": "day", "term": "seen"}, "value": "1970-01-01"})                       => [2],
          %({"type": "eq", "term": {"type": "transform", "transform": "truncate[2]", "term": "card"}, "value": "41"})                       => [1],
          %({"type": "lt", "term": {"type": "transform", "transform": "bucket[1]", "term": "id"}, "value": 1})                              => [1, 2, 3],
          %(false)                                                                                                                          => [] of Int32,
          %({"type": "true"})                                                                                                               => [1, 2, 3],
        }.each do |filter, expected|
          policy.current = filtered(filter)
          ids(table, pool).should eq(expected), filter
        end

        # The filter sees what the reader does not.
        policy.current = restrictions(%({"required-row-filter": {"type": "eq", "left": #{ref("address.zip")}, "right": "53111"},
          "required-column-projections": [{"field-id": #{id_of("address.zip")}, "action": "mask-to-fixed-value"}]}))
        json_rows(table, pool, columns: ["address.city", "id"]).should eq([%({"address":{"city":"Bonn"},"id":2})])
        column(table, pool, "address").should eq([%({"city":"Bonn","zip":"XXXXXXXX"})])
      end
    end
  end

  it "applies limits after the filter, and ignores predicates about hidden values" do
    with_checked_pool do |pool|
      {nil, "server"}.each do |mode|
        with_restricted(pool, mode) do |table, policy|
          policy.current = filtered(%({"type": "gt", "left": #{ref("id")}, "right": 1}))
          ids(table, pool, limit: 1_i64).should eq([2])
          ids(table, pool, limit: 5_i64).should eq([2, 3])
          policy.current = filtered(%({"type": "gt", "left": #{ref("id")}, "right": 100}))
          table.plan_scan.file_count.should eq(0)

          policy.current = projections({"card", "mask-alphanum"})
          absent = [Pred.eq("card", "zzz")]
          table.plan_scan(predicates: absent, columns: ["card"]).file_count.should eq(1)
          table.plan_scan(predicates: [Pred.eq("card", "zzz").and(Pred.gt("id", 9_i64))]).file_count.should eq(0)
          policy.current = nil
          table.plan_scan(predicates: absent).file_count.should eq(0)
        end
      end
    end
  end

  it "fails instead of returning what it may not" do
    with_checked_pool do |pool|
      with_restricted(pool) do |table, policy|
        {
          projections({"card", "mask-alphanum"}, {"card", "show-first-4"})                                     => /twice/,
          projections({"limits.key", "mask-alphanum"})                                                         => /key of a map/,
          projections({"address", "replace-with-null"}, {"address.city", "mask-alphanum"})                     => /as well as a column it is in/,
          projections({"id", "replace-with-null"})                                                             => /not defined for required long/,
          projections({"born", "mask-alphanum"})                                                               => /not defined for date/,
          projections({"card", "rot13"})                                                                       => /unknown action "rot13"/,
          filtered(%({"type": "eq", "left": {"type": "reference", "id": 99}, "right": 1}))                     => /row filter.*unknown field 99/,
          filtered("[1]")                                                                                      => /row filter.*Expected Hash/,
          filtered(%({"type": "resembles", "left": #{ref("id")}, "right": 1}))                                 => /row filter.*resembles/,
          filtered(%({"type": "eq", "left": {"type": "apply", "function": "f", "arguments": []}, "right": 1})) => /row filter.*functions/,
          filtered(%({"type": "eq", "left": #{ref("tags.element")}, "right": "a"}))                            => /row filter.*in a list or map/,
        }.each do |rule, message|
          policy.current = rule
          expect_raises(Arrow::Error, message) { table.plan_scan }
        end

        # Only what is read matters.
        policy.current = projections({"card", "rot13"})
        ids(table, pool).should eq([1, 2, 3])

        policy.current = filtered(%({"type": "eq", "left": #{ref("id")}, "right": 1}))
        table.refresh
        expect_raises(Arrow::Error, /restricts/) { table.delete_where(Pred.eq("id", 2_i64), pool: pool) }
        expect_raises(Arrow::Error, /restricts/) { table.update_where({"level" => 1} of String => Ice::ScalarValue, pool: pool) }
      end
    end
  end

  it "also applies to transactions and to views of older snapshots" do
    with_checked_pool do |pool|
      with_restricted(pool) do |table, policy, client|
        policy.current = filtered(%({"type": "eq", "left": #{ref("id")}, "right": 1}))
        table.refresh
        ids(table.at_snapshot(table.current_snapshot_id.not_nil!), pool).should eq([1])
        client.transaction { |tx| ids(tx.table(["shop"], "people"), pool).should eq([1]) }
        client.load_table(["shop"], "people").read_restrictions.row_filter.should_not be_nil
      end
    end
  end
end
