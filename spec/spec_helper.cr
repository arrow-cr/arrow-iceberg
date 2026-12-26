require "spec"
require "../src/arrow-iceberg"

def with_checked_pool(limit_bytes : Int64? = nil, &block : Arrow::MemoryPool ->)
  pool = Arrow::MemoryPool.new(limit_bytes: limit_bytes)
  begin
    yield pool
    pool.used_bytes.should eq(0_i64)
    pool.live_allocations.should eq(0_i64)
  ensure
    pool.trim_cache
  end
end

# Helper to spin up an in-process HTTP::Server on an ephemeral localhost port
# and ensure clean shutdown after the block finishes.
def with_http_server(handler : HTTP::Handler, &block : String ->)
  server = HTTP::Server.new([handler])
  addr = server.bind_unused_port("127.0.0.1")
  url = "http://127.0.0.1:#{addr.port}"
  spawn { server.listen }
  Fiber.yield
  begin
    yield url
  ensure
    server.close
  end
end

# Values of all rows of `batches`, which get released.
def batch_rows(batches : Array(Arrow::RecordBatch)) : Array(Array(Arrow::PredicateValue))
  out = [] of Array(Arrow::PredicateValue)
  batches.each do |batch|
    batch.row_count.times do |i|
      row = batch.selection.try(&.[i].to_i32) || i
      out << batch.columns.map { |c| Arrow::Iceberg::StatsCollector.extract_value(c, row).as(Arrow::PredicateValue) }
    end
    batch.release
  end
  out
end

# Values of all rows of `table`, in no particular order.
def table_rows(table : Arrow::Iceberg::IcebergTable, pool : Arrow::MemoryPool, columns : Array(String)? = nil, **options) : Array(Array(Arrow::PredicateValue))
  batch_rows(table.read_batches(**options, columns: columns, pool: pool))
end

# Batch for `schema` from rows given as JSON, with structs and maps as objects, or maps
# with other keys than strings as lists of pairs. Primitive values have the form that
# Iceberg gives defaults.
def json_batch(schema : Arrow::Iceberg::IcebergSchema, rows : String, pool : Arrow::MemoryPool) : Arrow::RecordBatch
  parsed = JSON.parse(rows).as_a
  columns = schema.fields.map do |field|
    if field.type == "variant"
      documents = parsed.map { |row| row[field.name]?.try { |value| value.to_json unless value.raw.nil? } }
      next Arrow::Variant::VariantColumn.from_json(documents, pool).storage.as(Arrow::ColumnArray)
    end
    Arrow::Iceberg::Defaults.column(field, parsed.map { |row| by_field_id(row[field.name]?, field) }, true, pool)
  end
  Arrow::RecordBatch.new(schema.to_arrow_schema, columns)
end

private def by_field_id(value : JSON::Any?, field : Arrow::Iceberg::IcebergField) : JSON::Any?
  return if value.nil? || value.raw.nil?
  case field.type
  when "struct"
    JSON::Any.new(field.children.to_h { |child| {child.id.to_s, by_field_id(value[child.name]?, child) || JSON::Any.new(nil)} })
  when "list" then JSON::Any.new(value.as_a.map { |item| by_field_id(item, field.children[0]) || JSON::Any.new(nil) })
  when "map"
    pairs = value.as_h?.try(&.map { |key, item| {JSON::Any.new(key), item} }) || value.as_a.map { |pair| {pair[0], pair[1]} }
    parts = field.children.map_with_index { |child, i| JSON::Any.new(pairs.map { |pair| by_field_id(pair[i], child) || JSON::Any.new(nil) }) }
    JSON::Any.new({"keys" => parts[0], "values" => parts[1]})
  else value
  end
end

# The rows of `batches` in the same form, sorted. Releases the batches.
def json_rows(batches : Array(Arrow::RecordBatch), schema : Arrow::Iceberg::IcebergSchema) : Array(String)
  out = [] of String
  batches.each do |batch|
    batch.row_count.times do |i|
      row = batch.selection.try(&.[i].to_i32) || i
      out << JSON.build do |json|
        json.object { schema.fields.each_with_index { |field, at| json.field(field.name) { json_value(json, batch.columns[at], row, field) } } }
      end
    end
    batch.release
  end
  out.sort!
end

private def json_value(json : JSON::Builder, column : Arrow::ColumnArray, row : Int32, field : Arrow::Iceberg::IcebergField) : Nil
  column.data_type.should eq(field.to_arrow_type)
  return json.null if column.null?(row)
  case column
  when Arrow::StructArray
    return json.raw(Arrow::Variant::VariantColumn.new(column)[row].not_nil!.to_json) if field.type == "variant"
    json.object { field.children.each_with_index { |child, i| json.field(child.name) { json_value(json, column.child(i), row, child) } } }
  when Arrow::ListArray
    first, last = column.value_range(row)
    json.array { (first...last).each { |at| json_value(json, column.values, at, field.children[0]) } }
  when Arrow::MapArray
    first, last = column.value_range(row)
    json.array do
      (first...last).each { |at| json.array { json_value(json, column.keys, at, field.children[0]); json_value(json, column.values, at, field.children[1]) } }
    end
  else
    value = Arrow::Iceberg::StatsCollector.extract_value(column, row)
    Arrow::Iceberg::SingleValueJson.dump(value, field.type, field.to_arrow_type).to_json(json)
  end
end

# What `table` holds, as sorted JSON.
def json_rows(table : Arrow::Iceberg::IcebergTable, pool : Arrow::MemoryPool, columns : Array(String)? = nil, **options) : Array(String)
  schema = columns ? table.iceberg_schema.select(columns) : table.iceberg_schema
  json_rows(table.read_batches(**options, columns: columns, pool: pool), schema)
end
