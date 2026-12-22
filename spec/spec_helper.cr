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
