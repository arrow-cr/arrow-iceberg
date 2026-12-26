require "./rest_server"
require "./scan_tasks"
require "./expressions"

module Arrow
  module Iceberg
    class RestServer
      # How long a plan is kept if its client does not say that it is done.
      private PLAN_LIFETIME = 30.minutes

      # Number of files in all plans above which the oldest ones are dropped.
      private MAX_PLANNED_FILES = 2_000_000

      # Number of tables whose manifests are kept in memory.
      private MAX_PLANNED_TABLES = 32

      # What a client asked for.
      private record PlanQuery, table : IcebergTable, snapshot : IcebergSnapshot?, schema : IcebergSchema,
        filter : Arrow::Predicate?, residual : JSON::Any, from : Int64?, rows : Int64?, stats : Set(Int32)?

      # Plan of a scan, which may still be in the making.
      private class StoredPlan
        getter id : String
        getter owner : {Array(String), String}
        getter query : PlanQuery
        # Number of files in a part of the plan.
        getter task_size : Int32
        getter created_at : Time = Time.utc
        getter done = Channel(Nil).new
        property tasks = [] of FileScanTask
        property error : Exception?

        def initialize(@owner : {Array(String), String}, @query : PlanQuery, @task_size : Int32, @id : String = UUID.v7.to_s)
        end

        def parts : Int32
          (tasks.size + task_size - 1) // task_size
        end

        # Name of part `number`. Whoever finds other files for the plan does not know it.
        def task(number : Int32) : String
          "#{id}/#{number}/#{tasks.size}"
        end
      end

      @plans = {} of String => StoredPlan
      @planned_tables = {} of {Array(String), String} => {String, IcebergTable}
      @plans_lock = Sync::Mutex.new

      private def handle_plan(context : HTTP::Server::Context, ns : Array(String), name : String) : Nil
        parsed = JSON.parse(read_body(context))
        stored = @mutex.read { @tables[{ns, name}]? } || raise missing_table(ns, name)
        plan = StoredPlan.new({ns, name}, plan_query(parsed, planned_table({ns, name}, stored)), @plan_task_size)
        recorded = PlanRecord.new({ns, name}, stored.metadata_location, @plan_task_size, parsed)
        start(plan)
        return write_submitted(context, plan, recorded) if @planning_wait.zero?
        select
        when plan.done.receive?
          if error = plan.error
            raise error
          end
          keep(plan)
          record(plan, recorded) if plan.parts > 1
          write_plan(context, plan, 0, created: true)
        when timeout(@planning_wait)
          write_submitted(context, plan, recorded)
        end
      end

      private def start(plan : StoredPlan) : Nil
        spawn do
          plan.tasks = find_tasks(plan.query)
        rescue ex
          plan.error = ex
        ensure
          plan.done.close
        end
      end

      private def write_submitted(context : HTTP::Server::Context, plan : StoredPlan, recorded : PlanRecord) : Nil
        keep(plan)
        record(plan, recorded)
        write_json(context, 200) { |json| json.object { json.field "status", "submitted"; json.field "plan-id", plan.id } }
      end

      # The table in its current state, sharing what was read for earlier plans.
      private def planned_table(key : {Array(String), String}, stored : StoredTable) : IcebergTable
        @plans_lock.synchronize do
          location, table = @planned_tables.delete(key) || {nil, nil}
          if table.nil? || location != stored.metadata_location
            cache = table && table.metadata.table_uuid == stored.metadata.table_uuid ? table.cache : TableCache.new
            table = IcebergTable.new(@store, stored.store_table_path, stored.metadata, nil, nil, cache)
          end
          @planned_tables[key] = {stored.metadata_location, table}
          @planned_tables.shift if @planned_tables.size > MAX_PLANNED_TABLES
          table
        end
      end

      # What it takes to make a plan once more.
      private record PlanRecord, owner : {Array(String), String}, metadata_location : String, task_size : Int32, request : JSON::Any do
        def to_json(json : JSON::Builder) : Nil
          json.object do
            json.field "namespace", owner[0]
            json.field "table", owner[1]
            json.field "metadata-location", metadata_location
            json.field "task-size", task_size
            json.field "request", request
          end
        end

        def self.parse(raw : Bytes) : PlanRecord
          RestJson.parse("scan plan") do
            any = JSON.parse(String.new(raw))
            size = any["task-size"].as_i
            raise ArgumentError.new("invalid task size #{size}") unless size > 0
            new({any["namespace"].as_a.map(&.as_s), any["table"].as_s}, any["metadata-location"].as_s, size, any["request"])
          end
        end
      end

      # How often plans that nobody asked for again are looked for.
      private PLAN_TIDYING = 5.minutes

      @plans_tidied = Time.instant

      private def plan_path(state_path : String, id : String) : String
        "#{state_path}.plans/#{id}.json"
      end

      # Tells the servers that share the state about `plan`.
      private def record(plan : StoredPlan, recorded : PlanRecord) : Nil
        path = @state_path || return
        return unless @shared_state
        @store.put(plan_path(path, plan.id), recorded.to_json.to_slice)
        due = @plans_lock.synchronize do
          passed = @plans_tidied.elapsed > PLAN_TIDYING
          @plans_tidied = Time.instant if passed
          passed
        end
        return unless due
        begin
          old = @store.list("#{path}.plans/").select { |file| plan_expired?(::File.basename(file, ".json")) }
          @store.delete_many(old) unless old.empty?
        rescue ::ObjectStore::Error | IO::Error
          # The next plan does it.
        end
      end

      # Whether the time in `id` is too long ago. IDs that are none of ours are not judged.
      private def plan_expired?(id : String) : Bool
        uuid = UUID.parse?(id) || return false
        return false unless uuid.v7?
        milliseconds = uuid.bytes.to_slice[0, 6].reduce(0_i64) { |sum, byte| sum << 8 | byte }
        Time.unix_ms(milliseconds) < Time.utc - PLAN_LIFETIME
      end

      # The plan `id` that another server made, or this one before it was started again.
      private def recall(id : String, owner : {Array(String), String}) : StoredPlan?
        path = @state_path || return
        return unless @shared_state && UUID.parse?(id).try(&.to_s) == id && !plan_expired?(id)
        recorded = PlanRecord.parse(@store.get_if_exists(plan_path(path, id)) || return)
        return unless recorded.owner == owner
        stored = read_table(recorded.metadata_location, *owner)
        # The table may have been replaced by another one at the same place.
        current = @mutex.read { @tables[owner]? }
        return unless current && current.metadata.table_uuid == stored.metadata.table_uuid
        table = IcebergTable.new(@store, stored.store_table_path, stored.metadata, nil, nil, planned_table(owner, current).cache)
        made = StoredPlan.new(owner, plan_query(recorded.request, table), recorded.task_size, id)
        plan = @plans_lock.synchronize { @plans[id]? || (@plans[id] = made) }
        start(plan) if plan.same?(made)
        plan
      rescue ::ObjectStore::NotFoundError | NotFoundError
        # What the plan refers to was deleted.
        nil
      end

      private def plan_query(parsed : JSON::Any, table : IcebergTable) : PlanQuery
        metadata = table.metadata
        id, from, to = {"snapshot-id", "start-snapshot-id", "end-snapshot-id"}.map { |key| parsed[key]?.try(&.as_i64?) }
        raise ArgumentError.new("A scan reads either snapshot-id or what is between start-snapshot-id and end-snapshot-id") if id && (from || to)
        raise ArgumentError.new("start-snapshot-id requires end-snapshot-id") if from && to.nil?
        raise ArgumentError.new("end-snapshot-id requires start-snapshot-id") if to && from.nil?
        wanted = id || to
        snapshot = wanted ? metadata.snapshot_by_id(wanted) || raise ArgumentError.new("Unknown snapshot #{wanted}") : metadata.current_snapshot
        schema = parsed["use-snapshot-schema"]?.try(&.as_bool?) && snapshot ? metadata.schema_of(snapshot) : metadata.current_schema
        exact = parsed["case-sensitive"]?.try(&.as_bool?) != false
        parsed["select"]?.try(&.as_a?).try &.each do |column|
          Expressions.resolve_name(column.as_s, schema, exact) unless Expressions.reserved?(column.as_s)
        end
        stats = parsed["stats-fields"]?.try(&.as_a?).try &.map do |column|
          schema.field_by_name(Expressions.resolve_name(column.as_s, schema, exact)).not_nil!.id
        end
        raw = parsed["filter"]?
        raw = JSON::Any.new(true) if raw.nil? || raw.raw.nil?
        PlanQuery.new(table, snapshot, schema, Expressions.parse(raw, schema, exact), raw, from, parsed["min-rows-requested"]?.try(&.as_i64?), stats.try(&.to_set))
      end

      private def find_tasks(query : PlanQuery) : Array(FileScanTask)
        snapshot = query.snapshot || return [] of FileScanTask
        table = query.table
        filter = query.filter
        predicates = filter ? [filter] : [] of Arrow::Predicate
        if from = query.from
          _, data = table.appended_files(from, snapshot, query.schema, predicates)
          deletes = [] of DataFile
        else
          _, data, deletes = table.select_files(snapshot, query.schema, predicates)
        end
        unless deletes.empty?
          index = DeleteIndex.new(table.file_reader, deletes, table.metadata, Arrow::MemoryPool.default)
        end
        missing = filter.nil? ? query.rows : nil
        # All servers have to cut a plan into the same parts.
        data = data.sort_by(&.file_path) if @shared_state
        tasks = [] of FileScanTask
        data.each do |file|
          break if missing && missing <= 0
          applied = index.try(&.applicable(file)) || [] of DataFile
          # How many rows are left after deletes is not known in advance.
          missing -= file.record_count if missing && applied.empty?
          # Not every client uses the filter of its request if this is missing.
          tasks << FileScanTask.new(file, applied, query.residual)
        end
        tasks
      end

      private def keep(plan : StoredPlan) : Nil
        @plans_lock.synchronize do
          forgotten = Time.utc - PLAN_LIFETIME
          @plans.reject! { |_, other| other.created_at < forgotten }
          @plans[plan.id] = plan
          files = @plans.each_value.sum(&.tasks.size)
          while files > MAX_PLANNED_FILES && @plans.size > 1
            files -= @plans.shift[1].tasks.size
          end
        end
      end

      private def find_plan(id : String, owner : {Array(String), String}) : StoredPlan?
        plan = @plans_lock.synchronize { @plans[id]? } || recall(id, owner)
        plan if plan && plan.owner == owner
      end

      private def missing_plan(id : String) : NotFoundError
        NotFoundError.new("Plan does not exist: #{id}", status_code: 404, error_type: "NoSuchPlanIdException")
      end

      # Whether `error` means that files of a plan were deleted since it was requested.
      private def outdated?(error : Exception) : Bool
        cause = error
        while cause
          return true if cause.is_a?(::ObjectStore::NotFoundError)
          cause = cause.cause
        end
        false
      end

      private def forget_plan(id : String) : Nil
        @plans_lock.synchronize { @plans.delete(id) }
        return unless @shared_state && UUID.parse?(id).try(&.to_s) == id
        @state_path.try { |path| IcebergTable.delete_quietly(@store, plan_path(path, id)) }
      end

      # Handles requests for an existing plan. Returns `false` if there is no such route.
      private def route_plan(context : HTTP::Server::Context, method : String, ns : Array(String), name : String, id : String) : Bool
        return false unless method.in?("GET", "DELETE")
        raise missing_table(ns, name) unless @mutex.read { @tables.has_key?({ns, name}) }
        plan = find_plan(id, {ns, name}) || raise missing_plan(id)
        if method == "DELETE"
          forget_plan(id)
          context.response.status_code = 204
        elsif !plan.done.closed?
          write_json(context, 200) { |json| json.object { json.field "status", "submitted" } }
        elsif error = plan.error
          forget_plan(id)
          raise outdated?(error) ? missing_plan(id) : error
        else
          write_plan(context, plan, 0)
        end
        true
      end

      private def handle_tasks(context : HTTP::Server::Context, ns : Array(String), name : String) : Nil
        token = JSON.parse(read_body(context))["plan-task"].as_s
        raise missing_table(ns, name) unless @mutex.read { @tables.has_key?({ns, name}) }
        id, _, part = token.partition('/')
        number = part.partition('/')[0].to_i?
        plan = find_plan(id, {ns, name})
        # Another server had to begin anew.
        plan.try(&.done.receive?)
        if plan && (error = plan.error)
          forget_plan(id)
          raise error unless outdated?(error)
        end
        unless plan && number && plan.error.nil? && 0 < number < plan.parts && plan.task(number) == token
          raise NotFoundError.new("Plan task does not exist: #{token}", status_code: 404, error_type: "NoSuchPlanTaskException")
        end
        write_plan(context, plan, number)
      end

      # Writes part `number` of the tasks; the first one names the others.
      private def write_plan(context : HTTP::Server::Context, plan : StoredPlan, number : Int32, created : Bool = false) : Nil
        metadata = plan.query.table.metadata
        parts = plan.parts
        tasks = plan.tasks[Math.min(number * plan.task_size, plan.tasks.size), plan.task_size]
        delegated = context.request.headers["X-Iceberg-Access-Delegation"]?.try(&.includes?("vended-credentials"))
        credentials = @vendor.try(&.call(metadata.location)) if delegated && number == 0
        write_json(context, 200) do |json|
          json.object do
            if number == 0
              json.field "status", "completed"
              json.field "plan-id", plan.id if created
              json.field "plan-tasks", (1...parts).map { |i| plan.task(i) } if parts > 1
              credentials.try { |list| json.field("storage-credentials") { json.array { list.each(&.to_json(json)) } } }
            end
            ScanTasksJson.write(json, tasks, ContentFiles.new(metadata), plan.query.stats)
          end
        end
      end
    end
  end
end
