require "./rest_client"
require "./catalog_source"
require "./scan_tasks"
require "./expressions"

module Arrow
  module Iceberg
    class RestClient
      private PLAN_ENDPOINT  = "/v1/namespaces/{namespace}/tables/{table}/plan"
      private TASKS_ENDPOINT = "/v1/namespaces/{namespace}/tables/{table}/tasks"

      # Setting that decides who plans scans: `"client"` or `"server"`.
      private PLANNING_MODE = "scan-planning-mode"

      # How long to wait for a plan by default.
      private PLAN_TIMEOUT = 5.minutes

      # Requests for tasks of a plan that are sent at the same time.
      private TASK_WORKERS = 8

      # Lets the catalog find the files that a scan has to read
      # (`POST /v1/[{prefix}/]namespaces/{ns}/tables/{table}/plan`), and waits for the result.
      # Tables opened with `#open_table` do this on their own if the property
      # `scan-planning-mode` of this client, or of the table, is `"server"`.
      #
      # Without `snapshot_id`, the current snapshot is read, and with `start_snapshot_id` and
      # `end_snapshot_id`, what was appended after the first until the second. `min_rows` tells
      # the catalog that fewer rows than there are suffice. Files have statistics of
      # `stats_fields` only.
      #
      # ```
      # scan = client.plan_table_scan(["analytics"], "orders", predicates: [Arrow::Predicate.gt("amount", 10.0)])
      # scan.tasks.map(&.data_file.file_path)
      # ```
      def plan_table_scan(
        namespace : Array(String) | String,
        name : String,
        snapshot_id : Int64? = nil,
        columns : Array(String)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        min_rows : Int64? = nil,
        start_snapshot_id : Int64? = nil,
        end_snapshot_id : Int64? = nil,
        use_snapshot_schema : Bool = false,
        case_sensitive : Bool = true,
        stats_fields : Array(String)? = nil,
      ) : PlannedScan
        raise ArgumentError.new("Pass either snapshot_id or start_snapshot_id and end_snapshot_id") if snapshot_id && (start_snapshot_id || end_snapshot_id)
        raise ArgumentError.new("start_snapshot_id requires end_snapshot_id") if start_snapshot_id && end_snapshot_id.nil?
        identifier = TableIdentifier.new(RestEncoding.normalize_namespace(namespace), name)
        loaded = load_table(namespace, name)
        metadata = loaded.metadata
        schema = metadata.current_schema
        if use_snapshot_schema && (id = snapshot_id || end_snapshot_id)
          snapshot = metadata.snapshot_by_id(id) || raise NotFoundError.new("Iceberg table #{name.inspect} has no snapshot #{id}", status_code: 404)
          schema = metadata.schema_of(snapshot)
        end
        filter = Expressions.dump(predicates.map { |predicate| Literals.normalize(predicate, schema.filter_schema) }, schema)
        body = plan_request(filter, snapshot_id, columns, min_rows, start_snapshot_id, end_snapshot_id, use_snapshot_schema, case_sensitive, stats_fields)
        send_plan(identifier, metadata, body, loaded.config["token"]?)
      end

      # Plan for a table that this client opened, or `nil` if the table has to find its files
      # on its own.
      protected def plan_for(identifier : TableIdentifier, metadata : IcebergTableMetadata, request : ScanRequest, config : Hash(String, String)) : {PlannedScan, ::ObjectStore?}?
        case mode = (config[PLANNING_MODE]? || @properties[PLANNING_MODE]?).try(&.downcase)
        when nil, "client" then return
        when "server"
          # Servers that do not tell what they support do not support this.
          unless @endpoints.try(&.includes?("POST #{PLAN_ENDPOINT}"))
            raise CatalogError.new("Scans of Iceberg table #{identifier.name.inspect} have to be planned by the catalog, which does not support that")
          end
        else raise CatalogError.new("Unknown #{PLANNING_MODE} #{mode.inspect} of Iceberg table #{identifier.name.inspect}")
        end
        # Pruning by a predicate leaves rows that do not match, so that more may be needed.
        rows = request.limit if request.predicates.empty? && !request.filtered
        from = request.start_snapshot_id
        body = plan_request(
          Expressions.dump(request.predicates, request.schema), from ? nil : request.snapshot_id, request.columns, rows,
          from, from ? request.snapshot_id : nil, request.snapshot_schema, true, nil,
        )
        planned = send_plan(identifier, metadata, body, config["token"]?)
        {planned, planned_store(planned, metadata, config)}
      end

      # Store with the credentials that came with a plan.
      private def planned_store(planned : PlannedScan, metadata : IcebergTableMetadata, config : Hash(String, String)) : ::ObjectStore?
        factory = @store_factory || return
        credential = StorageCredential.for(planned.storage_credentials, metadata.location) || return
        factory.call(metadata.location, @properties.merge(config).merge(credential.config))
      end

      private def plan_request(
        filter : JSON::Any?, snapshot_id : Int64?, columns : Array(String)?, min_rows : Int64?, from : Int64?, to : Int64?,
        snapshot_schema : Bool, case_sensitive : Bool, stats : Array(String)?,
      ) : String
        JSON.build do |json|
          json.object do
            json.field "snapshot-id", snapshot_id if snapshot_id
            json.field "select", columns if columns
            json.field "filter", filter if filter
            json.field "min-rows-requested", min_rows if min_rows
            json.field "case-sensitive", case_sensitive
            json.field "use-snapshot-schema", snapshot_schema
            json.field "start-snapshot-id", from if from
            json.field "end-snapshot-id", to if to
            json.field "stats-fields", stats if stats
          end
        end
      end

      # Raised for plans that the catalog gave up or forgot.
      private class LostPlanError < CatalogError
      end

      # How often to ask for a plan if the catalog loses it.
      private PLAN_ATTEMPTS = 4

      private def send_plan(identifier : TableIdentifier, metadata : IcebergTableMetadata, body : String, token : String?) : PlannedScan
        require_endpoint("POST", PLAN_ENDPOINT, "planning scans")
        attempt = 0
        loop do
          attempt += 1
          return request_plan(identifier, metadata, body, token)
        rescue ex : LostPlanError | NotFoundError
          lost = ex.is_a?(LostPlanError) || ex.error_type.in?("NoSuchPlanIdException", "NoSuchPlanTaskException")
          raise ex unless lost && attempt < PLAN_ATTEMPTS
          sleep @retry_delay * attempt
        end
      end

      private def request_plan(identifier : TableIdentifier, metadata : IcebergTableMetadata, body : String, token : String?) : PlannedScan
        path = table_path(identifier.namespace, identifier.name)
        # Planning a scan twice does no harm.
        response = repeatedly { @transport.request("POST", "#{path}/plan", body, access_headers, token) }
        result = plan_response(response)
        plan_id = result["plan-id"]?.try(&.as_s?)
        files = ContentFiles.new(metadata)
        tasks = [] of FileScanTask
        finished = false
        begin
          result = await_plan(result, path, plan_id, token)
          finished = plan_id.nil? || result["plan-tasks"]?.try(&.as_a?).nil?
          credentials = RestJson.parse("scan plan") { StorageCredential.list(result) }
          collect_tasks(result, path, files, tasks, token)
          finished = true
        ensure
          # Tells the catalog that it can forget the plan.
          cancel_plan("#{path}/plan/#{URI.encode_path_segment(plan_id)}", token) if plan_id && !finished
        end
        PlannedScan.new(tasks, credentials)
      end

      private def plan_response(response : HTTP::Client::Response) : JSON::Any
        RestJson.parse("scan plan") { JSON::Any.new(JSON.parse(response.body).as_h) }
      end

      # Polls a plan until it is complete.
      private def await_plan(result : JSON::Any, path : String, plan_id : String?, token : String?) : JSON::Any
        timeout = @properties["rest-scan-planning.poll-timeout-ms"]?.try(&.to_i64?).try(&.milliseconds) || PLAN_TIMEOUT
        started = Time.instant
        wait = @retry_delay
        loop do
          case status = RestJson.parse("scan plan") { result["status"].as_s }
          when "completed" then return result
          when "cancelled" then raise LostPlanError.new("The Iceberg REST catalog cancelled the scan plan #{plan_id.inspect}")
          when "submitted"
            raise CatalogError.new("The Iceberg REST catalog did not name the scan plan it submitted") unless plan_id
            raise CatalogError.new("The Iceberg REST catalog did not finish the scan plan #{plan_id.inspect} within #{timeout}") if started.elapsed > timeout
            sleep wait
            wait = Math.min(wait * 2, 10.seconds)
            result = plan_response(@transport.request("GET", "#{path}/plan/#{URI.encode_path_segment(plan_id)}", headers: access_headers, token: token))
          when "failed"
            error = result["error"]?.try(&.as_h?)
            message = error.try(&.["message"]?).try(&.as_s?) || "no reason given"
            raise CatalogError.new("The Iceberg REST catalog failed to plan a scan: #{message}", status_code: error.try(&.["code"]?).try(&.as_i?), error_type: error.try(&.["type"]?).try(&.as_s?))
          else
            raise CatalogError.new("The Iceberg REST catalog returned a scan plan with the status #{status.inspect}")
          end
        end
      end

      # Adds the tasks of `result`, and those it says have to be fetched, to `tasks`.
      private def collect_tasks(result : JSON::Any, path : String, files : ContentFiles, tasks : Array(FileScanTask), token : String?) : Nil
        seen = Set(String).new
        pending = add_tasks(result, files, tasks, seen)
        until pending.empty?
          following = [] of String
          pending.each_slice(TASK_WORKERS) do |group|
            Concurrently.all(group) do |task|
              plan_response(repeatedly { @transport.request("POST", "#{path}/tasks", {"plan-task" => task}.to_json, access_headers, token) })
            end.each { |part| following.concat(add_tasks(part, files, tasks, seen)) }
          end
          pending = following
        end
      end

      # Returns further tasks to be fetched.
      private def add_tasks(result : JSON::Any, files : ContentFiles, tasks : Array(FileScanTask), seen : Set(String)) : Array(String)
        RestJson.parse("scan tasks") do
          tasks.concat(ScanTasksJson.read(result, files))
          (result["plan-tasks"]?.try(&.as_a?) || [] of JSON::Any).map do |raw|
            task = raw.as_s
            seen.add?(task) ? task : raise ArgumentError.new("the plan task #{task.inspect} is repeated")
          end
        end
      end

      private def cancel_plan(path : String, token : String?) : Nil
        @transport.request("DELETE", path, token: token) if supported?("DELETE", "#{PLAN_ENDPOINT}/{plan-id}")
      rescue CatalogError
        # It will expire.
      end
    end
  end
end
