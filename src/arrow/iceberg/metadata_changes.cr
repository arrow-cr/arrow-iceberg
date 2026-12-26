require "./rest_types"

module Arrow
  module Iceberg
    # :nodoc:
    # Translates between versions of table metadata and the updates of the REST catalog API.
    module MetadataChanges
      extend self

      # Updates that turn `base`, or nothing, into `updated`.
      def updates(base : IcebergTableMetadata?, updated : IcebergTableMetadata) : Array(TableUpdate)
        result = [] of TableUpdate
        result << TableUpdate.assign_uuid(updated.table_uuid) unless base
        result << TableUpdate.upgrade_format_version(updated.format_version) if base.nil? || base.format_version != updated.format_version
        result << TableUpdate.set_location(updated.location) if base.nil? || base.location != updated.location

        added = updated.schemas.reject { |s| base && base.schema_by_id(s.schema_id) }
        added.each { |schema| result << TableUpdate.add_schema(schema, Math.max(updated.last_column_id, schema.max_field_id)) }
        if base.nil? || base.current_schema_id != updated.current_schema_id
          result << TableUpdate.set_current_schema(selected(updated.current_schema_id, added.last?.try(&.schema_id)))
        end

        specs = updated.partition_specs.reject { |s| base && base.partition_spec_by_id(s.spec_id) }
        specs.each { |spec| result << TableUpdate.add_spec(spec) }
        if base.nil? || base.default_spec_id != updated.default_spec_id
          result << TableUpdate.set_default_spec(selected(updated.default_spec_id, specs.last?.try(&.spec_id)))
        end

        known = base ? base.sort_orders.map(&.order_id) : [] of Int32
        orders = updated.sort_orders.reject { |order| known.includes?(order.order_id) }
        orders.each { |order| result << TableUpdate.add_sort_order(order) }
        if base.nil? || base.default_sort_order.order_id != updated.default_sort_order.order_id
          result << TableUpdate.set_default_sort_order(selected(updated.default_sort_order.order_id, orders.last?.try(&.order_id)))
        end

        old_properties = base ? base.properties : {} of String => String
        set = updated.properties.reject { |key, value| old_properties[key]? == value }
        result << TableUpdate.set_properties(set) unless set.empty?
        removed = old_properties.keys.reject { |key| updated.properties.has_key?(key) }
        result << TableUpdate.remove_properties(removed) unless removed.empty?

        updated.snapshots.each { |s| result << TableUpdate.add_snapshot(s) unless base && base.snapshot_by_id(s.snapshot_id) }
        old_refs = base ? base.references : {} of String => SnapshotRef
        updated.references.each { |name, ref| result << TableUpdate.set_snapshot_ref(name, ref) unless old_refs[name]? == ref }
        old_refs.each_key { |name| result << TableUpdate.remove_snapshot_ref(name) unless updated.references.has_key?(name) }
        gone = base ? base.snapshots.map(&.snapshot_id).reject { |id| updated.snapshot_by_id(id) } : [] of Int64
        result << TableUpdate.remove_snapshots(gone) unless gone.empty?
        result
      end

      # What has to be true of a table for `updates`, derived from `base`, to be valid.
      def requirements(base : IcebergTableMetadata?, updates : Array(TableUpdate)) : Array(TableRequirement)
        return [TableRequirement.assert_create] unless base
        result = [TableRequirement.assert_table_uuid(base.table_uuid)]
        updates.each do |update|
          case update.action
          when "add-schema"         then result << TableRequirement.assert_last_assigned_field_id(base.last_column_id)
          when "set-current-schema" then result << TableRequirement.assert_current_schema_id(base.current_schema_id)
          when "add-spec"           then result << TableRequirement.assert_last_assigned_partition_id(base.last_partition_id)
          when "set-default-spec"   then result << TableRequirement.assert_default_spec_id(base.default_spec_id)
          when "add-sort-order", "set-default-sort-order"
            result << TableRequirement.assert_default_sort_order_id(base.default_sort_order.order_id)
          when "set-snapshot-ref", "remove-snapshot-ref"
            name = update.ref_name || "main"
            result << TableRequirement.assert_ref_snapshot_id(name, base.reference(name).try(&.snapshot_id))
          when "remove-snapshots"
            # What to keep was decided by all references.
            base.references.each { |key, ref| result << TableRequirement.assert_ref_snapshot_id(key, ref.snapshot_id) }
          end
        end
        result.uniq
      end

      # Whether `metadata` reflects `updates`, whose response got lost.
      def applied?(metadata : IcebergTableMetadata, updates : Array(TableUpdate)) : Bool
        # Snapshots have unique ids, and are committed together with the other updates.
        snapshots = updates.compact_map(&.snapshot)
        return snapshots.all? { |s| metadata.snapshot_by_id(s.snapshot_id) } unless snapshots.empty?
        updates.all? do |update|
          case update.action
          when "assign-uuid"            then metadata.table_uuid == update.uuid
          when "upgrade-format-version" then metadata.format_version == update.format_version
          when "set-location"           then metadata.location.rstrip('/') == update.location.try(&.rstrip('/'))
          when "add-schema"             then update.schema.try { |schema| metadata.schemas.any? { |s| same_json?(s, schema) } } || false
          when "set-current-schema"     then update.schema_id == -1 || metadata.current_schema_id == update.schema_id
          when "add-spec"               then update.spec.try { |spec| metadata.partition_specs.any?(&.equivalent?(spec)) } || false
          when "set-default-spec"       then update.spec_id == -1 || metadata.default_spec_id == update.spec_id
          when "set-properties"         then (update.updates || {} of String => String).all? { |key, value| metadata.properties[key]? == value }
          when "remove-properties"      then (update.removals || [] of String).none? { |key| metadata.properties.has_key?(key) }
          when "set-snapshot-ref"       then metadata.reference(update.ref_name || "main").try(&.snapshot_id) == update.snapshot_id
          when "remove-snapshot-ref"    then metadata.reference(update.ref_name || "main").nil?
          when "remove-snapshots"       then update.fields["snapshot-ids"].as_a.none? { |id| metadata.snapshot_by_id(id.as_i64) }
          when "add-sort-order"         then metadata.sort_orders.any? { |order| order.fields == SortOrder.from_json_any(update.fields["sort-order"]).fields }
          when "set-default-sort-order"
            id = update.fields["sort-order-id"].as_i
            id == -1 || metadata.default_sort_order.order_id == id
          else false
          end
        end
      end

      # Whether `updates`, whose response got lost, are part of the history of `metadata`, or
      # `nil` if that history does not tell: others may have expired their snapshots by now.
      def outcome(metadata : IcebergTableMetadata, updates : Array(TableUpdate)) : Bool?
        return true if applied?(metadata, updates)
        updates.each do |update|
          snapshot = update.snapshot || next
          next if metadata.snapshot_by_id(snapshot.snapshot_id)
          return true if metadata.snapshots.any? { |other| other.parent_snapshot_id == snapshot.snapshot_id }
          refs = updates.compact_map { |other| other.ref_name || "main" if other.action == "set-snapshot-ref" && other.snapshot_id == snapshot.snapshot_id }
          name = refs.first? || next
          # A branch has a single successor of the snapshot that this one was based on.
          head = metadata.reference(name).try(&.snapshot_id)
          next if head == snapshot.parent_snapshot_id
          return unless metadata.ancestors(head).any? { |other| other.parent_snapshot_id == snapshot.parent_snapshot_id }
        end
        false
      end

      # Metadata after `updates` to `base`, or for a new table without it.
      # Metadata files written after `logged_since` (milliseconds) stay in its log.
      def apply(base : IcebergTableMetadata?, updates : Array(TableUpdate), previous_location : String? = nil, logged_since : Int64 = Int64::MAX) : IcebergTableMetadata
        builder = Builder.new(base)
        updates.each { |update| builder.apply(update) }
        builder.build(previous_location, logged_since)
      end

      # Raises `ConflictError` if `metadata`, `nil` for a missing table, does not meet `requirements`.
      def check(metadata : IcebergTableMetadata?, requirements : Array(TableRequirement)) : Nil
        requirements.each do |req|
          if req.type == "assert-create"
            next unless metadata
            raise AlreadyExistsError.new("Requirement failed: table already exists", status_code: 409, error_type: "AlreadyExistsException")
          end
          expected, actual = case req.type
                             when "assert-table-uuid" then {req.uuid, metadata.try(&.table_uuid)}
                             when "assert-ref-snapshot-id"
                               id = req.snapshot_id
                               {id == -1_i64 ? nil : id, metadata.try(&.reference(req.ref || "main")).try(&.snapshot_id)}
                             when "assert-current-schema-id"          then {req.current_schema_id, metadata.try(&.current_schema_id)}
                             when "assert-last-assigned-field-id"     then {req.last_assigned_field_id, metadata.try(&.last_column_id)}
                             when "assert-default-spec-id"            then {req.default_spec_id, metadata.try(&.default_spec_id)}
                             when "assert-last-assigned-partition-id" then {req.last_assigned_partition_id, metadata.try(&.last_partition_id)}
                             when "assert-default-sort-order-id"      then {req.default_sort_order_id, metadata.try(&.default_sort_order.order_id)}
                             else                                          raise ArgumentError.new("Unsupported table requirement #{req.type.inspect}")
                             end
          next if expected == actual
          subject = req.type.lchop("assert-")
          subject = "ref #{(req.ref || "main").inspect} snapshot-id" if req.type == "assert-ref-snapshot-id"
          raise ConflictError.new("Requirement failed: #{subject} mismatch (expected #{expected.inspect}, actual #{actual.inspect})", status_code: 409, error_type: "CommitFailedException")
        end
      end

      # `-1` selects what was added last, whose id the catalog may choose differently.
      private def selected(id : Int32, last_added : Int32?) : Int32
        id == last_added ? -1 : id
      end

      protected def same_json?(a : IcebergSchema, b : IcebergSchema) : Bool
        dump = ->(schema : IcebergSchema) { JSON.parse(JSON.build { |json| schema.to_json(json) }).as_h.reject("schema-id") }
        dump.call(a) == dump.call(b)
      end

      # State of the metadata between updates.
      private class Builder
        @uuid : String
        @location : String?
        @format_version : Int32
        @schemas : Array(IcebergSchema)
        @specs : Array(IcebergPartitionSpec)
        @snapshots : Array(IcebergSnapshot)
        @current_snapshot_id : Int64?
        @timestamp : Int64

        def initialize(@base : IcebergTableMetadata?)
          base = @base
          @uuid = base.try(&.table_uuid) || UUID.random.to_s
          @location = base.try(&.location)
          @format_version = base.try(&.format_version) || 2
          @schemas = base ? base.schemas.dup : [] of IcebergSchema
          @current_schema_id = base ? base.current_schema_id : -1
          @specs = base ? base.partition_specs.dup : [] of IcebergPartitionSpec
          @default_spec_id = base ? base.default_spec_id : -1
          @last_sequence_number = base ? base.last_sequence_number : 0_i64
          @last_column_id = base ? base.last_column_id : 0
          @last_partition_id = base ? base.last_partition_id : IcebergPartitionSpec.unpartitioned.max_field_id
          @current_snapshot_id = base.try(&.current_snapshot_id)
          @snapshots = base ? base.snapshots.dup : [] of IcebergSnapshot
          @properties = base ? base.properties.dup : {} of String => String
          @refs = base ? base.refs.dup : {} of String => JSON::Any
          @extra = base ? base.extra.dup : {} of String => JSON::Any
          @next_row_id = base ? base.next_row_id : 0_i64
          @timestamp = Math.max(Time.utc.to_unix_ms, base ? base.last_updated_ms : 0_i64)
          # Ids that updates refer to by -1.
          @last_schema_id = nil.as(Int32?)
          @last_spec_id = nil.as(Int32?)
          @last_order_id = nil.as(Int32?)
        end

        def apply(update : TableUpdate) : Nil
          case action = update.action
          when "assign-uuid"
            uuid = required(update.uuid, action)
            raise ArgumentError.new("Cannot change the UUID of an existing table") if @base && uuid != @uuid
            @uuid = uuid
          when "upgrade-format-version"
            version = required(update.format_version, action)
            raise ArgumentError.new("Unsupported format-version #{version}") unless IcebergTableMetadata::FORMAT_VERSIONS.includes?(version)
            raise ArgumentError.new("Cannot downgrade format version #{@format_version} to #{version}") if @base && version < @format_version
            @format_version = version
          when "set-location"
            @location = required(update.location, action).rstrip('/')
          when "add-schema"             then add_schema(required(update.schema, action), update.last_column_id)
          when "set-current-schema"     then @current_schema_id = resolve(required(update.schema_id, action), @last_schema_id, @schemas.map(&.schema_id), "schema")
          when "remove-schemas"         then @schemas = remove(@schemas, ids(update, "schema-ids"), @current_schema_id, &.schema_id)
          when "add-spec"               then add_spec(required(update.spec, action))
          when "set-default-spec"       then @default_spec_id = resolve(required(update.spec_id, action), @last_spec_id, @specs.map(&.spec_id), "partition spec")
          when "remove-partition-specs" then @specs = remove(@specs, ids(update, "spec-ids"), @default_spec_id, &.spec_id)
          when "add-sort-order"         then add_sort_order(SortOrder.from_json_any(field(update, "sort-order")))
          when "set-default-sort-order"
            id = resolve(field(update, "sort-order-id").as_i, @last_order_id, sort_orders.map(&.order_id), "sort order")
            store_orders(sort_orders)
            @extra["default-sort-order-id"] = JSON::Any.new(id.to_i64)
          when "add-snapshot"        then add_snapshot(required(update.snapshot, action))
          when "set-snapshot-ref"    then set_ref(update.ref_name || "main", update)
          when "remove-snapshot-ref" then remove_ref(required(update.ref_name, action))
          when "remove-snapshots"    then remove_snapshots(field(update, "snapshot-ids").as_a.map(&.as_i64))
          when "set-properties"      then @properties.merge!(required(update.updates, action))
          when "remove-properties"   then required(update.removals, action).each { |key| @properties.delete(key) }
          when "set-statistics", "set-partition-statistics"
            key = action.lchop("set-")
            entry = field(update, key)
            @extra[key] = JSON::Any.new(entries(key).reject { |e| e["snapshot-id"]? == entry["snapshot-id"] } << entry)
          when "remove-statistics", "remove-partition-statistics"
            key = action.lchop("remove-")
            @extra[key] = JSON::Any.new(entries(key).reject { |e| e["snapshot-id"]?.try(&.as_i64?) == update.snapshot_id })
          when "add-encryption-key"
            entry = field(update, "encryption-key")
            @extra["encryption-keys"] = JSON::Any.new(entries("encryption-keys").reject { |e| e["key-id"]? == entry["key-id"] } << entry)
          when "remove-encryption-key"
            id = field(update, "key-id")
            @extra["encryption-keys"] = JSON::Any.new(entries("encryption-keys").reject { |e| e["key-id"]? == id })
          else
            raise ArgumentError.new("Unsupported table update #{action.inspect}")
          end
        end

        def build(previous_location : String?, logged_since : Int64 = Int64::MAX) : IcebergTableMetadata
          location = @location || raise ArgumentError.new("A new table requires a location")
          raise ArgumentError.new("A new table requires a schema") if @schemas.none? { |s| s.schema_id == @current_schema_id }
          if @specs.empty?
            @specs << IcebergPartitionSpec.unpartitioned
            @default_spec_id = 0
          end
          validate
          base = @base || IcebergTableMetadata.new(
            table_uuid: @uuid, location: location, schemas: @schemas, current_schema_id: @current_schema_id,
            partition_specs: @specs, default_spec_id: @default_spec_id, last_sequence_number: 0_i64, last_updated_ms: @timestamp,
            last_column_id: @last_column_id, last_partition_id: @last_partition_id, current_snapshot_id: nil,
            snapshots: [] of IcebergSnapshot, format_version: @format_version, metadata_version: 0, properties: {} of String => String,
          )
          base.next_version(
            table_uuid: @uuid, location: location, schemas: @schemas, current_schema_id: @current_schema_id,
            partition_specs: @specs, default_spec_id: @default_spec_id, last_sequence_number: @last_sequence_number,
            last_updated_ms: @timestamp, last_column_id: @last_column_id, last_partition_id: @last_partition_id,
            current_snapshot_id: @current_snapshot_id, snapshots: @snapshots, properties: @properties, refs: @refs, extra: @extra,
            previous_location: previous_location, logged_since: logged_since, format_version: @format_version, next_row_id: @next_row_id,
          )
        end

        # Refuses changes that would leave a table others cannot use.
        private def validate : Nil
          known = @base.try(&.schemas) || [] of IcebergSchema
          (@schemas - known).each(&.validate!(@format_version))
          schema = @schemas.find! { |s| s.schema_id == @current_schema_id }
          spec = @specs.find { |s| s.spec_id == @default_spec_id } || raise ArgumentError.new("A new table requires a partition spec")
          return if @base.try { |base| base.current_schema_id == @current_schema_id && base.default_spec_id == @default_spec_id }
          spec.fields.each do |field|
            next if field.transform == "void" || field.source_ids.all? { |id| schema.has_field?(id) }
            raise ArgumentError.new("Partition field #{field.name.inspect} refers to a column that does not exist")
          end
        end

        private def required(value : T?, action : String) : T forall T
          value.nil? ? raise(ArgumentError.new("#{action} lacks its value")) : value
        end

        private def field(update : TableUpdate, name : String) : JSON::Any
          update.fields[name]? || raise ArgumentError.new("#{update.action} requires #{name}")
        end

        private def ids(update : TableUpdate, name : String) : Array(Int32)
          field(update, name).as_a.map(&.as_i)
        end

        private def entries(key : String) : Array(JSON::Any)
          @extra[key]?.try(&.as_a?).try(&.dup) || [] of JSON::Any
        end

        private def resolve(id : Int32, last_added : Int32?, known : Array(Int32), what : String) : Int32
          id = last_added || raise ArgumentError.new("No #{what} was added") if id == -1
          raise ArgumentError.new("Unknown #{what} #{id}") unless known.includes?(id)
          id
        end

        private def remove(items : Array(T), ids : Array(Int32), current : Int32, & : T -> Int32) : Array(T) forall T
          raise ArgumentError.new("Cannot remove what is currently used") if ids.includes?(current)
          items.reject { |item| ids.includes?(yield item) }
        end

        private def add_schema(schema : IcebergSchema, last_column_id : Int32?) : Nil
          if existing = @schemas.find { |s| MetadataChanges.same_json?(s, schema) }
            @last_schema_id = existing.schema_id
            return
          end
          if @schemas.any? { |s| s.schema_id == schema.schema_id }
            schema = IcebergSchema.new(@schemas.max_of(&.schema_id) + 1, schema.fields, schema.identifier_field_ids)
          end
          @schemas << schema
          @last_schema_id = schema.schema_id
          @last_column_id = {@last_column_id, last_column_id || 0, schema.max_field_id}.max
        end

        private def add_spec(spec : IcebergPartitionSpec) : Nil
          if existing = @specs.find(&.equivalent?(spec))
            @last_spec_id = existing.spec_id
            return
          end
          if @specs.any? { |s| s.spec_id == spec.spec_id }
            spec = IcebergPartitionSpec.new(@specs.max_of(&.spec_id) + 1, spec.fields)
          end
          @specs << spec
          @last_spec_id = spec.spec_id
          @last_partition_id = Math.max(@last_partition_id, spec.max_field_id)
        end

        private def sort_orders : Array(SortOrder)
          orders = entries("sort-orders").map { |order| SortOrder.from_json_any(order) }
          orders.empty? && @base ? [SortOrder.new] : orders
        end

        private def store_orders(orders : Array(SortOrder)) : Nil
          @extra["sort-orders"] = JSON::Any.new(orders.map(&.to_json_any))
          @extra["default-sort-order-id"] ||= JSON::Any.new(0_i64)
        end

        private def add_sort_order(order : SortOrder) : Nil
          orders = sort_orders
          if existing = orders.find { |o| o.fields == order.fields }
            @last_order_id = existing.order_id
          else
            taken = orders.any? { |o| o.order_id == order.order_id } || order.order_id == 0 && !order.fields.empty?
            order = SortOrder.new((orders.max_of?(&.order_id) || 0) + 1, order.fields) if taken
            orders << order
            @last_order_id = order.order_id
          end
          store_orders(orders)
        end

        private def add_snapshot(snapshot : IcebergSnapshot) : Nil
          raise ConflictError.new("Snapshot #{snapshot.snapshot_id} already exists", status_code: 409, error_type: "CommitFailedException") if find(snapshot.snapshot_id)
          if @format_version > 1 && snapshot.parent_snapshot_id && snapshot.sequence_number <= @last_sequence_number
            raise ConflictError.new("Snapshot has sequence number #{snapshot.sequence_number}, which is not above the last one, #{@last_sequence_number}", status_code: 409, error_type: "CommitFailedException")
          end
          if @format_version > 2
            first = snapshot.first_row_id || raise ArgumentError.new("Snapshots of version #{@format_version} tables require first-row-id")
            added = snapshot.added_rows || raise ArgumentError.new("Snapshots of version #{@format_version} tables require added-rows")
            if first < @next_row_id
              raise ConflictError.new("Snapshot assigns row ids from #{first}, but the next one is #{@next_row_id}", status_code: 409, error_type: "CommitFailedException")
            end
            raise ArgumentError.new("Invalid added-rows #{added}") if added < 0 || added > Int64::MAX - first
            @next_row_id = first + added
          end
          @snapshots << snapshot
          @last_sequence_number = Math.max(@last_sequence_number, snapshot.sequence_number)
          @timestamp = Math.max(@timestamp, snapshot.timestamp_ms)
        end

        private def find(id : Int64) : IcebergSnapshot?
          @snapshots.reverse_each.find { |s| s.snapshot_id == id }
        end

        private def set_ref(name : String, update : TableUpdate) : Nil
          id = required(update.snapshot_id, update.action)
          raise ArgumentError.new("Unknown snapshot #{id}") unless find(id)
          type = update.ref_type || "branch"
          raise ArgumentError.new("The main branch cannot be a #{type}") if name == "main" && type != "branch"
          fields = {"snapshot-id" => JSON::Any.new(id), "type" => JSON::Any.new(type)}
          @refs[name] = JSON::Any.new(fields.merge(update.fields))
          @current_snapshot_id = id if name == "main"
        end

        private def remove_ref(name : String) : Nil
          @refs.delete(name)
          @current_snapshot_id = nil if name == "main"
        end

        private def remove_snapshots(ids : Array(Int64)) : Nil
          used = @refs.values.compact_map(&.["snapshot-id"]?.try(&.as_i64?))
          @current_snapshot_id.try { |id| used << id }
          raise ArgumentError.new("Cannot remove snapshots that are still referenced") unless (ids & used).empty?
          gone = ids.to_set
          @snapshots.reject! { |s| gone.includes?(s.snapshot_id) }
        end
      end
    end
  end
end
