require "uuid"
require "./schema"
require "./manifest"

module Arrow
  module Iceberg
    # :nodoc:
    # Keeps UUIDs that implementations order differently out of each other's manifests.
    #
    # Iceberg for Java compares the halves of UUIDs as signed numbers, others compare bytes.
    # Both skip manifests by the range of their partition values, so a range has to be right in
    # either order. It is if the first bits of the halves are the same for all of its values.
    module UuidPartitions
      extend self

      # First bits of both halves of the values of all UUID fields, `nil` for null.
      alias Signs = Array({Bool, Bool}?)

      # `entries` in groups that may share a manifest.
      def split(entries : Array(ManifestEntry), spec : IcebergPartitionSpec, schema : IcebergSchema) : Array(Array(ManifestEntry))
        fields = fields(spec, schema)
        return [entries] if fields.empty? || entries.size < 2
        entries.group_by { |entry| fields.map { |(_, field)| entry.data_file.partition[field.name]?.try { |raw| UUID.parse?(raw).try { |id| signs(id.bytes.to_slice) } } } }.values
      end

      # Signs of all values in `manifest`, or `nil` if they differ or are not known.
      def signs(manifest : ManifestFile, spec : IcebergPartitionSpec, schema : IcebergSchema) : Signs?
        found = Signs.new
        fields(spec, schema).each do |(position, _)|
          summary = manifest.partitions.try(&.[position]?) || return
          lower, upper = summary.lower_bound, summary.upper_bound
          if lower && upper
            return unless lower.size == 16 && upper.size == 16 && signs(lower) == signs(upper) && !summary.contains_null?
            found << signs(lower)
          else
            return unless summary.contains_null?
            found << nil
          end
        end
        found
      end

      private def signs(id : Bytes) : {Bool, Bool}
        {id[0] >= 0x80, id[8] >= 0x80}
      end

      private def fields(spec : IcebergPartitionSpec, schema : IcebergSchema) : Array({Int32, PartitionField})
        found = [] of {Int32, PartitionField}
        spec.fields.each_with_index do |field, i|
          found << {i, field} if field.transform == "identity" && schema.field_by_id(field.source_id).try(&.type) == "uuid"
        end
        found
      end
    end
  end
end
