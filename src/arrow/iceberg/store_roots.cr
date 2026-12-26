require "uri"
require "object-store"
require "./errors"
require "./vended_store"

module Arrow
  module Iceberg
    # :nodoc:
    # Relates locations to the keys of stores that hold a single bucket or container, as the
    # drivers for S3, Google Cloud Storage, and Azure do. These are only looked at if the
    # program uses them.
    module StoreRoots
      extend self

      # The same for all names that `store` has for a file, such as `a//b`, `./a/b`, and, below
      # the root of a local store, `/root/a/b`.
      def canonical(store : ::ObjectStore, path : String) : String
        name = segments(path)
        root = path.starts_with?('/') ? local_root(store) : nil
        root && name.starts_with?("#{root}/") ? name[root.size + 1..] : name
      end

      private def local_root(store : ::ObjectStore) : String?
        case store
        when VendedStore                       then local_root(store.current)
        when ::ObjectStore::CachingObjectStore then local_root(store.inner)
        when ::ObjectStore::LocalObjectStore
          segments(::File.expand_path(store.root.to_s)).presence unless store.root.to_s.empty?
        end
      end

      private def segments(path : String) : String
        parts = [] of String
        path.split('/') do |part|
          case part
          when "", "." then next
          when ".."    then parts.pop?
          else              parts << part
          end
        end
        parts.join('/')
      end

      # Paths in `store` of all files below the directory `path`.
      def files_below(store : ::ObjectStore, path : String) : Array(String)
        found = store.list("#{path.rstrip('/')}/")
        found.empty? && path.starts_with?('/') ? store.list("#{path.strip('/')}/") : found
      end

      # Location of what `store` holds, if it is such a store.
      def uri(store : ::ObjectStore) : String?
        return uri(store.current) if store.is_a?(VendedStore)
        return uri(store.inner) if store.is_a?(::ObjectStore::CachingObjectStore)
        {% if ::ObjectStore.has_constant?(:S3ObjectStore) %}
          return "s3://#{store.bucket}" if store.is_a?(::ObjectStore::S3ObjectStore)
        {% end %}
        {% if ::ObjectStore.has_constant?(:GCSObjectStore) %}
          return with_prefix("gs://#{store.bucket}", store.prefix) if store.is_a?(::ObjectStore::GCSObjectStore)
        {% end %}
        {% if ::ObjectStore.has_constant?(:AzureObjectStore) %}
          return with_prefix("abfss://#{store.container}@#{store.account}.#{azure_suffix(store)}", store.prefix) if store.is_a?(::ObjectStore::AzureObjectStore)
        {% end %}
      end

      # Key in `store` of what is at `location`, or `nil` if `store` does not tell. Raises
      # `Error` if it holds another bucket.
      def key(store : ::ObjectStore, location : String) : String?
        root = uri(store) || return
        wanted, held = split(location), split(root).not_nil!
        return unless wanted && wanted[0] == held[0]
        _, bucket, account, path = wanted
        prefix = held[3]
        same = bucket == held[1] && (account.empty? || account == held[2])
        return path if same && prefix.empty?
        return path.lchop(prefix).lstrip('/') if same && (path == prefix || path.starts_with?("#{prefix}/"))
        raise Error.new("Iceberg location #{location.inspect} lies outside the object store of #{root.inspect}")
      end

      private AZURE_SCHEMES = %w(abfss abfs wasbs wasb az azure)

      # Schemes that name the same kind of store as `scheme`, which is the first.
      def equivalent_schemes(scheme : String) : Array(String)
        group = [%w(s3 s3a s3n), %w(gs gcs), AZURE_SCHEMES].find(&.includes?(scheme.downcase))
        group ? [scheme] + (group - [scheme.downcase]) : [scheme]
      end

      # Domain of the storage service, which differs between clouds.
      private def azure_suffix(store) : String
        if store.responds_to?(:endpoint)
          host = URI.parse(store.endpoint).host.to_s
          domain = host.lchop?("#{store.account}.blob.") || host.lchop?("#{store.account}.dfs.")
          return "dfs.#{domain}" if domain
        end
        "dfs.core.windows.net"
      end

      private def with_prefix(root : String, prefix : String) : String
        prefix.empty? ? root : "#{root}/#{prefix}"
      end

      # Kind of store, bucket, account, and path of `location`, if they are known.
      private def split(location : String) : {String, String, String, String}?
        scheme, _, rest = location.partition("://")
        authority, _, path = rest.partition('/')
        path = path.strip('/')
        case scheme.downcase
        when "s3", "s3a", "s3n" then {"s3", authority, "", path}
        when "gs", "gcs"        then {"gs", authority, "", path}
        when .in?(AZURE_SCHEMES)
          container, _, host = authority.partition('@')
          {"az", container, host.partition('.')[0], path}
        end
      end
    end
  end
end
