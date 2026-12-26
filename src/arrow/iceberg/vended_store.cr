require "sync"
require "object-store"
require "./rest_types"

module Arrow
  module Iceberg
    # Store that is opened with temporary credentials of a catalog, and replaced by one with
    # new credentials before they expire.
    class VendedStore
      include ::ObjectStore

      # How long before their expiration credentials are renewed. If those issued then do not
      # last longer than this, they are used for half of their lifetime.
      RENEWAL = 1.minute

      # Settings and expiration time of the current credentials.
      record Lease, config : Hash(String, String), expires_at : Time?

      # Creates a store from `lease`. `renew` asks the catalog for new credentials, `open`
      # returns the store for given settings.
      def initialize(@lease : Lease, @renew : -> Lease, @open : Hash(String, String) -> ::ObjectStore)
        @lock = Sync::Mutex.new
        @store = @open.call(@lease.config)
        # The catalog may have issued these some time ago.
        @renew_at = @lease.expires_at.try(&.-(RENEWAL))
      end

      @renew_at : Time?

      # Store with credentials that are still valid.
      def current : ::ObjectStore
        @lock.synchronize do
          renew_at = @renew_at
          if renew_at && Time.utc >= renew_at
            @lease = @renew.call
            @store = @open.call(@lease.config)
            now = Time.utc
            @renew_at = @lease.expires_at.try { |time| {time - RENEWAL, now + (time - now) / 2}.max }
          end
          @store
        end
      end

      {% for method in ::ObjectStore.methods.select { |m| m.visibility == :public && !m.accepts_block? && m.name != "initialize" } %}
        # Forwards to `#current`.
        def {{ method.name }}({{ method.args.splat }}){% if method.return_type %} : {{ method.return_type }}{% end %}
          current.{{ method.name }}({{ method.args.map(&.internal_name).splat }})
        end
      {% end %}
    end
  end
end
