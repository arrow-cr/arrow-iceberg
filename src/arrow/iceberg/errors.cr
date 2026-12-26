require "arrow-array"
require "arrow-dataset"
require "object-store"

module Arrow
  module Iceberg
    # Base exception raised by Apache Iceberg table and catalog operations.
    class Error < Arrow::Error
    end

    # Base exception raised by Apache Iceberg catalog clients, servers, and
    # optimistic concurrency control (OCC) commit paths.
    #
    # ```
    # begin
    #   client.load_table(["analytics"], "missing_table")
    # rescue ex : Arrow::Iceberg::CatalogError
    #   puts "#{ex.status_code} #{ex.error_type}: #{ex.message}"
    # end
    # ```
    class CatalogError < Error
      # HTTP status code returned by the catalog server (or `nil` for local errors).
      getter status_code : Int32?

      # Iceberg REST error type identifier (e.g., `"CommitFailedException"`), if provided.
      getter error_type : String?

      # Creates a new `CatalogError` with `message`, optional HTTP `status_code`,
      # Iceberg `error_type`, and underlying `cause`.
      def initialize(
        message : String,
        @status_code : Int32? = nil,
        @error_type : String? = nil,
        cause : Exception? = nil,
      )
        super(message, cause: cause)
      end
    end

    # Raised when a requested namespace, table, or metadata resource does not exist (HTTP 404).
    class NotFoundError < CatalogError
      include Arrow::Dataset::NotFoundError
    end

    # Raised when an optimistic concurrency control (OCC) requirement fails or a
    # concurrent metadata commit collides (HTTP 409 Conflict).
    class ConflictError < CatalogError
      include Arrow::Dataset::ConflictError
    end

    # Raised when attempting to create a namespace or table that already exists (HTTP 409).
    class AlreadyExistsError < ConflictError
      include Arrow::Dataset::AlreadyExistsError
    end

    # Raised when catalog authentication or authorization fails (HTTP 401 / 403).
    class AuthError < CatalogError
    end

    # Raised when concurrent commits changed the table in a way that conflicts with an
    # operation, e.g. removed a file whose rows it deletes. Retrying the commit cannot help;
    # the operation has to be repeated on the new table state.
    class ValidationError < ConflictError
      # Creates a validation error with `message`.
      def initialize(message : String, cause : Exception? = nil)
        super(message, status_code: 409, error_type: "ValidationException", cause: cause)
      end
    end

    # Raised when the object store fails for another reason than a missing object.
    class StoreError < Error
    end

    # Raised when a commit was sent but neither its success nor its failure could be
    # established. Files written for it are kept, because the table may refer to them.
    class CommitStateUnknownError < CatalogError
    end

    # :nodoc:
    # Translates errors of the object store, which are not `Arrow::Error`s.
    module Boundary
      # Runs the block, raising its store and I/O errors as errors of this library.
      def self.guard(what : String? = nil, & : -> T) : T forall T
        yield
      rescue ex : ::ObjectStore::NotFoundError | ::File::NotFoundError
        raise NotFoundError.new("Iceberg #{what || "file"} does not exist: #{ex.message}", status_code: 404, cause: ex)
      rescue ex : ::ObjectStore::Error | IO::Error
        raise StoreError.new("Iceberg #{what || "object store"} access failed: #{ex.message}", cause: ex)
      rescue ex : OverflowError
        # Counters and ids come from files that may be damaged.
        raise Error.new("Iceberg #{what || "metadata"} holds a number that is out of range", cause: ex)
      end

      # Whether `ex` leaves open if a write that raised it took effect.
      def self.ambiguous?(ex : Exception) : Bool
        case ex
        when StoreError                      then true
        when ::ObjectStore::Error, IO::Error then true
        else                                      false
        end
      end
    end
  end
end
