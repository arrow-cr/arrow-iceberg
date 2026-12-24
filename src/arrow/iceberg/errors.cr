require "arrow-array"
require "arrow-dataset"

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
  end
end
