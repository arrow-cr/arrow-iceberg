require "http/client"
require "json"
require "sync"
require "uri"
require "uuid"
require "./rest_types"

module Arrow
  module Iceberg
    # :nodoc:
    # Sends requests to a REST catalog, repeating those that failed without harm.
    class RestTransport
      # Raised when it is unknown whether the server processed a request.
      class AmbiguousError < CommitStateUnknownError
      end

      private ATTEMPTS = 4
      private MAX_IDLE = 8
      private MAX_WAIT = 10.seconds

      # Whether the server recognizes repeated requests by their `Idempotency-Key`.
      property? idempotent_requests : Bool = false

      @host : String
      @port : Int32
      @tls : Bool

      # `authorize` returns the bearer token, a new one if the last was refused.
      def initialize(uri : URI, @timeout : Time::Span, @headers : Hash(String, String), @retry_delay : Time::Span, &@authorize : Bool -> String?)
        @host = uri.host.presence || raise CatalogError.new("Invalid Iceberg REST URL: #{uri.to_s.inspect}")
        @tls = uri.scheme == "https"
        raise CatalogError.new("Invalid Iceberg REST URL: #{uri.to_s.inspect}") unless @tls || uri.scheme == "http"
        @port = uri.port || (@tls ? 443 : 80)
        @lock = Sync::Mutex.new
        @idle = [] of HTTP::Client
      end

      # Sends a request and returns the response, or raises the error it stands for. A request
      # that changes something is only repeated if that is safe, else `AmbiguousError` is
      # raised when its outcome is unknown.
      def request(method : String, path : String, body : String? = nil, headers : HTTP::Headers? = nil, token : String? = nil) : HTTP::Client::Response
        safe = method.in?("GET", "HEAD")
        key = RestTransport.idempotency_key if idempotent_requests? && !safe
        attempt = 0
        renewed = false
        sent = false
        loop do
          attempt += 1
          all = HTTP::Headers{"Accept" => "application/json", "User-Agent" => "arrow-iceberg/#{Iceberg::VERSION}"}
          all["Content-Type"] = "application/json" if body
          bearer = begin
            renewed ? @authorize.call(true) : token || @authorize.call(false)
          rescue ex : Arrow::Error
            raise(sent && !safe ? ambiguous(method, path, ex.message, ex) : ex)
          end
          all["Authorization"] = "Bearer #{bearer}" if bearer
          @headers.each { |name, value| all[name] = value }
          headers.try &.each { |name, values| all[name] = values }
          all["Idempotency-Key"] = key if key
          begin
            response = exec(method, path, all, body)
          rescue ex
            # `HTTP::Client` raises all kinds of errors for responses that make no sense. Without
            # a connection, the server cannot have seen the request.
            unsent = ex.is_a?(Socket::ConnectError | Socket::Addrinfo::Error)
            raise ambiguous(method, path, ex.message, ex) unless safe || key || unsent
            raise(sent || !unsent && !safe ? ambiguous(method, path, ex.message, ex) : CatalogError.new("Iceberg REST request #{method} #{path} failed: #{ex.message}", cause: ex)) if attempt >= ATTEMPTS
            sent ||= !unsent
            pause(attempt)
            next
          end

          status = response.status_code
          return response if 200 <= status < 300 || status == 304
          if status.in?(401, 419) && !renewed && (bearer || token)
            renewed = true
            next
          end
          repeatable = safe ? status.in?(429, 500, 502, 503, 504) : status == 429 || (key && status >= 500)
          if repeatable && attempt < ATTEMPTS
            sent ||= status >= 500
            pause(attempt, response)
            next
          end
          error = RestTransport.error(response)
          # An earlier attempt may have caused the error by succeeding, even if the request has
          # an idempotency key: the server could have been replaced since.
          raise ambiguous(method, path, error.message, error) if !safe && (sent || status >= 500 && status != 501 || vague?(error))
          raise error
        end
      end

      # UUID version 7, as required for idempotency keys.
      def self.idempotency_key : String
        bytes = Random::Secure.random_bytes(16)
        now = Time.utc.to_unix_ms
        6.times { |i| bytes[i] = (now >> (40 - 8 * i)).to_u8! }
        bytes[6] = 0x70_u8 | (bytes[6] & 0x0f)
        bytes[8] = 0x80_u8 | (bytes[8] & 0x3f)
        UUID.new(bytes).to_s
      end

      # Error that `response` stands for.
      def self.error(response : HTTP::Client::Response) : CatalogError
        status = response.status_code
        message = "Iceberg REST error (HTTP #{status})"
        type = nil
        unless response.body.empty?
          begin
            parsed = JSON.parse(response.body)
            error = parsed["error"]? if parsed.as_h?
            if details = error.try(&.as_h?)
              message = details["message"]?.try(&.as_s?) || message
              # Without a type, it still has the form that only catalogs use.
              type = details["type"]?.try(&.as_s?) || ("RESTException" if details["message"]?)
            elsif parsed.as_h? && (text = parsed["error_description"]?.try(&.as_s?) || parsed["message"]?.try(&.as_s?))
              message = text
              type = error.try(&.as_s?)
            end
          rescue JSON::ParseException
            message = "#{message}: #{response.body[0, 500].scrub}"
          end
        end
        case status
        when 401, 403, 419 then AuthError.new(message, status_code: status, error_type: type)
        when 404           then NotFoundError.new(message, status_code: status, error_type: type)
        when 409
          type == "AlreadyExistsException" ? AlreadyExistsError.new(message, status_code: status, error_type: type) : ConflictError.new(message, status_code: status, error_type: type)
        else CatalogError.new(message, status_code: status, error_type: type)
        end
      end

      # Refusals that do not depend on the state of the catalog.
      private REFUSED_STATUS = {401, 403, 405, 411, 413, 414, 415, 419, 429, 431, 501}

      # Whether something between client and server could have made up `error`: that it does
      # not have the form that a catalog uses, tells nothing about what the catalog did.
      private def vague?(error : CatalogError) : Bool
        error.error_type.nil? && !error.status_code.in?(REFUSED_STATUS)
      end

      private def ambiguous(method : String, path : String, message : String?, cause : Exception) : AmbiguousError
        status = cause.is_a?(CatalogError) ? cause.status_code : nil
        type = cause.is_a?(CatalogError) ? cause.error_type : nil
        AmbiguousError.new("Cannot tell whether Iceberg REST request #{method} #{path.partition('?')[0]} succeeded: #{message}", status_code: status, error_type: type, cause: cause)
      end

      private def pause(attempt : Int32, response : HTTP::Client::Response? = nil) : Nil
        wait = @retry_delay * ((1 << (attempt - 1)) + rand)
        if seconds = response.try(&.headers["Retry-After"]?).try(&.to_i?)
          wait = seconds.clamp(0, 3600).seconds
        end
        sleep Math.min(wait, MAX_WAIT)
      end

      private def exec(method : String, path : String, headers : HTTP::Headers, body : String?) : HTTP::Client::Response
        # `HTTP::Client` silently repeats requests on connections that turn out to be closed,
        # which must not happen to those that change something.
        reused = @lock.synchronize { @idle.pop? } if method.in?("GET", "HEAD")
        client = reused || connect
        healthy = false
        begin
          response = client.exec(method, path, headers: headers, body: body)
          healthy = true
          response
        ensure
          kept = healthy && @lock.synchronize { @idle.size < MAX_IDLE && !!@idle.push(client) }
          client.close unless kept
        end
      end

      private def connect : HTTP::Client
        client = HTTP::Client.new(@host, @port, tls: @tls)
        client.connect_timeout = @timeout
        client.read_timeout = @timeout
        client.write_timeout = @timeout
        client
      end
    end
  end
end
