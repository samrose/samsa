defmodule Samsa.Protocol.Handler do
  @moduledoc """
  Handles individual Kafka protocol connections.

  This is a stub implementation that would need to be expanded
  to fully support the Kafka wire protocol.
  """

  @behaviour :ranch_protocol

  require Logger

  def start_link(ref, transport, opts) do
    pid = spawn_link(__MODULE__, :init, [ref, transport, opts])
    {:ok, pid}
  end

  def init(ref, transport, _opts) do
    {:ok, socket} = :ranch.handshake(ref)
    Logger.info("New Kafka protocol connection established")

    loop(socket, transport, <<>>)
  end

  defp loop(socket, transport, buffer) do
    case transport.recv(socket, 0, 5000) do
      {:ok, data} ->
        new_buffer = <<buffer::binary, data::binary>>

        case parse_request(new_buffer) do
          {:ok, request, rest} ->
            response = handle_request(request)
            transport.send(socket, response)
            loop(socket, transport, rest)

          {:error, :incomplete} ->
            loop(socket, transport, new_buffer)

          {:error, reason} ->
            Logger.error("Protocol error: #{inspect(reason)}")
            transport.close(socket)
        end

      {:error, :timeout} ->
        loop(socket, transport, buffer)

      {:error, reason} ->
        Logger.info("Connection closed: #{inspect(reason)}")
        transport.close(socket)
    end
  end

  defp parse_request(<<length::32, api_key::16, api_version::16, correlation_id::32,
                        rest::binary>> = buffer) do
    request_size = length - 8  # Subtract header size

    if byte_size(rest) >= request_size do
      <<request_body::binary-size(request_size), remaining::binary>> = rest

      request = %{
        length: length,
        api_key: api_key,
        api_version: api_version,
        correlation_id: correlation_id,
        body: request_body
      }

      {:ok, request, remaining}
    else
      {:error, :incomplete}
    end
  end

  defp parse_request(_buffer), do: {:error, :incomplete}

  defp handle_request(%{api_key: 18} = request) do
    # ApiVersions request
    Logger.debug("Handling ApiVersions request")
    encode_api_versions_response(request.correlation_id)
  end

  defp handle_request(%{api_key: 3} = request) do
    # Metadata request
    Logger.debug("Handling Metadata request")
    encode_metadata_response(request.correlation_id)
  end

  defp handle_request(%{api_key: api_key} = request) do
    Logger.warning("Unhandled API key: #{api_key}")
    encode_error_response(request.correlation_id, :unsupported_version)
  end

  # Response encoders (simplified stubs)

  defp encode_api_versions_response(correlation_id) do
    # Simplified ApiVersions response
    # In a full implementation, this would list all supported APIs
    error_code = 0
    api_versions = []

    response_body = <<
      error_code::16,
      length(api_versions)::32
    >>

    response_length = byte_size(response_body) + 4
    <<response_length::32, correlation_id::32, response_body::binary>>
  end

  defp encode_metadata_response(correlation_id) do
    # Simplified Metadata response
    topics = Samsa.Topic.list()

    # Build response (simplified)
    error_code = 0
    broker_count = 1

    response_body = <<
      error_code::16,
      broker_count::32,
      # Broker info would go here
      length(topics)::32
      # Topic metadata would go here
    >>

    response_length = byte_size(response_body) + 4
    <<response_length::32, correlation_id::32, response_body::binary>>
  end

  defp encode_error_response(correlation_id, _error) do
    error_code = 35  # UNSUPPORTED_VERSION

    response_body = <<error_code::16>>
    response_length = byte_size(response_body) + 4

    <<response_length::32, correlation_id::32, response_body::binary>>
  end
end
