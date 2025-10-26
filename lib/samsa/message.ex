defmodule Samsa.Message do
  @moduledoc """
  Represents a message in the Samsa streaming platform.

  A message contains the actual data being transmitted through topics,
  along with metadata about its location and timing.
  """

  @type t :: %__MODULE__{
          key: binary() | nil,
          value: binary(),
          headers: map(),
          timestamp: integer(),
          offset: integer(),
          partition: integer(),
          topic: String.t()
        }

  @enforce_keys [:value]
  defstruct [
    :key,
    :value,
    :timestamp,
    :offset,
    :partition,
    :topic,
    headers: %{}
  ]

  @doc """
  Creates a new message.

  ## Examples

      iex> Samsa.Message.new("hello", key: "greeting")
      %Samsa.Message{key: "greeting", value: "hello", headers: %{}, timestamp: nil}
  """
  @spec new(binary(), keyword()) :: t()
  def new(value, opts \\ []) do
    %__MODULE__{
      value: value,
      key: Keyword.get(opts, :key),
      headers: Keyword.get(opts, :headers, %{}),
      timestamp: Keyword.get(opts, :timestamp),
      offset: Keyword.get(opts, :offset),
      partition: Keyword.get(opts, :partition),
      topic: Keyword.get(opts, :topic)
    }
  end

  @doc """
  Adds a header to the message.

  ## Examples

      iex> msg = Samsa.Message.new("hello")
      iex> Samsa.Message.add_header(msg, "content-type", "application/json")
      %Samsa.Message{value: "hello", headers: %{"content-type" => "application/json"}}
  """
  @spec add_header(t(), String.t(), term()) :: t()
  def add_header(%__MODULE__{} = message, key, value) do
    %{message | headers: Map.put(message.headers, key, value)}
  end

  @doc """
  Gets a header value from the message.

  ## Examples

      iex> msg = Samsa.Message.new("hello", headers: %{"content-type" => "application/json"})
      iex> Samsa.Message.get_header(msg, "content-type")
      "application/json"
  """
  @spec get_header(t(), String.t()) :: term()
  def get_header(%__MODULE__{} = message, key) do
    Map.get(message.headers, key)
  end

  @doc """
  Encodes a message to its binary format for storage.

  Binary format:
  - CRC32 (4 bytes)
  - Timestamp (8 bytes, signed big-endian)
  - Key length (4 bytes, signed big-endian, -1 for null)
  - Key (variable)
  - Value length (4 bytes, signed big-endian)
  - Value (variable)
  - Headers count (4 bytes)
  - Headers (variable, each: key_len + key + value_len + value)
  """
  @spec encode(t()) :: binary()
  def encode(%__MODULE__{} = message) do
    timestamp = message.timestamp || System.system_time(:millisecond)

    key_binary =
      if message.key do
        key_bytes = :erlang.term_to_binary(message.key)
        <<byte_size(key_bytes)::signed-32, key_bytes::binary>>
      else
        <<-1::signed-32>>
      end

    value_bytes = :erlang.term_to_binary(message.value)
    value_binary = <<byte_size(value_bytes)::signed-32, value_bytes::binary>>

    headers_binary = encode_headers(message.headers)

    payload =
      <<timestamp::signed-64, key_binary::binary, value_binary::binary,
        headers_binary::binary>>

    crc = :erlang.crc32(payload)
    <<crc::32, payload::binary>>
  end

  @doc """
  Decodes a binary message back into a Message struct.
  """
  @spec decode(binary(), keyword()) :: {:ok, t()} | {:error, term()}
  def decode(<<crc::32, payload::binary>>, opts \\ []) do
    # Verify CRC
    calculated_crc = :erlang.crc32(payload)

    if crc != calculated_crc do
      {:error, :invalid_crc}
    else
      decode_payload(payload, opts)
    end
  end

  def decode(_, _), do: {:error, :invalid_format}

  # Private functions

  defp encode_headers(headers) when is_map(headers) do
    header_count = map_size(headers)
    header_binaries =
      for {key, value} <- headers do
        key_bytes = :erlang.term_to_binary(key)
        value_bytes = :erlang.term_to_binary(value)

        <<byte_size(key_bytes)::signed-32, key_bytes::binary, byte_size(value_bytes)::signed-32,
          value_bytes::binary>>
      end

    IO.iodata_to_binary([<<header_count::32>> | header_binaries])
  end

  defp decode_payload(payload, opts) do
    with {:ok, timestamp, rest} <- decode_timestamp(payload),
         {:ok, key, rest} <- decode_key(rest),
         {:ok, value, rest} <- decode_value(rest),
         {:ok, headers, _rest} <- decode_headers(rest) do
      message = %__MODULE__{
        value: value,
        key: key,
        headers: headers,
        timestamp: timestamp,
        offset: Keyword.get(opts, :offset),
        partition: Keyword.get(opts, :partition),
        topic: Keyword.get(opts, :topic)
      }

      {:ok, message}
    end
  end

  defp decode_timestamp(<<timestamp::signed-64, rest::binary>>) do
    {:ok, timestamp, rest}
  end

  defp decode_timestamp(_), do: {:error, :invalid_timestamp}

  defp decode_key(<<-1::signed-32, rest::binary>>), do: {:ok, nil, rest}

  defp decode_key(<<key_len::signed-32, key_bytes::binary-size(key_len), rest::binary>>) do
    {:ok, :erlang.binary_to_term(key_bytes), rest}
  end

  defp decode_key(_), do: {:error, :invalid_key}

  defp decode_value(<<value_len::signed-32, value_bytes::binary-size(value_len), rest::binary>>) do
    {:ok, :erlang.binary_to_term(value_bytes), rest}
  end

  defp decode_value(_), do: {:error, :invalid_value}

  defp decode_headers(<<count::32, rest::binary>>) do
    decode_headers(count, rest, %{})
  end

  defp decode_headers(0, rest, acc), do: {:ok, acc, rest}

  defp decode_headers(
         count,
         <<key_len::signed-32, key_bytes::binary-size(key_len), value_len::signed-32,
           value_bytes::binary-size(value_len), rest::binary>>,
         acc
       ) do
    key = :erlang.binary_to_term(key_bytes)
    value = :erlang.binary_to_term(value_bytes)
    decode_headers(count - 1, rest, Map.put(acc, key, value))
  end

  defp decode_headers(_, _, _), do: {:error, :invalid_headers}
end
