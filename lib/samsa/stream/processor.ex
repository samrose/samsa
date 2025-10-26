defmodule Samsa.Stream.Processor do
  @moduledoc """
  Executes stream processing pipelines.
  """

  use GenServer
  require Logger

  alias Samsa.{Consumer, Producer, Message}
  alias Samsa.Stream

  defstruct [:stream, :consumer_pid]

  # Client API

  def start_link(%Stream{} = stream) do
    GenServer.start_link(__MODULE__, stream)
  end

  # Server Callbacks

  @impl true
  def init(%Stream{} = stream) do
    # Start consumer for source topic
    handler = fn message ->
      process_message(stream, message)
    end

    case Consumer.start_link(
           topics: [stream.source_topic],
           group_id: "stream_processor_#{:erlang.unique_integer([:positive])}",
           handler: handler
         ) do
      {:ok, consumer_pid} ->
        state = %__MODULE__{
          stream: stream,
          consumer_pid: consumer_pid
        }

        {:ok, state}

      {:error, reason} ->
        {:stop, reason}
    end
  end

  # Private Functions

  defp process_message(stream, message) do
    try do
      # Apply all operations in sequence
      result = apply_operations(stream.operations, message)

      # Send to sink topic if configured
      case result do
        {:ok, processed_messages} when is_list(processed_messages) ->
          if stream.sink_topic do
            Enum.each(processed_messages, fn msg ->
              Producer.produce(stream.sink_topic, value: msg.value, key: msg.key, headers: msg.headers)
            end)
          end

          :ok

        {:ok, processed_message} ->
          if stream.sink_topic do
            Producer.produce(
              stream.sink_topic,
              value: processed_message.value,
              key: processed_message.key,
              headers: processed_message.headers
            )
          end

          :ok

        :skip ->
          :ok

        {:error, reason} ->
          Logger.error("Stream processing error: #{inspect(reason)}")
          {:error, reason}
      end
    rescue
      error ->
        Logger.error("Stream processing exception: #{inspect(error)}")
        {:error, error}
    end
  end

  defp apply_operations([], message), do: {:ok, message}

  defp apply_operations([{:filter, predicate} | rest], message) do
    if predicate.(message) do
      apply_operations(rest, message)
    else
      :skip
    end
  end

  defp apply_operations([{:map, mapper} | rest], message) do
    mapped = mapper.(message)
    apply_operations(rest, mapped)
  end

  defp apply_operations([{:flat_map, mapper} | rest], message) do
    mapped_list = mapper.(message)

    if is_list(mapped_list) do
      # For flat_map, we need to handle multiple messages
      # This is simplified - a full implementation would need to handle this better
      {:ok, Enum.map(mapped_list, &apply_operations(rest, &1))}
    else
      apply_operations(rest, mapped_list)
    end
  end

  defp apply_operations([{:group_by, _key_fn, _opts} | rest], message) do
    # Simplified: group_by would need windowing and state management
    # For now, just pass through
    Logger.warning("group_by operation not fully implemented yet")
    apply_operations(rest, message)
  end

  defp apply_operations([{:aggregate, _aggregator} | rest], message) do
    # Simplified: aggregate would need state management
    # For now, just pass through
    Logger.warning("aggregate operation not fully implemented yet")
    apply_operations(rest, message)
  end
end
