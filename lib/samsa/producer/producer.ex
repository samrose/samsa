defmodule Samsa.Producer do
  @moduledoc """
  Producer API for sending messages to topics.

  Handles batching, partitioning, and acknowledgments.
  """

  require Logger
  alias Samsa.{Message, Topic}
  alias Samsa.Producer.Batch

  @type ack_level :: :none | :leader | :all

  @doc """
  Produces a message to a topic.
  """
  @spec produce(String.t(), keyword()) :: {:ok, non_neg_integer()} | {:error, term()}
  def produce(topic, opts) do
    value = Keyword.fetch!(opts, :value)
    key = Keyword.get(opts, :key)
    headers = Keyword.get(opts, :headers, %{})
    partition = Keyword.get(opts, :partition)
    acks = Keyword.get(opts, :acks, :all)
    timeout = Keyword.get(opts, :timeout, 5000)

    # Ensure topic exists
    unless Topic.exists?(topic) do
      return {:error, :topic_not_found}
    end

    # Determine partition
    partition =
      if partition do
        partition
      else
        select_partition(topic, key)
      end

    # Create message
    message = Message.new(encode_value(value), key: key, headers: headers)

    # Send to partition
    case Topic.Partition.append(topic, partition, message) do
      {:ok, offset} ->
        # Handle acknowledgment level
        handle_ack(topic, partition, offset, acks, timeout)

      error ->
        error
    end
  end

  @doc """
  Produces a batch of messages to a topic.
  """
  @spec produce_batch(String.t(), [map() | keyword()]) ::
          {:ok, [non_neg_integer()]} | {:error, term()}
  def produce_batch(topic, messages) when is_list(messages) do
    unless Topic.exists?(topic) do
      return {:error, :topic_not_found}
    end

    # Group messages by partition
    partitioned_messages =
      messages
      |> Enum.map(&normalize_message/1)
      |> Enum.group_by(fn msg ->
        msg[:partition] || select_partition(topic, msg[:key])
      end)

    # Send to each partition
    results =
      Enum.map(partitioned_messages, fn {partition, partition_messages} ->
        messages_structs =
          Enum.map(partition_messages, fn msg ->
            Message.new(
              encode_value(msg[:value]),
              key: msg[:key],
              headers: msg[:headers] || %{}
            )
          end)

        Topic.Partition.append_batch(topic, partition, messages_structs)
      end)

    # Collect all offsets
    case Enum.reduce_while(results, [], fn result, acc ->
           case result do
             {:ok, offsets} -> {:cont, acc ++ offsets}
             {:error, reason} -> {:halt, {:error, reason}}
           end
         end) do
      {:error, reason} -> {:error, reason}
      offsets when is_list(offsets) -> {:ok, offsets}
    end
  end

  @doc """
  Produces a message asynchronously with a callback.
  """
  @spec produce_async(String.t(), map() | keyword(), function()) :: :ok
  def produce_async(topic, message, callback) when is_function(callback, 1) do
    Task.start(fn ->
      result = produce(topic, normalize_message(message))
      callback.(result)
    end)

    :ok
  end

  # Private Functions

  defp normalize_message(msg) when is_map(msg) do
    [
      key: Map.get(msg, :key),
      value: Map.fetch!(msg, :value),
      headers: Map.get(msg, :headers, %{}),
      partition: Map.get(msg, :partition)
    ]
  end

  defp normalize_message(msg) when is_list(msg), do: msg

  defp select_partition(topic, key) do
    case Topic.metadata(topic) do
      {:ok, metadata} ->
        partition_count = metadata.partitions

        if key do
          # Hash-based partitioning
          :erlang.phash2(key, partition_count)
        else
          # Round-robin or random
          :rand.uniform(partition_count) - 1
        end

      {:error, _} ->
        0
    end
  end

  defp encode_value(value) when is_binary(value), do: value
  defp encode_value(value), do: :erlang.term_to_binary(value)

  defp handle_ack(_topic, _partition, offset, :none, _timeout) do
    # No acknowledgment needed
    {:ok, offset}
  end

  defp handle_ack(_topic, _partition, offset, :leader, _timeout) do
    # Leader has already written, so we're good
    {:ok, offset}
  end

  defp handle_ack(topic, partition, offset, :all, timeout) do
    # Wait for all replicas to acknowledge (simplified for now)
    # In a full implementation, this would check ISR replication
    :timer.sleep(10)
    {:ok, offset}
  end
end
