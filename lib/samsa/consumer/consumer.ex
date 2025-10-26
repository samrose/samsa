defmodule Samsa.Consumer do
  @moduledoc """
  Consumer API for reading messages from topics.

  Supports both manual offset management and automatic consumer groups.
  """

  use GenServer
  require Logger

  alias Samsa.{Message, Topic}
  alias Samsa.Consumer.OffsetManager

  defstruct [
    :topics,
    :group_id,
    :handler,
    :partition_assignments,
    :offsets,
    :config
  ]

  # Client API

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts)
  end

  @doc """
  Fetches messages from a topic partition.
  """
  @spec fetch(String.t(), keyword()) :: {:ok, [Message.t()]} | {:error, term()}
  def fetch(topic, opts) do
    partition = Keyword.fetch!(opts, :partition)
    offset = Keyword.fetch!(opts, :offset)
    max_bytes = Keyword.get(opts, :max_bytes, 1_048_576)

    Topic.Partition.read(topic, partition, offset, max_bytes)
  end

  @doc """
  Commits an offset for a consumer group.
  """
  @spec commit_offset(String.t(), keyword()) :: :ok | {:error, term()}
  def commit_offset(topic, opts) do
    partition = Keyword.fetch!(opts, :partition)
    offset = Keyword.fetch!(opts, :offset)
    group_id = Keyword.fetch!(opts, :group_id)

    OffsetManager.commit(group_id, topic, partition, offset)
  end

  @doc """
  Gets the committed offset for a consumer group.
  """
  @spec get_committed_offset(String.t(), String.t(), non_neg_integer()) ::
          {:ok, non_neg_integer()} | {:error, term()}
  def get_committed_offset(group_id, topic, partition) do
    OffsetManager.get_committed(group_id, topic, partition)
  end

  # Consumer Group API (for use with GenServer)

  defmacro __using__(_opts) do
    quote do
      use GenServer

      @behaviour Samsa.Consumer.Behaviour

      def start_link(opts) do
        GenServer.start_link(__MODULE__, opts)
      end
    end
  end

  # Server Callbacks

  @impl true
  def init(opts) do
    topics = Keyword.fetch!(opts, :topics)
    group_id = Keyword.get(opts, :group_id)
    handler = Keyword.fetch!(opts, :handler)

    config = %{
      fetch_min_bytes: Keyword.get(opts, :fetch_min_bytes, 1),
      fetch_max_wait_ms: Keyword.get(opts, :fetch_max_wait_ms, 500),
      fetch_max_bytes: Keyword.get(opts, :fetch_max_bytes, 52_428_800),
      auto_commit: Keyword.get(opts, :auto_commit, true),
      auto_commit_interval_ms: Keyword.get(opts, :auto_commit_interval_ms, 5000)
    }

    state = %__MODULE__{
      topics: topics,
      group_id: group_id,
      handler: handler,
      partition_assignments: %{},
      offsets: %{},
      config: config
    }

    # Subscribe to topics and get partition assignments
    {:ok, state, {:continue, :subscribe}}
  end

  @impl true
  def handle_continue(:subscribe, state) do
    # Get partition assignments for each topic
    partition_assignments =
      Enum.reduce(state.topics, %{}, fn topic, acc ->
        case Topic.metadata(topic) do
          {:ok, metadata} ->
            # Simple assignment: assign all partitions to this consumer
            # In a full implementation, this would use consumer group rebalancing
            partitions = 0..(metadata.partitions - 1) |> Enum.to_list()
            Map.put(acc, topic, partitions)

          {:error, reason} ->
            Logger.error("Failed to get metadata for topic #{topic}: #{inspect(reason)}")
            acc
        end
      end)

    # Initialize offsets
    offsets =
      Enum.reduce(partition_assignments, %{}, fn {topic, partitions}, acc ->
        partition_offsets =
          Enum.reduce(partitions, %{}, fn partition, partition_acc ->
            offset =
              if state.group_id do
                case get_committed_offset(state.group_id, topic, partition) do
                  {:ok, committed_offset} -> committed_offset
                  {:error, :not_found} -> 0
                end
              else
                0
              end

            Map.put(partition_acc, partition, offset)
          end)

        Map.put(acc, topic, partition_offsets)
      end)

    new_state = %{state | partition_assignments: partition_assignments, offsets: offsets}

    # Start polling
    schedule_poll(0)

    {:noreply, new_state}
  end

  @impl true
  def handle_info(:poll, state) do
    new_state = poll_all_partitions(state)

    # Schedule next poll
    schedule_poll(100)

    {:noreply, new_state}
  end

  @impl true
  def handle_info(:auto_commit, state) do
    if state.group_id && state.config.auto_commit do
      commit_all_offsets(state)
    end

    schedule_auto_commit(state.config.auto_commit_interval_ms)
    {:noreply, state}
  end

  # Private Functions

  defp poll_all_partitions(state) do
    Enum.reduce(state.partition_assignments, state, fn {topic, partitions}, acc_state ->
      Enum.reduce(partitions, acc_state, fn partition, inner_state ->
        poll_partition(inner_state, topic, partition)
      end)
    end)
  end

  defp poll_partition(state, topic, partition) do
    offset = get_in(state.offsets, [topic, partition]) || 0

    case fetch(topic, partition: partition, offset: offset, max_bytes: 1_048_576) do
      {:ok, messages} ->
        # Process messages
        {new_offset, updated_state} = process_messages(state, topic, partition, messages, offset)

        # Update offset
        put_in(updated_state.offsets, [topic, partition], new_offset)

      {:error, reason} ->
        Logger.error("Failed to fetch from #{topic}-#{partition}: #{inspect(reason)}")
        state
    end
  end

  defp process_messages(state, _topic, _partition, [], offset), do: {offset, state}

  defp process_messages(state, topic, partition, [message | rest], offset) do
    # Call handler
    case state.handler.(message) do
      :ok ->
        process_messages(state, topic, partition, rest, message.offset + 1)

      {:error, reason} ->
        Logger.error("Handler error for message at #{topic}-#{partition}-#{message.offset}: #{inspect(reason)}")
        # Continue processing
        process_messages(state, topic, partition, rest, message.offset + 1)
    end
  end

  defp commit_all_offsets(state) do
    Enum.each(state.offsets, fn {topic, partition_offsets} ->
      Enum.each(partition_offsets, fn {partition, offset} ->
        commit_offset(topic, partition: partition, offset: offset, group_id: state.group_id)
      end)
    end)
  end

  defp schedule_poll(delay) do
    Process.send_after(self(), :poll, delay)
  end

  defp schedule_auto_commit(interval) do
    Process.send_after(self(), :auto_commit, interval)
  end
end
