defmodule Samsa.Topic.Partition do
  @moduledoc """
  Manages a single partition of a topic.

  A partition is the unit of parallelism in Samsa. Each partition maintains
  its own log and can be replicated across multiple nodes.
  """

  use GenServer
  require Logger

  alias Samsa.Storage.Log
  alias Samsa.Message

  defstruct [:topic, :partition, :config, :log, :leader, :replicas, :isr]

  @type t :: %__MODULE__{
          topic: String.t(),
          partition: non_neg_integer(),
          config: map(),
          log: pid() | nil,
          leader: node() | nil,
          replicas: [node()],
          isr: [node()]
        }

  # Client API

  def start_link(opts) do
    topic = Keyword.fetch!(opts, :topic)
    partition = Keyword.fetch!(opts, :partition)

    GenServer.start_link(__MODULE__, opts,
      name: via_tuple(topic, partition)
    )
  end

  @doc """
  Appends a message to the partition.
  """
  def append(topic, partition, %Message{} = message) do
    GenServer.call(via_tuple(topic, partition), {:append, message})
  end

  @doc """
  Appends multiple messages to the partition.
  """
  def append_batch(topic, partition, messages) when is_list(messages) do
    GenServer.call(via_tuple(topic, partition), {:append_batch, messages})
  end

  @doc """
  Reads messages from the partition.
  """
  def read(topic, partition, start_offset, max_bytes \\ 1_048_576) do
    GenServer.call(via_tuple(topic, partition), {:read, start_offset, max_bytes})
  end

  @doc """
  Gets the current offset (high water mark).
  """
  def get_offset(topic, partition) do
    GenServer.call(via_tuple(topic, partition), :get_offset)
  end

  @doc """
  Gets partition metadata.
  """
  def get_metadata(topic, partition) do
    GenServer.call(via_tuple(topic, partition), :get_metadata)
  end

  # Server Callbacks

  @impl true
  def init(opts) do
    topic = Keyword.fetch!(opts, :topic)
    partition = Keyword.fetch!(opts, :partition)
    config = Keyword.get(opts, :config, %{})

    # Start the log
    log_opts = [
      topic: topic,
      partition: partition,
      segment_bytes: Map.get(config, :segment_bytes, 1_073_741_824),
      segment_ms: Map.get(config, :segment_ms, :timer.hours(24))
    ]

    case Log.start_link(log_opts) do
      {:ok, log_pid} ->
        state = %__MODULE__{
          topic: topic,
          partition: partition,
          config: config,
          log: log_pid,
          leader: node(),
          replicas: [node()],
          isr: [node()]
        }

        Logger.info("Started partition #{topic}-#{partition}")
        {:ok, state}

      {:error, reason} ->
        {:stop, reason}
    end
  end

  @impl true
  def handle_call({:append, message}, _from, state) do
    case Log.append(state.topic, state.partition, message) do
      {:ok, offset} ->
        {:reply, {:ok, offset}, state}

      error ->
        {:reply, error, state}
    end
  end

  @impl true
  def handle_call({:append_batch, messages}, _from, state) do
    case Log.append_batch(state.topic, state.partition, messages) do
      {:ok, offsets} ->
        {:reply, {:ok, offsets}, state}

      error ->
        {:reply, error, state}
    end
  end

  @impl true
  def handle_call({:read, start_offset, max_bytes}, _from, state) do
    result = Log.read(state.topic, state.partition, start_offset, max_bytes)
    {:reply, result, state}
  end

  @impl true
  def handle_call(:get_offset, _from, state) do
    case Log.get_high_water_mark(state.topic, state.partition) do
      {:ok, offset} ->
        {:reply, {:ok, offset}, state}

      error ->
        {:reply, error, state}
    end
  end

  @impl true
  def handle_call(:get_metadata, _from, state) do
    metadata = %{
      topic: state.topic,
      partition: state.partition,
      leader: state.leader,
      replicas: state.replicas,
      isr: state.isr
    }

    {:reply, {:ok, metadata}, state}
  end

  # Private Functions

  defp via_tuple(topic, partition) do
    {:via, Registry, {Samsa.Topic.PartitionRegistry, {topic, partition}}}
  end
end
