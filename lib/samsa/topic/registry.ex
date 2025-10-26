defmodule Samsa.Topic.Registry do
  @moduledoc """
  Topic registry for managing topic metadata.

  Stores topic configurations, partition assignments, and replication information.
  """

  use GenServer
  require Logger

  defstruct [:topics]

  # Client API

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc """
  Registers a new topic with metadata.
  """
  def register_topic(topic_name, partitions, replication_factor, config) do
    GenServer.call(__MODULE__, {:register_topic, topic_name, partitions, replication_factor, config})
  end

  @doc """
  Unregisters a topic.
  """
  def unregister_topic(topic_name) do
    GenServer.call(__MODULE__, {:unregister_topic, topic_name})
  end

  @doc """
  Gets topic metadata.
  """
  def get_topic(topic_name) do
    GenServer.call(__MODULE__, {:get_topic, topic_name})
  end

  @doc """
  Lists all topics.
  """
  def list_topics do
    GenServer.call(__MODULE__, :list_topics)
  end

  @doc """
  Updates topic configuration.
  """
  def update_config(topic_name, config) do
    GenServer.call(__MODULE__, {:update_config, topic_name, config})
  end

  # Server Callbacks

  @impl true
  def init(_opts) do
    # Load topics from persistent storage if it exists
    topics = load_topics_from_disk()
    {:ok, %__MODULE__{topics: topics}}
  end

  @impl true
  def handle_call({:register_topic, topic_name, partitions, replication_factor, config}, _from, state) do
    if Map.has_key?(state.topics, topic_name) do
      {:reply, {:error, :topic_already_exists}, state}
    else
      metadata = %{
        name: topic_name,
        partitions: partitions,
        replication_factor: replication_factor,
        config: config,
        created_at: System.system_time(:second)
      }

      new_topics = Map.put(state.topics, topic_name, metadata)
      new_state = %{state | topics: new_topics}

      # Persist to disk
      persist_topics(new_topics)

      Logger.info("Registered topic: #{topic_name}")
      {:reply, :ok, new_state}
    end
  end

  @impl true
  def handle_call({:unregister_topic, topic_name}, _from, state) do
    if Map.has_key?(state.topics, topic_name) do
      new_topics = Map.delete(state.topics, topic_name)
      new_state = %{state | topics: new_topics}

      # Persist to disk
      persist_topics(new_topics)

      Logger.info("Unregistered topic: #{topic_name}")
      {:reply, :ok, new_state}
    else
      {:reply, {:error, :not_found}, state}
    end
  end

  @impl true
  def handle_call({:get_topic, topic_name}, _from, state) do
    case Map.fetch(state.topics, topic_name) do
      {:ok, metadata} -> {:reply, {:ok, metadata}, state}
      :error -> {:reply, {:error, :not_found}, state}
    end
  end

  @impl true
  def handle_call(:list_topics, _from, state) do
    topics = Map.keys(state.topics)
    {:reply, topics, state}
  end

  @impl true
  def handle_call({:update_config, topic_name, config}, _from, state) do
    case Map.fetch(state.topics, topic_name) do
      {:ok, metadata} ->
        updated_metadata = %{metadata | config: Map.merge(metadata.config, config)}
        new_topics = Map.put(state.topics, topic_name, updated_metadata)
        new_state = %{state | topics: new_topics}

        persist_topics(new_topics)

        {:reply, :ok, new_state}

      :error ->
        {:reply, {:error, :not_found}, state}
    end
  end

  # Private Functions

  defp load_topics_from_disk do
    metadata_path = get_metadata_path()

    if File.exists?(metadata_path) do
      case File.read(metadata_path) do
        {:ok, data} ->
          case Jason.decode(data, keys: :atoms) do
            {:ok, topics} ->
              # Convert string keys back to atom keys for the map
              Map.new(topics, fn {k, v} -> {to_string(k), v} end)

            {:error, reason} ->
              Logger.error("Failed to decode topics metadata: #{inspect(reason)}")
              %{}
          end

        {:error, reason} ->
          Logger.error("Failed to read topics metadata: #{inspect(reason)}")
          %{}
      end
    else
      %{}
    end
  end

  defp persist_topics(topics) do
    metadata_path = get_metadata_path()
    File.mkdir_p!(Path.dirname(metadata_path))

    case Jason.encode(topics, pretty: true) do
      {:ok, json} ->
        File.write!(metadata_path, json)

      {:error, reason} ->
        Logger.error("Failed to encode topics metadata: #{inspect(reason)}")
    end
  end

  defp get_metadata_path do
    data_dir = Application.get_env(:samsa, :data_dir, "./samsa_data")
    Path.join(data_dir, "topics.json")
  end
end
