defmodule Samsa.Consumer.OffsetManager do
  @moduledoc """
  Manages consumer group offsets.

  Stores committed offsets for consumer groups to enable resuming consumption
  from where it left off.
  """

  use GenServer
  require Logger

  defstruct [:offsets, :storage_path]

  # Client API

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc """
  Commits an offset for a consumer group, topic, and partition.
  """
  def commit(group_id, topic, partition, offset) do
    GenServer.call(__MODULE__, {:commit, group_id, topic, partition, offset})
  end

  @doc """
  Gets the committed offset for a consumer group, topic, and partition.
  """
  def get_committed(group_id, topic, partition) do
    GenServer.call(__MODULE__, {:get_committed, group_id, topic, partition})
  end

  @doc """
  Gets all offsets for a consumer group.
  """
  def get_group_offsets(group_id) do
    GenServer.call(__MODULE__, {:get_group_offsets, group_id})
  end

  @doc """
  Deletes all offsets for a consumer group.
  """
  def delete_group(group_id) do
    GenServer.call(__MODULE__, {:delete_group, group_id})
  end

  # Server Callbacks

  @impl true
  def init(opts) do
    storage_path = Keyword.get(opts, :storage_path, default_storage_path())
    offsets = load_offsets(storage_path)

    state = %__MODULE__{
      offsets: offsets,
      storage_path: storage_path
    }

    # Schedule periodic persistence
    schedule_persist()

    {:ok, state}
  end

  @impl true
  def handle_call({:commit, group_id, topic, partition, offset}, _from, state) do
    new_offsets =
      state.offsets
      |> put_in([group_id, topic, partition], offset)
      |> ensure_nested_map([group_id, topic])

    new_state = %{state | offsets: new_offsets}

    {:reply, :ok, new_state}
  end

  @impl true
  def handle_call({:get_committed, group_id, topic, partition}, _from, state) do
    result =
      case get_in(state.offsets, [group_id, topic, partition]) do
        nil -> {:error, :not_found}
        offset -> {:ok, offset}
      end

    {:reply, result, state}
  end

  @impl true
  def handle_call({:get_group_offsets, group_id}, _from, state) do
    offsets = Map.get(state.offsets, group_id, %{})
    {:reply, {:ok, offsets}, state}
  end

  @impl true
  def handle_call({:delete_group, group_id}, _from, state) do
    new_offsets = Map.delete(state.offsets, group_id)
    new_state = %{state | offsets: new_offsets}
    persist_offsets(new_state)
    {:reply, :ok, new_state}
  end

  @impl true
  def handle_info(:persist, state) do
    persist_offsets(state)
    schedule_persist()
    {:noreply, state}
  end

  # Private Functions

  defp default_storage_path do
    data_dir = Application.get_env(:samsa, :data_dir, "./samsa_data")
    Path.join(data_dir, "consumer_offsets.json")
  end

  defp load_offsets(storage_path) do
    if File.exists?(storage_path) do
      case File.read(storage_path) do
        {:ok, data} ->
          case Jason.decode(data) do
            {:ok, offsets} ->
              # Convert string keys back to proper structure
              convert_keys(offsets)

            {:error, reason} ->
              Logger.error("Failed to decode offsets: #{inspect(reason)}")
              %{}
          end

        {:error, reason} ->
          Logger.error("Failed to read offsets: #{inspect(reason)}")
          %{}
      end
    else
      %{}
    end
  end

  defp persist_offsets(state) do
    File.mkdir_p!(Path.dirname(state.storage_path))

    case Jason.encode(state.offsets, pretty: true) do
      {:ok, json} ->
        File.write!(state.storage_path, json)

      {:error, reason} ->
        Logger.error("Failed to encode offsets: #{inspect(reason)}")
    end
  end

  defp convert_keys(map) when is_map(map) do
    Map.new(map, fn {k, v} -> {k, convert_keys(v)} end)
  end

  defp convert_keys(value), do: value

  defp ensure_nested_map(map, [key]) do
    Map.put_new(map, key, %{})
  end

  defp ensure_nested_map(map, [key | rest]) do
    Map.update(map, key, ensure_nested_map(%{}, rest), &ensure_nested_map(&1, rest))
  end

  defp schedule_persist do
    Process.send_after(self(), :persist, :timer.seconds(30))
  end
end
