defmodule Samsa.Admin.API do
  @moduledoc """
  Admin API for managing and monitoring Samsa.

  Provides endpoints for cluster management, topic administration,
  and system monitoring.
  """

  alias Samsa.{Topic, Cluster}

  @doc """
  Gets cluster status and health information.
  """
  def cluster_status do
    cluster_info = Cluster.Coordinator.info()

    %{
      status: :healthy,
      nodes: cluster_info.nodes,
      leader: cluster_info.leader,
      local_node: node(),
      uptime: uptime_seconds()
    }
  end

  @doc """
  Lists all topics with their metadata.
  """
  def list_topics do
    topics = Topic.list()

    Enum.map(topics, fn topic_name ->
      case Topic.metadata(topic_name) do
        {:ok, metadata} ->
          Map.put(metadata, :name, topic_name)

        {:error, _} ->
          %{name: topic_name, error: "metadata_unavailable"}
      end
    end)
  end

  @doc """
  Gets detailed information about a specific topic.
  """
  def topic_info(topic_name) do
    case Topic.metadata(topic_name) do
      {:ok, metadata} ->
        {:ok, metadata}

      error ->
        error
    end
  end

  @doc """
  Creates a new topic.
  """
  def create_topic(topic_name, opts \\ []) do
    Topic.create(topic_name, opts)
  end

  @doc """
  Deletes a topic.
  """
  def delete_topic(topic_name) do
    Topic.delete(topic_name)
  end

  @doc """
  Gets consumer group information.
  """
  def consumer_group_info(group_id) do
    case Samsa.Consumer.OffsetManager.get_group_offsets(group_id) do
      {:ok, offsets} ->
        {:ok,
         %{
           group_id: group_id,
           offsets: offsets
         }}

      error ->
        error
    end
  end

  @doc """
  Lists all consumer groups.
  """
  def list_consumer_groups do
    # This would need to be implemented with a registry of consumer groups
    # For now, return empty list
    []
  end

  @doc """
  Gets system metrics.
  """
  def metrics do
    %{
      node: node(),
      memory: memory_info(),
      process_count: :erlang.system_info(:process_count),
      run_queue: :erlang.statistics(:run_queue),
      uptime: uptime_seconds()
    }
  end

  # Private Functions

  defp uptime_seconds do
    {uptime_ms, _} = :erlang.statistics(:wall_clock)
    div(uptime_ms, 1000)
  end

  defp memory_info do
    memory = :erlang.memory()

    %{
      total: memory[:total],
      processes: memory[:processes],
      system: memory[:system],
      atom: memory[:atom],
      binary: memory[:binary],
      ets: memory[:ets]
    }
  end
end
