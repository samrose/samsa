defmodule Samsa.Topic do
  @moduledoc """
  Topic management - creating, deleting, and querying topics.
  """

  require Logger
  alias Samsa.Topic.Registry

  @doc """
  Creates a new topic with the specified configuration.
  """
  @spec create(String.t(), keyword()) :: :ok | {:error, term()}
  def create(topic_name, opts \\ []) do
    partitions = Keyword.get(opts, :partitions, 1)
    replication_factor = Keyword.get(opts, :replication_factor, default_replication_factor())
    config = build_config(opts)

    case Registry.register_topic(topic_name, partitions, replication_factor, config) do
      :ok ->
        # Start partition processes
        start_partitions(topic_name, partitions, config)

      error ->
        error
    end
  end

  @doc """
  Deletes a topic and all its data.
  """
  @spec delete(String.t()) :: :ok | {:error, term()}
  def delete(topic_name) do
    case Registry.get_topic(topic_name) do
      {:ok, metadata} ->
        # Stop all partition processes
        stop_partitions(topic_name, metadata.partitions)

        # Delete topic data
        delete_topic_data(topic_name)

        # Unregister topic
        Registry.unregister_topic(topic_name)

      {:error, :not_found} ->
        {:error, :topic_not_found}
    end
  end

  @doc """
  Lists all topics.
  """
  @spec list() :: [String.t()]
  def list do
    Registry.list_topics()
  end

  @doc """
  Gets metadata for a topic.
  """
  @spec metadata(String.t()) :: {:ok, map()} | {:error, term()}
  def metadata(topic_name) do
    Registry.get_topic(topic_name)
  end

  @doc """
  Checks if a topic exists.
  """
  @spec exists?(String.t()) :: boolean()
  def exists?(topic_name) do
    case Registry.get_topic(topic_name) do
      {:ok, _} -> true
      {:error, :not_found} -> false
    end
  end

  # Private Functions

  defp build_config(opts) do
    %{
      retention_ms: Keyword.get(opts, :retention_ms, default_retention_ms()),
      retention_bytes: Keyword.get(opts, :retention_bytes),
      segment_ms: Keyword.get(opts, :segment_ms, :timer.hours(24)),
      segment_bytes: Keyword.get(opts, :segment_bytes, 1_073_741_824),
      cleanup_policy: Keyword.get(opts, :cleanup_policy, :delete),
      compression_type: Keyword.get(opts, :compression_type, :none),
      max_message_bytes: Keyword.get(opts, :max_message_bytes, 1_048_576)
    }
  end

  defp start_partitions(topic_name, partition_count, config) do
    Enum.each(0..(partition_count - 1), fn partition ->
      case DynamicSupervisor.start_child(
             Samsa.Topic.PartitionSupervisor,
             {Samsa.Topic.Partition, topic: topic_name, partition: partition, config: config}
           ) do
        {:ok, _pid} ->
          :ok

        {:error, reason} ->
          Logger.error("Failed to start partition #{partition} for topic #{topic_name}: #{inspect(reason)}")
      end
    end)

    :ok
  end

  defp stop_partitions(topic_name, partition_count) do
    Enum.each(0..(partition_count - 1), fn partition ->
      case Registry.lookup(Samsa.Topic.PartitionRegistry, {topic_name, partition}) do
        [{pid, _}] ->
          DynamicSupervisor.terminate_child(Samsa.Topic.PartitionSupervisor, pid)

        [] ->
          :ok
      end
    end)
  end

  defp delete_topic_data(topic_name) do
    data_dir = Application.get_env(:samsa, :data_dir, "./samsa_data")
    topic_dir = Path.join(data_dir, topic_name)

    if File.exists?(topic_dir) do
      File.rm_rf(topic_dir)
    end

    :ok
  end

  defp default_replication_factor do
    Application.get_env(:samsa, :replication_factor, 3)
  end

  defp default_retention_ms do
    Application.get_env(:samsa, :retention_ms, :timer.hours(168))
  end
end
