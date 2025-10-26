defmodule Samsa do
  @moduledoc """
  Samsa - Distributed Event Streaming Platform in Elixir

  Samsa is a distributed event streaming platform that can serve as both:
  1. A standalone Kafka replacement with its own deployment
  2. An embeddable Elixir library/hex package for integration into other projects

  ## Examples

      # Produce a message
      Samsa.produce("events", key: "user_123", value: %{action: "login"})

      # Produce a batch of messages
      messages = [
        %{key: "user_1", value: %{action: "login"}},
        %{key: "user_2", value: %{action: "logout"}}
      ]
      Samsa.produce_batch("events", messages)

      # Async production with callback
      Samsa.produce_async("events", %{key: "user_123", value: %{action: "login"}}, fn result ->
        IO.puts("Message produced: \#{inspect(result)}")
      end)

      # Start a consumer
      {:ok, consumer} = Samsa.Consumer.start_link(
        topics: ["events"],
        group_id: "processor_group",
        handler: fn message ->
          IO.puts("Received: \#{inspect(message)}")
          :ok
        end
      )

      # Fetch messages manually
      {:ok, messages} = Samsa.fetch("events", partition: 0, offset: 1000, max_bytes: 1_048_576)

      # Commit offset
      Samsa.commit_offset("events", partition: 0, offset: 1050, group_id: "my_group")

  ## Stream Processing

      Samsa.Stream.new("input_topic")
      |> Samsa.Stream.filter(fn msg -> msg.value.amount > 100 end)
      |> Samsa.Stream.map(fn msg -> transform(msg) end)
      |> Samsa.Stream.to_topic("output_topic")
  """

  alias Samsa.Producer
  alias Samsa.Consumer
  alias Samsa.Topic
  alias Samsa.Message

  @type topic :: String.t()
  @type partition :: non_neg_integer()
  @type offset :: non_neg_integer()
  @type key :: binary() | nil
  @type value :: term()
  @type headers :: map()

  @doc """
  Produces a message to a topic.

  ## Options

    * `:key` - Message key for partitioning (optional)
    * `:value` - Message value (required)
    * `:headers` - Message headers (optional)
    * `:partition` - Specific partition to send to (optional, uses key-based partitioning by default)
    * `:acks` - Acknowledgement level: `:none`, `:leader`, or `:all` (default: `:all`)
    * `:timeout` - Timeout in milliseconds (default: 5000)

  ## Examples

      Samsa.produce("events", key: "user_123", value: %{action: "login"})
      Samsa.produce("events", value: "simple message", acks: :leader)
  """
  @spec produce(topic(), keyword()) :: {:ok, offset()} | {:error, term()}
  def produce(topic, opts \\ []) do
    Producer.produce(topic, opts)
  end

  @doc """
  Produces a batch of messages to a topic.

  ## Examples

      messages = [
        %{key: "user_1", value: %{action: "login"}},
        %{key: "user_2", value: %{action: "logout"}}
      ]
      Samsa.produce_batch("events", messages)
  """
  @spec produce_batch(topic(), [map() | keyword()]) :: {:ok, [offset()]} | {:error, term()}
  def produce_batch(topic, messages) when is_list(messages) do
    Producer.produce_batch(topic, messages)
  end

  @doc """
  Produces a message asynchronously with a callback.

  ## Examples

      Samsa.produce_async("events", %{key: "user_123", value: data}, fn
        {:ok, offset} -> IO.puts("Produced at offset \#{offset}")
        {:error, reason} -> IO.puts("Error: \#{inspect(reason)}")
      end)
  """
  @spec produce_async(topic(), map() | keyword(), function()) :: :ok
  def produce_async(topic, message, callback) when is_function(callback, 1) do
    Producer.produce_async(topic, message, callback)
  end

  @doc """
  Fetches messages from a topic partition.

  ## Options

    * `:partition` - Partition number (required)
    * `:offset` - Starting offset (required)
    * `:max_bytes` - Maximum bytes to fetch (default: 1MB)
    * `:min_bytes` - Minimum bytes before returning (default: 1)
    * `:max_wait_ms` - Maximum time to wait for min_bytes (default: 500ms)

  ## Examples

      {:ok, messages} = Samsa.fetch("events", partition: 0, offset: 1000)
  """
  @spec fetch(topic(), keyword()) :: {:ok, [Message.t()]} | {:error, term()}
  def fetch(topic, opts) do
    Consumer.fetch(topic, opts)
  end

  @doc """
  Commits an offset for a consumer group.

  ## Examples

      Samsa.commit_offset("events", partition: 0, offset: 1050, group_id: "my_group")
  """
  @spec commit_offset(topic(), keyword()) :: :ok | {:error, term()}
  def commit_offset(topic, opts) do
    Consumer.commit_offset(topic, opts)
  end

  @doc """
  Creates a new topic with the specified configuration.

  ## Options

    * `:partitions` - Number of partitions (default: 1)
    * `:replication_factor` - Replication factor (default: from config)
    * `:retention_ms` - Retention time in milliseconds (optional)
    * `:retention_bytes` - Retention size in bytes (optional)
    * `:segment_ms` - Time before forcing a new segment (optional)
    * `:segment_bytes` - Size before forcing a new segment (optional)

  ## Examples

      Samsa.create_topic("events", partitions: 3, replication_factor: 2)
  """
  @spec create_topic(topic(), keyword()) :: :ok | {:error, term()}
  def create_topic(topic, opts \\ []) do
    Topic.create(topic, opts)
  end

  @doc """
  Deletes a topic and all its data.

  ## Examples

      Samsa.delete_topic("old_events")
  """
  @spec delete_topic(topic()) :: :ok | {:error, term()}
  def delete_topic(topic) do
    Topic.delete(topic)
  end

  @doc """
  Lists all topics in the cluster.

  ## Examples

      Samsa.list_topics()
      # => ["events", "logs", "metrics"]
  """
  @spec list_topics() :: [topic()]
  def list_topics do
    Topic.list()
  end

  @doc """
  Gets metadata for a topic.

  ## Examples

      Samsa.topic_metadata("events")
      # => %{partitions: 3, replication_factor: 2, ...}
  """
  @spec topic_metadata(topic()) :: {:ok, map()} | {:error, term()}
  def topic_metadata(topic) do
    Topic.metadata(topic)
  end

  @doc """
  Gets the current offset for a partition (the next offset to be written).

  ## Examples

      {:ok, offset} = Samsa.get_offset("events", partition: 0)
  """
  @spec get_offset(topic(), keyword()) :: {:ok, offset()} | {:error, term()}
  def get_offset(topic, opts) do
    partition = Keyword.fetch!(opts, :partition)
    Topic.Partition.get_offset(topic, partition)
  end

  @doc """
  Gets cluster information and health status.

  ## Examples

      Samsa.cluster_info()
      # => %{nodes: [...], leader: :"samsa@node1", ...}
  """
  @spec cluster_info() :: map()
  def cluster_info do
    Samsa.Cluster.Coordinator.info()
  end
end
