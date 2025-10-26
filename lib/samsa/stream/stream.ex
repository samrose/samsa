defmodule Samsa.Stream do
  @moduledoc """
  Stream processing DSL for Samsa.

  Provides a fluent API for building stream processing pipelines.
  """

  defstruct [:source_topic, :operations, :sink_topic]

  alias Samsa.Consumer
  alias Samsa.Producer

  @type t :: %__MODULE__{
          source_topic: String.t(),
          operations: [operation()],
          sink_topic: String.t() | nil
        }

  @type operation ::
          {:filter, function()}
          | {:map, function()}
          | {:flat_map, function()}
          | {:group_by, function(), keyword()}
          | {:aggregate, function()}

  @doc """
  Creates a new stream from a topic.
  """
  @spec new(String.t()) :: t()
  def new(source_topic) do
    %__MODULE__{
      source_topic: source_topic,
      operations: [],
      sink_topic: nil
    }
  end

  @doc """
  Filters messages based on a predicate.
  """
  @spec filter(t(), function()) :: t()
  def filter(%__MODULE__{} = stream, predicate) when is_function(predicate, 1) do
    add_operation(stream, {:filter, predicate})
  end

  @doc """
  Maps messages using a transformation function.
  """
  @spec map(t(), function()) :: t()
  def map(%__MODULE__{} = stream, mapper) when is_function(mapper, 1) do
    add_operation(stream, {:map, mapper})
  end

  @doc """
  Flat maps messages (maps and flattens).
  """
  @spec flat_map(t(), function()) :: t()
  def flat_map(%__MODULE__{} = stream, mapper) when is_function(mapper, 1) do
    add_operation(stream, {:flat_map, mapper})
  end

  @doc """
  Groups messages by a key function with optional windowing.
  """
  @spec group_by(t(), function(), keyword()) :: t()
  def group_by(%__MODULE__{} = stream, key_fn, opts \\ []) when is_function(key_fn, 1) do
    add_operation(stream, {:group_by, key_fn, opts})
  end

  @doc """
  Aggregates messages using an accumulator function.
  """
  @spec aggregate(t(), function()) :: t()
  def aggregate(%__MODULE__{} = stream, aggregator) when is_function(aggregator, 2) do
    add_operation(stream, {:aggregate, aggregator})
  end

  @doc """
  Sends the processed messages to a destination topic.
  """
  @spec to_topic(t(), String.t()) :: t()
  def to_topic(%__MODULE__{} = stream, topic) do
    %{stream | sink_topic: topic}
  end

  @doc """
  Starts the stream processing pipeline.
  """
  @spec start(t()) :: {:ok, pid()} | {:error, term()}
  def start(%__MODULE__{} = stream) do
    Samsa.Stream.Processor.start_link(stream)
  end

  # Private Functions

  defp add_operation(stream, operation) do
    %{stream | operations: stream.operations ++ [operation]}
  end
end
