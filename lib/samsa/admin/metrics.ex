defmodule Samsa.Admin.Metrics do
  @moduledoc """
  Telemetry and metrics collection for Samsa.

  Emits telemetry events for monitoring and observability.
  """

  require Logger

  @doc """
  Sets up telemetry handlers for Samsa metrics.
  """
  def setup do
    events = [
      [:samsa, :producer, :produce],
      [:samsa, :consumer, :consume],
      [:samsa, :storage, :write],
      [:samsa, :storage, :read]
    ]

    :telemetry.attach_many(
      "samsa-metrics-handler",
      events,
      &handle_event/4,
      nil
    )
  end

  @doc """
  Emits a produce event.
  """
  def emit_produce(topic, partition, size, metadata \\ %{}) do
    :telemetry.execute(
      [:samsa, :producer, :produce],
      %{size: size, count: 1},
      Map.merge(%{topic: topic, partition: partition}, metadata)
    )
  end

  @doc """
  Emits a consume event.
  """
  def emit_consume(topic, partition, size, metadata \\ %{}) do
    :telemetry.execute(
      [:samsa, :consumer, :consume],
      %{size: size, count: 1},
      Map.merge(%{topic: topic, partition: partition}, metadata)
    )
  end

  @doc """
  Emits a storage write event.
  """
  def emit_storage_write(topic, partition, size, metadata \\ %{}) do
    :telemetry.execute(
      [:samsa, :storage, :write],
      %{size: size, count: 1},
      Map.merge(%{topic: topic, partition: partition}, metadata)
    )
  end

  @doc """
  Emits a storage read event.
  """
  def emit_storage_read(topic, partition, size, metadata \\ %{}) do
    :telemetry.execute(
      [:samsa, :storage, :read],
      %{size: size, count: 1},
      Map.merge(%{topic: topic, partition: partition}, metadata)
    )
  end

  # Telemetry handler

  defp handle_event(event_name, measurements, metadata, _config) do
    Logger.debug(
      "Telemetry event: #{inspect(event_name)} " <>
        "measurements=#{inspect(measurements)} metadata=#{inspect(metadata)}"
    )
  end

  @doc """
  Gets current metrics snapshot.
  """
  def snapshot do
    %{
      timestamp: System.system_time(:millisecond),
      vm: vm_metrics(),
      samsa: samsa_metrics()
    }
  end

  defp vm_metrics do
    %{
      process_count: :erlang.system_info(:process_count),
      run_queue: :erlang.statistics(:run_queue),
      memory: :erlang.memory() |> Enum.into(%{})
    }
  end

  defp samsa_metrics do
    %{
      topics: length(Samsa.Topic.list()),
      # Additional metrics would be collected here
    }
  end
end
