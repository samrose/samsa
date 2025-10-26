defmodule Samsa.Application do
  @moduledoc """
  The Samsa Application module.

  Starts all necessary supervisors and services for the Samsa streaming platform.
  """

  use Application

  require Logger

  @impl true
  def start(_type, _args) do
    Logger.info("Starting Samsa...")

    # Setup telemetry
    :ok = Samsa.Admin.Metrics.setup()

    children = [
      # Registries
      {Registry, keys: :unique, name: Samsa.Storage.Registry},
      {Registry, keys: :unique, name: Samsa.Topic.PartitionRegistry},

      # Core services
      Samsa.Topic.Registry,
      Samsa.Consumer.OffsetManager,
      Samsa.Cluster.Coordinator,

      # Dynamic supervisors
      {DynamicSupervisor, strategy: :one_for_one, name: Samsa.Topic.PartitionSupervisor},

      # Protocol server (Kafka compatibility)
      {Samsa.Protocol.Server, []},
    ]

    opts = [strategy: :one_for_one, name: Samsa.Supervisor]

    case Supervisor.start_link(children, opts) do
      {:ok, pid} ->
        Logger.info("Samsa started successfully")
        {:ok, pid}

      {:error, reason} ->
        Logger.error("Failed to start Samsa: #{inspect(reason)}")
        {:error, reason}
    end
  end

  @impl true
  def stop(_state) do
    Logger.info("Stopping Samsa...")
    :ok
  end
end
