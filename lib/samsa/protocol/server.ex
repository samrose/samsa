defmodule Samsa.Protocol.Server do
  @moduledoc """
  TCP server for Kafka protocol compatibility.

  Listens for Kafka wire protocol connections and translates them to
  Samsa's native API.
  """

  use GenServer
  require Logger

  @default_port 9092

  defstruct [:port, :listener]

  # Client API

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  # Server Callbacks

  @impl true
  def init(opts) do
    port = Keyword.get(opts, :port, default_port())

    Logger.info("Starting Kafka protocol server on port #{port}")

    case :ranch.start_listener(
           :samsa_kafka_protocol,
           :ranch_tcp,
           %{socket_opts: [{:port, port}]},
           Samsa.Protocol.Handler,
           []
         ) do
      {:ok, listener_pid} ->
        state = %__MODULE__{
          port: port,
          listener: listener_pid
        }

        Logger.info("Kafka protocol server started successfully on port #{port}")
        {:ok, state}

      {:error, reason} ->
        Logger.error("Failed to start Kafka protocol server: #{inspect(reason)}")
        {:stop, reason}
    end
  end

  @impl true
  def terminate(_reason, state) do
    if state.listener do
      :ranch.stop_listener(:samsa_kafka_protocol)
    end

    :ok
  end

  # Private Functions

  defp default_port do
    Application.get_env(:samsa, :kafka_port, @default_port)
  end
end
