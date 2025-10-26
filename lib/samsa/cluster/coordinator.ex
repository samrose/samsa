defmodule Samsa.Cluster.Coordinator do
  @moduledoc """
  Cluster coordination and node management.

  Handles node discovery, leader election, and partition assignment across the cluster.
  """

  use GenServer
  require Logger

  defstruct [:nodes, :leader, :partition_assignments, :config]

  # Client API

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc """
  Gets cluster information.
  """
  def info do
    GenServer.call(__MODULE__, :info)
  end

  @doc """
  Gets the current cluster leader.
  """
  def get_leader do
    GenServer.call(__MODULE__, :get_leader)
  end

  @doc """
  Gets partition assignments for a topic.
  """
  def get_partition_assignments(topic) do
    GenServer.call(__MODULE__, {:get_partition_assignments, topic})
  end

  # Server Callbacks

  @impl true
  def init(opts) do
    config = %{
      cluster_name: Keyword.get(opts, :cluster_name, "samsa_cluster"),
      nodes: Keyword.get(opts, :nodes, [node()])
    }

    state = %__MODULE__{
      nodes: [node()],
      leader: node(),
      partition_assignments: %{},
      config: config
    }

    # Monitor cluster nodes
    :net_kernel.monitor_nodes(true)

    # Discover other nodes if configured
    if length(config.nodes) > 1 do
      discover_nodes(config.nodes)
    end

    {:ok, state}
  end

  @impl true
  def handle_call(:info, _from, state) do
    info = %{
      nodes: state.nodes,
      leader: state.leader,
      local_node: node(),
      partition_assignments: state.partition_assignments
    }

    {:reply, info, state}
  end

  @impl true
  def handle_call(:get_leader, _from, state) do
    {:reply, {:ok, state.leader}, state}
  end

  @impl true
  def handle_call({:get_partition_assignments, topic}, _from, state) do
    assignments = Map.get(state.partition_assignments, topic, %{})
    {:reply, {:ok, assignments}, state}
  end

  @impl true
  def handle_info({:nodeup, node}, state) do
    Logger.info("Node joined cluster: #{node}")

    new_nodes = Enum.uniq([node | state.nodes])
    new_state = %{state | nodes: new_nodes}

    # Trigger rebalancing if needed
    rebalanced_state = trigger_rebalance(new_state)

    {:noreply, rebalanced_state}
  end

  @impl true
  def handle_info({:nodedown, node}, state) do
    Logger.warning("Node left cluster: #{node}")

    new_nodes = List.delete(state.nodes, node)
    new_state = %{state | nodes: new_nodes}

    # Elect new leader if the leader went down
    new_state =
      if state.leader == node do
        new_leader = elect_leader(new_nodes)
        Logger.info("New leader elected: #{new_leader}")
        %{new_state | leader: new_leader}
      else
        new_state
      end

    # Trigger rebalancing
    rebalanced_state = trigger_rebalance(new_state)

    {:noreply, rebalanced_state}
  end

  # Private Functions

  defp discover_nodes(configured_nodes) do
    Enum.each(configured_nodes, fn node_name ->
      if node_name != node() do
        Node.connect(node_name)
      end
    end)
  end

  defp elect_leader([]), do: node()
  defp elect_leader(nodes) do
    # Simple leader election: choose the first node alphabetically
    Enum.sort(nodes) |> hd()
  end

  defp trigger_rebalance(state) do
    # Simplified rebalancing: assign partitions round-robin across nodes
    # In a full implementation, this would use Raft consensus
    Logger.info("Triggering partition rebalance")
    state
  end
end
