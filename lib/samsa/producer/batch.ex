defmodule Samsa.Producer.Batch do
  @moduledoc """
  Handles message batching for producers to improve throughput.

  Batches messages together before sending to reduce network overhead
  and improve overall throughput.
  """

  use GenServer
  require Logger

  alias Samsa.Message

  defstruct [
    :topic,
    :partition,
    :messages,
    :batch_size,
    :linger_ms,
    :timer_ref,
    :pending_callbacks
  ]

  # Client API

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts)
  end

  @doc """
  Adds a message to the batch.
  """
  def add_message(batch, %Message{} = message, callback \\ nil) do
    GenServer.call(batch, {:add_message, message, callback})
  end

  @doc """
  Flushes the current batch immediately.
  """
  def flush(batch) do
    GenServer.call(batch, :flush)
  end

  # Server Callbacks

  @impl true
  def init(opts) do
    state = %__MODULE__{
      topic: Keyword.fetch!(opts, :topic),
      partition: Keyword.fetch!(opts, :partition),
      messages: [],
      batch_size: Keyword.get(opts, :batch_size, 1000),
      linger_ms: Keyword.get(opts, :linger_ms, 100),
      timer_ref: nil,
      pending_callbacks: []
    }

    {:ok, state}
  end

  @impl true
  def handle_call({:add_message, message, callback}, _from, state) do
    new_messages = [message | state.messages]
    new_callbacks = if callback, do: [callback | state.pending_callbacks], else: state.pending_callbacks

    new_state = %{state | messages: new_messages, pending_callbacks: new_callbacks}

    # Check if we should flush
    if length(new_messages) >= state.batch_size do
      flush_state = do_flush(new_state)
      {:reply, :ok, flush_state}
    else
      # Start or reset linger timer
      new_state = schedule_flush(new_state)
      {:reply, :ok, new_state}
    end
  end

  @impl true
  def handle_call(:flush, _from, state) do
    new_state = do_flush(state)
    {:reply, :ok, new_state}
  end

  @impl true
  def handle_info(:flush_timeout, state) do
    new_state = do_flush(state)
    {:noreply, new_state}
  end

  # Private Functions

  defp do_flush(%{messages: []} = state), do: state

  defp do_flush(state) do
    # Reverse to get original order
    messages = Enum.reverse(state.messages)

    # Send batch to partition
    result = Samsa.Topic.Partition.append_batch(state.topic, state.partition, messages)

    # Notify callbacks
    Enum.each(state.pending_callbacks, fn callback ->
      callback.(result)
    end)

    # Cancel timer if it exists
    if state.timer_ref do
      Process.cancel_timer(state.timer_ref)
    end

    # Reset state
    %{state | messages: [], pending_callbacks: [], timer_ref: nil}
  end

  defp schedule_flush(state) do
    # Cancel existing timer
    if state.timer_ref do
      Process.cancel_timer(state.timer_ref)
    end

    # Start new timer
    timer_ref = Process.send_after(self(), :flush_timeout, state.linger_ms)
    %{state | timer_ref: timer_ref}
  end
end
