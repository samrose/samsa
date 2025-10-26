defmodule Samsa.Storage.Log do
  @moduledoc """
  Manages append-only log segments with sequential writes.

  The log is composed of multiple segments, each containing:
  - A .log file with the actual messages
  - A .index file for quick offset lookups
  - A .timeindex file for time-based lookups
  """

  use GenServer
  require Logger

  alias Samsa.Message
  alias Samsa.Storage.Index

  @type t :: %__MODULE__{
          topic: String.t(),
          partition: non_neg_integer(),
          base_dir: Path.t(),
          segments: [segment()],
          active_segment: segment() | nil,
          config: map()
        }

  @type segment :: %{
          base_offset: non_neg_integer(),
          log_file: File.io_device(),
          log_path: Path.t(),
          index: Index.t(),
          size: non_neg_integer(),
          created_at: integer()
        }

  defstruct [:topic, :partition, :base_dir, :segments, :active_segment, :config]

  # Client API

  @doc """
  Starts a log process for a specific topic-partition.
  """
  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: via_tuple(opts[:topic], opts[:partition]))
  end

  @doc """
  Appends a message to the log.
  """
  def append(topic, partition, %Message{} = message) do
    GenServer.call(via_tuple(topic, partition), {:append, message})
  end

  @doc """
  Appends multiple messages to the log.
  """
  def append_batch(topic, partition, messages) when is_list(messages) do
    GenServer.call(via_tuple(topic, partition), {:append_batch, messages})
  end

  @doc """
  Reads messages starting from the given offset.
  """
  def read(topic, partition, start_offset, max_bytes \\ 1_048_576) do
    GenServer.call(via_tuple(topic, partition), {:read, start_offset, max_bytes})
  end

  @doc """
  Gets the current high water mark (next offset to be written).
  """
  def get_high_water_mark(topic, partition) do
    GenServer.call(via_tuple(topic, partition), :get_high_water_mark)
  end

  @doc """
  Forces the current segment to roll over to a new one.
  """
  def roll_segment(topic, partition) do
    GenServer.call(via_tuple(topic, partition), :roll_segment)
  end

  @doc """
  Flushes the active segment to disk.
  """
  def flush(topic, partition) do
    GenServer.call(via_tuple(topic, partition), :flush)
  end

  # Server Callbacks

  @impl true
  def init(opts) do
    topic = Keyword.fetch!(opts, :topic)
    partition = Keyword.fetch!(opts, :partition)
    base_dir = Keyword.get(opts, :base_dir, default_data_dir())

    config = %{
      segment_bytes: Keyword.get(opts, :segment_bytes, 1_073_741_824),
      segment_ms: Keyword.get(opts, :segment_ms, :timer.hours(24)),
      flush_messages: Keyword.get(opts, :flush_messages, 10_000),
      flush_ms: Keyword.get(opts, :flush_ms, :timer.seconds(10))
    }

    partition_dir = Path.join([base_dir, topic, "#{partition}"])
    File.mkdir_p!(partition_dir)

    state = %__MODULE__{
      topic: topic,
      partition: partition,
      base_dir: partition_dir,
      segments: [],
      active_segment: nil,
      config: config
    }

    # Load existing segments or create new one
    state = load_segments(state)

    # Schedule periodic flush
    schedule_flush(config.flush_ms)

    {:ok, state}
  end

  @impl true
  def handle_call({:append, message}, _from, state) do
    case do_append(state, message) do
      {:ok, new_state, offset} ->
        {:reply, {:ok, offset}, new_state}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  @impl true
  def handle_call({:append_batch, messages}, _from, state) do
    case do_append_batch(state, messages) do
      {:ok, new_state, offsets} ->
        {:reply, {:ok, offsets}, new_state}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  @impl true
  def handle_call({:read, start_offset, max_bytes}, _from, state) do
    result = do_read(state, start_offset, max_bytes)
    {:reply, result, state}
  end

  @impl true
  def handle_call(:get_high_water_mark, _from, state) do
    hwm =
      if state.active_segment do
        state.active_segment.base_offset + Index.size(state.active_segment.index)
      else
        0
      end

    {:reply, {:ok, hwm}, state}
  end

  @impl true
  def handle_call(:roll_segment, _from, state) do
    case roll_segment(state) do
      {:ok, new_state} -> {:reply, :ok, new_state}
      {:error, reason} -> {:reply, {:error, reason}, state}
    end
  end

  @impl true
  def handle_call(:flush, _from, state) do
    new_state = do_flush(state)
    {:reply, :ok, new_state}
  end

  @impl true
  def handle_info(:flush, state) do
    new_state = do_flush(state)
    schedule_flush(state.config.flush_ms)
    {:noreply, new_state}
  end

  @impl true
  def handle_info(:check_segment_rotation, state) do
    new_state = check_and_rotate_segment(state)
    schedule_segment_check(state.config.segment_ms)
    {:noreply, new_state}
  end

  @impl true
  def terminate(_reason, state) do
    # Close active segment
    if state.active_segment do
      close_segment(state.active_segment)
    end

    # Close all other segments
    Enum.each(state.segments, &close_segment/1)

    :ok
  end

  # Private Functions

  defp via_tuple(topic, partition) do
    {:via, Registry, {Samsa.Storage.Registry, {topic, partition}}}
  end

  defp default_data_dir do
    Application.get_env(:samsa, :data_dir, "./samsa_data")
  end

  defp load_segments(state) do
    # Find all .log files in the partition directory
    log_files =
      state.base_dir
      |> Path.join("*.log")
      |> Path.wildcard()
      |> Enum.sort()

    if Enum.empty?(log_files) do
      # No existing segments, create initial one
      case create_segment(state, 0) do
        {:ok, segment} ->
          %{state | active_segment: segment, segments: []}

        {:error, reason} ->
          Logger.error("Failed to create initial segment: #{inspect(reason)}")
          state
      end
    else
      # Load existing segments
      segments =
        log_files
        |> Enum.map(&load_segment(state, &1))
        |> Enum.reject(&is_nil/1)
        |> Enum.sort_by(& &1.base_offset)

      # Last segment becomes active
      {active, inactive} = List.pop_at(segments, -1)
      %{state | active_segment: active, segments: inactive}
    end
  end

  defp load_segment(state, log_path) do
    base_offset = parse_offset_from_filename(log_path)
    index_path = String.replace(log_path, ".log", ".index")

    with {:ok, log_file} <- File.open(log_path, [:read, :write, :binary]),
         {:ok, index} <- Index.open(index_path) do
      stat = File.stat!(log_path)

      %{
        base_offset: base_offset,
        log_file: log_file,
        log_path: log_path,
        index: index,
        size: stat.size,
        created_at: stat.ctime |> elem(0)
      }
    else
      error ->
        Logger.error("Failed to load segment #{log_path}: #{inspect(error)}")
        nil
    end
  end

  defp create_segment(state, base_offset) do
    log_path = Path.join(state.base_dir, "#{String.pad_leading("#{base_offset}", 20, "0")}.log")
    index_path = String.replace(log_path, ".log", ".index")

    with {:ok, log_file} <- File.open(log_path, [:read, :write, :binary]),
         {:ok, index} <- Index.create(index_path) do
      segment = %{
        base_offset: base_offset,
        log_file: log_file,
        log_path: log_path,
        index: index,
        size: 0,
        created_at: System.system_time(:second)
      }

      {:ok, segment}
    end
  end

  defp do_append(state, message) do
    if state.active_segment == nil do
      {:error, :no_active_segment}
    else
      offset = state.active_segment.base_offset + Index.size(state.active_segment.index)
      message_with_offset = %{message | offset: offset, partition: state.partition, topic: state.topic}
      encoded = Message.encode(message_with_offset)

      # Get current position in log
      position = state.active_segment.size

      # Write to log file
      case IO.binwrite(state.active_segment.log_file, encoded) do
        :ok ->
          # Update index
          Index.append(state.active_segment.index, offset, position)

          # Update segment size
          new_segment = %{
            state.active_segment
            | size: state.active_segment.size + byte_size(encoded)
          }

          new_state = %{state | active_segment: new_segment}

          # Check if we need to rotate
          new_state = maybe_rotate_segment(new_state)

          {:ok, new_state, offset}

        {:error, reason} ->
          {:error, reason}
      end
    end
  end

  defp do_append_batch(state, messages) do
    Enum.reduce_while(messages, {:ok, state, []}, fn message, {:ok, acc_state, offsets} ->
      case do_append(acc_state, message) do
        {:ok, new_state, offset} ->
          {:cont, {:ok, new_state, [offset | offsets]}}

        {:error, reason} ->
          {:halt, {:error, reason}}
      end
    end)
    |> case do
      {:ok, final_state, offsets} -> {:ok, final_state, Enum.reverse(offsets)}
      error -> error
    end
  end

  defp do_read(state, start_offset, max_bytes) do
    # Find the segment containing start_offset
    segment = find_segment_for_offset(state, start_offset)

    if segment == nil do
      {:error, :offset_out_of_range}
    else
      read_from_segment(segment, start_offset, max_bytes)
    end
  end

  defp find_segment_for_offset(state, offset) do
    # Check active segment first
    if state.active_segment && offset >= state.active_segment.base_offset do
      state.active_segment
    else
      # Search in inactive segments
      Enum.find(state.segments, fn seg ->
        offset >= seg.base_offset &&
          offset < seg.base_offset + Index.size(seg.index)
      end)
    end
  end

  defp read_from_segment(segment, start_offset, max_bytes) do
    relative_offset = start_offset - segment.base_offset

    case Index.lookup(segment.index, relative_offset) do
      {:ok, position} ->
        # Seek to position and read
        :file.position(segment.log_file, position)
        read_messages_from_position(segment.log_file, max_bytes, start_offset)

      {:error, :not_found} ->
        {:error, :offset_not_found}
    end
  end

  defp read_messages_from_position(file, max_bytes, start_offset) do
    read_messages_loop(file, max_bytes, 0, [], start_offset)
  end

  defp read_messages_loop(file, max_bytes, bytes_read, acc, current_offset) when bytes_read < max_bytes do
    case IO.binread(file, 4) do
      <<crc::32>> ->
        # Read the rest of the message header to determine full size
        # This is a simplified version - in production, you'd need to parse the full format
        case IO.binread(file, max_bytes - bytes_read - 4) do
          data when is_binary(data) ->
            full_message = <<crc::32, data::binary>>

            case Message.decode(full_message,
                   offset: current_offset,
                   partition: 0,
                   topic: "unknown"
                 ) do
              {:ok, message} ->
                new_bytes = bytes_read + byte_size(full_message)
                read_messages_loop(file, max_bytes, new_bytes, [message | acc], current_offset + 1)

              {:error, _} ->
                {:ok, Enum.reverse(acc)}
            end

          :eof ->
            {:ok, Enum.reverse(acc)}

          {:error, reason} ->
            {:error, reason}
        end

      :eof ->
        {:ok, Enum.reverse(acc)}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp read_messages_loop(_file, _max_bytes, _bytes_read, acc, _current_offset) do
    {:ok, Enum.reverse(acc)}
  end

  defp maybe_rotate_segment(state) do
    should_rotate =
      state.active_segment.size >= state.config.segment_bytes ||
        (System.system_time(:second) - state.active_segment.created_at) * 1000 >=
          state.config.segment_ms

    if should_rotate do
      case roll_segment(state) do
        {:ok, new_state} -> new_state
        {:error, _} -> state
      end
    else
      state
    end
  end

  defp roll_segment(state) do
    if state.active_segment do
      # Close current active segment
      close_segment(state.active_segment)

      # Calculate new base offset
      new_base_offset =
        state.active_segment.base_offset + Index.size(state.active_segment.index)

      # Create new segment
      case create_segment(state, new_base_offset) do
        {:ok, new_segment} ->
          new_state = %{
            state
            | active_segment: new_segment,
              segments: state.segments ++ [state.active_segment]
          }

          {:ok, new_state}

        error ->
          error
      end
    else
      {:error, :no_active_segment}
    end
  end

  defp do_flush(state) do
    if state.active_segment do
      :file.sync(state.active_segment.log_file)
      Index.flush(state.active_segment.index)
    end

    state
  end

  defp check_and_rotate_segment(state) do
    maybe_rotate_segment(state)
  end

  defp close_segment(segment) do
    File.close(segment.log_file)
    Index.close(segment.index)
  end

  defp parse_offset_from_filename(path) do
    path
    |> Path.basename(".log")
    |> String.to_integer()
  end

  defp schedule_flush(ms) do
    Process.send_after(self(), :flush, ms)
  end

  defp schedule_segment_check(ms) do
    Process.send_after(self(), :check_segment_rotation, ms)
  end
end
