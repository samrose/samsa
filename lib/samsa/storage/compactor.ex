defmodule Samsa.Storage.Compactor do
  @moduledoc """
  Handles log compaction for maintaining the latest state of keyed messages.

  Log compaction retains at least the last known value for each message key
  within a log partition. This is useful for maintaining state-based topics
  where you only care about the current state, not the full history.
  """

  require Logger
  alias Samsa.Message

  @type segment :: map()

  @doc """
  Compacts a list of segments, keeping only the latest message for each key.

  Returns the list of new compacted segments.
  """
  @spec compact_segments([segment()], String.t()) ::
          {:ok, [segment()]} | {:error, term()}
  def compact_segments(segments, partition_dir) do
    Logger.info("Starting compaction for #{length(segments)} segments")

    # Build a map of key -> latest message
    key_map = build_key_map(segments)

    # Write out new compacted segments
    write_compacted_segments(key_map, partition_dir)
  end

  @doc """
  Checks if segments are eligible for compaction.

  Segments are eligible if:
  - They are not the active segment
  - They contain a significant number of duplicate keys
  - They haven't been compacted recently
  """
  @spec should_compact?([segment()], map()) :: boolean()
  def should_compact?(segments, config) do
    min_cleanable_ratio = Map.get(config, :min_cleanable_ratio, 0.5)
    min_compaction_lag_ms = Map.get(config, :min_compaction_lag_ms, :timer.hours(24))

    segments
    |> Enum.filter(&is_old_enough?(&1, min_compaction_lag_ms))
    |> calculate_duplicate_ratio()
    |> then(fn ratio -> ratio >= min_cleanable_ratio end)
  end

  # Private Functions

  defp build_key_map(segments) do
    segments
    |> Enum.flat_map(&read_all_messages/1)
    |> Enum.reduce(%{}, fn message, acc ->
      if message.key do
        # Keep the message with the highest offset for each key
        Map.update(acc, message.key, message, fn existing ->
          if message.offset > existing.offset do
            message
          else
            existing
          end
        end)
      else
        # Messages without keys are not compacted
        acc
      end
    end)
  end

  defp read_all_messages(segment) do
    case File.read(segment.log_path) do
      {:ok, data} ->
        parse_messages(data, segment.topic, segment.partition, [])

      {:error, reason} ->
        Logger.error("Failed to read segment #{segment.log_path}: #{inspect(reason)}")
        []
    end
  end

  defp parse_messages(<<>>, _topic, _partition, acc), do: Enum.reverse(acc)

  defp parse_messages(data, topic, partition, acc) do
    case Message.decode(data, topic: topic, partition: partition) do
      {:ok, message} ->
        # Calculate remaining data by finding the size of the decoded message
        message_size = byte_size(Message.encode(message))
        remaining = binary_part(data, message_size, byte_size(data) - message_size)
        parse_messages(remaining, topic, partition, [message | acc])

      {:error, _reason} ->
        # Stop parsing on error
        Enum.reverse(acc)
    end
  end

  defp write_compacted_segments(key_map, partition_dir) do
    # Group messages by approximate segment size
    segment_size = 1_073_741_824  # 1GB

    messages =
      key_map
      |> Map.values()
      |> Enum.sort_by(& &1.offset)

    # Split into segments
    segments = split_into_segments(messages, segment_size)

    # Write each segment
    segment_paths =
      Enum.map(segments, fn {base_offset, segment_messages} ->
        write_segment(partition_dir, base_offset, segment_messages)
      end)

    {:ok, segment_paths}
  end

  defp split_into_segments(messages, max_size) do
    messages
    |> Enum.reduce({[], [], 0, nil}, fn message, {segments, current, size, base_offset} ->
      encoded = Message.encode(message)
      message_size = byte_size(encoded)
      new_base = base_offset || message.offset

      if size + message_size > max_size and not Enum.empty?(current) do
        # Start new segment
        {[{new_base, Enum.reverse(current)} | segments], [message], message_size, message.offset}
      else
        # Add to current segment
        {segments, [message | current], size + message_size, new_base}
      end
    end)
    |> then(fn {segments, current, _size, base_offset} ->
      if Enum.empty?(current) do
        Enum.reverse(segments)
      else
        Enum.reverse([{base_offset, Enum.reverse(current)} | segments])
      end
    end)
  end

  defp write_segment(partition_dir, base_offset, messages) do
    log_path =
      Path.join(
        partition_dir,
        "#{String.pad_leading("#{base_offset}", 20, "0")}.log.compacted"
      )

    index_path = String.replace(log_path, ".log.compacted", ".index")

    # Write log file
    {:ok, log_file} = File.open(log_path, [:write, :binary])

    {_final_offset, _final_position} =
      Enum.reduce(messages, {base_offset, 0}, fn message, {offset, position} ->
        encoded = Message.encode(%{message | offset: offset})
        IO.binwrite(log_file, encoded)
        {offset + 1, position + byte_size(encoded)}
      end)

    File.close(log_file)

    # Write index file
    {:ok, index_file} = File.open(index_path, [:write, :binary])

    Enum.reduce(messages, {base_offset, 0}, fn _message, {offset, position} ->
      relative_offset = offset - base_offset
      IO.binwrite(index_file, <<relative_offset::32, position::64>>)

      message_size =
        messages
        |> Enum.at(offset - base_offset)
        |> Message.encode()
        |> byte_size()

      {offset + 1, position + message_size}
    end)

    File.close(index_file)

    %{log_path: log_path, index_path: index_path, base_offset: base_offset}
  end

  defp is_old_enough?(segment, min_lag_ms) do
    age_ms = (System.system_time(:second) - segment.created_at) * 1000
    age_ms >= min_lag_ms
  end

  defp calculate_duplicate_ratio([]), do: 0.0

  defp calculate_duplicate_ratio(segments) do
    total_messages =
      Enum.reduce(segments, 0, fn segment, acc ->
        acc + count_messages(segment)
      end)

    unique_keys =
      segments
      |> Enum.flat_map(&read_all_messages/1)
      |> Enum.map(& &1.key)
      |> Enum.reject(&is_nil/1)
      |> Enum.uniq()
      |> length()

    if total_messages > 0 do
      1.0 - unique_keys / total_messages
    else
      0.0
    end
  end

  defp count_messages(segment) do
    segment
    |> read_all_messages()
    |> length()
  end
end
