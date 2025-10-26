defmodule Samsa.Storage.Retention do
  @moduledoc """
  Handles log retention policies - both time-based and size-based cleanup.

  Retention policies determine which log segments can be deleted to free up space.
  """

  require Logger

  @type retention_policy :: %{
          retention_ms: integer() | nil,
          retention_bytes: integer() | nil
        }

  @doc """
  Cleans up old segments based on retention policies.

  Returns the list of segments that were deleted.
  """
  @spec cleanup_segments([segment()], retention_policy()) :: {[segment()], [segment()]}
  def cleanup_segments(segments, policy) when is_list(segments) do
    segments_to_delete =
      segments
      |> apply_time_retention(policy.retention_ms)
      |> apply_size_retention(policy.retention_bytes)

    segments_to_keep = segments -- segments_to_delete

    # Delete the segments
    Enum.each(segments_to_delete, &delete_segment/1)

    {segments_to_keep, segments_to_delete}
  end

  @doc """
  Checks if a segment is eligible for deletion based on time.
  """
  @spec is_expired?(segment(), integer() | nil) :: boolean()
  def is_expired?(_segment, nil), do: false

  def is_expired?(segment, retention_ms) do
    age_ms = (System.system_time(:second) - segment.created_at) * 1000
    age_ms > retention_ms
  end

  @doc """
  Calculates the total size of all segments.
  """
  @spec total_size([segment()]) :: non_neg_integer()
  def total_size(segments) do
    Enum.reduce(segments, 0, fn seg, acc -> acc + seg.size end)
  end

  # Private Functions

  defp apply_time_retention(segments, nil), do: []

  defp apply_time_retention(segments, retention_ms) do
    current_time = System.system_time(:second)

    Enum.filter(segments, fn segment ->
      age_ms = (current_time - segment.created_at) * 1000
      age_ms > retention_ms
    end)
  end

  defp apply_size_retention(segments, nil), do: []

  defp apply_size_retention(segments, retention_bytes) do
    # Sort segments by age (oldest first)
    sorted_segments = Enum.sort_by(segments, & &1.created_at)

    # Calculate total size
    total = total_size(sorted_segments)

    if total > retention_bytes do
      # Need to delete some segments
      find_segments_to_delete(sorted_segments, total - retention_bytes, [])
    else
      []
    end
  end

  defp find_segments_to_delete([], _bytes_to_free, acc), do: Enum.reverse(acc)

  defp find_segments_to_delete(_segments, bytes_to_free, acc) when bytes_to_free <= 0 do
    Enum.reverse(acc)
  end

  defp find_segments_to_delete([segment | rest], bytes_to_free, acc) do
    find_segments_to_delete(rest, bytes_to_free - segment.size, [segment | acc])
  end

  defp delete_segment(segment) do
    Logger.info("Deleting segment: #{segment.log_path}")

    # Delete log file
    File.rm(segment.log_path)

    # Delete index file
    index_path = String.replace(segment.log_path, ".log", ".index")
    File.rm(index_path)

    # Delete timeindex file if it exists
    timeindex_path = String.replace(segment.log_path, ".log", ".timeindex")

    if File.exists?(timeindex_path) do
      File.rm(timeindex_path)
    end
  end

  @type segment :: %{
          base_offset: non_neg_integer(),
          log_path: Path.t(),
          size: non_neg_integer(),
          created_at: integer()
        }
end
