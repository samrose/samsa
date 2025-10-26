defmodule Samsa.Storage.Index do
  @moduledoc """
  Offset index for quick lookups in log segments.

  The index maps logical offsets to physical positions in the log file.
  Index entries are fixed-size (12 bytes):
  - Relative offset (4 bytes)
  - Physical position (8 bytes)
  """

  @type t :: %__MODULE__{
          path: Path.t(),
          file: File.io_device() | nil,
          entries: [{non_neg_integer(), non_neg_integer()}],
          base_offset: non_neg_integer()
        }

  defstruct [:path, :file, :entries, :base_offset]

  @entry_size 12

  # API

  @doc """
  Creates a new index file.
  """
  @spec create(Path.t()) :: {:ok, t()} | {:error, term()}
  def create(path) do
    base_offset = parse_base_offset(path)

    case File.open(path, [:read, :write, :binary]) do
      {:ok, file} ->
        {:ok,
         %__MODULE__{
           path: path,
           file: file,
           entries: [],
           base_offset: base_offset
         }}

      error ->
        error
    end
  end

  @doc """
  Opens an existing index file.
  """
  @spec open(Path.t()) :: {:ok, t()} | {:error, term()}
  def open(path) do
    base_offset = parse_base_offset(path)

    case File.open(path, [:read, :write, :binary]) do
      {:ok, file} ->
        # Load all entries into memory
        entries = load_entries(file)

        {:ok,
         %__MODULE__{
           path: path,
           file: file,
           entries: entries,
           base_offset: base_offset
         }}

      {:error, :enoent} ->
        # File doesn't exist, create it
        create(path)

      error ->
        error
    end
  end

  @doc """
  Appends an entry to the index.

  The offset is relative to the base offset of the segment.
  """
  @spec append(t(), non_neg_integer(), non_neg_integer()) :: :ok
  def append(%__MODULE__{} = index, offset, position) do
    relative_offset = offset - index.base_offset
    entry = <<relative_offset::32, position::64>>

    IO.binwrite(index.file, entry)

    # Update in-memory entries
    updated_entries = index.entries ++ [{relative_offset, position}]
    %{index | entries: updated_entries}
  end

  @doc """
  Looks up a physical position for a given offset.

  Uses binary search on the in-memory entries for O(log n) lookup.
  """
  @spec lookup(t(), non_neg_integer()) :: {:ok, non_neg_integer()} | {:error, :not_found}
  def lookup(%__MODULE__{} = index, offset) do
    relative_offset = offset - index.base_offset

    case binary_search(index.entries, relative_offset) do
      {:ok, position} -> {:ok, position}
      :not_found -> {:error, :not_found}
    end
  end

  @doc """
  Gets the number of entries in the index.
  """
  @spec size(t()) :: non_neg_integer()
  def size(%__MODULE__{} = index) do
    length(index.entries)
  end

  @doc """
  Flushes the index to disk.
  """
  @spec flush(t()) :: :ok
  def flush(%__MODULE__{file: nil}), do: :ok

  def flush(%__MODULE__{} = index) do
    :file.sync(index.file)
  end

  @doc """
  Closes the index file.
  """
  @spec close(t()) :: :ok
  def close(%__MODULE__{file: nil}), do: :ok

  def close(%__MODULE__{} = index) do
    File.close(index.file)
  end

  @doc """
  Truncates the index to the given number of entries.
  """
  @spec truncate(t(), non_neg_integer()) :: {:ok, t()} | {:error, term()}
  def truncate(%__MODULE__{} = index, new_size) when new_size >= 0 do
    if new_size <= length(index.entries) do
      # Truncate file
      new_file_size = new_size * @entry_size
      :file.truncate(index.file)
      :file.position(index.file, new_file_size)

      # Rewrite entries
      new_entries = Enum.take(index.entries, new_size)

      :file.position(index.file, 0)

      Enum.each(new_entries, fn {offset, position} ->
        IO.binwrite(index.file, <<offset::32, position::64>>)
      end)

      :file.sync(index.file)

      {:ok, %{index | entries: new_entries}}
    else
      {:error, :invalid_size}
    end
  end

  # Private Functions

  defp load_entries(file) do
    :file.position(file, 0)
    read_all_entries(file, [])
  end

  defp read_all_entries(file, acc) do
    case IO.binread(file, @entry_size) do
      <<offset::32, position::64>> ->
        read_all_entries(file, [{offset, position} | acc])

      :eof ->
        Enum.reverse(acc)

      _ ->
        Enum.reverse(acc)
    end
  end

  defp binary_search([], _target), do: :not_found

  defp binary_search(entries, target) do
    binary_search_helper(entries, target, 0, length(entries) - 1)
  end

  defp binary_search_helper(_entries, _target, low, high) when low > high do
    :not_found
  end

  defp binary_search_helper(entries, target, low, high) do
    mid = div(low + high, 2)
    {offset, position} = Enum.at(entries, mid)

    cond do
      offset == target ->
        {:ok, position}

      offset < target ->
        # Check if this is the largest offset <= target
        if mid == length(entries) - 1 do
          {:ok, position}
        else
          {next_offset, _} = Enum.at(entries, mid + 1)

          if next_offset > target do
            {:ok, position}
          else
            binary_search_helper(entries, target, mid + 1, high)
          end
        end

      true ->
        binary_search_helper(entries, target, low, mid - 1)
    end
  end

  defp parse_base_offset(path) do
    path
    |> Path.basename()
    |> String.replace(~r/\.(log|index)$/, "")
    |> String.to_integer()
  end
end
