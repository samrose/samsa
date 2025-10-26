defmodule Samsa.Storage.IndexTest do
  use ExUnit.Case
  alias Samsa.Storage.Index

  setup do
    test_dir = "test_data/index_test_#{:erlang.unique_integer([:positive])}"
    File.mkdir_p!(test_dir)

    index_path = Path.join(test_dir, "00000000000000000000.index")

    on_exit(fn ->
      File.rm_rf(test_dir)
    end)

    {:ok, index_path: index_path, test_dir: test_dir}
  end

  describe "create/1 and append/3" do
    test "creates an index and appends entries", %{index_path: index_path} do
      {:ok, index} = Index.create(index_path)

      index = Index.append(index, 0, 0)
      index = Index.append(index, 1, 100)
      index = Index.append(index, 2, 250)

      assert Index.size(index) == 3
      Index.close(index)
    end
  end

  describe "lookup/2" do
    test "looks up offsets", %{index_path: index_path} do
      {:ok, index} = Index.create(index_path)

      index = Index.append(index, 0, 0)
      index = Index.append(index, 1, 100)
      index = Index.append(index, 2, 250)

      assert {:ok, 0} = Index.lookup(index, 0)
      assert {:ok, 100} = Index.lookup(index, 1)
      assert {:ok, 250} = Index.lookup(index, 2)

      Index.close(index)
    end

    test "returns closest offset for non-exact matches", %{index_path: index_path} do
      {:ok, index} = Index.create(index_path)

      index = Index.append(index, 0, 0)
      index = Index.append(index, 10, 1000)
      index = Index.append(index, 20, 2000)

      # Should return the offset <= requested offset
      assert {:ok, 1000} = Index.lookup(index, 15)

      Index.close(index)
    end
  end

  describe "persistence" do
    test "persists and reloads index", %{index_path: index_path} do
      # Create and populate index
      {:ok, index} = Index.create(index_path)
      index = Index.append(index, 0, 0)
      index = Index.append(index, 1, 100)
      Index.flush(index)
      Index.close(index)

      # Reopen and verify
      {:ok, reloaded} = Index.open(index_path)
      assert Index.size(reloaded) == 2
      assert {:ok, 0} = Index.lookup(reloaded, 0)
      assert {:ok, 100} = Index.lookup(reloaded, 1)

      Index.close(reloaded)
    end
  end
end
