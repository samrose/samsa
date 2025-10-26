defmodule SamsaTest do
  use ExUnit.Case
  doctest Samsa

  setup do
    # Create a test topic
    topic = "test_topic_#{:erlang.unique_integer([:positive])}"
    :ok = Samsa.create_topic(topic, partitions: 3, replication_factor: 1)

    on_exit(fn ->
      # Cleanup
      Samsa.delete_topic(topic)
    end)

    {:ok, topic: topic}
  end

  describe "produce/2" do
    test "produces a message to a topic", %{topic: topic} do
      assert {:ok, offset} = Samsa.produce(topic, value: "hello world", key: "test")
      assert is_integer(offset)
      assert offset >= 0
    end

    test "produces a message without a key", %{topic: topic} do
      assert {:ok, offset} = Samsa.produce(topic, value: "hello")
      assert is_integer(offset)
    end
  end

  describe "produce_batch/2" do
    test "produces multiple messages", %{topic: topic} do
      messages = [
        %{key: "key1", value: "value1"},
        %{key: "key2", value: "value2"},
        %{key: "key3", value: "value3"}
      ]

      assert {:ok, offsets} = Samsa.produce_batch(topic, messages)
      assert length(offsets) == 3
      assert Enum.all?(offsets, &is_integer/1)
    end
  end

  describe "fetch/2" do
    test "fetches messages from a partition", %{topic: topic} do
      # Produce some messages
      {:ok, _} = Samsa.produce(topic, value: "message1", key: "key1", partition: 0)
      {:ok, _} = Samsa.produce(topic, value: "message2", key: "key2", partition: 0)

      # Fetch messages
      assert {:ok, messages} = Samsa.fetch(topic, partition: 0, offset: 0)
      assert is_list(messages)
      assert length(messages) >= 2
    end
  end

  describe "topic management" do
    test "creates and lists topics" do
      topic = "new_topic_#{:erlang.unique_integer([:positive])}"

      assert :ok = Samsa.create_topic(topic, partitions: 2)
      assert topic in Samsa.list_topics()

      Samsa.delete_topic(topic)
    end

    test "gets topic metadata", %{topic: topic} do
      assert {:ok, metadata} = Samsa.topic_metadata(topic)
      assert metadata.partitions == 3
      assert metadata.replication_factor == 1
    end

    test "deletes a topic", %{topic: topic} do
      assert :ok = Samsa.delete_topic(topic)
      assert topic not in Samsa.list_topics()
    end
  end

  describe "offset management" do
    test "gets current offset for a partition", %{topic: topic} do
      {:ok, offset_before} = Samsa.get_offset(topic, partition: 0)

      {:ok, _} = Samsa.produce(topic, value: "test", partition: 0)

      {:ok, offset_after} = Samsa.get_offset(topic, partition: 0)
      assert offset_after > offset_before
    end

    test "commits and retrieves consumer offset", %{topic: topic} do
      group_id = "test_group"

      assert :ok = Samsa.commit_offset(topic, partition: 0, offset: 42, group_id: group_id)

      assert {:ok, 42} = Samsa.Consumer.get_committed_offset(group_id, topic, 0)
    end
  end
end
