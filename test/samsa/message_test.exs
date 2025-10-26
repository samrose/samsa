defmodule Samsa.MessageTest do
  use ExUnit.Case
  alias Samsa.Message

  describe "new/2" do
    test "creates a message with value" do
      msg = Message.new("hello")
      assert msg.value == "hello"
      assert msg.key == nil
      assert msg.headers == %{}
    end

    test "creates a message with key and headers" do
      msg = Message.new("hello", key: "greeting", headers: %{"type" => "text"})
      assert msg.value == "hello"
      assert msg.key == "greeting"
      assert msg.headers == %{"type" => "text"}
    end
  end

  describe "encode/1 and decode/1" do
    test "encodes and decodes a simple message" do
      original = Message.new("test value", key: "test key")
      encoded = Message.encode(original)

      assert is_binary(encoded)

      {:ok, decoded} = Message.decode(encoded)
      assert decoded.value == original.value
      assert decoded.key == original.key
    end

    test "encodes and decodes a message with headers" do
      original =
        Message.new("test", key: "key", headers: %{"header1" => "value1", "header2" => "value2"})

      encoded = Message.encode(original)
      {:ok, decoded} = Message.decode(encoded)

      assert decoded.value == original.value
      assert decoded.key == original.key
      assert decoded.headers == original.headers
    end

    test "encodes and decodes a message without key" do
      original = Message.new("test value")
      encoded = Message.encode(original)

      {:ok, decoded} = Message.decode(encoded)
      assert decoded.value == original.value
      assert decoded.key == nil
    end

    test "detects corrupted messages" do
      original = Message.new("test")
      encoded = Message.encode(original)

      # Corrupt the CRC
      <<_crc::32, rest::binary>> = encoded
      corrupted = <<0::32, rest::binary>>

      assert {:error, :invalid_crc} = Message.decode(corrupted)
    end
  end

  describe "add_header/3 and get_header/2" do
    test "adds and retrieves headers" do
      msg =
        Message.new("test")
        |> Message.add_header("key1", "value1")
        |> Message.add_header("key2", "value2")

      assert Message.get_header(msg, "key1") == "value1"
      assert Message.get_header(msg, "key2") == "value2"
      assert Message.get_header(msg, "nonexistent") == nil
    end
  end
end
