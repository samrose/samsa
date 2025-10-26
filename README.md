# Samsa

A distributed event streaming platform in Elixir - Kafka reimagined for the BEAM.

Named after Gregor Samsa from Kafka's "The Metamorphosis," representing the transformation and streaming of data.

## Features

- **Dual Mode Operation**: Run as a standalone service or embed as a library in your Elixir applications
- **Distributed Log Storage**: Append-only logs with replication and fault tolerance
- **Kafka Protocol Compatible**: Standard Kafka clients can connect (Java, Python, Go, etc.)
- **Native Elixir API**: Idiomatic Elixir API with minimal overhead
- **Stream Processing**: Built-in stream processing DSL
- **BEAM Strengths**: Leverages OTP for low latency, fault tolerance, and simple operations
- **Flexible Deployment**: Single binary, easy clustering with Nix support

## Installation

### As a Library

Add `samsa` to your list of dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:samsa, "~> 0.1.0"}
  ]
end
```

### As a Standalone Service

#### Using Nix

```bash
# Enter development environment
nix develop

# Build the project
mix deps.get
mix compile

# Run in development
mix run --no-halt

# Or build a release
mix release
```

#### Using Docker

```bash
# Build Docker image
docker build -t samsa:latest .

# Run container
docker run -p 9092:9092 -v /data:/var/lib/samsa samsa:latest
```

## Quick Start

### Library Mode

```elixir
# Configure in config/config.exs
config :samsa,
  data_dir: "./samsa_data",
  topics: [
    %{name: "events", partitions: 3, replication_factor: 1}
  ]

# In your application
defmodule MyApp.Application do
  use Application

  def start(_type, _args) do
    children = [
      {Samsa, []}  # Embedded mode
    ]

    Supervisor.start_link(children, strategy: :one_for_one)
  end
end

# Produce messages
Samsa.produce("events", key: "user_123", value: %{action: "login"})

# Consume messages
{:ok, consumer} = Samsa.Consumer.start_link(
  topics: ["events"],
  group_id: "processor_group",
  handler: fn message ->
    IO.puts("Received: #{inspect(message)}")
    :ok
  end
)
```

### Standalone Mode with Kafka Clients

```python
# Python example
from kafka import KafkaProducer, KafkaConsumer

# Connect to Samsa using standard Kafka client
producer = KafkaProducer(bootstrap_servers='localhost:9092')
producer.send('events', b'hello from python')

consumer = KafkaConsumer('events', bootstrap_servers='localhost:9092')
for message in consumer:
    print(message.value)
```

## Architecture

Samsa is built on several core components:

- **Storage Layer**: Append-only log segments with indexing for fast seeks
- **Topic Management**: Dynamic topic creation with configurable partitions
- **Replication**: Raft consensus for leader election and data replication
- **Consumer Groups**: Automatic partition assignment and offset management
- **Stream Processing**: Composable stream operations (map, filter, aggregate)
- **Protocol Server**: Kafka wire protocol support for client compatibility

See [ARCHITECTURE.md](ARCHITECTURE.md) for detailed design documentation.

## Configuration

```elixir
config :samsa,
  # Storage
  data_dir: "/var/lib/samsa",
  segment_size: 1_073_741_824,  # 1GB
  segment_ms: :timer.hours(24),

  # Replication
  replication_factor: 3,
  min_insync_replicas: 2,

  # Performance
  max_batch_size: 1_048_576,  # 1MB
  compression: :snappy,

  # Cluster
  cluster_name: "samsa_cluster",
  nodes: [:"samsa@node1", :"samsa@node2", :"samsa@node3"],

  # Retention
  retention_bytes: nil,
  retention_ms: :timer.hours(168),  # 7 days

  # Consumer
  fetch_max_wait_ms: 500,
  fetch_min_bytes: 1,
  fetch_max_bytes: 52_428_800  # 50MB
```

## Stream Processing

```elixir
# Build stream processing pipelines
Samsa.Stream.new("input_topic")
|> Samsa.Stream.filter(fn msg -> msg.value.amount > 100 end)
|> Samsa.Stream.map(fn msg -> transform(msg) end)
|> Samsa.Stream.to_topic("output_topic")
|> Samsa.Stream.start()
```

## NixOS Deployment

```nix
# In your NixOS configuration
{
  services.samsa = {
    enable = true;
    port = 9092;
    dataDir = "/var/lib/samsa";
    replicationFactor = 3;
    clusterNodes = [
      "samsa@node1.example.com"
      "samsa@node2.example.com"
      "samsa@node3.example.com"
    ];
  };
}
```

## Development

### Running Tests

```bash
nix develop
mix test
```

### Running Checks

```bash
nix flake check
```

This runs:
- Unit tests
- Format checking
- Dialyzer type checking

### Benchmarks

```bash
mix run benchmarks/throughput.exs
```

## Performance Targets

- **Latency**: p50 < 5ms, p99 < 50ms, p99.9 < 200ms
- **Throughput**: 100k messages/sec per partition, 500k+ cluster-wide
- **Durability**: All committed messages survive single node failure

## Comparison with Apache Kafka

| Feature | Samsa | Apache Kafka |
|---------|-------|--------------|
| Language | Elixir/Erlang | Java/Scala |
| Clustering | BEAM native | ZooKeeper/KRaft |
| Operations | Single binary | Complex setup |
| Latency | < 5ms (p50) | 10-20ms (p50) |
| Protocol | Native + Kafka | Kafka only |
| Embedding | Yes | No |

## Contributing

Contributions are welcome! Please see [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Apache 2.0

## Roadmap

- [x] Core storage layer
- [x] Topic and partition management
- [x] Producer/Consumer APIs
- [x] Basic Kafka protocol support
- [x] Stream processing DSL
- [ ] Full Raft consensus implementation
- [ ] Complete Kafka protocol compatibility
- [ ] Schema registry
- [ ] Admin UI (Phoenix LiveView)
- [ ] Transactions
- [ ] Log compaction optimization
- [ ] Performance tuning

## Resources

- [Documentation](https://hexdocs.pm/samsa)
- [Architecture](ARCHITECTURE.md)
- [Deployment Guide](DEPLOYMENT.md)
- [Contributing](CONTRIBUTING.md)

## Credits

Built with ❤️ using Elixir and the BEAM.
