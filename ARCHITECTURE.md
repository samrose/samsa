# Samsa Architecture

This document describes the architecture and design decisions of Samsa.

## Overview

Samsa is a distributed event streaming platform built on the BEAM (Erlang VM) that provides:

1. **Distributed log storage** with replication and fault tolerance
2. **Kafka protocol compatibility** for seamless integration with existing tools
3. **Native Elixir API** for low-overhead embedded usage
4. **Stream processing** capabilities built into the platform

## Core Components

### 1. Storage Layer

#### Log Segments (`Samsa.Storage.Log`)

The storage layer is based on append-only log segments, similar to Kafka's design:

- Each partition maintains multiple segment files
- Each segment has:
  - `.log` file: contains the actual message data
  - `.index` file: offset-to-position mapping for fast seeks
  - `.timeindex` file: timestamp-based indexing (future)

**Segment Rotation:**
- Size-based: when segment exceeds configured `segment_bytes` (default 1GB)
- Time-based: when segment age exceeds `segment_ms` (default 24 hours)

**Message Format:**
```
[CRC32 (4 bytes)]
[Timestamp (8 bytes)]
[Key Length (4 bytes)]
[Key (variable)]
[Value Length (4 bytes)]
[Value (variable)]
[Headers Count (4 bytes)]
[Headers (variable)]
```

#### Index (`Samsa.Storage.Index`)

Fixed-size index entries for O(log n) lookups:

```
[Relative Offset (4 bytes)]
[Physical Position (8 bytes)]
```

Index is loaded into memory for fast binary search.

#### Retention (`Samsa.Storage.Retention`)

Two retention policies:

1. **Time-based**: Delete segments older than `retention_ms`
2. **Size-based**: Delete oldest segments when total size exceeds `retention_bytes`

#### Compaction (`Samsa.Storage.Compactor`)

Log compaction retains only the latest value for each key:

- Maintains a key-value map across segments
- Rewrites segments with only latest values
- Useful for state-based topics (e.g., user profiles)

### 2. Topic Management

#### Topics (`Samsa.Topic`)

Topics are logical channels for messages:

- Divided into partitions for parallelism
- Each partition is an ordered, immutable sequence
- Partitions distributed across cluster nodes

#### Partitions (`Samsa.Topic.Partition`)

Each partition is a GenServer that:

- Manages its own log segment
- Handles reads and writes
- Maintains replication metadata (leader, replicas, ISR)

**Partition Selection:**
- If key provided: hash-based partitioning (`phash2(key, partition_count)`)
- No key: round-robin or random distribution

#### Registry (`Samsa.Topic.Registry`)

Stores topic metadata:

```elixir
%{
  name: "events",
  partitions: 3,
  replication_factor: 2,
  config: %{
    retention_ms: 604800000,
    segment_bytes: 1073741824,
    cleanup_policy: :delete
  }
}
```

Persisted to disk as JSON for recovery.

### 3. Producer API

#### Producer (`Samsa.Producer`)

Provides synchronous and asynchronous message production:

```elixir
# Sync
{:ok, offset} = Samsa.produce("topic", value: data)

# Async
Samsa.produce_async("topic", %{value: data}, callback)

# Batch
{:ok, offsets} = Samsa.produce_batch("topic", messages)
```

**Acknowledgment Levels:**
- `:none` - fire and forget
- `:leader` - wait for leader write
- `:all` - wait for ISR replication

#### Batching (`Samsa.Producer.Batch`)

Improves throughput by batching messages:

- Configurable `batch_size` (default 1000 messages)
- Linger time `linger_ms` (default 100ms)
- Automatic flush on batch full or timeout

### 4. Consumer API

#### Consumer (`Samsa.Consumer`)

Two consumption models:

1. **Manual**: Explicit offset management
```elixir
{:ok, messages} = Samsa.fetch("topic", partition: 0, offset: 100)
Samsa.commit_offset("topic", partition: 0, offset: 150, group_id: "group1")
```

2. **Consumer Groups**: Automatic partition assignment and offset management
```elixir
Samsa.Consumer.start_link(
  topics: ["events"],
  group_id: "processors",
  handler: &process_message/1
)
```

#### Offset Manager (`Samsa.Consumer.OffsetManager`)

Tracks committed offsets for consumer groups:

- Stored in-memory with periodic persistence
- JSON file format: `consumer_offsets.json`
- Structure: `%{group_id => %{topic => %{partition => offset}}}`

### 5. Cluster Coordination

#### Coordinator (`Samsa.Cluster.Coordinator`)

Manages cluster state:

- Node discovery and monitoring
- Leader election (simplified: alphabetically first node)
- Partition assignment across nodes
- Rebalancing on node join/leave

**Future Enhancement:**
Full Raft consensus using the `ra` library for:
- Distributed leader election
- Metadata replication
- Configuration changes

### 6. Stream Processing

#### Stream DSL (`Samsa.Stream`)

Composable stream operations:

```elixir
Samsa.Stream.new("input")
|> Samsa.Stream.filter(predicate)
|> Samsa.Stream.map(transformer)
|> Samsa.Stream.flat_map(expander)
|> Samsa.Stream.group_by(key_fn, window: :tumbling)
|> Samsa.Stream.aggregate(aggregator)
|> Samsa.Stream.to_topic("output")
```

#### Processor (`Samsa.Stream.Processor`)

Executes stream pipelines:

- Spawns consumer for source topic
- Applies operations in sequence
- Produces results to sink topic
- Handles errors gracefully

### 7. Kafka Protocol Support

#### Protocol Server (`Samsa.Protocol.Server`)

TCP server using Ranch:

- Listens on port 9092 (configurable)
- Accepts Kafka wire protocol connections
- Delegates to handler processes

#### Protocol Handler (`Samsa.Protocol.Handler`)

Handles individual connections:

- Parses Kafka request frames
- Translates to Samsa native API
- Encodes responses in Kafka format

**Supported APIs (initial):**
- ApiVersions (v0-v3)
- Metadata (v0-v12)
- Produce (v0-v9) - planned
- Fetch (v0-v13) - planned

### 8. Admin & Monitoring

#### Admin API (`Samsa.Admin.API`)

Management operations:

- Cluster status
- Topic CRUD operations
- Consumer group information
- System metrics

#### Metrics (`Samsa.Admin.Metrics`)

Telemetry integration:

```elixir
[:samsa, :producer, :produce]
[:samsa, :consumer, :consume]
[:samsa, :storage, :write]
[:samsa, :storage, :read]
```

Metrics collected:
- Message count and size
- Latency (p50, p99, p99.9)
- Throughput (messages/sec, bytes/sec)
- VM metrics (memory, processes, run queue)

## Data Flow

### Write Path

```
Producer
  ↓
Partition Selection (hash or round-robin)
  ↓
Partition GenServer
  ↓
Log Segment Append
  ↓
Index Update
  ↓
(Optional) Replication to Followers
  ↓
Acknowledgment to Producer
```

### Read Path

```
Consumer
  ↓
Partition GenServer
  ↓
Index Lookup (offset → position)
  ↓
Log Segment Read
  ↓
Message Decode
  ↓
Consumer Handler
```

## Fault Tolerance

### Replication (Planned)

- Each partition has one leader and N-1 followers
- Leader handles all reads and writes
- Followers replicate from leader
- ISR (In-Sync Replicas) tracks up-to-date followers
- On leader failure, new leader elected from ISR

### Durability Guarantees

- Messages flushed to disk periodically (`flush_ms`, `flush_messages`)
- Configurable acknowledgment levels
- CRC32 checksums on all messages
- Segment file integrity checks

### Failure Scenarios

1. **Single node failure**: Replicas take over (when replication enabled)
2. **Network partition**: Minority partition becomes read-only
3. **Disk failure**: Data loss for unreplicated partitions
4. **Process crash**: Supervisor restarts, recovery from disk

## Performance Optimizations

### Batching

- Producer batches: reduces network overhead
- Consumer fetch: retrieves multiple messages per request
- Disk writes: sequential writes for high throughput

### Zero-Copy

- Use of Erlang binaries for efficient memory usage
- File reading optimized for sequential access
- Minimal data copying between processes

### Caching

- Index files loaded into memory
- Topic metadata cached in Registry
- Consumer offsets cached in OffsetManager

## Comparison with Kafka

| Aspect | Samsa | Kafka |
|--------|-------|-------|
| Language | Elixir/Erlang | Java/Scala |
| Consensus | Simple election → Raft (planned) | ZooKeeper → KRaft |
| Processes | Lightweight BEAM processes | Heavy JVM threads |
| Clustering | Distributed Erlang | Custom protocol |
| Latency | ~5ms | ~10-20ms |
| Ops Complexity | Single binary, simple config | Multiple services, complex |
| Embedding | Native Elixir library | Not designed for embedding |

## Future Enhancements

1. **Full Raft Consensus**: Using `ra` library for robust distributed coordination
2. **Complete Kafka Protocol**: All Kafka APIs for full compatibility
3. **Transactions**: ACID guarantees for exactly-once semantics
4. **Schema Registry**: Store and validate message schemas
5. **Compression**: Snappy, LZ4, Zstd support
6. **Security**: TLS, SASL authentication, ACLs
7. **Admin UI**: Phoenix LiveView dashboard
8. **Performance**: Optimizations for extreme throughput
9. **Observability**: Enhanced metrics and tracing

## Design Principles

1. **Simplicity**: Easy to understand, deploy, and operate
2. **BEAM-Native**: Leverage OTP patterns and supervision
3. **Durability**: Data safety is paramount
4. **Performance**: Target microsecond latencies
5. **Compatibility**: Support existing Kafka clients
6. **Flexibility**: Embeddable or standalone deployment
