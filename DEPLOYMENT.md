# Samsa Deployment Guide

This guide covers deploying Samsa in various environments.

## Deployment Modes

Samsa can be deployed in two primary modes:

1. **Embedded Library**: As part of your Elixir application
2. **Standalone Service**: As an independent streaming platform

## Embedded Deployment

### Basic Setup

Add Samsa to your application:

```elixir
# mix.exs
def deps do
  [
    {:samsa, "~> 0.1.0"}
  ]
end

# config/config.exs
config :samsa,
  data_dir: "./samsa_data",
  replication_factor: 1,
  topics: [
    %{name: "events", partitions: 3}
  ]

# lib/my_app/application.ex
defmodule MyApp.Application do
  use Application

  def start(_type, _args) do
    children = [
      {Samsa, []},
      MyApp.EventProcessor
    ]

    Supervisor.start_link(children, strategy: :one_for_one)
  end
end
```

### Production Considerations

- Set `data_dir` to a persistent volume
- Configure appropriate `retention_ms` and `retention_bytes`
- Enable `compression` for network efficiency
- Use `replication_factor: 3` for durability

## Standalone Deployment

### Single Node (Development)

```bash
# Using Nix
nix develop
mix deps.get
mix compile
mix run --no-halt

# Or with environment variables
SAMSA_DATA_DIR=/var/lib/samsa SAMSA_KAFKA_PORT=9092 mix run --no-halt
```

### Multi-Node Cluster

#### Node 1

```bash
export RELEASE_NODE=samsa1@192.168.1.10
export RELEASE_COOKIE=secret_cookie
export SAMSA_DATA_DIR=/var/lib/samsa1
export SAMSA_KAFKA_PORT=9092
export SAMSA_CLUSTER_NODES=samsa1@192.168.1.10,samsa2@192.168.1.11,samsa3@192.168.1.12

./samsa/bin/samsa start
```

#### Node 2

```bash
export RELEASE_NODE=samsa2@192.168.1.11
export RELEASE_COOKIE=secret_cookie
export SAMSA_DATA_DIR=/var/lib/samsa2
export SAMSA_KAFKA_PORT=9092
export SAMSA_CLUSTER_NODES=samsa1@192.168.1.10,samsa2@192.168.1.11,samsa3@192.168.1.12

./samsa/bin/samsa start
```

#### Node 3

```bash
export RELEASE_NODE=samsa3@192.168.1.12
export RELEASE_COOKIE=secret_cookie
export SAMSA_DATA_DIR=/var/lib/samsa3
export SAMSA_KAFKA_PORT=9092
export SAMSA_CLUSTER_NODES=samsa1@192.168.1.10,samsa2@192.168.1.11,samsa3@192.168.1.12

./samsa/bin/samsa start
```

## NixOS Deployment

### Single Node

```nix
# /etc/nixos/configuration.nix
{ config, pkgs, ... }:

{
  services.samsa = {
    enable = true;
    port = 9092;
    dataDir = "/var/lib/samsa";
    nodeName = "samsa@localhost";
    replicationFactor = 1;
    segmentSize = 1073741824;  # 1GB
    retentionMs = 604800000;    # 7 days
  };

  networking.firewall.allowedTCPPorts = [ 9092 ];
}
```

### Cluster

```nix
# node1.nix
{ config, pkgs, ... }:

{
  services.samsa = {
    enable = true;
    port = 9092;
    dataDir = "/var/lib/samsa";
    nodeName = "samsa@node1.example.com";
    clusterNodes = [
      "samsa@node1.example.com"
      "samsa@node2.example.com"
      "samsa@node3.example.com"
    ];
    replicationFactor = 3;
  };

  networking.firewall.allowedTCPPorts = [ 9092 4369 ];
}
```

Apply configuration:

```bash
nixos-rebuild switch
```

## Docker Deployment

### Dockerfile

```dockerfile
FROM nixos/nix:latest AS builder

WORKDIR /app
COPY . .

RUN nix develop --command bash -c "mix deps.get && mix release"

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y openssl && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/_build/prod/rel/samsa /opt/samsa

ENV RELEASE_NODE=samsa@127.0.0.1
ENV RELEASE_COOKIE=change_me_in_production
ENV SAMSA_DATA_DIR=/var/lib/samsa
ENV SAMSA_KAFKA_PORT=9092

EXPOSE 9092 4369

CMD ["/opt/samsa/bin/samsa", "start"]
```

### Docker Compose

```yaml
version: '3.8'

services:
  samsa1:
    build: .
    environment:
      - RELEASE_NODE=samsa1@samsa1
      - RELEASE_COOKIE=my_secret_cookie
      - SAMSA_DATA_DIR=/var/lib/samsa
      - SAMSA_CLUSTER_NODES=samsa1@samsa1,samsa2@samsa2,samsa3@samsa3
    ports:
      - "9092:9092"
    volumes:
      - samsa1_data:/var/lib/samsa
    networks:
      - samsa_net

  samsa2:
    build: .
    environment:
      - RELEASE_NODE=samsa2@samsa2
      - RELEASE_COOKIE=my_secret_cookie
      - SAMSA_DATA_DIR=/var/lib/samsa
      - SAMSA_CLUSTER_NODES=samsa1@samsa1,samsa2@samsa2,samsa3@samsa3
    ports:
      - "9093:9092"
    volumes:
      - samsa2_data:/var/lib/samsa
    networks:
      - samsa_net

  samsa3:
    build: .
    environment:
      - RELEASE_NODE=samsa3@samsa3
      - RELEASE_COOKIE=my_secret_cookie
      - SAMSA_DATA_DIR=/var/lib/samsa
      - SAMSA_CLUSTER_NODES=samsa1@samsa1,samsa2@samsa2,samsa3@samsa3
    ports:
      - "9094:9092"
    volumes:
      - samsa3_data:/var/lib/samsa
    networks:
      - samsa_net

volumes:
  samsa1_data:
  samsa2_data:
  samsa3_data:

networks:
  samsa_net:
    driver: bridge
```

Run cluster:

```bash
docker-compose up -d
```

## Kubernetes Deployment

### StatefulSet

```yaml
apiVersion: v1
kind: Service
metadata:
  name: samsa
  labels:
    app: samsa
spec:
  ports:
  - port: 9092
    name: kafka
  - port: 4369
    name: epmd
  clusterIP: None
  selector:
    app: samsa
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: samsa
spec:
  serviceName: samsa
  replicas: 3
  selector:
    matchLabels:
      app: samsa
  template:
    metadata:
      labels:
        app: samsa
    spec:
      containers:
      - name: samsa
        image: samsa:latest
        ports:
        - containerPort: 9092
          name: kafka
        - containerPort: 4369
          name: epmd
        env:
        - name: POD_NAME
          valueFrom:
            fieldRef:
              fieldPath: metadata.name
        - name: RELEASE_NODE
          value: "$(POD_NAME)@$(POD_NAME).samsa.default.svc.cluster.local"
        - name: RELEASE_COOKIE
          valueFrom:
            secretKeyRef:
              name: samsa-secret
              key: cookie
        - name: SAMSA_DATA_DIR
          value: "/var/lib/samsa"
        - name: SAMSA_CLUSTER_NODES
          value: "samsa-0@samsa-0.samsa.default.svc.cluster.local,samsa-1@samsa-1.samsa.default.svc.cluster.local,samsa-2@samsa-2.samsa.default.svc.cluster.local"
        volumeMounts:
        - name: data
          mountPath: /var/lib/samsa
  volumeClaimTemplates:
  - metadata:
      name: data
    spec:
      accessModes: [ "ReadWriteOnce" ]
      resources:
        requests:
          storage: 100Gi
```

Deploy:

```bash
kubectl apply -f samsa-statefulset.yaml
```

## Configuration Best Practices

### Production Settings

```elixir
config :samsa,
  # Storage
  data_dir: "/var/lib/samsa",
  segment_size: 1_073_741_824,  # 1GB
  segment_ms: :timer.hours(24),

  # Replication (critical for production)
  replication_factor: 3,
  min_insync_replicas: 2,

  # Retention
  retention_ms: :timer.hours(168),  # 7 days
  retention_bytes: nil,  # Unlimited

  # Performance
  max_batch_size: 1_048_576,  # 1MB
  compression: :snappy,
  fetch_max_bytes: 52_428_800  # 50MB
```

### Security Hardening

1. **File Permissions**: Ensure data directory is not world-readable
2. **Network**: Use firewall rules to restrict access
3. **Cookies**: Use strong, random RELEASE_COOKIE
4. **TLS**: Configure TLS for Kafka protocol (future)
5. **Authentication**: Implement SASL authentication (future)

## Monitoring

### Health Checks

```bash
# Check if node is running
curl http://localhost:9092/health

# Or using Elixir
iex> Samsa.cluster_info()
```

### Metrics

Expose Prometheus metrics:

```elixir
# Add to your application
{:telemetry_metrics_prometheus, "~> 1.0"}

# In application.ex
{TelemetryMetricsPrometheus, [port: 9568]}
```

Then scrape from Prometheus:

```yaml
scrape_configs:
  - job_name: 'samsa'
    static_configs:
      - targets: ['samsa1:9568', 'samsa2:9568', 'samsa3:9568']
```

### Log Aggregation

Configure log forwarding:

```elixir
config :logger,
  backends: [:console, LoggerFileBackend]

config :logger, :file_backend,
  path: "/var/log/samsa/samsa.log",
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id, :topic, :partition]
```

## Backup and Recovery

### Backup Strategy

1. **Data Directory**: Backup `/var/lib/samsa` regularly
2. **Topic Metadata**: Export `topics.json`
3. **Consumer Offsets**: Backup `consumer_offsets.json`

```bash
# Backup script
tar -czf samsa-backup-$(date +%Y%m%d).tar.gz /var/lib/samsa
```

### Recovery

```bash
# Stop Samsa
systemctl stop samsa

# Restore data
tar -xzf samsa-backup-20241026.tar.gz -C /

# Start Samsa
systemctl start samsa
```

## Scaling

### Vertical Scaling

- Increase disk I/O (NVMe SSDs recommended)
- More memory for index caching
- More CPU for compression

### Horizontal Scaling

- Add more nodes to cluster
- Increase partition count for topics
- Distribute partitions across nodes

### Partition Rebalancing

When adding nodes, partitions need rebalancing:

```elixir
# This will be automated, but manual for now:
Samsa.Admin.API.rebalance_partitions("events")
```

## Troubleshooting

### Common Issues

1. **Node won't join cluster**
   - Check RELEASE_COOKIE matches across nodes
   - Verify network connectivity on port 4369
   - Check hostname resolution

2. **High latency**
   - Check disk I/O (use faster storage)
   - Reduce flush_ms for more frequent syncs
   - Increase batch sizes

3. **Data loss**
   - Ensure replication_factor >= 2
   - Set min_insync_replicas appropriately
   - Use acks: :all for producers

4. **Out of disk space**
   - Adjust retention policies
   - Enable compression
   - Monitor disk usage

### Debug Mode

```bash
# Start with debug logging
SAMSA_LOG_LEVEL=debug mix run --no-halt
```

## Performance Tuning

### OS Tuning

```bash
# Increase file descriptors
ulimit -n 65536

# Tune kernel parameters
sysctl -w vm.swappiness=1
sysctl -w vm.dirty_ratio=80
sysctl -w vm.dirty_background_ratio=5
```

### Disk Configuration

- Use XFS or ext4 filesystem
- Mount with noatime option
- Consider RAID 10 for redundancy and performance
- NVMe SSDs highly recommended

## Migration from Kafka

### Migration Strategy

1. **Parallel Run**: Run Samsa alongside Kafka
2. **Dual Write**: Write to both systems
3. **Switch Consumers**: Gradually move consumers to Samsa
4. **Validate**: Ensure data consistency
5. **Decommission**: Remove Kafka once complete

### Data Migration

Use MirrorMaker equivalent (future) or:

```elixir
# Custom migration script
defmodule KafkaToSamsa do
  def migrate(kafka_topic, samsa_topic) do
    # Read from Kafka
    # Write to Samsa
  end
end
```

## Support

For issues and questions:
- GitHub Issues: https://github.com/yourusername/samsa/issues
- Documentation: https://hexdocs.pm/samsa
- Community: [Community forum link]
