import Config

# Samsa configuration

config :samsa,
  # Storage configuration
  data_dir: System.get_env("SAMSA_DATA_DIR") || "./samsa_data",
  segment_size: 1_073_741_824,  # 1GB
  segment_ms: :timer.hours(24),

  # Replication configuration
  replication_factor: 3,
  min_insync_replicas: 2,

  # Performance configuration
  max_batch_size: 1_048_576,  # 1MB
  compression: :snappy,

  # Cluster configuration
  cluster_name: "samsa_cluster",
  nodes: [],

  # Retention configuration
  retention_bytes: nil,
  retention_ms: :timer.hours(168),  # 7 days

  # Consumer configuration
  fetch_max_wait_ms: 500,
  fetch_min_bytes: 1,
  fetch_max_bytes: 52_428_800,  # 50MB

  # Kafka protocol server
  kafka_port: String.to_integer(System.get_env("SAMSA_KAFKA_PORT") || "9092")

# Logging configuration
config :logger, :console,
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id, :topic, :partition]

# Import environment specific config
import_config "#{config_env()}.exs"
