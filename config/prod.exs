import Config

# Production environment configuration

config :samsa,
  data_dir: System.get_env("SAMSA_DATA_DIR") || "/var/lib/samsa",
  replication_factor: String.to_integer(System.get_env("SAMSA_REPLICATION_FACTOR") || "3"),
  min_insync_replicas: String.to_integer(System.get_env("SAMSA_MIN_INSYNC_REPLICAS") || "2"),
  kafka_port: String.to_integer(System.get_env("SAMSA_KAFKA_PORT") || "9092"),
  segment_size: String.to_integer(System.get_env("SAMSA_SEGMENT_SIZE") || "1073741824"),
  retention_ms: String.to_integer(System.get_env("SAMSA_RETENTION_MS") || "#{:timer.hours(168)}")

# Configure logging for production
config :logger, level: :info

config :logger, :console,
  format: "$time $metadata[$level] $message\n",
  metadata: [:request_id, :topic, :partition]
