import Config

# Development environment configuration

config :samsa,
  data_dir: "./samsa_data",
  replication_factor: 1,  # Single node for development
  kafka_port: 9092

# Enable debug logging in development
config :logger, level: :debug

config :logger, :console,
  format: "[$level] $message\n",
  metadata: [:topic, :partition, :offset]
