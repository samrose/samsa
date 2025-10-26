import Config

# Test environment configuration

config :samsa,
  data_dir: "./test_data",
  replication_factor: 1,
  kafka_port: 9093,  # Different port for testing
  segment_size: 10_485_760,  # 10MB for faster tests
  retention_ms: :timer.minutes(5)

# Print only warnings and errors during tests
config :logger, level: :warning
