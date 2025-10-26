import Config

# Runtime configuration (loaded at runtime, after releases are built)

if config_env() == :prod do
  # Runtime production configuration from environment variables

  config :samsa,
    data_dir: System.get_env("SAMSA_DATA_DIR") || "/var/lib/samsa",
    kafka_port: String.to_integer(System.get_env("SAMSA_KAFKA_PORT") || "9092"),
    cluster_name: System.get_env("SAMSA_CLUSTER_NAME") || "samsa_cluster"

  # Parse cluster nodes from environment
  nodes =
    case System.get_env("SAMSA_CLUSTER_NODES") do
      nil ->
        []

      nodes_str ->
        nodes_str
        |> String.split(",")
        |> Enum.map(&String.trim/1)
        |> Enum.reject(&(&1 == ""))
        |> Enum.map(&String.to_atom/1)
    end

  config :samsa, nodes: nodes
end
