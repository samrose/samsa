defmodule Samsa.MixProject do
  use Mix.Project

  @version "0.1.0"
  @source_url "https://github.com/yourusername/samsa"

  def project do
    [
      app: :samsa,
      version: @version,
      elixir: "~> 1.17",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      releases: releases(),

      # Documentation
      name: "Samsa",
      description: "A distributed event streaming platform in Elixir - Kafka reimagined for the BEAM",
      source_url: @source_url,
      docs: docs(),
      package: package(),

      # Testing
      test_coverage: [tool: ExCoveralls],
      preferred_cli_env: [
        coveralls: :test,
        "coveralls.detail": :test,
        "coveralls.post": :test,
        "coveralls.html": :test
      ],

      # Dialyzer
      dialyzer: [
        plt_file: {:no_warn, "priv/plts/dialyzer.plt"},
        plt_add_apps: [:ex_unit, :mix]
      ]
    ]
  end

  # Run "mix help compile.app" to learn about applications.
  def application do
    [
      extra_applications: [:logger, :runtime_tools, :crypto],
      mod: {Samsa.Application, []}
    ]
  end

  # Run "mix help deps" to learn about dependencies.
  defp deps do
    [
      # Consensus and clustering
      {:ra, "~> 2.13"},
      {:libcluster, "~> 3.4"},

      # Network
      {:ranch, "~> 2.1"},

      # Protocol support
      {:kafka_protocol, "~> 4.1"},

      # Compression
      {:snappyer, "~> 1.2"},

      # Serialization
      {:jason, "~> 1.4"},

      # Telemetry and metrics
      {:telemetry, "~> 1.2"},
      {:telemetry_metrics, "~> 1.0"},
      {:telemetry_poller, "~> 1.1"},

      # CRC checksums
      {:crc, "~> 0.10"},

      # Optional: Admin UI
      {:phoenix, "~> 1.7", optional: true},
      {:phoenix_live_view, "~> 1.0", optional: true},
      {:phoenix_html, "~> 4.0", optional: true},
      {:plug_cowboy, "~> 2.7", optional: true},

      # Development and testing
      {:benchee, "~> 1.3", only: :dev},
      {:dialyxir, "~> 1.4", only: [:dev, :test], runtime: false},
      {:ex_doc, "~> 0.34", only: :dev, runtime: false},
      {:excoveralls, "~> 0.18", only: :test},
      {:stream_data, "~> 1.1", only: [:dev, :test]},
      {:credo, "~> 1.7", only: [:dev, :test], runtime: false}
    ]
  end

  defp releases do
    [
      samsa: [
        include_executables_for: [:unix],
        applications: [runtime_tools: :permanent],
        steps: [:assemble, :tar]
      ]
    ]
  end

  defp docs do
    [
      main: "readme",
      extras: ["README.md", "ARCHITECTURE.md", "DEPLOYMENT.md"],
      source_ref: "v#{@version}",
      source_url: @source_url,
      formatters: ["html"]
    ]
  end

  defp package do
    [
      name: "samsa",
      files: ~w(lib .formatter.exs mix.exs README.md LICENSE CHANGELOG.md),
      licenses: ["Apache-2.0"],
      links: %{
        "GitHub" => @source_url,
        "Docs" => "https://hexdocs.pm/samsa"
      }
    ]
  end
end
