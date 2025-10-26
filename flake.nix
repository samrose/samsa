{
  description = "Samsa - Distributed Streaming Platform in Elixir";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
        lib = pkgs.lib;

        beamPackages = pkgs.beam.packagesWith pkgs.beam.interpreters.erlang_27;
        elixir = beamPackages.elixir_1_17;

        # Build the Samsa package
        samsa = beamPackages.mixRelease {
          pname = "samsa";
          version = "0.1.0";
          src = ./.;

          mixFodDeps = beamPackages.fetchMixDeps {
            pname = "samsa-deps";
            version = "0.1.0";
            src = ./.;
            sha256 = "sha256-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="; # Will be updated after first build
          };

          postBuild = ''
            mix do compile, release
          '';

          installPhase = ''
            runHook preInstall
            mkdir -p $out
            cp -r _build/prod/rel/samsa/* $out/
            runHook postInstall
          '';
        };

      in
      {
        packages = {
          default = samsa;
          samsa = samsa;
        };

        devShells.default = pkgs.mkShell {
          buildInputs = with pkgs; [
            elixir
            beamPackages.erlang

            # Development tools
            elixir-ls

            # Build tools
            git
            gnumake
            gcc
          ] ++ lib.optionals pkgs.stdenv.isLinux [
            # For file watching on Linux
            inotify-tools
          ];

          shellHook = ''
            # Set up Mix to work locally
            export MIX_HOME=$PWD/.nix-mix
            export HEX_HOME=$PWD/.nix-hex
            export PATH=$MIX_HOME/bin:$PATH
            export PATH=$MIX_HOME/escripts:$PATH
            export ERL_AFLAGS="-kernel shell_history enabled"

            # Ensure directories exist
            mkdir -p .nix-mix .nix-hex

            echo "🦗 Samsa development environment loaded"
            echo "Elixir $(elixir --version | grep Elixir)"
            echo "Erlang $(erl -eval 'erlang:display(erlang:system_info(otp_release)), halt().' -noshell)"
          '';
        };

        checks = {
          # Run mix test
          test = pkgs.stdenv.mkDerivation {
            name = "samsa-test";
            src = ./.;

            buildInputs = [ elixir beamPackages.erlang ];

            buildPhase = ''
              export HOME=$TMPDIR
              export MIX_ENV=test
              mix local.hex --force
              mix local.rebar --force
              mix deps.get
              mix compile
            '';

            checkPhase = ''
              mix test
            '';

            installPhase = ''
              mkdir -p $out
              echo "Tests passed" > $out/result
            '';

            doCheck = true;
          };

          # Run mix format check
          format = pkgs.stdenv.mkDerivation {
            name = "samsa-format-check";
            src = ./.;

            buildInputs = [ elixir beamPackages.erlang ];

            buildPhase = ''
              export HOME=$TMPDIR
              mix local.hex --force
              mix local.rebar --force
              mix deps.get
            '';

            checkPhase = ''
              mix format --check-formatted
            '';

            installPhase = ''
              mkdir -p $out
              echo "Format check passed" > $out/result
            '';

            doCheck = true;
          };

          # Run dialyzer
          dialyzer = pkgs.stdenv.mkDerivation {
            name = "samsa-dialyzer";
            src = ./.;

            buildInputs = [ elixir beamPackages.erlang ];

            buildPhase = ''
              export HOME=$TMPDIR
              export MIX_ENV=test
              mix local.hex --force
              mix local.rebar --force
              mix deps.get
              mix compile
            '';

            checkPhase = ''
              mix dialyzer
            '';

            installPhase = ''
              mkdir -p $out
              echo "Dialyzer passed" > $out/result
            '';

            doCheck = true;
          };
        };
      }
    ) // {
      # NixOS module
      nixosModules.default = { config, lib, pkgs, ... }:
        with lib;
        let
          cfg = config.services.samsa;
        in
        {
          options.services.samsa = {
            enable = mkEnableOption "Samsa distributed streaming platform";

            package = mkOption {
              type = types.package;
              default = self.packages.${pkgs.system}.default;
              description = "The Samsa package to use";
            };

            dataDir = mkOption {
              type = types.str;
              default = "/var/lib/samsa";
              description = "Directory for Samsa data storage";
            };

            port = mkOption {
              type = types.port;
              default = 9092;
              description = "Port for Kafka protocol listener";
            };

            nativePort = mkOption {
              type = types.port;
              default = 4369;
              description = "Port for native Erlang distribution";
            };

            nodeName = mkOption {
              type = types.str;
              default = "samsa@127.0.0.1";
              description = "Erlang node name";
            };

            clusterNodes = mkOption {
              type = types.listOf types.str;
              default = [];
              description = "List of cluster nodes";
              example = [ "samsa@node1" "samsa@node2" "samsa@node3" ];
            };

            replicationFactor = mkOption {
              type = types.int;
              default = 3;
              description = "Default replication factor for topics";
            };

            segmentSize = mkOption {
              type = types.int;
              default = 1073741824; # 1GB
              description = "Maximum size of log segments in bytes";
            };

            retentionMs = mkOption {
              type = types.int;
              default = 604800000; # 7 days
              description = "Log retention time in milliseconds";
            };

            extraConfig = mkOption {
              type = types.attrs;
              default = {};
              description = "Additional configuration options";
            };
          };

          config = mkIf cfg.enable {
            users.users.samsa = {
              isSystemUser = true;
              group = "samsa";
              home = cfg.dataDir;
              createHome = true;
              description = "Samsa service user";
            };

            users.groups.samsa = {};

            systemd.services.samsa = {
              description = "Samsa Distributed Streaming Platform";
              wantedBy = [ "multi-user.target" ];
              after = [ "network.target" ];

              environment = {
                HOME = cfg.dataDir;
                MIX_ENV = "prod";
                RELEASE_NODE = cfg.nodeName;
                RELEASE_COOKIE = "samsa_secret_cookie"; # Should be configurable
              };

              serviceConfig = {
                Type = "exec";
                User = "samsa";
                Group = "samsa";
                WorkingDirectory = cfg.dataDir;
                ExecStart = "${cfg.package}/bin/samsa start";
                ExecStop = "${cfg.package}/bin/samsa stop";
                Restart = "on-failure";
                RestartSec = "5s";

                # Security hardening
                PrivateTmp = true;
                ProtectSystem = "strict";
                ProtectHome = true;
                NoNewPrivileges = true;
                ReadWritePaths = [ cfg.dataDir ];

                # Resource limits
                LimitNOFILE = "65536";
              };

              preStart = ''
                # Ensure data directory exists and has correct permissions
                mkdir -p ${cfg.dataDir}
                chown -R samsa:samsa ${cfg.dataDir}

                # Generate configuration
                cat > ${cfg.dataDir}/config.exs <<EOF
                import Config

                config :samsa,
                  data_dir: "${cfg.dataDir}",
                  kafka_port: ${toString cfg.port},
                  node_name: :"${cfg.nodeName}",
                  cluster_nodes: [${concatMapStringsSep ", " (n: '':\"${n}\"'') cfg.clusterNodes}],
                  replication_factor: ${toString cfg.replicationFactor},
                  segment_size: ${toString cfg.segmentSize},
                  retention_ms: ${toString cfg.retentionMs}
                EOF
              '';
            };

            networking.firewall.allowedTCPPorts = mkIf cfg.enable [ cfg.port cfg.nativePort ];
          };
        };
    };
}
