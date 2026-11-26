{
  description = "hiltop: lightweight agent harness service with a sandboxed Python tool";

  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable";

    pyproject-nix = {
      url = "github:pyproject-nix/pyproject.nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };

    uv2nix = {
      url = "github:pyproject-nix/uv2nix";
      inputs.pyproject-nix.follows = "pyproject-nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };

    pyproject-build-systems = {
      url = "github:pyproject-nix/build-system-pkgs";
      inputs.pyproject-nix.follows = "pyproject-nix";
      inputs.uv2nix.follows = "uv2nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };

    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    {
      nixpkgs,
      pyproject-build-systems,
      pyproject-nix,
      rust-overlay,
      uv2nix,
      ...
    }:
    let
      inherit (nixpkgs) lib;
      forAllSystems = lib.genAttrs lib.systems.flakeExposed;

      workspace = uv2nix.lib.workspace.loadWorkspace { workspaceRoot = ./tools/sandbox; };

      overlay = workspace.mkPyprojectOverlay {
        sourcePreference = "wheel";
      };

      editableOverlay = workspace.mkEditablePyprojectOverlay {
        root = "$REPO_ROOT";
      };

      pkgsFor = forAllSystems (
        system:
        import nixpkgs {
          inherit system;
          overlays = [ rust-overlay.overlays.default ];
        }
      );

      pythonSets = forAllSystems (
        system:
        let
          pkgs = pkgsFor.${system};
        in
        (pkgs.callPackage pyproject-nix.build.packages {
          python = pkgs.python314;
        }).overrideScope
          (
            lib.composeManyExtensions [
              pyproject-build-systems.overlays.wheel
              overlay
            ]
          )
      );

      sandboxPythons = forAllSystems (
        system: pythonSets.${system}.mkVirtualEnv "hiltop-sandbox-env" workspace.deps.default
      );

      # Everything git-tracked except build/dev state. `migrations/` must be
      # included: `sqlx::migrate!` embeds it at compile time (no database is
      # needed to build — only runtime-checked queries are used).
      hiltopSrc = lib.cleanSourceWith {
        src = ./.;
        filter =
          path: _type:
          let
            base = baseNameOf (toString path);
          in
          !(base == "target" || base == ".direnv" || base == "result");
      };

      hiltopServices = forAllSystems (
        system:
        pkgsFor.${system}.rustPlatform.buildRustPackage {
          pname = "hiltop-service";
          version = "0.1.0";
          src = hiltopSrc;
          cargoLock.lockFile = ./Cargo.lock;
          # build.rs runs tonic-build, which shells out to protoc.
          nativeBuildInputs = [ pkgsFor.${system}.protobuf ];
          # Tests bind TCP sockets and spawn python; not allowed in the nix
          # build sandbox. Run them in the devShell / CI instead.
          doCheck = false;
        }
      );

      dockerImages = forAllSystems (
        system:
        let
          pkgs = pkgsFor.${system};
          hiltop-service = hiltopServices.${system};
          sandbox-python = sandboxPythons.${system};

          # /tmp and /data are created in fakeRootCommands below.
        in
        pkgs.dockerTools.buildLayeredImage {
          name = "hiltop-service";
          tag = "latest";

          contents = [
            hiltop-service
            sandbox-python
            pkgs.cacert
            pkgs.dockerTools.fakeNss # provides `nobody`
            pkgs.tini
          ];

          # Create /data owned by `nobody` (uid 65534) and /tmp as a
          # world-writable sticky dir. This runs under fakeroot just
          # before the layer is tarred up, so ownership and modes are
          # recorded in the image layer. (A plain runCommand cannot do
          # this: the nix sandbox forbids chown to another uid, and a
          # 1777 dir added via `contents` loses its mode when symlinkJoin
          # + tar dereferencing serializes it, leaving /tmp as root 0755.)
          # Docker copies the image dir's ownership into freshly created
          # anonymous volumes; without this, /data is root-owned and the
          # service (running as `nobody`) cannot create the python sandbox
          # working dir, and matplotlib cannot create $MPLCONFIGDIR under
          # /tmp. /data is scratch space only: all durable state (sessions,
          # events, human-input requests) lives in the external Postgres, so
          # in Kubernetes an `emptyDir` is the right volume for it.
          fakeRootCommands = ''
            mkdir -p data
            chown 65534:65534 data
            chmod 0755 data
            mkdir -p tmp
            chmod 1777 tmp
          '';

          maxLayers = 25;

          config = {
            # tini is PID 1: it forwards SIGTERM (Kubernetes / docker stop)
            # to hiltop-service, which shuts down gracefully, and reaps any
            # zombie grandchildren of the python sandbox. No `-g`: the
            # signal must reach hiltop only, so the sandbox keeps serving
            # in-flight tool calls while loops stop at step boundaries.
            Entrypoint = [
              "${pkgs.tini}/bin/tini"
              "--"
              "${hiltop-service}/bin/hiltop-service"
            ];
            StopSignal = "SIGTERM";
            Env = [
              "PATH=${sandbox-python}/bin"
              "SSL_CERT_FILE=${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt"
              "TMPDIR=/tmp"
              # matplotlib writes its font cache here; the image fs is ro.
              "MPLCONFIGDIR=/tmp/mplconfig"
              "HILTOP_BIND=0.0.0.0:8080"
              "HILTOP_SANDBOX_DIR=/data/sandbox"
              "HILTOP_PYTHON=${sandbox-python}/bin/python3"
              # State lives in an external PostgreSQL. The connection URL
              # carries credentials, so it is NEVER baked in: provide
              # HILTOP_DATABASE_URL (Secret env) or HILTOP_DATABASE_URL_FILE
              # (Secret volume) at runtime. Schema is owned by a separate
              # migration service (HILTOP_DB_MIGRATE=true for dev only).
              "HILTOP_DB_MIGRATE=false"
              # Graceful shutdown budget (must fit in the pod's
              # terminationGracePeriodSeconds, default 30): unready for the
              # drain delay, then up to the grace period for running loops
              # to reach a step boundary; interrupted sessions resume on
              # another replica.
              "HILTOP_SHUTDOWN_DRAIN_DELAY_SECS=5"
              "HILTOP_SHUTDOWN_GRACE_SECS=20"
              # Unused: ingestion is handled by the caller. Kept for
              # compatibility with existing deployment manifests.
              "HILTOP_INGEST_DIR=/data/ingest"
            ];
            ExposedPorts."8080/tcp" = { };
            Volumes."/data" = { };
            WorkingDir = "/data";
            User = "nobody";
          };
        }
      );
    in
    {
      devShells = forAllSystems (
        system:
        let
          pkgs = pkgsFor.${system};
          pythonSet = pythonSets.${system}.overrideScope editableOverlay;
          virtualenv = pythonSet.mkVirtualEnv "hiltop-dev-env" workspace.deps.all;

          # Local throwaway Postgres for `cargo run` / `cargo test --features
          # pg-tests`: a cluster under $PGDATA (.direnv/postgres, gitignored
          # and excluded from the nix source), unix socket only, trust auth.
          postgres = pkgs.postgresql_17;
          pgStart = pkgs.writeShellScriptBin "hiltop-pg-start" ''
            set -euo pipefail
            : "''${PGDATA:?run inside nix develop}"
            if [ ! -s "$PGDATA/PG_VERSION" ]; then
              ${postgres}/bin/initdb --auth=trust --no-locale --encoding=UTF8 \
                -U "$PGUSER" "$PGDATA" >/dev/null
            fi
            if ! ${postgres}/bin/pg_ctl status >/dev/null 2>&1; then
              ${postgres}/bin/pg_ctl start -w -l "$PGDATA/postgres.log" \
                -o "-k $PGDATA -c listen_addresses= -c max_connections=200"
            fi
            ${postgres}/bin/psql -d postgres -tAc \
              "SELECT 1 FROM pg_database WHERE datname = '$PGDATABASE'" | grep -q 1 \
              || ${postgres}/bin/createdb "$PGDATABASE"
            echo "postgres ready: $DATABASE_URL"
          '';
          pgStop = pkgs.writeShellScriptBin "hiltop-pg-stop" ''
            set -euo pipefail
            ${postgres}/bin/pg_ctl stop -m fast
          '';
        in
        {
          default = pkgs.mkShell.override { stdenv = pkgs.clangStdenv; } {
            buildInputs = [
              (pkgs.rust-bin.selectLatestNightlyWith (
                toolchain:
                toolchain.default.override {
                  extensions = [
                    "rust-src"
                    "rustfmt"
                    "rustc"
                    "clippy"
                  ];
                }
              ))
              pkgs.openssl
              pkgs.pkg-config
            ];
            packages = [
              virtualenv
              pkgs.uv
              # tonic-build (build.rs) invokes protoc.
              pkgs.protobuf
              pkgs.nodejs
              # Postgres server + psql, migrations CLI, and helpers.
              postgres
              pkgs.sqlx-cli
              pgStart
              pgStop
            ];
            env = {
              UV_NO_SYNC = "1";
              UV_PYTHON = pythonSet.python.interpreter;
              UV_PYTHON_DOWNLOADS = "never";
              # The dev venv doubles as the sandbox interpreter.
              HILTOP_PYTHON = "${virtualenv}/bin/python3";
            };
            shellHook = ''
              unset PYTHONPATH
              export REPO_ROOT=$(git rev-parse --show-toplevel)
              # Local dev database (start with `hiltop-pg-start`).
              export PGDATA="$REPO_ROOT/.direnv/postgres"
              export PGHOST="$PGDATA"
              export PGUSER=hiltop
              export PGDATABASE=hiltop
              export DATABASE_URL="postgres://hiltop@localhost/hiltop?host=$PGDATA"
              export HILTOP_DATABASE_URL="$DATABASE_URL"
              export HILTOP_DB_MIGRATE=true
            '';
          };
        }
      );

      packages = forAllSystems (system: {
        default = dockerImages.${system};
        dockerImage = dockerImages.${system};
        hiltop-service = hiltopServices.${system};
        sandbox-python = sandboxPythons.${system};
      });

      # `nix flake check` / `nix build .#checks.x86_64-linux.integration`:
      # a NixOS VM with PostgreSQL and hiltop-service as a systemd unit.
      # Verifies migrations, readiness, a session round-trip, and that
      # SIGTERM (systemctl stop) shuts down gracefully with exit code 0.
      checks = lib.genAttrs [ "x86_64-linux" "aarch64-linux" ] (system: {
        integration = pkgsFor.${system}.testers.runNixOSTest {
          name = "hiltop-integration";
          nodes.machine =
            { pkgs, ... }:
            {
              services.postgresql = {
                enable = true;
                ensureDatabases = [ "hiltop" ];
                ensureUsers = [
                  {
                    name = "hiltop";
                    ensureDBOwnership = true;
                  }
                ];
              };
              users.users.hiltop = {
                isSystemUser = true;
                group = "hiltop";
              };
              users.groups.hiltop = { };
              systemd.services.hiltop = {
                wantedBy = [ "multi-user.target" ];
                after = [ "postgresql-setup.service" "postgresql.service" ];
                requires = [ "postgresql.service" ];
                environment = {
                  HILTOP_BIND = "127.0.0.1:8080";
                  HILTOP_DATABASE_URL = "postgres://hiltop@localhost/hiltop?host=/run/postgresql";
                  HILTOP_DB_MIGRATE = "true";
                  HILTOP_PYTHON = "${sandboxPythons.${system}}/bin/python3";
                  HILTOP_SANDBOX_DIR = "/var/lib/hiltop/sandbox";
                  MPLCONFIGDIR = "/var/lib/hiltop/mplconfig";
                  HILTOP_SHUTDOWN_DRAIN_DELAY_SECS = "1";
                  HILTOP_SHUTDOWN_GRACE_SECS = "5";
                };
                serviceConfig = {
                  ExecStart = "${hiltopServices.${system}}/bin/hiltop-service";
                  User = "hiltop";
                  StateDirectory = "hiltop";
                  KillSignal = "SIGTERM";
                  TimeoutStopSec = 30;
                  # Exit code 0 on SIGTERM is the graceful-shutdown contract;
                  # don't let systemd paper over a non-zero exit.
                  SuccessExitStatus = [ ];
                };
              };
              environment.systemPackages = [ pkgs.curl pkgs.jq ];
            };
          testScript = ''
            machine.wait_for_unit("hiltop.service")
            machine.wait_until_succeeds("curl -fsS http://127.0.0.1:8080/ready")
            machine.succeed("curl -fsS http://127.0.0.1:8080/health")

            # No LLM configured: the session fails fast, but it is created,
            # persisted in Postgres, and served back with the output envelope.
            machine.succeed(
              "curl -fsS -X POST http://127.0.0.1:8080/sessions "
              "-H 'content-type: application/json' "
              "-d '{\"session_id\": \"vm-1\", \"message\": \"hi\", "
              "\"draft_yaml\": \"# description: Orders draft from the caller.\\ncubes: []\\n\"}'"
            )
            machine.wait_until_succeeds(
              "curl -fsS http://127.0.0.1:8080/sessions/vm-1/result "
              "| jq -e '.status == \"failed\" and .needs_human_review == false "
              "and .draft_provided == true'"
            )
            # The draft is recorded (migrations/0002) and rejected input is a 400.
            machine.succeed(
              "curl -fsS http://127.0.0.1:8080/sessions/vm-1/drafts "
              "| jq -e '.drafts[0].files[0].file_name == \"draft.yml\"'"
            )
            machine.succeed(
              "test \"$(curl -s -o /dev/null -w '%{http_code}' -X POST "
              "http://127.0.0.1:8080/sessions -H 'content-type: application/json' "
              "-d '{\"session_id\": \"vm-2\", \"draft_files\": "
              "[{\"file_name\": \"../x.yml\", \"yaml\": \"a: 1\"}]}')\" = 400"
            )
            machine.succeed(
              "sudo -u postgres psql -d hiltop -tAc "
              "\"SELECT state_kind FROM sessions WHERE session_id = 'vm-1'\" | grep -qx failed"
            )

            # Graceful SIGTERM: clean exit, leases released.
            machine.succeed("systemctl stop hiltop.service")
            machine.succeed(
              "test \"$(systemctl show -p ExecMainStatus --value hiltop.service)\" = 0"
            )
            machine.succeed("journalctl -u hiltop.service | grep -q 'shutdown: complete'")
            machine.succeed(
              "sudo -u postgres psql -d hiltop -tAc "
              "'SELECT count(*) FROM sessions WHERE lease_owner IS NOT NULL' | grep -qx 0"
            )
          '';
        };
      });
    };
}
