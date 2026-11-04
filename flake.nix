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

      hiltopSrc = lib.cleanSourceWith {
        src = ./.;
        filter =
          path: _type:
          let
            base = baseNameOf (toString path);
          in
          !(
            base == "target"
            || base == ".direnv"
            || lib.hasSuffix ".db" base
            || lib.hasSuffix ".db-wal" base
            || lib.hasSuffix ".db-shm" base
          );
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
          # service (running as `nobody`) cannot create its SQLite db,
          # and matplotlib cannot create $MPLCONFIGDIR under /tmp.
          fakeRootCommands = ''
            mkdir -p data
            chown 65534:65534 data
            chmod 0755 data
            mkdir -p tmp
            chmod 1777 tmp
          '';

          maxLayers = 25;

          config = {
            Entrypoint = [ "${hiltop-service}/bin/hiltop-service" ];
            Env = [
              "PATH=${sandbox-python}/bin"
              "SSL_CERT_FILE=${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt"
              "TMPDIR=/tmp"
              # matplotlib writes its font cache here; the image fs is ro.
              "MPLCONFIGDIR=/tmp/mplconfig"
              "HILTOP_BIND=0.0.0.0:8080"
              "HILTOP_DB=/data/hiltop.db"
              "HILTOP_SANDBOX_DIR=/data/sandbox"
              "HILTOP_PYTHON=${sandbox-python}/bin/python3"
              # Enables the `ingest_records` tool; /data is the image's
              # persistent volume. Override at container runtime to point
              # elsewhere or disable (empty string) per deployment.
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
    };
}
