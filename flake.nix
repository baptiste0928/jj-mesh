{
  description = "jj-mesh: peer-to-peer synchronization of jj repositories";

  inputs = {
    nixpkgs.url = "https://channels.nixos.org/nixpkgs-unstable/nixexprs.tar.zst";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    jujutsu = {
      url = "github:jj-vcs/jj/v0.48.0";
      inputs.nixpkgs.follows = "nixpkgs";
      inputs.rust-overlay.follows = "rust-overlay";
    };
  };

  outputs =
    {
      self,
      nixpkgs,
      rust-overlay,
      jujutsu,
      ...
    }:
    let
      forEachSystem = nixpkgs.lib.genAttrs [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];

      pkgsFor =
        system:
        import nixpkgs {
          inherit system;
          overlays = [ rust-overlay.overlays.default ];
        };

      # Toolchain pinned by rust-toolchain.toml
      toolchainFor = pkgs: pkgs.rust-bin.fromRustupToolchainFile ./rust-toolchain.toml;
    in
    {
      formatter = forEachSystem (system: nixpkgs.legacyPackages.${system}.nixfmt-tree);

      homeModules = rec {
        jj-mesh = import ./home-module.nix self;
        default = jj-mesh;
      };

      nixosModules = rec {
        jj-mesh = import ./nixos-module.nix self;
        default = jj-mesh;
      };

      packages = forEachSystem (
        system:
        let
          pkgs = pkgsFor system;
          toolchain = toolchainFor pkgs;
          rustPlatform = pkgs.makeRustPlatform {
            cargo = toolchain;
            rustc = toolchain;
          };

          jj-mesh = rustPlatform.buildRustPackage {
            pname = "jj-mesh";
            version = (nixpkgs.lib.importTOML ./Cargo.toml).package.version;

            src = self;
            cargoHash = "sha256-uJOPGbpYwZSAnDbAkUfJZOXdSGfDeQh8SYPoAMXGAlA=";

            doCheck = false; # Don't run tests on the flake
            dontCargoUseSystemLibs = true; # Keep vendored C libraries
            env.JJ_MESH_COMMIT = self.shortRev or self.dirtyShortRev or "unknown";

            nativeBuildInputs = [ pkgs.installShellFiles ];
            postInstall = ''
              installShellCompletion --cmd jj-mesh \
                --bash <(COMPLETE=bash $out/bin/jj-mesh) \
                --fish <(COMPLETE=fish $out/bin/jj-mesh) \
                --zsh <(COMPLETE=zsh $out/bin/jj-mesh)
            '';

            meta = {
              description = "Peer-to-peer synchronization of jj repositories";
              license = nixpkgs.lib.licenses.isc;
              mainProgram = "jj-mesh";
            };
          };
        in
        {
          default = jj-mesh;
          inherit jj-mesh;
        }
      );

      devShells = forEachSystem (
        system:
        let
          pkgs = pkgsFor system;
          toolchain = (toolchainFor pkgs).override {
            extensions = [
              "rust-src"
              "rust-analyzer"
            ];
          };
          # Pinned jj for tests
          jj = jujutsu.packages.${system}.jujutsu.overrideAttrs { doCheck = false; };
        in
        {
          default = pkgs.mkShell {
            packages = with pkgs; [
              rustup
              pinact # pin github actions versions
            ];
            env.RUSTUP_TOOLCHAIN = "${toolchain}";
            env.JJ_BIN = "${jj}/bin/jj";
          };
        }
      );
    };
}
