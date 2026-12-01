{
  description = "dspeer: peer-to-peer federation of Parquet datasets";

  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs?ref=nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs =
    {
      self,
      nixpkgs,
      flake-utils,
    }:
    flake-utils.lib.eachDefaultSystem (
      system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
        cargoToml = fromTOML (builtins.readFile ./peer-dataset-federation/node/Cargo.toml);

        dspeer = pkgs.rustPlatform.buildRustPackage {
          pname = cargoToml.package.name;
          version = cargoToml.package.version;
          src = ./peer-dataset-federation/node;
          cargoLock.lockFile = ./peer-dataset-federation/node/Cargo.lock;

          meta = {
            description = "Peer-to-peer federation of Parquet datasets (node agent)";
            homepage = "https://github.com/nipreps/dspeer";
            license = pkgs.lib.getLicenseFromSpdxId cargoToml.package.license;
            mainProgram = cargoToml.package.name;
          };
        };

      in
      {
        packages = {
          inherit dspeer;
          default = dspeer;
        };

        devShells.default = pkgs.mkShell {
          inputsFrom = [ dspeer ];
          packages = with pkgs; [
            clippy
            rustfmt
            rust-analyzer
            python314
            uv
            curl
          ];

          # numpy, pyarrow, duckdb, ... need these
          LD_LIBRARY_PATH = pkgs.lib.makeLibraryPath [
            pkgs.stdenv.cc.cc.lib
            pkgs.zlib
          ];
        };
      }
    );
}
