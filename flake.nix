{
  description = "Single-node microVM engine, sandbox service, and static Rust guest";
  inputs.nixpkgs.url = "github:NixOS/nixpkgs/319e4cebef10cbb636c6ea392137b52ad105336a";
  outputs =
    { self, nixpkgs }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      eachSystem = nixpkgs.lib.genAttrs systems;
    in
    {
      devShells = eachSystem (
        system:
        let
          pkgs = import nixpkgs { inherit system; };
        in
        {
          default = import ./nix/devshell.nix { inherit pkgs; };
        }
      );

      packages = eachSystem (
        system:
        let
          pkgs = import nixpkgs { inherit system; };
        in
        import ./nix/packages.nix { inherit pkgs self; }
      );

      apps = eachSystem (
        system:
        let
          pkg = self.packages.${system}.silo;
        in
        {
          silo = {
            type = "app";
            program = "${pkg}/bin/silo";
            meta.description = "Silo single-host microVM sandbox daemon";
          };
          silo-egress = {
            type = "app";
            program = "${pkg}/bin/silo-egress";
            meta.description = "Silo unprivileged vsock egress proxy and credential injector";
          };
          siloctl = {
            type = "app";
            program = "${pkg}/bin/siloctl";
            meta.description = "Silo business and local administration CLI";
          };
        }
      );

      nixosModules.silo = import ./nix/module.nix self;
    };
}
