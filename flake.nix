{
  description = "Foregent — minimal, code-configured, Linear-driven multi-agent coding system";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forAllSystems (pkgs:
        let
          foregent = pkgs.buildGoModule {
            pname = "foregent";
            version = "0.1.0";
            src = self;
            subPackages = [ "cmd/foregent" ];
            vendorHash = "sha256-sNLHDoJ05f2jneO/F2Ue38TdkB7j4usYm+lcfOY8Svo=";
            ldflags = [ "-s" "-w" ];
            meta = with pkgs.lib; {
              description = "Linear-driven multi-agent coding Coordinator and Worker";
              mainProgram = "foregent";
            };
          };
        in
        {
          default = foregent;
          foregent = foregent;
        });

      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [
            go
            git
            gh
          ];
        };
      });

      homeManagerModules.foregent-worker = { pkgs, lib, ... }: {
        imports = [ ./deploy/nix/worker-module.nix ];
        services.foregent-worker.package =
          lib.mkDefault self.packages.${pkgs.stdenv.hostPlatform.system}.default;
      };
    };
}
