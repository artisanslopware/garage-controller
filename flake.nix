{
  description = "A complementary Kubernetes controller for Garage";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    systems.url = "github:nix-systems/default";
    flake-parts.url = "github:hercules-ci/flake-parts";
    flake-compat.url = "https://flakehub.com/f/edolstra/flake-compat/1.tar.gz";
    treefmt-nix.url = "github:numtide/treefmt-nix";
  };

  outputs =
    inputs@{ flake-parts, systems, ... }:
    flake-parts.lib.mkFlake { inherit inputs; } {
      systems = import systems;
      imports = [
        inputs.treefmt-nix.flakeModule
      ];

      perSystem =
        {
          pkgs,
          system,
          ...
        }:
        let
          goVersion = builtins.replaceStrings [ "\n" "\r" ] [ "" "" ] (builtins.readFile ./.go-version);

          goOverlay = final: prev: {
            go = prev."go_${builtins.replaceStrings [ "." ] [ "_" ] goVersion}";
          };
        in
        {
          _module.args.pkgs = import inputs.nixpkgs {
            inherit system;
            overlays = [ goOverlay ];
            config = { };
          };

          devShells = {
            default = pkgs.mkShell {
              name = "garage-controller-dev";

              buildInputs =
                (with pkgs; [
                  go
                  gopls
                  git
                  gnumake
                  bats
                  kubectl
                  kubernetes-helm
                  kubernetes-helmPlugins.helm-unittest
                  actionlint
                  yamllint
                  shellcheck
                ])
                ++ pkgs.lib.optional pkgs.stdenv.hostPlatform.isLinux pkgs.garage_2;

              HELM_PLUGINS = "${pkgs.kubernetes-helmPlugins.helm-unittest}";
              CGO_ENABLED = "0";
            };

            e2e-checks = pkgs.mkShell {
              name = "garage-controller-e2e-checks";

              packages = with pkgs; [
                curl
                docker-client
                go
                gnumake
                jq
                kind
                kubectl
                kubernetes-helm
              ];
              CGO_ENABLED = "0";
            };

            shell-checks = pkgs.mkShell {
              name = "garage-controller-shell-checks";

              packages = with pkgs; [
                gnumake
                bats
                shellcheck
                yamllint
                actionlint
              ];
            };

            helm-checks = pkgs.mkShell {
              name = "garage-controller-helm-checks";

              packages = with pkgs; [
                kubernetes-helm
                kubernetes-helmPlugins.helm-unittest
              ];
              HELM_PLUGINS = "${pkgs.kubernetes-helmPlugins.helm-unittest}";
            };

            garage-checks = pkgs.mkShell {
              name = "garage-controller-garage-checks";

              packages =
                (with pkgs; [
                  go
                  gnumake
                ])
                ++ pkgs.lib.optional pkgs.stdenv.hostPlatform.isLinux pkgs.garage_2
                ++ pkgs.lib.optional (!pkgs.stdenv.hostPlatform.isLinux) pkgs.docker-client;
            };
          };

          treefmt = {
            programs.nixfmt.enable = pkgs.lib.meta.availableOn pkgs.stdenv.buildPlatform pkgs.nixfmt.compiler;
            programs.nixfmt.package = pkgs.nixfmt;
            programs.gofmt.enable = true;
          };
        };
    };
}
