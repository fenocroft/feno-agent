{
  description = "Feno background agent daemon, CLI, and static sandbox guest";
  inputs.nixpkgs.url = "github:NixOS/nixpkgs/a349d4b3ce421fa2a68b233bf13609665ebf0884";

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" ];
      version = (builtins.fromTOML (builtins.readFile ./Cargo.toml)).workspace.package.version;
      src = self.outPath;
      cargoLock.lockFile = ./Cargo.lock;
    in {
      packages = nixpkgs.lib.genAttrs systems (system:
        let
          pkgs = import nixpkgs { inherit system; };
          guest = pkgs.pkgsStatic.rustPlatform.buildRustPackage {
            pname = "feno-croft";
            inherit version src cargoLock;
            cargoBuildFlags = [ "-p" "feno-croft" ];
            doCheck = false;
            meta.license = pkgs.lib.licenses.asl20;
            postInstall = ''
              install -Dm644 LICENSE "$out/share/doc/feno-croft/LICENSE"
            '';
          };
          host = pkgs.rustPlatform.buildRustPackage {
            pname = "feno";
            inherit version src cargoLock;
            nativeBuildInputs = [ pkgs.makeWrapper ];
            cargoBuildFlags = [ "-p" "feno" "-p" "fenod" "-p" "xtask" ];
            doCheck = false;
            meta.license = pkgs.lib.licenses.asl20;
            preBuild = ''
              unset AWS_LC_SYS_USE_SYSTEM LIBSQLITE3_SYS_USE_PKG_CONFIG
            '';
            postInstall = ''
              install -Dm755 ${guest}/bin/feno-croft "$out/libexec/feno/feno-croft"
              install -Dm644 config/fenod.example.toml "$out/share/feno/fenod.example.toml"
              install -Dm644 Containerfile.croft "$out/share/feno/Containerfile.croft"
              install -Dm644 LICENSE "$out/share/doc/feno/LICENSE"
              "$out/bin/xtask" dist-assets --out-dir assets
              rm "$out/bin/xtask"
              install -Dm644 assets/feno.bash "$out/share/bash-completion/completions/feno"
              install -Dm644 assets/_feno "$out/share/zsh/site-functions/_feno"
              install -Dm644 assets/feno.fish "$out/share/fish/vendor_completions.d/feno.fish"
              install -Dm644 assets/feno.1.gz "$out/share/man/man1/feno.1.gz"
              install -Dm644 assets/fenod.1.gz "$out/share/man/man1/fenod.1.gz"
              wrapProgram "$out/bin/fenod" --suffix PATH : ${pkgs.lib.makeBinPath [ pkgs.git pkgs.ripgrep ]}
            '';
          };
        in {
          default = host;
          feno = host;
          feno-croft = guest;
        });

      homeManagerModules.feno = { config, lib, pkgs, ... }:
        let
          cfg = config.services.feno;
          toml = pkgs.formats.toml {};
        in {
          options.services.feno = {
            enable = lib.mkEnableOption "the fenod user service";
            package = lib.mkPackageOption self.packages.${pkgs.stdenv.hostPlatform.system} "feno" {};
            settings = lib.mkOption {
              type = toml.type;
              description = "Settings written to the per-user fenod.toml.";
              default = { daemon = {}; };
            };
            extraPackages = lib.mkOption {
              type = lib.types.listOf lib.types.package;
              description = "Optional daemon PATH entries, such as podman or passt.";
              default = [];
            };
          };
          config = lib.mkIf cfg.enable {
            home.packages = [ cfg.package ];
            xdg.configFile."feno/fenod.toml".source = toml.generate "fenod.toml" cfg.settings;
            systemd.user.services.fenod = {
              Unit.Description = "Feno background agent daemon";
              Service = {
                ExecStart = "${cfg.package}/bin/fenod";
                Environment = [ "FENO_CONFIG_DIR=${config.xdg.configHome}/feno" ]
                  ++ lib.optional (cfg.extraPackages != [])
                    "PATH=${lib.makeBinPath cfg.extraPackages}:/run/current-system/sw/bin:/usr/bin:/bin";
                Restart = "on-failure";
                RuntimeDirectory = "feno";
                RuntimeDirectoryMode = "0700";
              };
              Install.WantedBy = [ "default.target" ];
            };
          };
        };
    };
}
