# Nix Home Manager module for running a sticky devbox Foregent Worker.
#
# Usage in a Home Manager configuration:
#   imports = [ foregent.homeManagerModules.foregent-worker ];
#   services.foregent-worker = {
#     enable = true;
#     coordinatorUrl = "wss://foregent.example.com/ws/worker";
#     tags = [ "devbox" "rust" ];
#     maxConcurrentRuns = 3;
#     environmentFile = "/run/secrets/foregent-worker.env";
#   };
#
# Note (ADR-0003): Do not configure Linear/GitHub MCP servers in Harness global
# configs on Worker hosts; agents use `gh` and `linearis` CLIs on PATH instead.
# Enable lingering (`sudo loginctl enable-linger <user>`) on the devbox so the
# user service starts at boot and survives SSH logout.
{ config, lib, pkgs, ... }:

let
  cfg = config.services.foregent-worker;

  args =
    [
      "${cfg.package}/bin/foregent"
      "worker"
      "--coordinator"
      cfg.coordinatorUrl
      "--work-root"
      cfg.workRoot
      "--max-concurrent-runs"
      (toString cfg.maxConcurrentRuns)
      "--summary-interval"
      cfg.summaryInterval
      "--summary-cli"
      cfg.summaryCli
      "--log-level"
      cfg.logLevel
    ]
    ++ lib.optionals (cfg.summaryModel != "") [ "--summary-model" cfg.summaryModel ]
    ++ lib.optionals (cfg.workerId != "") [ "--worker-id" cfg.workerId ]
    ++ lib.optionals (cfg.tags != [ ]) [ "--tags" (lib.concatStringsSep "," cfg.tags) ];

  pathEntries =
    [ "${cfg.package}/bin" ]
    ++ (map (p: "${p}/bin") cfg.extraPackages)
    ++ cfg.extraPath
    ++ [
      "${config.home.profileDirectory}/bin"
      "${config.home.homeDirectory}/.local/bin"
      "/run/current-system/sw/bin"
      "/usr/local/bin"
      "/usr/bin"
      "/bin"
    ];
in
{
  options.services.foregent-worker = {
    enable = lib.mkEnableOption "Foregent devbox Worker systemd user service";

    package = lib.mkOption {
      type = lib.types.package;
      description = "The foregent package providing bin/foregent.";
    };

    coordinatorUrl = lib.mkOption {
      type = lib.types.str;
      example = "wss://foregent.example.com/ws/worker";
      description = "Coordinator outbound WebSocket URL.";
    };

    workRoot = lib.mkOption {
      type = lib.types.str;
      default = "${config.home.homeDirectory}/.foregent";
      description = "Local disk root for Repo caches, Dotfiles Overlays, Worktrees, logs, and sessions.json.";
    };

    workerId = lib.mkOption {
      type = lib.types.str;
      default = "";
      description = "Optional stable Worker identifier (defaults to machine hostname).";
    };

    maxConcurrentRuns = lib.mkOption {
      type = lib.types.ints.positive;
      default = 3;
      description = "Maximum concurrent Harness Turns on this Worker.";
    };

    summaryInterval = lib.mkOption {
      type = lib.types.str;
      default = "30s";
      description = "Interval between periodic ephemeral Turn summaries (Go duration string).";
    };

    summaryCli = lib.mkOption {
      type = lib.types.enum [ "claude" "none" ];
      default = "claude";
      description = "Headless summarizer CLI backend (\"claude\" or \"none\").";
    };

    summaryModel = lib.mkOption {
      type = lib.types.str;
      default = "haiku";
      description = "Model ID passed to the headless summary CLI.";
    };

    logLevel = lib.mkOption {
      type = lib.types.enum [ "debug" "info" "warn" "error" ];
      default = "info";
      description = "Worker log level (\"debug\", \"info\", \"warn\", or \"error\"). Overrides FOREGENT_LOG_LEVEL in environmentFile.";
    };

    tags = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ "devbox" ];
      description = "Worker tags matched against Repo worker_tags in Coordinator config.";
    };

    environmentFile = lib.mkOption {
      type = lib.types.str;
      example = "/run/secrets/foregent-worker.env";
      description = ''
        Path to a systemd EnvironmentFile containing FOREGENT_WORKER_TOKEN
        and any Harness auth/cache env vars (e.g. SCCACHE_DIR, RUSTC_WRAPPER).
        GitHub App installation tokens and git bot author identity are injected
        per-Turn by the Coordinator.
      '';
    };

    extraPath = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ ];
      example = [ "/home/user/.local/share/pnpm/bin" ];
      description = ''
        Extra directories added to the Worker service PATH (e.g. pnpm/npm or
        custom tool bin directories holding linearis, dotlink, or Harnesses).
      '';
    };

    extraPackages = lib.mkOption {
      type = lib.types.listOf lib.types.package;
      default = [
        pkgs.git
        pkgs.gh
        pkgs.sccache
      ];
      description = ''
        Packages prepended to the Worker service PATH. Also ensure dotlink,
        linearis, and the desired Harness binaries (agy, claude, codex, pi) are
        installed via extraPackages or the user profile.
      '';
    };
  };

  config = lib.mkIf cfg.enable {
    home.file.".agents/skills/foregent-worker".source =
      lib.mkDefault ../../skills/foregent-worker;

    systemd.user.services.foregent-worker = {
      Unit = {
        Description = "Foregent coding Worker";
      };

      Service = {
        Type = "simple";
        ExecStart = lib.escapeShellArgs args;
        EnvironmentFile = cfg.environmentFile;
        Environment = [
          "PATH=${lib.concatStringsSep ":" pathEntries}"
        ];
        Restart = "always";
        RestartSec = 5;
        # Send SIGTERM only to foregent worker so it marks active Turns interrupted
        # cleanly; systemd SIGKILLs remaining child processes after TimeoutStopSec.
        KillMode = "mixed";
        TimeoutStopSec = 30;
      };

      Install = {
        WantedBy = [ "default.target" ];
      };
    };
  };
}
