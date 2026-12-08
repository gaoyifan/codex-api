{
  self,
  nixpkgs,
  system,
}:
let
  pkgs = import nixpkgs { inherit system; };
  testPackage = pkgs.writeShellScriptBin "codex-api" "exit 0";
  evaluated = nixpkgs.lib.nixosSystem {
    inherit system;
    modules = [
      self.nixosModules.default
      {
        system.stateVersion = "26.05";
        services.codex-api = {
          enable = true;
          package = testPackage;
          settings = {
            server.listen = "127.0.0.1:8080";
            state.path = "/var/lib/codex-api/state.sqlite3";
            upstream.accounts = {
              default = "/run/agenix/codex-api-auth";
              second = "/run/agenix/codex-api-second";
            };
            model_prices."gpt-5.6-sol".max_reasoning_effort = "high";
            api_keys = [
              {
                id = "test";
                secret_file = "/run/agenix/codex-api-key";
              }
            ];
          };
        };
      }
    ];
  };
  config = evaluated.config;
in
assert
  config.systemd.services.codex-api.serviceConfig.ExecStart == "${testPackage}/bin/codex-api serve";
assert
  config.systemd.services.codex-api.environment.CODEX_API_CONFIG
  == config.environment.sessionVariables.CODEX_API_CONFIG;
assert
  toString config.environment.etc."codex-api/config.toml".source
  == config.environment.sessionVariables.CODEX_API_CONFIG;
assert builtins.elem testPackage config.environment.systemPackages;
assert config.users.users.codex-api.isSystemUser;
assert config.users.users.codex-api.group == "codex-api";
assert config.systemd.services.codex-api.serviceConfig.User == "codex-api";
assert config.systemd.services.codex-api.serviceConfig.Group == "codex-api";
assert
  config.services.codex-api.settings.model_prices."gpt-6.1-sol" == {
    input_usd_per_million = "2.00";
    cached_input_usd_per_million = "0.10";
    output_usd_per_million = "10.00";
  };
assert
  config.services.codex-api.settings.model_prices."gpt-6-sol" == {
    input_usd_per_million = "2.00";
    cached_input_usd_per_million = "0.20";
    output_usd_per_million = "10.00";
  };
assert
  config.services.codex-api.settings.model_prices."gpt-6-luna" == {
    input_usd_per_million = "0.10";
    cached_input_usd_per_million = "0.01";
    output_usd_per_million = "0.50";
  };
pkgs.runCommand "codex-api-nixos-module-test" { } ''
  grep -F '[model_prices."gpt-6.1-sol"]' \
    ${config.systemd.services.codex-api.environment.CODEX_API_CONFIG}
  grep -F 'fallback_model = "gpt-5.6-luna"' \
    ${config.systemd.services.codex-api.environment.CODEX_API_CONFIG}
  grep -F '[model_prices.gpt-6-astra]' \
    ${config.systemd.services.codex-api.environment.CODEX_API_CONFIG}
  grep -F 'input_usd_per_million = "10.00"' \
    ${config.systemd.services.codex-api.environment.CODEX_API_CONFIG}
  grep -F 'cached_input_usd_per_million = "1.00"' \
    ${config.systemd.services.codex-api.environment.CODEX_API_CONFIG}
  grep -F 'output_usd_per_million = "50.00"' \
    ${config.systemd.services.codex-api.environment.CODEX_API_CONFIG}
  grep -F 'secret_file = "/run/agenix/codex-api-key"' \
    ${config.systemd.services.codex-api.environment.CODEX_API_CONFIG}
  grep -F 'default = "/run/agenix/codex-api-auth"' \
    ${config.environment.etc."codex-api/config.toml".source}
  grep -F 'second = "/run/agenix/codex-api-second"' \
    ${config.environment.etc."codex-api/config.toml".source}
  grep -F '[model_prices.' \
    ${config.systemd.services.codex-api.environment.CODEX_API_CONFIG}
  grep -F 'input_usd_per_million = ' \
    ${config.systemd.services.codex-api.environment.CODEX_API_CONFIG}
  grep -F 'cached_input_usd_per_million = ' \
    ${config.systemd.services.codex-api.environment.CODEX_API_CONFIG}
  grep -F 'output_usd_per_million = ' \
    ${config.systemd.services.codex-api.environment.CODEX_API_CONFIG}
  grep -F 'max_reasoning_effort = "high"' \
    ${config.systemd.services.codex-api.environment.CODEX_API_CONFIG}
  touch $out
''
