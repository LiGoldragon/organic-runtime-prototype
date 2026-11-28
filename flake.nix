{
  description = "The organic runtime prototype: organisms of organs, each a body behind its flow.";

  inputs.base.url = "github:LiGoldragon/build-base";

  # Cargo.nix and crate-hashes.json are generated from Cargo.lock by the build
  # base's crate2nix and committed:
  #   nix run github:LiGoldragon/build-base#crate2nix -- generate
  outputs =
    { self, base }:
    let
      # The organism tests read the lock organism's manifest at
      # CARGO_MANIFEST_DIR/../lock/Cargo.toml, as in the workspace; the check
      # runs them from the test crate's source alone, so the manifest is set
      # beside it where the workspace has it.
      organismTests =
        check: features:
        (check "organism-tests" features).overrideAttrs (attributes: {
          buildCommand = ''
            mkdir -p "$NIX_BUILD_TOP/lock"
            cp ${./lock/Cargo.toml} "$NIX_BUILD_TOP/lock/Cargo.toml"
          ''
          + attributes.buildCommand;
        });
    in
    base.lib.workspaceOutputs {
      cargoNix = ./Cargo.nix;
      memberChecks =
        { check, ... }:
        {
          # The runtime's datom encoding of Rejection compiles and lints.
          organic-runtime = check "organic-runtime" [ "datom" ];
          # The organism tests without features.
          organism-tests = organismTests check [ "default" ];
        };
      extraChecks =
        { check, ... }:
        {
          # The organism tests with the introspective organs.
          organism-tests-introspective = organismTests check [ "introspective" ];
        };
    };
}
