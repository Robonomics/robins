{
  lib,
  stdenv,
  rustPlatform,
}:

rustPlatform.buildRustPackage {
  pname = "pubsubd";
  version = (builtins.fromTOML (builtins.readFile ../../../crates/pubsubd/Cargo.toml)).package.version;

  cargoLock.lockFile = ../../../Cargo.lock;
  src = lib.cleanSource ../../..;
  doCheck = false; # Integration tests require network access.

  buildType = "production";
  buildAndTestSubdir = "crates/pubsubd";

  postInstall = lib.optionalString stdenv.hostPlatform.isLinux ''
    install -Dm644 crates/pubsubd/pubsubd.service "$out/lib/systemd/system/pubsubd.service"
    substituteInPlace "$out/lib/systemd/system/pubsubd.service" \
      --replace-fail /usr/bin/pubsubd "$out/bin/pubsubd"
  '';

  meta = with lib; {
    mainProgram = "pubsubd";
    description = "Lightweight libp2p gossipsub relay";
    license = licenses.asl20;
    homepage = "https://github.com/airalab/robins";
    maintainers = with maintainers; [ akru ];
    platforms = intersectLists platforms.unix (
      platforms.aarch64 ++ platforms.x86
    );
  };
}
