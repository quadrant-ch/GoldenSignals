{ pkgs ? import <nixpkgs> {}, parquet ? true }:
pkgs.mkShell {
  GS_CA_BUNDLE = "${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt";
  packages = with pkgs; [ pkg-config curl patchelf ] ++ lib.optional parquet arrow-cpp;
}
