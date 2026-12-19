#!/bin/bash
set -euo pipefail
SVR_VERSION=8.2.0-lw
BIN_DIR=./bin
BINARY_NAME=ikatago-server
rm -rf "$BIN_DIR" && mkdir -p "$BIN_DIR"

OUT_LINUX="$BINARY_NAME-$SVR_VERSION-linux"
mkdir -p "$BIN_DIR/$OUT_LINUX"
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o "$BIN_DIR/$OUT_LINUX/$BINARY_NAME" .
(cd "$BIN_DIR" && zip -r "$OUT_LINUX.zip" "$OUT_LINUX")

OUT_WIN="$BINARY_NAME-$SVR_VERSION-win64"
mkdir -p "$BIN_DIR/$OUT_WIN"
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o "$BIN_DIR/$OUT_WIN/$BINARY_NAME.exe" .
(cd "$BIN_DIR" && zip -r "$OUT_WIN.zip" "$OUT_WIN")
