#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
APP="bloodynotes"
VERSION="0.1.1"
ARCH="$(dpkg --print-architecture 2>/dev/null || uname -m)"
OUT_DIR="$ROOT/dist-linux"

echo "==> Checking Blood toolchain"
if ! command -v blood >/dev/null 2>&1; then
  echo "error: 'blood' not found in PATH. Install Blood 0.0.26 from https://github.com/anomalyco/blood/releases" >&2
  exit 1
fi
blood --version

echo "==> Building $APP for Linux ($ARCH)"
cd "$ROOT/$APP"
blood build --release

BIN="$ROOT/$APP/target/release/$APP"
if [ ! -f "$BIN" ]; then
  BIN="$(find "$ROOT/$APP/target" -maxdepth 3 -type f -name "$APP" -executable 2>/dev/null | head -n 1 || true)"
fi
if [ -z "${BIN:-}" ] || [ ! -f "$BIN" ]; then
  echo "error: built binary not found under $APP/target" >&2
  exit 1
fi

mkdir -p "$OUT_DIR"
cp "$BIN" "$OUT_DIR/$APP"
chmod +x "$OUT_DIR/$APP"
echo "==> Copied binary: $OUT_DIR/$APP"

if command -v dpkg-deb >/dev/null 2>&1; then
  PKG_ROOT="$OUT_DIR/pkg_${APP}_${VERSION}_${ARCH}"
  rm -rf "$PKG_ROOT"
  mkdir -p "$PKG_ROOT/DEBIAN" \
           "$PKG_ROOT/usr/local/bin" \
           "$PKG_ROOT/usr/share/applications"

  cp "$OUT_DIR/$APP" "$PKG_ROOT/usr/local/bin/$APP"
  chmod 0755 "$PKG_ROOT/usr/local/bin/$APP"

  cat > "$PKG_ROOT/DEBIAN/control" <<EOF
Package: bloodynotes
Version: ${VERSION}
Section: editors
Priority: optional
Architecture: ${ARCH}
Maintainer: Bloody Linux Port
Description: Fast native notepad written in Blood (Zorin / Ubuntu / Debian)
 Opens gigabyte text files right away with tabs, find/replace regex,
 syntax highlighting, and rich text support.
Recommends: zenity, wl-clipboard | xclip, fonts-dejavu-core
EOF

  cat > "$PKG_ROOT/usr/share/applications/bloodynotes.desktop" <<'EOF'
[Desktop Entry]
Type=Application
Name=Bloodynotes
Comment=Fast native notepad written in Blood
Exec=/usr/local/bin/bloodynotes %F
Terminal=false
Categories=Utility;TextEditor;
MimeType=text/plain;application/rtf;
EOF

  DEB="$OUT_DIR/${APP}_${VERSION}_${ARCH}.deb"
  dpkg-deb --build "$PKG_ROOT" "$DEB"
  echo "==> Built Debian package: $DEB"
fi

echo "==> Done."
