#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
APP="bloodynotes"
VERSION="0.1.2"
ARCH="$(dpkg --print-architecture 2>/dev/null || uname -m)"
OUT_DIR="$ROOT/dist-linux"

echo "==> Checking Blood toolchain"
if ! command -v blood >/dev/null 2>&1; then
  echo "error: 'blood' not found in PATH. Install Blood 0.0.26 from https://github.com/anomalyco/blood/releases" >&2
  exit 1
fi
blood --version

echo "==> Building $APP for Linux ($ARCH)"
mkdir -p "$OUT_DIR"
cd "$ROOT/$APP"
blood build "$APP.main" --release -o "$OUT_DIR/$APP"
chmod +x "$OUT_DIR/$APP"
echo "==> Built binary: $OUT_DIR/$APP"

if command -v dpkg-deb >/dev/null 2>&1; then
  PKG_ROOT="$OUT_DIR/pkg_${APP}_${VERSION}_${ARCH}"
  rm -rf "$PKG_ROOT"
  mkdir -p "$PKG_ROOT/DEBIAN" \
           "$PKG_ROOT/usr/local/bin" \
           "$PKG_ROOT/usr/local/lib" \
           "$PKG_ROOT/usr/share/applications"

  cp "$OUT_DIR/$APP" "$PKG_ROOT/usr/local/bin/$APP"
  chmod 0755 "$PKG_ROOT/usr/local/bin/$APP"

  if [ -f "/usr/local/lib/libwgpu_native.so" ]; then
    cp /usr/local/lib/libwgpu_native.so "$PKG_ROOT/usr/local/lib/"
    chmod 0644 "$PKG_ROOT/usr/local/lib/libwgpu_native.so"
    cat > "$PKG_ROOT/DEBIAN/postinst" <<'POSTINST'
#!/bin/sh
set -e
ldconfig || true
POSTINST
    chmod 0755 "$PKG_ROOT/DEBIAN/postinst"
  fi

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

  ICON_SRC="$ROOT/assets/bloodynotes-icon.png"
  ICON_256="$ROOT/assets/bloodynotes-icon-256.png"
  if [ -f "$ICON_SRC" ]; then
    mkdir -p "$PKG_ROOT/usr/share/icons/hicolor/512x512/apps"
    cp "$ICON_SRC" "$PKG_ROOT/usr/share/icons/hicolor/512x512/apps/$APP.png"
    ICON_LINE="Icon=$APP"
  else
    ICON_LINE=""
  fi
  if [ -f "$ICON_256" ]; then
    mkdir -p "$PKG_ROOT/usr/share/icons/hicolor/256x256/apps"
    cp "$ICON_256" "$PKG_ROOT/usr/share/icons/hicolor/256x256/apps/$APP.png"
  fi

  cat > "$PKG_ROOT/usr/share/applications/bloodynotes.desktop" <<EOF
[Desktop Entry]
Type=Application
Name=Bloodynotes
Comment=Fast native notepad written in Blood
Exec=/usr/local/bin/bloodynotes %F
${ICON_LINE}
Terminal=false
Categories=Utility;TextEditor;
MimeType=text/plain;application/rtf;
EOF

  DEB="$OUT_DIR/${APP}_${VERSION}_${ARCH}.deb"
  dpkg-deb --build "$PKG_ROOT" "$DEB"
  echo "==> Built Debian package: $DEB"
fi

echo "==> Done."
