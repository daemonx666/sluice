#!/bin/sh
set -eu

if [ "$(uname -s)" != "Darwin" ]; then
    printf '%s\n' 'This packaging script requires macOS.' >&2
    exit 1
fi
if [ "$#" -ne 3 ]; then
    printf '%s\n' 'Usage: sh scripts/package-macos-desktop.sh <existing-binary> <new.app> <absolute-existing-config-path>' >&2
    exit 2
fi

binary_path=$1
bundle_path=$2
config_path=$3
case "$config_path" in
    /*) ;;
    *) printf '%s\n' 'The configuration path must be absolute.' >&2; exit 2 ;;
esac
case "$bundle_path" in
    *.app) ;;
    *) printf '%s\n' 'The destination must end in .app.' >&2; exit 2 ;;
esac
case "$binary_path" in
    /*) ;;
    *) binary_path="$(pwd -P)/$binary_path" ;;
esac
case "$bundle_path" in
    /*) ;;
    *) bundle_path="$(pwd -P)/$bundle_path" ;;
esac
newline='
'
carriage_return=$(printf '\r')
case "$binary_path$bundle_path$config_path" in
    *"$newline"*|*"$carriage_return"*) printf '%s\n' 'Paths cannot contain line breaks.' >&2; exit 2 ;;
esac
if [ ! -f "$binary_path" ] || [ ! -x "$binary_path" ]; then
    printf '%s\n' 'The binary must be an existing executable file.' >&2
    exit 2
fi
if [ ! -f "$config_path" ] || [ ! -r "$config_path" ]; then
    printf '%s\n' 'The configuration must be an existing readable file.' >&2
    exit 2
fi

umask 077
if ! mkdir "$bundle_path"; then
    printf '%s\n' 'Could not create a new application directory.' >&2
    exit 1
fi
mkdir "$bundle_path/Contents"
mkdir "$bundle_path/Contents/MacOS"
mkdir "$bundle_path/Contents/Resources"
cp "$binary_path" "$bundle_path/Contents/Resources/sluice"
chmod 700 "$bundle_path/Contents/Resources/sluice"
printf '%s\n' "$config_path" > "$bundle_path/Contents/Resources/config-path"
cat > "$bundle_path/Contents/Info.plist" <<'PLIST'
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>CFBundleDevelopmentRegion</key><string>en</string>
    <key>CFBundleExecutable</key><string>launcher</string>
    <key>CFBundleIdentifier</key><string>org.sluice.desktop</string>
    <key>CFBundleInfoDictionaryVersion</key><string>6.0</string>
    <key>CFBundleName</key><string>Sluice</string>
    <key>CFBundlePackageType</key><string>APPL</string>
    <key>CFBundleShortVersionString</key><string>1.0</string>
    <key>CFBundleVersion</key><string>1</string>
    <key>LSUIElement</key><true/>
</dict>
</plist>
PLIST
cat > "$bundle_path/Contents/MacOS/launcher" <<'LAUNCHER'
#!/bin/sh
set -eu
resources_dir=$(CDPATH= cd "$(dirname "$0")/../Resources" && pwd -P)
IFS= read -r config_path < "$resources_dir/config-path"
if [ -z "$config_path" ] || [ ! -f "$config_path" ] || [ ! -r "$config_path" ]; then
    printf '%s\n' 'Sluice configuration is unavailable.' >&2
    exit 1
fi
SLUICE_CONFIG=$config_path
export SLUICE_CONFIG
cd "$(dirname "$config_path")"
exec "$resources_dir/sluice" desktop
LAUNCHER
chmod 700 "$bundle_path/Contents/MacOS/launcher"
printf 'Created %s\n' "$bundle_path"
