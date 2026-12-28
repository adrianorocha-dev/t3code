#!/usr/bin/env bash
# Sets this machine up to get its T3 Code updates from the builds in ~/t3code-builds. Run it once per
# machine, and again when it or update-feed.py changes. It never restarts T3 Code.
#   Linux: serves the builds to the t3code.service server, from the server's next start.
#   Mac:   serves the builds to the app, and builds a new app when there is one.
set -euo pipefail
cd "$(dirname "$0")/../.."

BUILDS=${T3CODE_BUILDS_DIR:-$HOME/t3code-builds}
PORT=${T3CODE_UPDATE_FEED_PORT:-47831}

[[ $(git config --get t3code.nightly || true) == true ]] || {
  echo "$PWD is not the nightly clone (git config t3code.nightly true)." >&2
  exit 1
}
mkdir -p "$BUILDS"
# A copy, because the nightly run changes the files in this clone.
cp scripts/personal/update-feed.py "$BUILDS/update-feed.py"

setup_linux() {
  local units=$HOME/.config/systemd/user
  mkdir -p "$units/t3code.service.d"
  cat > "$units/t3code-update-feed.service" << EOF
[Unit]
Description=T3 Code updates from $BUILDS, for this machine only

[Service]
ExecStart=/usr/bin/python3 -I "$BUILDS/update-feed.py" "$BUILDS" $PORT
Restart=always
RestartSec=5

[Install]
WantedBy=default.target
EOF
  cat > "$units/t3code.service.d/update-feed.conf" << EOF
[Service]
Environment=T3CODE_RELEASE_BASE_URL=http://127.0.0.1:$PORT
EOF
  systemctl --user daemon-reload
  systemctl --user enable t3code-update-feed.service
  systemctl --user restart t3code-update-feed.service
  echo "Done. T3 Code uses it from its next start."
}

# launch_agent <label> <schedule keys> <argument>...
launch_agent() {
  local label=$1 schedule=$2 plist="$HOME/Library/LaunchAgents/$1.plist" argument
  shift 2
  mkdir -p "$HOME/Library/LaunchAgents"
  {
    cat << EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>$label</string>
  <key>ProgramArguments</key><array>
EOF
    for argument in "$@"; do echo "    <string>$argument</string>"; done
    cat << EOF
  </array>
  <key>EnvironmentVariables</key><dict><key>PATH</key><string>$PATH</string></dict>
  <key>StandardOutPath</key><string>$BUILDS/${label##*.}.log</string>
  <key>StandardErrorPath</key><string>$BUILDS/${label##*.}.log</string>
  $schedule
</dict></plist>
EOF
  } > "$plist"
  plutil -lint -s "$plist"
  launchctl bootout "gui/$(id -u)/$label" 2> /dev/null || true
  launchctl bootstrap "gui/$(id -u)" "$plist"
}

setup_mac() {
  launch_agent local.t3code.update-feed '<key>KeepAlive</key><true/>' \
    /usr/bin/python3 -I "$BUILDS/update-feed.py" "$BUILDS" "$PORT"
  # caffeinate keeps the Mac awake during a build only.
  launch_agent local.t3code.mac-build \
    '<key>RunAtLoad</key><true/><key>StartInterval</key><integer>3600</integer><key>Nice</key><integer>10</integer>' \
    /usr/bin/caffeinate -i /bin/bash "$PWD/scripts/personal/mac-build.sh"
  echo "Done. Building starts now if there is a new version. Log: $BUILDS/mac-build.log"
}

case "$(uname -s)" in
  Linux) setup_linux ;;
  Darwin) setup_mac ;;
  *)
    echo "Only Linux and macOS are supported." >&2
    exit 1
    ;;
esac
