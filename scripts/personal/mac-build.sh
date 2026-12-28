#!/usr/bin/env bash
# Builds the Mac app from the published personal/patches, signs it with this Mac's own Developer ID,
# and puts it where the installed app looks for updates. setup.sh has launchd run it every hour.
# See "Nightly sync and build" in PATCH.md. Runs under the bash 3.2 that macOS ships.
set -euo pipefail

BRANCH=personal/patches
BUILDS=${T3CODE_BUILDS_DIR:-$HOME/t3code-builds}
PORT=${T3CODE_UPDATE_FEED_PORT:-47831}
CHECK_PORT=47832
KEEP_BUILDS=3
MAX_FAILURES=3

say() { printf '%s %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*"; }

main() {
  cd "$(dirname "$0")/../.."
  # The run discards local commits and files, so it only works in a clone set aside for it.
  [[ $(git config --get t3code.nightly || true) == true ]] || {
    say "STOPPED: $PWD is not the nightly clone (git config t3code.nightly true)."
    exit 1
  }

  if [[ ${1:-} != --checked-out ]]; then
    git fetch -q --no-tags origin "+refs/heads/$BRANCH:refs/remotes/origin/$BRANCH" '+refs/tags/personal/*:refs/tags/personal/*'
    local tag
    tag=$(git tag --points-at "origin/$BRANCH" 'personal/v*-nightly.*' | sort -V | tail -n 1)
    [[ -n $tag ]] || exit 0
    version=${tag#personal/v}
    grep -qx "version: $version" "$BUILDS/nightly-mac.yml" 2> /dev/null && exit 0
    (($(failures) < MAX_FAILURES)) || exit 0
    [[ $(pmset -g batt) == *"AC Power"* ]] || exit 0
    git reset -q --hard
    git clean -fdq
    git checkout -q --detach "$tag"
    # Go on with the script that belongs to this version.
    exec bash scripts/personal/mac-build.sh --checked-out "$version"
  fi

  version=$2
  trap failed EXIT
  say "Building $version."
  build
  check
  publish
  trap - EXIT
  rm -f "$BUILDS/.mac-build-failures"
  say "DONE: $version is ready. T3 Code offers it within an hour."
}

# Prints how often building this version failed.
failures() {
  local failed_version="" count=0
  read -r failed_version count 2> /dev/null < "$BUILDS/.mac-build-failures" || true
  [[ $failed_version == "$version" ]] && printf '%s' "$count" || printf 0
}

failed() {
  local count
  [[ -z ${server:-} ]] || kill "$server" 2> /dev/null || true
  [[ -z ${mount:-} ]] || hdiutil detach "$mount" -force > /dev/null || true
  count=$(($(failures) + 1))
  printf '%s %s\n' "$version" "$count" > "$BUILDS/.mac-build-failures"
  say "FAILED: $version, attempt $count of $MAX_FAILURES. The last good build is still in place."
  ((count < MAX_FAILURES)) ||
    osascript -e "display notification \"Log: ~/t3code-builds/mac-build.log\" with title \"The T3 Code build for this Mac failed\"" || true
}

build() {
  out="$PWD/release-personal"
  rm -rf "$out"
  # .env.example holds the public T3 Connect identifiers, the same ones official builds use.
  cp .env.example .env
  CI=true vp install --frozen-lockfile --filter=t3... --filter=@t3tools/web... --filter=@t3tools/desktop... --filter=@t3tools/scripts...
  node scripts/update-release-package-versions.ts "$version"
  T3CODE_TELEMETRY_CHANNEL=dev vp run build:desktop:bundle
  # The mock update option is upstream's way to build an app that looks for updates on localhost.
  T3CODE_MACOS_PROVISIONING_PROFILE=none node scripts/build-desktop-artifact.ts \
    --platform mac --target dmg --arch arm64 --build-version "$version" --output-dir "$out" \
    --skip-build --signed --mock-updates --mock-update-server-port "$PORT"
}

check() {
  local app executable
  grep -qx "version: $version" "$out/nightly-mac.yml"
  mount=$(mktemp -d)
  hdiutil attach -quiet -nobrowse -readonly -mountpoint "$mount" "$out"/*.dmg
  app=$(ls -d "$mount"/*.app)
  codesign --verify --deep --strict "$app"
  # Squirrel only installs an update signed by the same team as the running app.
  # Not `| grep -q`: it stops reading early, codesign dies of SIGPIPE, and pipefail fails the check.
  [[ $(codesign -d --verbose=2 "$app" 2>&1) == *"Authority=Developer ID Application"* ]]
  grep -q "^url: http://localhost:$PORT\$" "$app/Contents/Resources/app-update.yml"
  executable=$(/usr/libexec/PlistBuddy -c "Print :CFBundleExecutable" "$app/Contents/Info.plist")
  check_server "$app/Contents/MacOS/$executable" "$app/Contents/Resources/app.asar/apps/server/dist/bin.mjs"
  hdiutil detach -quiet "$mount"
  mount=""
}

# Starts the packaged server on upstream's test database. smoke-desktop-app.ts would open the whole
# app, but on macOS that shares its profile with the app the user has open.
check_server() {
  local executable=$1 entry=$2 home answer=""
  home=$(mktemp -d)
  mkdir -p "$home/t3/userdata"
  cp scripts/fixtures/desktop-launch/statev2.sqlite "$home/t3/userdata/"
  (
    cd "$home"
    exec env -i HOME="$home" PATH=/usr/bin:/bin T3CODE_HOME="$home/t3" T3CODE_TELEMETRY_ENABLED=false \
      ELECTRON_RUN_AS_NODE=1 "$executable" "$entry" serve --host 127.0.0.1 --port "$CHECK_PORT" --no-browser
  ) > "$out/server-check.log" 2>&1 &
  server=$!
  for _ in $(seq 60); do
    # -f: the server answers 503 while it still migrates the database.
    answer=$(curl -sf -m 5 "http://127.0.0.1:$CHECK_PORT/.well-known/t3/environment" || true)
    [[ -n $answer ]] && break
    sleep 1
  done
  kill "$server" 2> /dev/null || true
  wait "$server" || true
  server=""
  rm -r "$home"
  [[ $answer == *"\"serverVersion\":\"$version\""* ]] || {
    say "The packaged server did not start. Its log: $out/server-check.log"
    return 1
  }
}

publish() {
  mkdir -p "$BUILDS/v$version"
  mv -f "$out"/*.dmg "$BUILDS/v$version/"
  mv -f "$out"/*.zip "$out"/*.zip.blockmap "$BUILDS/"
  # Last, because this is what makes the app offer the build.
  mv -f "$out/nightly-mac.yml" "$BUILDS/nightly-mac.yml"

  local old
  (cd "$BUILDS" && ls -d v*-nightly.*) | sort -V | tail -r | tail -n "+$((KEEP_BUILDS + 1))" |
    while read -r old; do
      rm -r "${BUILDS:?}/$old"
      rm -f "$BUILDS/T3-Code-${old#v}-arm64.zip" "$BUILDS/T3-Code-${old#v}-arm64.zip.blockmap"
    done
}

main "$@"
exit
