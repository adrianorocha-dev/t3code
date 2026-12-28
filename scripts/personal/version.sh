#!/usr/bin/env bash
# Maps between upstream nightly tags and this fork's build tags.
#   version.sh build-tag v0.1.19-nightly.20261228.6924 1   -> personal/v0.1.19-nightly.20261228.692401
#   version.sh upstream-tag personal/v0.1.19-nightly.20261228.692401 -> v0.1.19-nightly.20261228.6924
# T3 Code only offers updates between versions of the form <version>-nightly.<date>.<number>, so the
# last two digits count our builds of the same nightly.
set -euo pipefail

case "${1:-}" in
  build-tag)
    if [[ ! $3 =~ ^[0-9]{1,2}$ || ! $2 =~ ^v([0-9.]+)-nightly\.([0-9]{8})\.([0-9]+)$ ]]; then
      echo "Cannot build a version from '$2' and '$3'." >&2
      exit 1
    fi
    printf 'personal/v%s-nightly.%s.%s%02d\n' "${BASH_REMATCH[@]:1:3}" "$((10#$3))"
    ;;
  upstream-tag)
    if [[ ! $2 =~ ^personal/v([0-9.]+)-nightly\.([0-9]{8})\.([0-9]+)[0-9]{2}$ ]]; then
      echo "'$2' is not a build tag." >&2
      exit 1
    fi
    printf 'v%s-nightly.%s.%s\n' "${BASH_REMATCH[@]:1:3}"
    ;;
  *)
    echo "usage: version.sh build-tag <nightly tag> <0-99> | upstream-tag <build tag>" >&2
    exit 1
    ;;
esac
