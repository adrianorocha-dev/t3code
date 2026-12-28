#!/usr/bin/env bash
# Checks what this fork changes on top of upstream: check.sh <upstream commit> [tests|types]
# Runs the changed test files and the tests beside changed source files, so a new patch is covered
# without editing this script.
set -euo pipefail
cd "$(dirname "$0")/../.."
base=${1:?usage: check.sh <upstream commit> [tests|types]}
only=${2:-all}
export PATH="$PWD/node_modules/.bin:$PATH"

mapfile -t changed < <(git diff --name-only --diff-filter=d "$base" HEAD -- 'apps/**/*.ts' 'apps/**/*.tsx' 'packages/**/*.ts' 'packages/**/*.tsx' 'scripts/*.ts')
if ((${#changed[@]} == 0)); then
  echo "No changed code since $base; nothing would be checked." >&2
  exit 1
fi

if [[ $only != types ]]; then
  declare -A tests=()
  for file in "${changed[@]}"; do
    stem=${file%.*}
    for candidate in "$file" "$stem".test.ts "$stem".test.tsx "$stem".*.test.ts "$stem".*.test.tsx; do
      [[ $candidate =~ \.test\.tsx?$ && -f $candidate ]] || continue
      package=$(cut -d/ -f1-2 <<<"$candidate")
      [[ $candidate == scripts/* ]] && package=scripts
      [[ " ${tests[$package]:-} " == *" ${candidate#"$package"/} "* ]] ||
        tests[$package]+=" ${candidate#"$package"/}"
    done
  done
  if ((${#tests[@]} == 0)); then
    echo "No tests cover the patches." >&2
    exit 1
  fi
  failed=()
  for package in "${!tests[@]}"; do
    echo "== $package:${tests[$package]}"
    # shellcheck disable=SC2086 # one argument per file
    (cd "$package" && vp test run ${tests[$package]}) || failed+=("$package")
  done
  if ((${#failed[@]} > 0)); then
    echo "Tests failed in: ${failed[*]}" >&2
    exit 1
  fi
fi

if [[ $only != tests ]]; then
  vp run check "${changed[@]}"
  vp run i18n:check
fi
