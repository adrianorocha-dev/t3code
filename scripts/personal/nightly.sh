#!/usr/bin/env bash
# Moves this fork's patches onto the newest upstream nightly, has GitHub check and build them, and
# downloads the result. See "Nightly sync and build" in PATCH.md.
#
#   nightly.sh             start from the published personal/patches
#   nightly.sh --continue  go on from the commits here, after fixing what stopped the last run
#
# Exit codes: 0 done or nothing new, 10 patches need fixing, 11 GitHub checks or build failed,
# 1 anything else.
set -euo pipefail

BRANCH=personal/patches
WORKFLOW=personal-build.yml
FORK=adrianorocha-dev/t3code
UPSTREAM=pingdotgg/t3code
BUILDS=${T3CODE_BUILDS_DIR:-$HOME/t3code-builds}
KEEP_BUILDS=5

say() { printf '%s\n' "$*"; }
stop() {
  local code=$1
  shift
  printf 'STOPPED: %s\n' "$*" >&2
  exit "$code"
}
rebasing() { [[ -d $(git rev-parse --git-path rebase-merge) || -d $(git rev-parse --git-path rebase-apply) ]]; }

main() {
  local continuing=false
  [[ ${1:-} == --continue ]] && continuing=true

  cd "$(dirname "$0")/../.."
  # The run discards local commits and files, so it only works in a clone set aside for it.
  [[ $(git config --get t3code.nightly || true) == true ]] ||
    stop 1 "$PWD is not the nightly clone (git config t3code.nightly true)."
  exec 9> "$(git rev-parse --git-path nightly.lock)"
  flock -n 9 || stop 1 "Another nightly run is still going."

  git fetch -q --no-tags origin '+refs/heads/main:refs/remotes/origin/main' \
    "+refs/heads/$BRANCH:refs/remotes/origin/$BRANCH" '+refs/tags/personal/*:refs/tags/personal/*'
  git fetch -q --no-tags upstream '+refs/heads/main:refs/remotes/upstream/main'

  mirror_main

  # Only published nightlies: upstream publishes one after its own tests pass.
  local nightly nightly_commit
  nightly=$(gh api "repos/$UPSTREAM/releases?per_page=100" \
    --jq '.[] | select(.draft | not) | .tag_name | select(test("^v[0-9.]+-nightly\\.[0-9]{8}\\.[0-9]+$"))' |
    sort -V | tail -n 1)
  [[ -n $nightly ]] || stop 1 "Found no published upstream nightly."
  git fetch -q --no-tags upstream "+refs/tags/$nightly:refs/upstream-tags/$nightly"
  nightly_commit=$(git rev-parse "refs/upstream-tags/$nightly^{commit}")
  git merge-base --is-ancestor "$nightly_commit" upstream/main || stop 1 "$nightly is not on upstream main."

  put_patches_on "$nightly" "$nightly_commit" "$continuing"

  local tag version
  tag=$(git tag --points-at HEAD 'personal/v*' | sort -V | tail -n 1)
  if [[ -z $tag ]]; then
    tag=$(next_build_tag "$nightly")
    git tag "$tag"
    git push -q origin "refs/tags/$tag"
    say "Pushed $tag. GitHub is checking and building it."
  fi
  version=${tag#personal/v}

  if [[ -f $BUILDS/v$version/SHA256SUMS && $(git rev-parse "origin/$BRANCH") == $(git rev-parse HEAD) ]]; then
    say "NOTHING NEW: $version is built and up to date with $nightly."
    return
  fi

  local run
  run=$(wait_for_run "$tag")
  publish_branch
  [[ -f $BUILDS/v$version/SHA256SUMS ]] || download "$run" "$version"
  say "DONE: $version, from upstream $nightly."
  say "Files: $BUILDS/v$version"
}

mirror_main() {
  git merge-base --is-ancestor origin/main upstream/main ||
    stop 1 "The fork's main has commits upstream does not. It must stay a plain copy."
  local behind
  behind=$(git rev-list --count origin/main..upstream/main)
  ((behind == 0)) && return
  git push -q origin upstream/main:refs/heads/main
  say "main: $behind new upstream commits."
}

put_patches_on() {
  local nightly=$1 nightly_commit=$2 continuing=$3
  if $continuing; then
    rebasing && stop 10 "Finish the rebase first (git rebase --continue)."
    [[ -z $(git status --porcelain) ]] || stop 10 "Commit or remove the local changes first."
    git merge-base --is-ancestor "$nightly_commit" HEAD ||
      stop 10 "The patches are not on $nightly yet. Run without --continue to start over."
  else
    # Whatever an earlier run left unfinished stays reachable under refs/abandoned.
    if [[ -n $(git status --porcelain) ]] && ! rebasing; then git stash push -q --include-untracked; fi
    git update-ref "refs/abandoned/$(date +%Y%m%d-%H%M%S)" HEAD
    if rebasing; then git rebase --abort; fi
    git checkout -q -B "$BRANCH" "origin/$BRANCH"
    git rev-parse HEAD > "$(git rev-parse --git-path nightly-start)"
    if ! git merge-base --is-ancestor "$nightly_commit" HEAD; then
      say "Moving $(git rev-list --count "upstream/main..HEAD") patches onto $nightly."
      git rebase -q --onto "$nightly_commit" "$(git merge-base HEAD upstream/main)" ||
        stop 10 "Conflicts with $nightly in: $(git diff --name-only --diff-filter=U | tr '\n' ' ')"
    fi
  fi

  # Git silently drops a commit whose changes upstream already has.
  local start before after
  start=$(< "$(git rev-parse --git-path nightly-start)")
  before=$(git log --format=%s "upstream/main..$start" | sort)
  after=$(git log --format=%s "upstream/main..HEAD" | sort)
  local missing
  missing=$(comm -23 <(printf '%s\n' "$before") <(printf '%s\n' "$after"))
  [[ -z $missing ]] || stop 10 "These patches are gone after the move: $missing"
}

next_build_tag() {
  local nightly=$1 count=0 tag
  while tag=$(bash scripts/personal/version.sh build-tag "$nightly" "$count"); do
    git rev-parse -q --verify "refs/tags/$tag" > /dev/null || break
    count=$((count + 1))
  done
  [[ -n $tag ]] || stop 1 "Too many builds of $nightly."
  printf '%s\n' "$tag"
}

# GitHub cancels a job that gets no runner within 15 minutes, which happens when it is short of Macs.
only_lacked_runners() {
  local run=$1 jobs job
  jobs=$(gh api "repos/$FORK/actions/runs/$run/jobs?filter=latest&per_page=100" \
    --jq '.jobs[] | select(.conclusion == "failure" or .conclusion == "cancelled" or .conclusion == "timed_out") | .id') || return 1
  [[ -n $jobs ]] || return 1
  for job in $jobs; do
    gh api "repos/$FORK/check-runs/$job/annotations" --jq '.[].message' | grep 'not acquired by Runner' > /dev/null || return 1
  done
}

# Prints the run id on stdout, so progress goes to stderr.
wait_for_run() {
  # Under the two hours an agent's background command may last.
  local tag=$1 run="" status="" conclusion="" deadline=$((SECONDS + 6600))
  while ((SECONDS < deadline)); do
    # `gh run list --workflow` only knows workflows on the default branch, and main has no such file.
    IFS=$'\t' read -r run status conclusion < <(
      gh api -X GET "repos/$FORK/actions/runs" -f branch="$tag" -f event=push --jq \
        "[.workflow_runs[] | select(.path | endswith(\"/$WORKFLOW\"))][0] // empty | [.id, .status, .conclusion] | @tsv" || true
    ) || true
    if [[ $status == completed ]]; then
      [[ $conclusion != success ]] && only_lacked_runners "$run" || break
      say "GitHub had no free runner. Trying again." >&2
      gh run rerun "$run" -R "$FORK" --failed >&2 || break
      status=""
    fi
    sleep 30
  done
  [[ $status == completed ]] ||
    stop 11 "The build of $tag did not finish in time. Run: ${run:-never started}. --continue goes on waiting for it."
  if [[ $conclusion != success ]]; then
    gh run view "$run" -R "$FORK" --json jobs --jq '.jobs[] | "\(.name): \(.conclusion)"' >&2 || true
    stop 11 "https://github.com/$FORK/actions/runs/$run ended: $conclusion. Logs: gh run view $run -R $FORK --log-failed"
  fi
  printf '%s\n' "$run"
}

publish_branch() {
  local start
  start=$(< "$(git rev-parse --git-path nightly-start)")
  [[ $(git rev-parse HEAD) == "$start" ]] && return
  git push -q --force-with-lease="$BRANCH:$start" origin "HEAD:refs/heads/$BRANCH" ||
    stop 1 "$BRANCH changed on GitHub during this run. Nothing was overwritten; the next run picks it up."
  git rev-parse HEAD > "$(git rev-parse --git-path nightly-start)"
  say "$BRANCH updated on GitHub."
}

download() {
  local run=$1 version=$2 part
  mkdir -p "$BUILDS"
  part=$(mktemp -d "$BUILDS/.download.XXXXXX")
  gh run download "$run" -R "$FORK" --name cli-linux-x64 --name desktop-mac-arm64 --dir "$part"
  mkdir "$part/files"
  mv "$part"/cli-linux-x64/*.tar.gz "$part"/desktop-mac-arm64/*.dmg "$part/files/"

  local server="$part/files/t3-$version-linux-x64.tar.gz" reported
  mkdir "$part/try"
  tar -xzf "$server" -C "$part/try" --strip-components=1
  reported=$("$part/try/t3" --version)
  [[ $reported == *"$version"* ]] || stop 11 "The server package reports '$reported', not $version."

  (cd "$part/files" && sha256sum -- * > SHA256SUMS)
  mv "$part/files" "$BUILDS/v$version"
  rm -r "$part"
  ln -sfn "v$version" "$BUILDS/latest"

  # The repository is public, and builds with T3's name and logo are for this machine's owner only.
  gh api "repos/$FORK/actions/runs/$run/artifacts?per_page=100" --jq '.artifacts[].id' |
    while read -r id; do gh api -X DELETE "repos/$FORK/actions/artifacts/$id"; done

  local old
  find "$BUILDS" -maxdepth 1 -type d -name 'v*-preview.*' -printf '%f\n' | sort -V | head -n "-$KEEP_BUILDS" |
    while read -r old; do rm -r "${BUILDS:?}/$old"; done
}

main "$@"
exit
