#!/usr/bin/env bash
# Scope limits to this one disposable benchmark. Do not reconfigure the live host.
set -euo pipefail
: "${GITHUB_ACTIONS:?hosted benchmark only}" "${RUNNER_TEMP:?}" "${GITHUB_WORKSPACE:?}"
printf 'work volume %s\n' "$(findmnt -n -o SOURCE,MAJ:MIN,FSTYPE -T "$RUNNER_TEMP")" >&2
findmnt -r -n -o TARGET,FSTYPE -t cgroup,cgroup2 >&2
lsblk -n -o PATH,TYPE,MAJ:MIN,PKNAME >&2
disk=$(findmnt -n -o SOURCE -T "$RUNNER_TEMP" | xargs)
if [[ ! -b "$disk" ]]; then
  echo "No block device for $disk"
  exit 2
fi
printf 'Applying private IO limits to %s\n' "$disk" >&2
unit=fastpath-dirty-backup-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}
args=(--unit="$unit" --quiet --wait --pipe --collect --uid="$(id -un)" --working-directory="$GITHUB_WORKSPACE"
      -p "CPUQuota=200%" -p "IOReadBandwidthMax=$disk 64M" -p "IOWriteBandwidthMax=$disk 32M"
      -p "RuntimeMaxSec=24min" --setenv="PATH=$PATH" --setenv="HOME=$HOME"
      --setenv="TMPDIR=$RUNNER_TEMP" --setenv="RUNNER_TEMP=$RUNNER_TEMP" --setenv="PG_BENCH_DEVICE=$disk")
sudo systemd-run "${args[@]}" -- "$@"
