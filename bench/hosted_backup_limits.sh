#!/usr/bin/env bash
# Scope limits to this one disposable benchmark. Do not reconfigure the live host.
set -euo pipefail
: "${GITHUB_ACTIONS:?hosted benchmark only}" "${RUNNER_TEMP:?}" "${GITHUB_WORKSPACE:?}"
printf 'work volume %s\n' "$(findmnt -n -o SOURCE,MAJ:MIN,FSTYPE -T "$RUNNER_TEMP")"
findmnt -r -n -o TARGET,FSTYPE -t cgroup,cgroup2
lsblk -n -o PATH,TYPE,MAJ:MIN,PKNAME
mm=$(findmnt -n -o MAJ:MIN -T "$RUNNER_TEMP")
dev=$(lsblk -r -n -p -o NAME,MAJ:MIN | awk -v id="$mm" '$2==id {print $1;exit}')
test -b "$dev"
parent=$(lsblk -d -n -o PKNAME "$dev")
disk="$dev"
if [[ -n "$parent" && -b "/dev/$parent" ]]; then disk="/dev/$parent"; fi
unit=fastpath-dirty-backup-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}
args=(--unit="$unit" --quiet --wait --pipe --collect --uid="$(id -un)" --working-directory="$GITHUB_WORKSPACE"
      -p "CPUQuota=200%" -p "IOReadBandwidthMax=$disk 64M" -p "IOWriteBandwidthMax=$disk 32M"
      -p "RuntimeMaxSec=24min" --setenv="PATH=$PATH" --setenv="HOME=$HOME"
      --setenv="TMPDIR=$RUNNER_TEMP" --setenv="RUNNER_TEMP=$RUNNER_TEMP" --setenv="PG_BENCH_DEVICE=$disk")
sudo systemd-run "${args[@]}" -- "$@"
