#!/usr/bin/env bash
# Use only a dedicated, disposable standard GitHub-hosted Ubuntu runner.
set -euo pipefail
umask 077
if [[ ${GITHUB_ACTIONS:-} != true || ${RUNNER_ENVIRONMENT:-} != github-hosted || ${RUNNER_OS:-} != Linux ]]; then
  echo 'This wrapper requires an ephemeral GitHub-hosted Linux runner.' >&2
  exit 2
fi
if [[ $# != 3 || ( $1 != 1000 && $1 != 100000 ) || ( $2 != 3 && $2 != 20 && $2 != 30 ) ]]; then
  echo 'Usage: history_wan_hosted.sh ROWS PAIRS OUTPUT' >&2
  exit 2
fi
if [[ -e $3 ]]; then
  echo 'Choose a fresh result path.' >&2
  exit 2
fi
writer=fpwan-writer-$$
client=fpwan-client-$$
owned=()
cleanup() {
  local ns pid
  for ns in "${owned[@]}"; do
    while read -r pid; do
      if [[ $pid =~ ^[0-9]+$ ]]; then sudo kill -TERM "$pid" 2>/dev/null || true; fi
    done < <(sudo ip netns pids "$ns")
    sudo ip netns del "$ns"
  done
}
trap cleanup EXIT
for ns in "$writer" "$client"; do
  sudo ip netns add "$ns"
  owned+=("$ns")
  sudo ip -n "$ns" link set lo up
done
sudo ip -n "$writer" link add desklink type veth peer name applink netns "$client"
for ns in "$writer" "$client"; do
  if [[ $ns == "$writer" ]]; then dev=desklink; address=192.0.2.1; else dev=applink; address=192.0.2.2; fi
  sudo ip -n "$ns" addr add "$address/30" dev "$dev"
  sudo ip -n "$ns" link set dev "$dev" mtu 1500 up
  sudo ip netns exec "$ns" ethtool -K "$dev" tso off gso off gro off
  sudo ip netns exec "$ns" tc qdisc add dev "$dev" root netem delay 25ms rate 10mbit limit 2000
  sudo ip netns exec "$ns" tc qdisc show dev "$dev"
  sudo ip netns exec "$ns" sysctl -qw 'net.ipv4.ping_group_range=0 2147483647'
  test -z "$(sudo ip -n "$ns" route show default)"
done
.venv/bin/python bench/history_wan.py --writer "$writer" --client "$client" --rows "$1" --pairs "$2" > "$3"
