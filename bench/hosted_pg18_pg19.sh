#!/bin/bash
# Provision both server series side by side on one disposable Ubuntu noble runner.
set -euo pipefail
sudo apt-get update -qq
sudo apt-get install -y --no-install-recommends ca-certificates postgresql-common
if ! apt-cache show postgresql-19 >/dev/null 2>&1; then
  curl --fail --silent --show-error --location https://www.postgresql.org/media/keys/ACCC4CF8.asc -o "$RUNNER_TEMP/pgdg.asc"
  test "$(gpg --batch --show-keys --with-colons "$RUNNER_TEMP/pgdg.asc" | awk -F: '$1 == "fpr" {print $10; exit}')" = B97B0AFCAA1A47F044F244A07FCC7D46ACCC4CF8
  sudo install -m 0644 "$RUNNER_TEMP/pgdg.asc" /usr/share/keyrings/fastpath-pgdg.asc
  echo 'deb [signed-by=/usr/share/keyrings/fastpath-pgdg.asc] https://apt.postgresql.org/pub/repos/apt noble-pgdg main' | sudo tee /etc/apt/sources.list.d/fastpath-pgdg.list >/dev/null
  sudo apt-get update -qq
fi
echo 'create_main_cluster = false' | sudo tee -a /etc/postgresql-common/createcluster.conf >/dev/null
choose() {
  apt-cache madison "postgresql-$1" | awk -v prefix="$2-" '$3 ~ ("^" prefix) && !found {print $3; found=1} END {if(!found) exit 1}'
}
pg18=$(choose 18 '18[.]7')
if [[ "${1:-both}" == 18 ]]; then
  sudo apt-get install -y --no-install-recommends "postgresql-18=$pg18"
  /usr/lib/postgresql/18/bin/postgres --version
  exit 0
fi
pg19=$(choose 19 '19[.]0')
sudo apt-get install -y --no-install-recommends "postgresql-18=$pg18" "postgresql-19=$pg19"
dpkg-query -W 'postgresql-18' 'postgresql-19'
/usr/lib/postgresql/18/bin/postgres --version
/usr/lib/postgresql/19/bin/postgres --version
