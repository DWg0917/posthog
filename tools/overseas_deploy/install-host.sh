#!/usr/bin/env bash
set -euo pipefail
umask 077

role=${1:?missing host role}
staging=${2:?missing incoming directory}
case "$role" in
    kafka|clickhouse) ;;
    *) echo "Unsupported host role: $role" >&2; exit 1 ;;
esac
state="/opt/posthog-overseas/$role"

if ! command -v python3 >/dev/null || ! command -v curl >/dev/null; then
    apt-get update
    apt-get install -y python3 curl ca-certificates
fi
if ! command -v docker >/dev/null; then
    docker_installer=$(mktemp)
    trap 'rm -f -- "$docker_installer"' EXIT
    curl -fsSL https://get.docker.com -o "$docker_installer"
    sh "$docker_installer"
fi
if ! docker info >/dev/null 2>&1; then
    systemctl enable --now docker
fi
docker compose version

install -d -m 0700 "$state"
cp -R "$staging"/. "$state/"
cd "$state"
python3 - "$state" <<'PY'
import json
import sys
from pathlib import Path

path = Path("topology.json")
topology = json.loads(path.read_text())
topology["clickhouse_certificate_dir"] = str(Path(sys.argv[1]) / "tls")
path.write_text(json.dumps(topology))
PY

runtime="$state/runtime"
compose=(docker compose)
if [[ "$role" == clickhouse ]]; then
    chown 101:101 tls/server.key
    chmod 0600 tls/server.key
    chmod 0644 tls/ca.crt tls/server.crt
    python3 tools/overseas_deploy/render.py check-disks --prepare-disks --topology topology.json
    compose+=(--env-file clickhouse.env)
fi
python3 tools/overseas_deploy/render.py "$role" --topology topology.json --output "$runtime"
compose+=(-f "$runtime/$role.json")
"${compose[@]}" config --quiet
"${compose[@]}" pull
if [[ "$role" == kafka ]]; then
    disk=$(python3 -c 'import json; print(json.load(open("topology.json"))["kafka_data_dir"])')
    if ! mountpoint -q -- "$disk"; then
        echo "Mount the Kafka data disk at $disk before installing." >&2
        exit 1
    fi
    image=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["services"]["kafka"]["image"])' "$runtime/kafka.json")
    owner=$(docker run --rm --network none --entrypoint sh "$image" -c 'printf "%s:%s" "$(id -u)" "$(id -g)"')
    chown "$owner" "$disk"
    chmod u+rwx "$disk"
fi
"${compose[@]}" up -d --wait --wait-timeout 240
