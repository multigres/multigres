#!/usr/bin/env bash
# Copyright 2026 Supabase, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Exercise the packaged daemon as PID 1 with the matching packaged pgBackRest.
set -euo pipefail
runtime=${1:?runtime image required}
pgctld=${2:?pgctld image required}
root=$(cd "$(dirname "$0")/../../../.." && pwd)
cd "$root"
unset PGPORT
mkdir -p "$root/bin"
fixture=$(mktemp -d "$root/bin/pgbackrestd-pid1.XXXXXX")
image_container=""
s3_container=""
network=""
container=""
cleanup() {
  if [[ -n "$container" ]]; then docker rm -f "$container" >/dev/null; fi
  if [[ -n "$image_container" ]]; then docker rm "$image_container" >/dev/null; fi
  if [[ -n "$s3_container" ]]; then docker rm -f "$s3_container" >/dev/null; fi
  if [[ -n "$network" ]]; then docker network rm "$network" >/dev/null; fi
  rm -rf "$fixture"
}
trap cleanup EXIT
chmod 755 "$fixture"
read -r platform arch < <(docker image inspect "$pgctld" --format '{{.Os}} {{.Architecture}}')
test "$platform" = linux
CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go test -c -o "$fixture/lifecycle.test" ./go/services/pgbackrestd
image_container=$(docker create "$runtime")
docker cp "$image_container:/multigres/bin/pgbackrestd" "$fixture/pgbackrestd"
network=$(docker network create "${fixture##*/}")
s3_container=$(docker run -d --network "$network" --network-alias s3-fixture \
  -e S3_IGNORE_SUBDOMAIN_BUCKETNAME=true \
  motoserver/moto:5.1.18)
container=$(docker run -d --init=false --network "$network" \
  -e OTEL_METRICS_EXPORTER=prometheus -e OTEL_EXPORTER_PROMETHEUS_HOST=127.0.0.1 --mount "type=bind,source=$fixture,target=/fixture,readonly" \
  --entrypoint /fixture/pgbackrestd "$pgctld" serve --state-dir=/tmp/w2/state \
  --wal-socket=/tmp/w2/wal/socket --control-socket=/tmp/w2/control/socket --pgdata=/tmp/w2/pg \
  --pg-socket-dir=/tmp/w2 --pg-user=postgres --pg-password-file=/tmp/w2/password --tls-cert-dir=/tmp/w2/cert \
  --wal-segment-size-bytes=16777216 --location-type=filesystem --fs-repo-path=/tmp/w2/repo --table-group=app --tablegroup-id=99 --shard=0-80)
for _ in {1..30}; do
  if docker exec "$container" /fixture/pgbackrestd health --control-socket=/tmp/w2/control/socket >/dev/null 2>&1; then break; fi
  sleep 0.1
done
if ! docker exec -e TEST_PGBACKREST_PID1=1 "$container" /fixture/lifecycle.test -test.v -test.run '^TestReal(CommandsAsPID1|S3CARecovery|SidecarTelemetry)$'; then
  docker logs "$container"
  docker logs "$s3_container"
  exit 1
fi
docker stop --time 35 "$container" >/dev/null
test "$(docker inspect "$container" --format '{{.State.ExitCode}}')" = 0
