#!/usr/bin/env bash
# Start a duckle-web image the ways people run it, and check that the server
# comes up as the user who owns /workspace. docker-web runs this before it
# pushes, so an image that cannot write its workspace is never published.
#
#   bash packaging/docker/smoke-test.sh <image>
set -euo pipefail

image=${1:?usage: smoke-test.sh <image>}
run=duckle-smoke-$$

cleanup() {
    docker ps -aq --filter "name=^$run-" | xargs -r docker rm -f >/dev/null 2>&1 || true
    docker volume ls -q --filter "name=^$run-" | xargs -r docker volume rm -f >/dev/null 2>&1 || true
}
trap cleanup EXIT

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

# Prepare a scenario's volume as root, the way a host folder or an older image
# (which ran as root) leaves one. Leave a file in it: Docker copies the image's
# /workspace, owner included, into a volume that is still empty each time a
# new container mounts it, which would undo the preparation. A bind mount is
# never copied into, and a used volume is never empty.
prepare() {
    docker volume create "$run-$1" >/dev/null
    docker run --rm --user 0 --entrypoint sh -v "$run-$1:/workspace" "$image" -c "$2"
}

# Start the image on a scenario's volume and wait until the server answers.
# Arguments before `--` go to docker run; any after it are the command.
start() {
    local s=$1
    shift
    local opts=()
    while [ $# -gt 0 ] && [ "$1" != -- ]; do
        opts+=("$1")
        shift
    done
    [ $# -gt 0 ] && shift
    docker run -d --name "$run-$s" ${opts[@]+"${opts[@]}"} -v "$run-$s:/workspace" "$image" "$@" >/dev/null
    for _ in $(seq 1 60); do
        if [ "$(docker inspect -f '{{.State.Running}}' "$run-$s")" != true ]; then
            docker logs "$run-$s" >&2 || true
            fail "$s: the container stopped"
        fi
        if docker exec "$run-$s" curl -fsS -o /dev/null http://127.0.0.1:8080/healthz 2>/dev/null; then
            return 0
        fi
        sleep 1
    done
    docker logs "$run-$s" >&2 || true
    fail "$s: the server did not answer /healthz within 60s"
}

# The server's own identity: the first value of a /proc/1/status line.
# Uid and Gid give the real id; Groups gives every supplementary group.
status() {
    docker exec "$run-$1" awk -v f="$2:" '$1 == f { $1 = ""; print substr($0, 2) }' /proc/1/status
}
uid_of() { status "$1" Uid | awk '{ print $1 }'; }
gid_of() { status "$1" Gid | awk '{ print $1 }'; }
owner_of() { docker exec "$run-$1" stat -c %u "$2"; }

duckle_uid=$(docker run --rm --entrypoint id "$image" -u duckle)
duckle_gid=$(docker run --rm --entrypoint id "$image" -g duckle)

# 1. A volume an older image wrote while it ran as root is handed to duckle,
#    group included (the folder's group here is not root's, so the root's-group
#    rule below cannot be what puts duckle's group on the server).
prepare old 'echo "{}" > /workspace/old.json && chown -R 0:4343 /workspace'
start old
[ "$(uid_of old)" = "$duckle_uid" ] || fail "old volume: the server runs as uid $(uid_of old), not duckle ($duckle_uid)"
[ "$(gid_of old)" = "$duckle_gid" ] || fail "old volume: the server runs as gid $(gid_of old), not duckle's ($duckle_gid)"
[ "$(owner_of old /workspace/old.json)" = "$duckle_uid" ] ||
    fail "old volume: old.json is still owned by uid $(owner_of old /workspace/old.json)"

# 2. A folder someone else owns, as a host bind mount is, keeps its owner, and
#    the server runs as that owner with duckle's group, so it can still write
#    where DuckDB installs an extension.
prepare host 'touch /workspace/mine && chown -R 4242:4343 /workspace'
start host
[ "$(uid_of host)" = 4242 ] || fail "host folder: the server runs as uid $(uid_of host), not the owner 4242"
[ "$(gid_of host)" = 4343 ] || fail "host folder: the server runs as gid $(gid_of host), not the owner's 4343"
status host Groups | tr ' ' '\n' | grep -qx "$duckle_gid" ||
    fail "host folder: the server is not in duckle's group ($duckle_gid): $(status host Groups)"
[ "$(owner_of host /workspace)" = 4242 ] || fail "host folder: /workspace was handed to uid $(owner_of host /workspace)"
docker exec "$run-host" setpriv --reuid=4242 --regid=4343 --groups="$duckle_gid" \
    sh -c 'd="$HOME/.duckdb/extensions/smoke-test" && mkdir -p "$d" && rmdir "$d"' ||
    fail "host folder: the server's user cannot write \$HOME/.duckdb"

# 3. A fresh volume starts out duckle's, and the server runs as duckle.
start fresh
[ "$(uid_of fresh)" = "$duckle_uid" ] || fail "fresh volume: the server runs as uid $(uid_of fresh), not duckle ($duckle_uid)"

# 4. Started as a given user, the image runs as that user and changes nothing.
prepare given 'chown 4321:4321 /workspace && touch /workspace/keep && chown 0:0 /workspace/keep'
start given --user 4321:4321
[ "$(uid_of given)" = 4321 ] || fail "given user: the server runs as uid $(uid_of given), not 4321"
[ "$(owner_of given /workspace/keep)" = 0 ] || fail "given user: /workspace/keep was handed to uid $(owner_of given /workspace/keep)"

# 5. A folder whose group is root: the server never runs with root's group.
prepare rootgroup 'touch /workspace/mine && chown -R 4242:0 /workspace'
gid=$(docker run --rm -v "$run-rootgroup:/workspace" --entrypoint duckle-entrypoint "$image" id -g)
[ "$gid" = "$duckle_gid" ] || fail "root's group: the command runs as gid $gid, not duckle's ($duckle_gid)"

# 6. A mount that refuses a change of owner, as a read-only one does, still
#    starts, as duckle.
prepare readonly 'echo "{}" > /workspace/old.json && chown -R 0:0 /workspace'
uid=$(docker run --rm -v "$run-readonly:/workspace:ro" --entrypoint duckle-entrypoint "$image" id -u) ||
    fail "read-only volume: the entrypoint stopped when it could not change the owner"
[ "$uid" = "$duckle_uid" ] || fail "read-only volume: the command runs as uid $uid, not duckle ($duckle_uid)"

# 7. The scheduler's server, started as the deploy recipes start it: with
#    duckle-entrypoint kept in front, `duckle-runner serve` runs as duckle too.
start serve --entrypoint duckle-entrypoint -- duckle-runner serve --host 0.0.0.0 --port 8080 --workspace /workspace
[ "$(uid_of serve)" = "$duckle_uid" ] || fail "serve: the server runs as uid $(uid_of serve), not duckle ($duckle_uid)"

# 8. The editor, started as the image starts it with no token, is set up in a
#    browser with the code it printed: the setup page answers and the code
#    claims it.
start setup
code=$(docker logs "$run-setup" 2>&1 | sed -n 's/^ *setup code: //p')
[ -n "$code" ] || fail "setup: the editor printed no setup code"
docker exec "$run-setup" curl -fsS -o /dev/null http://127.0.0.1:8080/setup ||
    fail "setup: the editor serves no setup page"
docker exec "$run-setup" curl -fsS -o /dev/null -H 'Content-Type: application/json' \
    -d "{\"label\":\"smoke\",\"code\":\"$code\"}" http://127.0.0.1:8080/api/setup/claim ||
    fail "setup: the code it printed did not claim the editor"

echo "smoke test passed: $image"
