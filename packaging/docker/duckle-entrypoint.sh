#!/bin/sh
# The duckle-web image's entrypoint. It starts as root only long enough to
# settle who owns /workspace, then runs the command as that user.
#
# - A /workspace that root owns, such as a volume an older image wrote to
#   while it ran as root, is handed to the duckle user first, and the command
#   runs as duckle.
# - Any other owner is kept, so a folder mounted from the host stays its
#   owner's, and the command runs as that owner. duckle's group is added so
#   it can still read and write /home/duckle, where DuckDB keeps extensions.
# - Started as anyone but root (docker run --user), it changes nothing.
set -eu

if [ "$(id -u)" != 0 ]; then
    exec "$@"
fi

workspace=/workspace
uid=$(stat -c %u "$workspace")
gid=$(stat -c %g "$workspace")
if [ "$uid" = 0 ]; then
    echo "duckle-entrypoint: $workspace is owned by root; giving it to duckle" >&2
    # Some mounts refuse a change of owner (a host folder shared into Docker
    # Desktop, a read-only volume). Those are often writable by anyone, so
    # carry on as duckle rather than refuse to start.
    chown -R -h duckle:duckle "$workspace" ||
        echo "duckle-entrypoint: could not change the owner of $workspace; running as duckle anyway" >&2
    uid=$(id -u duckle)
    gid=$(id -g duckle)
fi
# Never run with root's group, even when the folder's group is root.
if [ "$gid" = 0 ]; then
    gid=$(id -g duckle)
fi
exec setpriv --reuid="$uid" --regid="$gid" --groups="$(id -g duckle)" -- "$@"
