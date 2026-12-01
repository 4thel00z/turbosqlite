#!/usr/bin/env bash
# Runs the chaos test with the database on a LazyFS mount, which drops every
# unsynced write after each worker exits. Linux only: needs FUSE 3, cmake and
# a C++17 compiler (apt: fuse3 libfuse3-dev cmake g++).
set -euo pipefail

LAZYFS_COMMIT=3edad01aa936b81fed9bd64e47e725fc5ef6c977
root=$(cd "$(dirname "$0")/.." && pwd)
work=${LAZYFS_WORK:-$root/target/lazyfs}
source=$work/src
binary=$source/lazyfs/build/lazyfs

if [ ! -x "$binary" ]; then
    rm -rf "$source"
    git clone --quiet https://github.com/dsrhaslab/lazyfs.git "$source"
    git -C "$source" checkout --quiet "$LAZYFS_COMMIT"
    export CMAKE_POLICY_VERSION_MINIMUM=3.5
    (cd "$source/libs/libpcache" && ./build.sh)
    (cd "$source/lazyfs" && ./build.sh)
fi

mount=$work/mnt
backing=$work/root
fusermount3 -uz "$mount" 2>/dev/null || true
rm -rf "$backing" "$work/faults.fifo" "$work/done.fifo"
mkdir -p "$mount" "$backing"
cat >"$work/config.toml" <<EOF
[faults]
fifo_path="$work/faults.fifo"
fifo_path_completed="$work/done.fifo"
[cache]
apply_eviction=false
[cache.simple]
custom_size="4gb"
blocks_per_page=1
[filesystem]
log_all_operations=false
logfile="$work/lazyfs.log"
EOF

"$binary" "$mount" --config-path "$work/config.toml" \
    -o modules=subdir -o subdir="$backing" -f >"$work/lazyfs.out" 2>&1 &
lazyfs=$!
trap 'fusermount3 -uz "$mount" 2>/dev/null || true; kill $lazyfs 2>/dev/null || true' EXIT

for _ in $(seq 100); do
    if mountpoint -q "$mount" && [ -p "$work/done.fifo" ]; then
        break
    fi
    sleep 0.1
done
mountpoint -q "$mount" || { echo "LazyFS did not mount $mount" >&2; exit 1; }

cd "$root"
CHAOS_DIR=$mount \
CHAOS_LAZYFS_FIFO=$work/faults.fifo \
CHAOS_LAZYFS_DONE=$work/done.fifo \
    cargo test --release -p turbosqlite-core --test chaos -- --ignored --nocapture chaos
