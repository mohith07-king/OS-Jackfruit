#!/bin/bash
# setup_rootfs.sh - Creates minimal chroot environments for the demo workloads

set -euo pipefail

WORKDIR="$(pwd)"
ROOTFS_COPIES=(rootfs-alpha rootfs-beta rootfs-mem rootfs-nice0 rootfs-nice19)

echo "==> Setting up rootfs directories in $WORKDIR"

rm -rf rootfs-base "${ROOTFS_COPIES[@]}"
mkdir -p rootfs-base/{bin,lib,lib64,proc,tmp,dev}

cp /bin/busybox rootfs-base/bin/busybox
chmod +x rootfs-base/bin/busybox
ln -sf busybox rootfs-base/bin/sh

echo "==> Compiling workload binaries as STATIC into rootfs-base"
gcc -Wall -O2 -static -o rootfs-base/cpu_hog cpu_hog.c
gcc -Wall -O2 -static -o rootfs-base/memory_hog memory_hog.c
gcc -Wall -O2 -static -o rootfs-base/io_pulse io_pulse.c

for ROOTFS in "${ROOTFS_COPIES[@]}"; do
    cp -a rootfs-base "$ROOTFS"
    echo "  [OK] created $ROOTFS from rootfs-base"
done

echo ""
echo "==> All rootfs copies ready"
ls -lh rootfs-base/ rootfs-alpha/ rootfs-beta/ rootfs-mem/ rootfs-nice0/ rootfs-nice19/ 2>/dev/null || true
