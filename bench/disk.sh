#!/bin/bash
# A disk in memory that takes writes at an even speed, like a volume in the cloud. So a comparison can be repeated anywhere, and no real disk has to
# work for it.
#
#   sudo bench/disk.sh up /mnt/bench 20 500     20 GB below /mnt/bench, and writes at 500 MB a second (reads twice as fast). 0: no limit
#   sudo DATA=/mnt/bench/disk bench/compare.sh full 3 velocior kafka
#   sudo bench/disk.sh down /mnt/bench
#
# A file in memory, a loop device over it that keeps the speed (the cost model of the kernel), and a second one on top, which is the queue: 128
# requests can wait in there, and nobody has to wait outside. The second one has an ext4. Needs a kernel with `CONFIG_BLK_CGROUP_IOCOST` and
# cgroups v2.
set -eu
export LC_ALL=C
at=$2 size=${3:-} speed=${4:-0}
case $1 in
up)
  mkdir -p "$at/back" "$at/disk"
  mount -t tmpfs -o "size=${size}G,mode=700" bench "$at/back"
  truncate -s "$((size - 1))G" "$at/back/disk"
  low=$(losetup --find --show --direct-io=on "$at/back/disk"); top=$(losetup --find --show --direct-io=on "$low")
  echo "$low $top" > "$at/devices"
  mkfs.ext4 -q -E nodiscard,lazy_itable_init=0,lazy_journal_init=0 "$top"
  mount -o noatime "$top" "$at/disk"
  if [ "$speed" != 0 ]; then
    number=$(cat "/sys/block/${low##*/}/dev"); operations=100000
    echo "$number ctrl=user model=linear rbps=$((speed * 2))000000 rseqiops=$operations rrandiops=$operations" \
      "wbps=${speed}000000 wseqiops=$operations wrandiops=$operations" > /sys/fs/cgroup/io.cost.model
    echo "$number enable=1 ctrl=user rpct=0 rlat=0 wpct=0 wlat=0 min=100.00 max=100.00" > /sys/fs/cgroup/io.cost.qos
  fi ;;
down)
  read -r low top < "$at/devices"
  echo "$(cat "/sys/block/${low##*/}/dev") enable=0" > /sys/fs/cgroup/io.cost.qos
  umount "$at/disk"
  for device in "$top" "$low"; do
    losetup -d "$device"
    until ! losetup "$device" > /dev/null 2>&1; do sleep 0.1; done
  done
  umount "$at/back"
  rm "$at/devices"
  rmdir "$at/disk" "$at/back" "$at" ;;
*) echo "up FOLDER GIGABYTES SPEED, or down FOLDER" >&2; exit 2 ;;
esac
