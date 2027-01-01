#!/usr/bin/env bash
# The tests on another Linux, in a virtual machine: tools/ci/kernel.sh 6.18 (the first that the rings run on, without what was corrected since) or 7.3 (the last stable one: change it here, and in ci.yml).
# Needs KVM and qemu. A system of Debian's under a kernel that Ubuntu builds as it was released, each by its version and its checksum. The machine has no network: what it runs is on a disk of its own.
set -euo pipefail
cd "$(dirname "$0")/../.."
case ${1:?the kernel: 6.18 or 7.3} in
  6.18) kernel=v6.18/amd64/linux-image-unsigned-6.18.0-061800-generic_6.18.0-061800.202511302339_amd64.deb
    kernel_sha=bd80b54b10ec9a90eeda23be6c52675be2932fb1a8c3dda63262dbacdebb5eb2 ;;
  7.3) kernel=v7.3.11/amd64/linux-image-unsigned-7.3.11-070311-generic_7.3.11-070311.202612231131_amd64.deb
    kernel_sha=7e9125e362464a9a19a7b6c432a6bd529611bd619ddc7ebeaf6fda753c1ff6a3 ;;
  *) echo "6.18 or 7.3" >&2; exit 2 ;;
esac
system=trixie/20261217-2695/debian-13-genericcloud-amd64-20261217-2695.qcow2
system_sha=95353a3ba8480eb3560ccbb6cff82738d9d0fb066cc30fff9ce8d6978468f8cb82d5b935b8f150d3f481f33dba62be6b2236e7a79111e33569762269867a2e42
work=${WORK:-$(mktemp -d)}
mkdir -p "$work/disk/repo"

for project in Evariops.IO.Rings Evariops.IO.Rings.Network Evariops.IO.Rings.Kestrel; do
  dotnet build "tests/$project.Tests" -c Release -f net11.0 -nologo -v q
done
fetch() { [ -f "$2" ] || curl --fail --silent --show-error --location --retry 3 --output "$2" "$1"; }
fetch "https://cloud.debian.org/images/cloud/$system" "$work/image.qcow2"
sha512sum --check --quiet <<< "$system_sha  $work/image.qcow2"
fetch "https://kernel.ubuntu.com/mainline/$kernel" "$work/kernel.deb"
sha256sum --check --quiet <<< "$kernel_sha  $work/kernel.deb"
ar p "$work/kernel.deb" "$(ar t "$work/kernel.deb" | grep '^data')" > "$work/kernel.data" # tar tells by itself how a file is compressed, not a pipe
tar -xf "$work/kernel.data" --to-stdout --wildcards './boot/vmlinuz-*' > "$work/vmlinuz"

# A disk with what is built, and what runs it
dotnet=${DOTNET_ROOT:-$(dirname "$(readlink -f "$(command -v dotnet)")")}
tar --exclude=.git --exclude=./reports --exclude=./artifacts --exclude=./bench --exclude=TestResults --exclude=net10.0 --exclude=rtasync -cf - . | tar -xf - -C "$work/disk/repo"
mkdir -p "$work/disk/dotnet/sdk"
cp -a "$dotnet/dotnet" "$dotnet/host" "$dotnet/shared" "$work/disk/dotnet/"
cp -a "$dotnet/sdk/$(dotnet --version)" "$work/disk/dotnet/sdk/" # a machine of CI has several
cat > "$work/disk/run.sh" <<'RUN'
#!/bin/bash
# As an ordinary user, with the locked memory that one has; the machine has no data on cultures, and the tests need their names alone
if [ "$(id -u)" = 0 ]; then
  chown -R 1000:1000 /disk
  # A small disk that is frozen and thawed without end, as for snapshots of it: FrozenDiskTests. It is left thawed
  mkdir -p /small && mount /dev/vdc /small && chmod 777 /small
  {
    freezes=0
    while [ ! -e /disk/over ]; do
      fsfreeze --freeze /small && freezes=$((freezes + 1))
      sleep 0.01
      fsfreeze --unfreeze /small
      sleep 0.03
    done
    echo "$freezes freezes"
  } &
  EVARIOPS_IO_FROZEN_DISK=/small prlimit --memlock=8388608:8388608 setpriv --reuid=1000 --regid=1000 --clear-groups "$0"
  passed=$?
  touch /disk/over
  wait
  umount /small
  [ $passed = 0 ] && echo "THE TESTS PASSED"
  exit $passed
fi
echo "Linux $(uname -r)"
export DOTNET_ROOT=/disk/dotnet PATH=/disk/dotnet:$PATH HOME=/disk/home DOTNET_NOLOGO=1 DOTNET_CLI_TELEMETRY_OPTOUT=1 LANG=C.UTF-8 \
  DOTNET_SYSTEM_GLOBALIZATION_INVARIANT=1 DOTNET_SYSTEM_GLOBALIZATION_PREDEFINED_CULTURES_ONLY=0
mkdir -p "$HOME"
FILTER=$(cat /disk/filter) NO_BUILD=1 ENGINES=uring /disk/repo/tools/linux/test.sh net11.0
RUN
chmod +x "$work/disk/run.sh"
printf '%s' "${FILTER:-}" > "$work/disk/filter"
truncate --size=16G "$work/disk.img" # which takes what is written to it alone
mkfs.ext4 -q -F -d "$work/disk" "$work/disk.img"
truncate --size=1G "$work/small.img" && mkfs.ext4 -q -F "$work/small.img"

# systemd runs one command, then turns the machine off. What else the system would mount or set up needs modules, or a network
command="/bin/sh -c 'mkdir -p /disk && mount /dev/vdb /disk && /disk/run.sh > /dev/ttyS0 2>&1; umount /disk'"
qemu-img create -q -f qcow2 -b "$work/image.qcow2" -F qcow2 "$work/system.qcow2"
timeout "${LIMIT:-900}" qemu-system-x86_64 -enable-kvm -cpu host -smp "$(($(nproc) < 8 ? $(nproc) : 8))" -m 6G -display none -monitor none -no-reboot -serial "file:$work/console.txt" \
  -nic none -kernel "$work/vmlinuz" \
  -append "root=/dev/vda1 rw console=ttyS0 fstab=no cloud-init=disabled systemd.mask=serial-getty@ttyS0.service systemd.run_success_action=poweroff systemd.run_failure_action=poweroff systemd.run=\"$command\"" \
  -drive "file=$work/system.qcow2,if=virtio,cache=unsafe" -drive "file=$work/disk.img,if=virtio,format=raw,cache=unsafe" \
  -drive "file=$work/small.img,if=virtio,format=raw,cache=unsafe,throttling.bps-write=150000000" || true # slow enough for writes to be under way when it is frozen
tr -d '\r' < "$work/console.txt" | sed -n '/^Linux [0-9]/,/^THE TESTS PASSED/p' | grep -avE '^\[ *[0-9.]+\]|cloud-init' || tail -40 "$work/console.txt"
grep -aq "^THE TESTS PASSED" "$work/console.txt"
