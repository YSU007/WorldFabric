#!/bin/sh
set -eu
export DEBIAN_FRONTEND=noninteractive
cd /experiment
apt-get -qq update > /experiment/container-packages.log 2>&1
apt-get -qq --download-only --no-install-recommends -y install qemu-system-arm busybox-static cpio linux-image-arm64 \
    >> /experiment/container-packages.log 2>&1
set --
for item in /var/cache/apt/archives/*.deb; do
    case "$item" in */linux-image-*|*/busybox-static*) continue;; esac
    set -- "$@" "$item"
done
dpkg --unpack "$@" >> /experiment/container-packages.log 2>&1
dpkg --configure -a >> /experiment/container-packages.log 2>&1
work=/tmp/wf-rtc
mkdir -p "$work/kernel" "$work/busybox" "$work/guest/bin" "$work/guest/dev" "$work/guest/proc" "$work/guest/sys" "$work/guest/lib" "$work/guest/tmp"
dpkg -x /var/cache/apt/archives/linux-image-[0-9]*-arm64_*.deb "$work/kernel"
dpkg -x /var/cache/apt/archives/busybox-static_*.deb "$work/busybox"
cp "$work/busybox/bin/busybox" "$work/guest/bin/busybox"
cp /experiment/worldd /experiment/mesh.json /experiment/relay "$work/guest/"
version=$(basename "$work/kernel/lib/modules/"*)
# Only the virtual network drivers are needed inside this diskless guest.
modules="$work/guest/lib/modules/$version"
mkdir -p "$modules"
(cd "$work/kernel/lib/modules/$version" &&
  cp modules.order modules.builtin modules.builtin.modinfo "$modules/" &&
  cp --parents kernel/drivers/virtio/virtio_mmio.ko kernel/drivers/net/virtio_net.ko \
    kernel/drivers/net/net_failover.ko kernel/net/core/failover.ko "$modules/")
depmod -b "$work/guest" "$version"
here=$(hostname -i | cut -d ' ' -f 1)
cat >"$work/guest/init" <<'GUEST'
#!/bin/busybox sh
set -eu
export PATH=/bin
/bin/busybox --install -s /bin
mount -t devtmpfs none /dev
mount -t proc none /proc
mount -t sysfs none /sys
ip link set lo up
modprobe virtio_mmio
modprobe virtio_net
iface=$(ls /sys/class/net | grep -v '^lo$' | head -1)
ip link set "$iface" up
ip address add 10.0.2.15/24 dev "$iface"
ip route add default via 10.0.2.2
parent=$(cat /container-address)
echo "GUEST_CLOCK $(date -u +%s)"
/relay 0.0.0.0:8342 127.0.0.1:8242 &
exec /worldd -mesh /mesh.json -node east -listen 0.0.0.0:8252 \
    -advertise "http://$parent:8252" -directory "http://$parent:8040" -store "http://$parent:2379" \
    -management-listen 127.0.0.1:8242 -management-traces
GUEST
chmod +x "$work/guest/init"
printf '%s\n' "$here" >"$work/guest/container-address"
(cd "$work/guest" && find . | cpio -o -H newc --quiet | gzip -1) >"$work/initrd.gz"
kernel="$work/kernel/boot/vmlinuz-$version"
if gzip -t "$kernel" 2>/dev/null; then
    gzip -dc "$kernel" >"$work/kernel.raw"
    kernel="$work/kernel.raw"
fi
mkdir -p "$work/storage"
./etcd --name clock-proof --data-dir "$work/storage" --listen-client-urls http://0.0.0.0:2379 \
    --advertise-client-urls "http://$here:2379" --listen-peer-urls http://127.0.0.1:2380 \
    --initial-advertise-peer-urls http://127.0.0.1:2380 --initial-cluster clock-proof=http://127.0.0.1:2380 > /experiment/etcd.log 2>&1 &
./coordinatord -config mesh.json -listen 0.0.0.0:8040 > /experiment/coordinator.log 2>&1 &
/experiment/relay 0.0.0.0:8341 127.0.0.1:8241 >/experiment/west-relay.log 2>&1 &
sleep 1
./worldd -mesh mesh.json -node west -listen 0.0.0.0:8251 -advertise "http://$here:8251" \
    -directory "http://$here:8040" -store "http://$here:2379" \
    -management-listen 127.0.0.1:8241 -management-traces > /experiment/west.log 2>&1 &
# QEMU owns the guest RTC. The native process and host clocks are untouched.
offset=$(date -u -d '-2 seconds' +%Y-%m-%dT%H:%M:%S)
printf 'HOST_LAUNCH %s GUEST_RTC_BASE %s\n' "$(date -u +%s)" "$offset" > /experiment/clock-launch.log
exec qemu-system-aarch64 -machine virt -cpu cortex-a57 -smp 2 -m 700 -nographic -no-reboot \
    -kernel "$kernel" -initrd "$work/initrd.gz" -append 'console=ttyAMA0 quiet panic=-1' -rtc "base=$offset,clock=host" \
    -netdev "user,id=wf,hostfwd=tcp:0.0.0.0:8252-:8252,hostfwd=tcp:0.0.0.0:8342-:8342" \
    -device virtio-net-device,netdev=wf
