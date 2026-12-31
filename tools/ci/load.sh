#!/usr/bin/env bash
# Kestrel on the rings under a load of all kinds, every byte checked (bench/Evariops.IO.Rings.Kestrel.Bench, soak): with its requests on the rings, then on the thread pool, then over a network that
# loses, delays and reorders packets of 1,500 bytes, where that of the machine loses none, of 64 KiB. Each run says its seed: `soak --seed N` replays it.
set -euo pipefail
cd "$(dirname "$0")/../.."
seconds=${1:-40}
dotnet build bench/Evariops.IO.Rings.Kestrel.Bench -c Release -f net11.0 -nologo -v q
soak=("$(readlink -f "$(command -v dotnet)")" "$PWD/bench/Evariops.IO.Rings.Kestrel.Bench/bin/Release/net11.0/Evariops.IO.Rings.Kestrel.Bench.dll" soak --seconds "$seconds")
"${soak[@]}" --on rings
"${soak[@]}" --on rings-pool

# In a network of its own: that of the machine is left alone. An ordinary user may make one on some systems, root everywhere
alone=(unshare --map-root-user --net)
"${alone[@]}" true 2> /dev/null || alone=(sudo unshare --net)
[ "${alone[0]}" != sudo ] || sudo modprobe sch_netem
"${alone[@]}" sh -c 'ip link set lo up mtu 1500 && tc qdisc add dev lo root netem delay 1ms 1ms loss 0.5% reorder 5% limit 100000 && exec "$@"' sh "${soak[@]}" --on rings
