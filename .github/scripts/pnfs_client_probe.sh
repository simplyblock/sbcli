#!/bin/bash
# pnfs_client_probe.sh <ssh_user> <host> [host...]
#
# Reports, per host, whether a pNFS client there can take the direct data path.
#
# The requirement is a capability, not a version string. Per
# simplyblock/documentation#322 the discriminator is whether the kernel's
# blocklayoutdriver module carries the `nvme-eui.` string; a client without it
# accepts the layout and then sends every byte through the metadata server, and
# says nothing about why. Two details from that document matter here:
#
#   - Rocky/RHEL ship the module as .ko.xz and Ubuntu 24.04+ as .ko.zst, so
#     `modinfo -n blocklayoutdriver | xargs strings | grep nvme-eui` prints
#     nothing on EVERY kernel, supported or not. It has to be decompressed.
#   - `grep -a` rather than `strings`, because binutils is not guaranteed on a
#     minimal image.
#
# nvme-tcp is checked separately: the CSI node plugin does not start without it.
#
# Expects KEY_PATH in the environment and SSHPASS for the password fallback,
# the same pair the lanes build SB_SSH from.
set -uo pipefail

USER_AT="$1"
shift

SB_SSH="sshpass -e ssh -i ${KEY_PATH} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=20"

for ip in "$@"; do
    echo "=============== ${ip} ==============="
    ${SB_SSH} "${USER_AT}@${ip}" 'bash -s' <<'PROBE'
set -uo pipefail
rel="$(cat /etc/rocky-release 2>/dev/null)"
[ -n "${rel}" ] || rel="$(grep -m1 PRETTY_NAME /etc/os-release 2>/dev/null | cut -d= -f2- | tr -d '"')"
echo "  release: ${rel}"
echo "  kernel:  $(uname -r)"

m="$(modinfo -n blocklayoutdriver 2>/dev/null)"
if [ -z "${m}" ]; then
    echo "  blocklayoutdriver: ABSENT -- this kernel has no block layout driver at all"
else
    echo "  blocklayoutdriver: ${m}"
    case "${m}" in
        *.xz)  n="$(xz -dc "${m}" 2>/dev/null | grep -ac 'nvme-eui\.')" ;;
        *.zst) n="$(zstd -dc "${m}" 2>/dev/null | grep -ac 'nvme-eui\.')" ;;
        *)     n="$(grep -ac 'nvme-eui\.' "${m}")" ;;
    esac
    if [ "${n:-0}" -gt 0 ]; then
        echo "  nvme-eui. in module: YES -- the direct data path is supported"
    else
        echo "  nvme-eui. in module: NO -- pNFS data WILL route through the MDS"
    fi
fi

if modinfo nvme_tcp >/dev/null 2>&1; then
    echo "  nvme-tcp: present"
else
    echo "  nvme-tcp: MISSING -- the CSI node plugin will not start"
fi
PROBE
    if [ $? -ne 0 ]; then
        echo "  UNREACHABLE: ssh to ${ip} failed"
    fi
done
