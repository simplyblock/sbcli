
import json
import logging
import os
import re
import shutil

import boto3
import requests
from pydantic import BaseModel

import simplyblock_core.utils.pci as pci_utils
from simplyblock_core.utils import host_network
from simplyblock_core.utils import shell as shell_utils
from simplyblock_core.utils.pci import PCIAddress


# Type definitions
class NVMENamespace(BaseModel):
    NameSpace: str
    PhysicalSize: int
    SectorSize: int


class NVMeController(BaseModel):
    Controller: str
    Address: str
    Transport: str
    ModelNumber: str
    SerialNumber: str
    Namespaces: list[NVMENamespace]


class NVMeSubsystem(BaseModel):
    SubsystemNQN: str
    Controllers: list[NVMeController]
    Namespaces: list[NVMENamespace]


class NVMeDevice(BaseModel):
    nqn: str
    size: int
    sector_size: int
    device_name: str
    device_path: str
    controller_name: str
    address: str
    transport: str
    model_id: str
    serial_number: str


logger = logging.getLogger(__name__)


def get_spdk_pcie_list() -> list[PCIAddress]:
    """
    Get a list of PCIe devices bound to SPDK-compatible drivers.

    Returns:
        list[PCIAddress]: List of PCIe addresses (e.g., ['0000:00:1e.0', '0000:00:1f.0'])
    """
    return pci_utils.list_devices(driver_name='uio_pci_generic') or pci_utils.list_devices(driver_name='vfio-pci')


def get_nvme_pcie_list() -> list[PCIAddress]:
    """
    Get a list of NVMe PCIe devices.

    Returns:
        list[PCIAddress]: List of NVMe PCIe addresses (e.g., ['0000:00:1e.0', '0000:00:1f.0'])
    """
    return pci_utils.list_devices(driver_name='nvme')


def get_nvme_pcie() -> list[tuple[str, tuple[int, int]]]:
    """
    Get a list of NVMe PCIe devices with their vendor and device IDs.

    Returns:
        list[tuple[str, tuple[int, int]]]: List of tuples containing
            (pci_address, (vendor_id, device_id))
    """
    return [
        (address, (pci_utils.vendor_id(address), pci_utils.device_id(address)))
        for address in pci_utils.list_devices(device_class=pci_utils.NVME_CLASS)
    ]


def get_nvme_devices() -> list[NVMeDevice]:
    """
    Get detailed information about NVMe devices in the system.

    Returns:
        list[NVMeDevice]: A list of dictionaries containing NVMe device information
    """
    logger.debug("function:get_nvme_devices start")
    out, err, rc = shell_utils.run_command("nvme list -v -o json")
    if rc != 0:
        logger.error("Error getting nvme list: %s", err)
        return []

    try:
        data = json.loads(out)
    except json.JSONDecodeError as e:
        logger.error("Failed to parse NVMe device list: %s", e)
        return []

    logger.debug("NVMe device list: %s", data)
    devices: list[NVMeDevice] = []

    if not data or 'Devices' not in data or not data['Devices']:
        return devices

    for dev in data['Devices'][0].get('Subsystems', []):
        if not dev.get('Controllers'):
            continue

        controller = dev['Controllers'][0]
        namespace = None

        # Try to get namespace from device first, then from controller
        if dev.get('Namespaces'):
            namespace = dev['Namespaces'][0]
        elif controller and controller.get('Namespaces'):
            namespace = controller['Namespaces'][0]

        if namespace:
            data = {
                'nqn': dev.get('SubsystemNQN', ''),
                'size': namespace.get('PhysicalSize', 0),
                'sector_size': namespace.get('SectorSize', 0),
                'device_name': namespace.get('NameSpace', ''),
                'device_path': f"/dev/{namespace.get('NameSpace', '')}",
                'controller_name': controller.get('Controller', ''),
                'address': controller.get('Address', ''),
                'transport': controller.get('Transport', ''),
                'model_id': controller.get('ModelNumber', ''),
                'serial_number': controller.get('SerialNumber', '')
            }
            device = NVMeDevice(**data)
            devices.append(device)
    logger.debug("function:get_nvme_devices end")

    return devices


def get_spdk_devices():
    return []


def _read_sysfs(path: str) -> str:
    try:
        with open(path, "r") as f:
            return f.read().strip()
    except OSError:
        return ""


def _disk_holders(name: str) -> list[str]:
    """Union of /sys/block/<d>/holders and every partition's holders —
    catches LVM PVs, md members and dm-crypt without a mountpoint."""
    import os
    holders: list[str] = []
    base = f"/sys/block/{name}"
    try:
        holders.extend(os.listdir(f"{base}/holders"))
    except OSError:
        pass
    try:
        for entry in os.listdir(base):
            if entry.startswith(name):
                try:
                    holders.extend(os.listdir(f"{base}/{entry}/holders"))
                except OSError:
                    pass
    except OSError:
        pass
    return sorted(set(holders))


DEV_ROOT = "/dev"

# The /dev/disk directories a persistent name is taken from, in the order a
# device's preferred link is looked for.
#
# by-uuid and by-label are left out. They name the filesystem on the device,
# which mkfs writes and which moves to whatever disk an image is restored onto,
# so they name the content rather than the device.
#
# by-path names the slot the device is plugged into, and hands its link to the
# replacement when a disk is swapped, so it ranks after every link that names
# the device (_persistent_link_rank). It is still the better of the two names a
# device without such a link has left. A virtio-blk disk without a serial
# publishes no by-id link, and its kernel name moves whenever a disk ahead of it
# is added or removed, while its PCI address moves only with its own slot.
PERSISTENT_LINK_DIRS = ("by-partuuid", "by-id", "by-path")

# by-id links built from an identifier the device reports about itself, rather
# than from strings assembled around it.
#
# The distinction is what separates the links a real machine offers for one
# device. A namespace publishes its EUI or its UUID, and beside them two links
# built from the controller's model and serial, one of them with an index
# appended -- and that index counts the namespaces in the order they were found,
# which is the same kind of ordering the kernel name already is. A SCSI device's
# NAA designator arrives as a wwn- link, so the SCSI case needs no rule of its
# own.
_SELF_REPORTED_PREFIXES = ("wwn-", "nvme-eui.", "nvme-uuid.")


def _persistent_link_rank(link: str) -> int:
    """How much of the device's own identity a link carries, lower is better.

    A partition's by-partuuid link comes first because the identifier is
    written in the partition table on the device itself: it survives the disk
    being re-exported under another serial, which a hypervisor or an enclosure
    swap does and which renames every by-id link the partition has.

    The by-path links come last. Among them the pci- link comes first: udev's
    current rules name a virtio device that way, and the virtio-pci- link
    beside it is kept only for compatibility with older rules.
    """
    directory = os.path.basename(os.path.dirname(link))
    if directory == "by-partuuid":
        return 0
    if directory == "by-id" and os.path.basename(link).startswith(_SELF_REPORTED_PREFIXES):
        return 1
    if directory == "by-path":
        return 3 if os.path.basename(link).startswith("pci-") else 4
    return 2


def _identity_link(links: list[str]) -> str:
    """The best of a device's links that names the device rather than its slot.

    It seeds the synthetic serial of a disk that reports none. The seed was
    taken before by-path links were read, so a disk whose only links are
    by-path ones was seeded from its kernel name: seeding it from its slot now
    would give a deployed node's own disk another serial.
    """
    for link in links:
        if os.path.basename(os.path.dirname(link)) != "by-path":
            return link
    return ""


def read_persistent_links(dev_root: str = DEV_ROOT) -> dict[str, list[str]]:
    """Every persistent /dev/disk link the host publishes, by kernel name.

    A kernel name is a position in one boot's enumeration order, not an
    identity: on the lab workers the disk the kernel calls sdb is the one the
    hypervisor calls drive-scsi0, and sda is drive-scsi2, so a host that probes
    its controllers in another order hands each kernel name to another disk.
    These links are built from what the device reports, and follow it.

    Every link is kept and not only the preferred one, because the side that
    records a device and the side that looks it up again run different code on
    different machines: a lookup matched against one side's ranking would miss
    a device that is present under another of its own names. Each device's list
    is ordered best first, so ``[0]`` is the one to write down.

    A missing directory is not a failure. A host whose udev publishes nothing
    has no persistent names, which every caller already handles, and failing
    here would take down a configure on a machine whose disks are all readable.
    Nothing is opened and no target is stat'd: the link is read and the name it
    ends in is recorded, so a link udev left behind when a device was removed
    lands under a key nobody asks about.
    """
    links: dict[str, list[str]] = {}
    for link_dir in PERSISTENT_LINK_DIRS:
        directory = os.path.join(dev_root, "disk", link_dir)
        try:
            names = os.listdir(directory)
        except OSError:
            continue
        for name in names:
            path = os.path.join(directory, name)
            try:
                target = os.readlink(path)
            except OSError:
                continue
            links.setdefault(os.path.basename(target), []).append(path)
    for paths in links.values():
        paths.sort(key=lambda p: (_persistent_link_rank(p), p))
    return links


def _partition_holders(disk_name: str, part_name: str) -> list[str]:
    """Holders of a single partition (/sys/block/<disk>/<part>/holders)."""
    import os
    try:
        return sorted(set(os.listdir(f"/sys/block/{disk_name}/{part_name}/holders")))
    except OSError:
        return []


def _root_disk_names() -> list[str]:
    """Kernel names of the disk(s) backing the root filesystem."""
    out, _, rc = shell_utils.run_command("findmnt -no SOURCE /")
    if rc != 0 or not out.strip():
        return []
    source = out.strip().splitlines()[0]
    # Walk PKNAME upwards (handles /dev/sda2, dm/LVM roots, etc.).
    out, _, rc = shell_utils.run_command(f"lsblk -no PKNAME,NAME {source}")
    names = set()
    if rc == 0:
        for line in out.splitlines():
            for token in line.split():
                names.add(token.strip())
    if source.startswith("/dev/"):
        names.add(source[len("/dev/"):])
    return sorted(n for n in names if n)


def _subtree_mounted(dev: dict) -> bool:
    if dev.get("mountpoint"):
        return True
    return any(_subtree_mounted(child) for child in dev.get("children") or [])


def get_block_devices_info() -> list[dict]:
    """Inventory of block devices (whole disks AND their partitions) for the
    lblk cluster mode.

    One dict per lsblk TYPE=disk entry plus one per TYPE=part child, carrying
    everything the control plane needs for eligibility filtering, identity
    (serial-first) and AIO bdev creation. Sizes are bytes (lsblk -b).

    Disk identity: SERIAL, falling back to WWN; devices with neither get a
    synthetic-stable id derived from hostname|by-id-or-name|size so identity
    survives reboots.

    Partition identity: partitions have no lsblk SERIAL of their own, so the
    serial is derived from the parent disk's serial plus the PARTUUID
    ("<parent-serial>-part-<partuuid>") — stable across disk renames and
    unique per partition. Partitions without a PARTUUID get a synthetic id.

    lsblk prints no PARTUUID in the storage-node container (it reads the udev
    database, which is not mounted there), so the PARTUUID is then probed
    from the device. Such a partition used to get the synthetic id, which is
    seeded from its kernel name and changes with it; that id is still
    reported, as ``legacy_serial``, for the nodes that recorded the partition
    under it (simplyblock_core.utils.lblk_identity).
    """
    import hashlib

    logger.debug("function:get_block_devices_info start")
    out, err, rc = shell_utils.run_command(
        "lsblk -J -b -o NAME,KNAME,TYPE,SIZE,SERIAL,WWN,MOUNTPOINT,MODEL,ROTA,RO,VENDOR,PKNAME,PARTUUID")
    if rc != 0:
        logger.error("Error running lsblk: %s", err)
        return []
    try:
        data = json.loads(out)
    except json.JSONDecodeError as e:
        logger.error("Failed to parse lsblk output: %s", e)
        return []

    root_disks = _root_disk_names()
    hostname = host_network.node_hostname()
    # Read once for the whole host: every device's links sit in the same two
    # directories, so a reading per device would walk them again for each disk.
    persistent = read_persistent_links()
    devices: list[dict] = []
    for dev in data.get("blockdevices", []):
        if dev.get("type") != "disk":
            continue
        name = dev.get("name", "")
        children = dev.get("children") or []
        by_id_paths = persistent.get(name, [])
        by_id_path = by_id_paths[0] if by_id_paths else ""
        serial = (dev.get("serial") or "").strip()
        wwn = (dev.get("wwn") or "").strip()
        if not serial:
            serial = wwn
        synthetic = False
        if not serial:
            seed = f"{hostname}|{_identity_link(by_id_paths) or name}|{dev.get('size') or 0}"
            serial = "SYN-" + hashlib.sha1(seed.encode()).hexdigest()[:16]
            synthetic = True
        numa_node = int(_read_sysfs(f"/sys/block/{name}/device/numa_node") or -1)
        # The control plane picks the AIO bdev block size of a new device
        # from these (utils.choose_aio_block_size): 4096 unless impossible.
        logical_bs = _logical_block_size(name)
        physical_bs = _physical_block_size(name)
        devices.append({
            "name": name,
            # Kernel name (dm-N for a device-mapper node, whose NAME is the
            # map name) and TYPE: the control plane serves device-mapper
            # nodes through bdev_uring (utils.lblk_io_engine_for).
            "kname": dev.get("kname") or name,
            "device_path": f"/dev/{name}",
            "type": dev.get("type"),
            "size": int(dev.get("size") or 0),
            "serial": serial,
            "serial_synthetic": synthetic,
            "wwn": wwn,
            "model": (dev.get("model") or "").strip(),
            "vendor": (dev.get("vendor") or "").strip(),
            "rota": bool(dev.get("rota")),
            "ro": bool(dev.get("ro")),
            "has_partitions": any(c.get("type") == "part" for c in children),
            "mounted_in_subtree": _subtree_mounted(dev),
            "holders": _disk_holders(name),
            "is_root_disk": name in root_disks,
            "by_id_path": by_id_path,
            "by_id_paths": by_id_paths,
            "numa_node": numa_node,
            "logical_block_size": logical_bs,
            "physical_block_size": physical_bs,
        })
        for child in children:
            if child.get("type") != "part":
                continue
            part_name = child.get("name", "")
            partuuid = (child.get("partuuid") or "").strip()
            probed = not partuuid
            if probed:
                partuuid = _probe_partuuid(part_name)
            part_paths = persistent.get(part_name, [])
            part_synthetic = False
            seed = f"{hostname}|{serial}|{part_name}|{child.get('size') or 0}"
            synthetic_serial = "SYN-" + hashlib.sha1(seed.encode()).hexdigest()[:16]
            if partuuid:
                part_serial = f"{serial}-part-{partuuid.lower()}"
            else:
                part_serial = synthetic_serial
                part_synthetic = True
            devices.append({
                "name": part_name,
                "kname": child.get("kname") or part_name,
                "device_path": f"/dev/{part_name}",
                "type": "part",
                "size": int(child.get("size") or 0),
                "serial": part_serial,
                "serial_synthetic": part_synthetic or synthetic,
                "partuuid": partuuid,
                "parent_name": name,
                "parent_serial": serial,
                "wwn": wwn,
                "model": (dev.get("model") or "").strip(),
                "vendor": (dev.get("vendor") or "").strip(),
                "rota": bool(dev.get("rota")),
                "ro": bool(child.get("ro") or dev.get("ro")),
                "has_partitions": False,
                "mounted_in_subtree": _subtree_mounted(child),
                "holders": _partition_holders(name, part_name),
                "is_root_disk": part_name in root_disks,
                "by_id_path": part_paths[0] if part_paths else "",
                "by_id_paths": part_paths,
                "numa_node": numa_node,
                "logical_block_size": logical_bs,
                "physical_block_size": physical_bs,
                "start_bytes": _partition_start_bytes(name, part_name),
            })
            if probed and partuuid:
                devices[-1]["legacy_serial"] = synthetic_serial
    devices += _multipath_maps(data, devices, persistent)
    logger.debug("function:get_block_devices_info end")
    return devices


def _multipath_maps(lsblk: dict, devices: list[dict], persistent: dict) -> list[dict]:
    """The dm-multipath maps of the host, one entry each.

    A SCSI LUN reached over several paths (FC, or iSCSI with several
    sessions) appears once per path as an sd disk, and once as the map that
    multipathd builds over those paths; lsblk lists the map as a child of
    every path. The map is what is used: it survives the loss of a path. It
    is reported with the identity of its paths (lsblk gives a map neither a
    SERIAL nor a WWN), so a LUN is found under the same serial and WWN with
    and without multipathing. Its paths stay in the inventory, each marked
    with its ``multipath_map`` and held by it, so that nothing takes a path
    on its own. The map is opened as /dev/mapper/<name>; its kernel name
    (dm-N) is what makes the control plane serve it through bdev_uring."""
    by_name = {d["name"]: d for d in devices if d.get("type") == "disk"}
    maps: dict[str, dict] = {}
    for dev in lsblk.get("blockdevices", []):
        if dev.get("type") != "disk":
            continue
        for child in dev.get("children") or []:
            if child.get("type") != "mpath":
                continue
            entry = maps.setdefault(child["name"], {"child": child, "paths": []})
            entry["paths"].append(dev["name"])
    out = []
    for map_name, m in sorted(maps.items()):
        child, paths = m["child"], m["paths"]
        kname = child.get("kname") or map_name
        first = by_name.get(paths[0], {})
        for path in paths:
            if path in by_name:
                by_name[path]["multipath_map"] = map_name
        links = persistent.get(kname, []) or persistent.get(map_name, [])
        # The stable, host-independent link first: dm-uuid-mpath-<wwid>.
        links = sorted(links, key=lambda link: (0 if "/dm-uuid-mpath-" in link else 1, link))
        out.append({
            "name": map_name,
            "kname": kname,
            "device_path": f"/dev/mapper/{map_name}",
            "type": "mpath",
            "size": int(child.get("size") or first.get("size") or 0),
            "serial": first.get("serial", ""),
            "serial_synthetic": bool(first.get("serial_synthetic")),
            "wwn": first.get("wwn", ""),
            "model": first.get("model", ""),
            "vendor": first.get("vendor", ""),
            "rota": bool(first.get("rota")),
            "ro": bool(child.get("ro")),
            "has_partitions": any(c.get("type") == "part" for c in child.get("children") or []),
            "mounted_in_subtree": _subtree_mounted(child),
            "holders": _disk_holders(kname),
            "is_root_disk": False,
            "by_id_path": links[0] if links else "",
            "by_id_paths": links,
            "numa_node": first.get("numa_node", -1),
            "logical_block_size": _logical_block_size(kname),
            "physical_block_size": _physical_block_size(kname),
            "paths": sorted(paths),
        })
    return out


SB_GPT_PARTITION_TYPECODE = "6527994e-2c5a-4eec-9613-8f5944074e8b"


# GPT names of the partitions a journal split lays out. A journal partition
# that is the node's whole journal is ``sb_jm``; one that is a member of the
# node's journal raid (one per device of the node, all of one size) is
# ``sb_jmr``. The name is the only record of which layout a device was given,
# and a configure that runs again must reproduce it: the raid has no
# superblock, and a single journal partition must never be completed into a
# raid over devices that hold data.
SB_JOURNAL_PARTITION_NAME = "sb_jm"
SB_JOURNAL_RAID_PARTITION_NAME = "sb_jmr"
SB_DATA_PARTITION_NAME = "sb_data"
_SB_JOURNAL_PARTITION_NAMES = (SB_JOURNAL_PARTITION_NAME, SB_JOURNAL_RAID_PARTITION_NAME)


def _checked_journal_partition_name(name: str) -> str:
    if name not in _SB_JOURNAL_PARTITION_NAMES:
        raise ValueError(f"unknown journal partition name {name!r}")
    return name


def is_journal_raid_member(part_name: str) -> bool:
    """Whether a journal partition was laid out as a member of a journal raid
    (``sb_jmr``) rather than as a node's single journal (``sb_jm``)."""
    return _partition_entry_fields(part_name).get("name") == SB_JOURNAL_RAID_PARTITION_NAME


ALCEML_STORAGE_SIGNATURE = b"ALCEML_STORAGE\x00"


def simplyblock_data_signature(device_name: str) -> bool | None:
    """Whether a block device carries simplyblock data.

    Every device a storage node uses -- a data device as well as a dedicated
    journal device, a whole disk as well as a partition -- starts with the
    alceml storage header, whose first field is the ``ALCEML_STORAGE``
    signature. Neither blkid nor lsblk know it, so a device in use looks like
    an empty, unpartitioned disk to both; this reads it directly.

    Returns True when the signature is present, False when the first block
    was read and carries no signature, and None when the device could not be
    read, which callers must treat like True: a device whose content is
    unknown is never partitioned."""
    try:
        with open(f"/dev/{device_name}", "rb", buffering=0) as handle:
            head = handle.read(4096)
    except OSError as e:
        logger.warning(f"cannot read the first block of /dev/{device_name}: {e}")
        return None
    return head.startswith(ALCEML_STORAGE_SIGNATURE)


def _normalize_wwn(value: str) -> str:
    # lsblk reports a SCSI WWN as 0x<hex>, arrays as naa.<hex>; the same id.
    v = (value or "").strip().lower()
    return v.removeprefix("0x").removeprefix("naa.")


def _host_file(path: str) -> str:
    """Contents of a host configuration file: the host's /etc as mounted into
    the Kubernetes agent (/host/etc) first, then the local one (Docker agent
    on the host)."""
    for candidate in (f"/host{path}", path):
        text = _read_sysfs(candidate)
        if text:
            return text
    return ""


def get_san_initiators() -> dict:
    """The host's SAN initiator identities, for registering it on a storage
    array: ``iscsi_iqn`` (/etc/iscsi/initiatorname.iscsi), ``fc_wwpns`` (FC
    HBA ports from /sys/class/fc_host), ``nvme_hostnqn`` (/etc/nvme/hostnqn)
    and ``sdc_guid`` (PowerFlex SDC). Missing ones are left out. Read-only."""
    out: dict = {}
    for line in _host_file("/etc/iscsi/initiatorname.iscsi").splitlines():
        line = line.strip()
        if line.startswith("InitiatorName=") and not line.startswith("#"):
            out["iscsi_iqn"] = line.split("=", 1)[1].strip()
            break
    wwpns = []
    base = "/sys/class/fc_host"
    if os.path.isdir(base):
        for host in sorted(os.listdir(base)):
            name = _read_sysfs(f"{base}/{host}/port_name").lower()
            if re.fullmatch(r"0x[0-9a-f]{16}", name) and int(name, 16):
                wwpns.append(name.removeprefix("0x"))
    if wwpns:
        out["fc_wwpns"] = wwpns
    nqn = _host_file("/etc/nvme/hostnqn").strip()
    if nqn:
        out["nvme_hostnqn"] = nqn
    guid = ""
    for drv_cfg in ("/opt/emc/scaleio/sdc/bin/drv_cfg", "/host/opt/emc/scaleio/sdc/bin/drv_cfg"):
        if os.path.exists(drv_cfg):
            guid, _, _ = shell_utils.run_command(f"{drv_cfg} --query_guid")
            break
    match = re.search(r"\b([0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12})\b",
                      guid or "")
    if match:
        out["sdc_guid"] = match.group(1)
    return out


def scan_for_new_luns() -> dict:
    """Make the kernel look for LUNs / namespaces newly presented to this host
    by a storage array: every SCSI host (FC HBAs and iSCSI sessions alike) is
    scanned (``- - -`` = all channels, targets, LUNs) and every NVMe
    controller rescans its namespaces. Existing devices are not touched.

    The host must already have its SAN paths: iSCSI sessions logged in, FC
    zoning done. NVMe-oF subsystems are connected here, by ``nvme
    connect-all`` for every entry of the host's ``/etc/nvme/discovery.conf``
    (the file nvmf-autoconnect reads at boot): arrays that present every LUN
    in a subsystem of its own (NetApp ONTAP) add a subsystem with each LUN,
    which no connection made earlier reaches. Returns ``{"scanned": [...]}``,
    with ``connect-all <entry>`` for each discovery entry run."""
    import glob as _glob
    remove_dead_nvme_controllers()
    scanned: list[str] = _connect_nvme_discovery_entries()
    for path in sorted(_glob.glob("/sys/class/scsi_host/host*/scan")):
        try:
            _write_sysfs(path, "- - -")
            scanned.append(path)
        except OSError as e:
            logger.warning("SCSI host scan %s failed: %s", path, e)
    for path in sorted(_glob.glob("/sys/class/nvme/nvme*/rescan_controller")):
        try:
            _write_sysfs(path, "1")
            scanned.append(path)
        except OSError as e:
            logger.warning("NVMe rescan %s failed: %s", path, e)
    return {"scanned": scanned}


def _connect_nvme_discovery_entries() -> list[str]:
    """``nvme connect-all`` for each line of the host's
    /etc/nvme/discovery.conf, with the host's NQN; subsystems already
    connected are skipped by nvme-cli. Failures are logged, not raised."""
    import shlex
    import subprocess
    conf = _host_file("/etc/nvme/discovery.conf")
    if not conf or not shutil.which("nvme"):
        return []
    hostnqn = (_host_file("/etc/nvme/hostnqn") or "").strip()
    done = []
    for line in conf.splitlines():
        line = line.split("#", 1)[0].strip()
        if not line:
            continue
        args = shlex.split(line)
        cmd = ["nvme", "connect-all", *args]
        if hostnqn and not {"-q", "--hostnqn"} & set(args) and not any(a.startswith("--hostnqn=") for a in args):
            cmd += ["--hostnqn", hostnqn]
        try:
            res = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        except (OSError, subprocess.TimeoutExpired) as e:
            logger.warning("nvme connect-all %s failed: %s", line, e)
            continue
        # nvme-cli exits non-zero when every subsystem was connected already.
        if res.returncode != 0 and "already connected" not in (res.stderr or ""):
            logger.warning("nvme connect-all %s: rc %s: %s", line, res.returncode, (res.stderr or "").strip()[:200])
        done.append(f"connect-all {line}")
    return done


def _controller_dead(disk_name: str) -> bool:
    """An NVMe namespace whose controller the kernel gave up on (state
    ``dead``): no I/O can reach it or be queued on it."""
    return bool(disk_name) and _read_sysfs(f"/sys/block/{disk_name}/device/state") == "dead"


def remove_dead_nvme_controllers() -> list[str]:
    """Remove from the PCI bus every NVMe controller the kernel gave up on
    (state ``dead``), then make the live controllers rescan their namespaces.

    A volume detached while the host booted leaves such a controller, and its
    namespace head keeps the volume's block device name. When the same volume
    is attached again, the new controller cannot register the namespace
    ("cannot create duplicate filename /class/block/nvmeXnY") and the LUN
    stays invisible (2026-11-24 warm FTT2 bed: a node reintegrated as standby
    could not see the LUN; at the next dual outage it was the only standby
    left and the takeover found none). Only PCIe controllers are removed;
    fabric controllers are left to nvme-cli. Returns the removed PCI
    addresses; failures are logged."""
    import glob as _glob
    removed: list[str] = []
    for ctrl in sorted(_glob.glob("/sys/class/nvme/nvme*")):
        if _read_sysfs(f"{ctrl}/state") != "dead":
            continue
        if _read_sysfs(f"{ctrl}/transport") not in ("pcie", ""):
            continue
        pci_dev = os.path.realpath(f"{ctrl}/device")
        addr = os.path.basename(pci_dev)
        if not os.path.exists(f"{pci_dev}/remove"):
            continue
        try:
            _write_sysfs(f"{pci_dev}/remove", "1")
            removed.append(addr)
            logger.warning("Removed dead NVMe controller %s (PCI %s)", os.path.basename(ctrl), addr)
        except OSError as e:
            logger.warning("Dead NVMe controller %s (PCI %s) not removed: %s",
                           os.path.basename(ctrl), addr, e)
    if removed:
        for path in sorted(_glob.glob("/sys/class/nvme/nvme*/rescan_controller")):
            try:
                _write_sysfs(path, "1")
            except OSError as e:
                logger.warning("NVMe rescan %s failed: %s", path, e)
    return removed


def find_lun_devices(wwn: str) -> list[dict]:
    """The whole disks of this host that carry LUN ``wwn`` (multi-attach array
    LUN mode): every lsblk disk whose WWN, or serial (the inventory falls back
    to the WWN for it), matches, case-insensitive and with or without ``0x``.

    One dict per match: ``name``, ``device_path``, ``by_id_path``,
    ``by_id_paths``, ``size`` (bytes), ``ro`` and ``has_alceml_signature`` --
    True when block 0 carries the alceml storage signature, False when it was
    read and does not, None when it could not be read (a fenced or failed
    path). Nothing is written to the device; dead NVMe controllers are
    removed first (remove_dead_nvme_controllers). Several matches mean
    several host paths to the LUN; the caller chooses."""
    want = _normalize_wwn(wwn)
    if not want:
        return []
    found = []
    if remove_dead_nvme_controllers():
        import time as _time
        _time.sleep(1)  # the rescanned controllers register their namespaces
    devices = get_block_devices_info()
    matched = [d for d in devices
               if d.get("type") in ("disk", "mpath")
               and want in (_normalize_wwn(d.get("wwn", "")), _normalize_wwn(d.get("serial", "")))]
    # A disk whose NVMe controller is dead holds no path to the LUN and no
    # I/O for it: the kernel keeps such a 0-byte remnant when the volume was
    # detached while the host booted (2026-11-21 FTT2 bed: the fenced node,
    # back from a hard reset, kept reporting the detached LUN and stayed
    # fenced for good).
    matched = [d for d in matched if not _controller_dead(d.get("name", ""))]
    # Several paths of one LUN under a multipath map: the map, not the paths.
    if any(d.get("type") == "mpath" for d in matched):
        matched = [d for d in matched if d.get("type") == "mpath"]
    for dev in matched:
        found.append({
            "name": dev["name"],
            "device_path": dev["device_path"],
            "by_id_path": dev.get("by_id_path", ""),
            "by_id_paths": dev.get("by_id_paths", []),
            "size": dev.get("size", 0),
            "ro": dev.get("ro", False),
            "type": dev.get("type", "disk"),
            "kname": dev.get("kname", dev["name"]),
            # /dev/<name> of a map is /dev/mapper/<name>; /dev/<kname> is dm-N.
            "has_alceml_signature": simplyblock_data_signature(
                dev.get("kname") or dev["name"] if dev.get("type") == "mpath" else dev["name"]),
        })
    return found


def _logical_block_size(disk_name: str) -> int:
    """Logical sector size of a disk, in bytes: the unit sgdisk counts in.
    sysfs reports partition start and size in 512-byte units regardless."""
    try:
        size = int(_read_sysfs(f"/sys/block/{disk_name}/queue/logical_block_size") or 512)
    except ValueError:
        size = 512
    return size if size > 0 else 512


def _physical_block_size(disk_name: str) -> int:
    """Physical sector size of a disk, in bytes (informational: a 512e
    device reports 512 logical / 4096 physical)."""
    try:
        size = int(_read_sysfs(f"/sys/block/{disk_name}/queue/physical_block_size") or 0)
    except ValueError:
        size = 0
    return size if size > 0 else _logical_block_size(disk_name)


def _partition_start_bytes(disk_name: str, part_name: str) -> int | None:
    """Byte offset of a partition on its disk; sysfs counts the start in
    512-byte units whatever the logical block size. None when unreadable."""
    try:
        return int(_read_sysfs(f"/sys/block/{disk_name}/{part_name}/start")) * 512
    except ValueError:
        return None


def split_partition_partner(part: dict, devices: list[dict]) -> tuple[dict, dict] | None:
    """The ``(journal, data)`` pair a previous split_partition_for_journal
    made of a partition, when ``part`` is one of the two; otherwise None.

    The journal partition (``sb_jm``, or ``sb_jmr`` for a member of a journal
    raid) keeps the number, the start, and the
    PARTUUID of the partition that was split, so a re-configure that selects
    the original partition gets the journal partition. Its data partition
    (``sb_data``) is the simplyblock partition that starts right after it.
    Both carry the simplyblock GPT type. Raises ValueError for a simplyblock
    partition without its partner, which is never treated as a fresh
    partition: splitting it again would destroy the journal or the data."""
    fields = _partition_entry_fields(part["name"])
    is_journal = fields.get("name") in _SB_JOURNAL_PARTITION_NAMES
    if fields.get("type") != SB_GPT_PARTITION_TYPECODE or not (
            is_journal or fields.get("name") == SB_DATA_PARTITION_NAME):
        return None
    parent = part.get("parent_name", "")

    def _extent(name):
        try:
            start = int(_read_sysfs(f"/sys/block/{parent}/{name}/start"))
            size = int(_read_sysfs(f"/sys/block/{parent}/{name}/size"))
        except (ValueError, TypeError):
            return None
        return start, start + size

    own = _extent(part["name"])
    siblings = [d for d in devices
                if d.get("type") == "part" and d.get("parent_name") == parent
                and d.get("name") != part["name"]]
    wanted = (SB_DATA_PARTITION_NAME,) if is_journal else _SB_JOURNAL_PARTITION_NAMES
    for sibling in siblings:
        extent = _extent(sibling["name"])
        if own is None or extent is None:
            continue
        adjacent = extent[0] == own[1] if is_journal else extent[1] == own[0]
        if not adjacent:
            continue
        sibling_fields = _partition_entry_fields(sibling["name"])
        if (sibling_fields.get("type") == SB_GPT_PARTITION_TYPECODE
                and sibling_fields.get("name") in wanted):
            return (part, sibling) if is_journal else (sibling, part)
    want = SB_DATA_PARTITION_NAME if is_journal else SB_JOURNAL_PARTITION_NAME
    raise ValueError(
        f"partition {part['name']} is a simplyblock {fields['name']} partition, but its "
        f"{want} partner was not found next to it on {parent}; it is not split again")


def split_partition_for_journal(part_name: str, jm_bytes: int,
                                journal_name: str = SB_JOURNAL_PARTITION_NAME) -> tuple[dict, dict]:
    """Split an existing GPT partition into two: a journal partition of
    ``jm_bytes`` at its original start and a data partition covering the
    remainder. Used by lblk nodes running on partitions, where the journal
    can neither own a whole drive nor may we relabel one (the rest of the
    disk belongs to the OS or other software).

    The parent disk's partition table is modified ONLY within the bounds of
    the partition being split. The journal partition keeps the number and the
    PARTUUID of the original partition, so the selector the partition was
    chosen by (``/dev/disk/by-partuuid/...``, ``...-partN``) still answers
    and a re-configure recognises the split (split_partition_partner). A
    partition whose PARTUUID cannot be read is not split.
    Geometry is converted from the 512-byte units of sysfs to the disk's
    logical sectors, which sgdisk counts in, so 4K-native disks are split
    correctly. The partition must be idle (unmounted, no holders, not backing
    root) and must not carry simplyblock data. Returns ``(jm_device,
    data_device)`` -- the two new partitions' inventory dicts
    (get_block_devices_info shape). Raises ValueError on any precondition or
    tool failure.

    ``journal_name`` is the GPT name the journal partition is given:
    ``sb_jm`` for a node's single journal, ``sb_jmr`` for a member of its
    journal raid.
    """
    import math

    journal_name = _checked_journal_partition_name(journal_name)
    inventory = {d["name"]: d for d in get_block_devices_info()}
    part = inventory.get(part_name)
    if part is None or part.get("type") != "part":
        raise ValueError(f"partition {part_name} not found")
    if part.get("mounted_in_subtree"):
        raise ValueError(f"partition {part_name} is mounted (busy)")
    if part.get("holders"):
        raise ValueError(f"partition {part_name} is held by {part['holders']} (busy)")
    if part.get("is_root_disk"):
        raise ValueError(f"partition {part_name} backs the root filesystem")
    if simplyblock_data_signature(part_name) is not False:
        raise ValueError(f"partition {part_name} carries simplyblock data or cannot be read; "
                         f"it is not split")
    parent = part.get("parent_name", "")
    if not parent:
        raise ValueError(f"cannot determine parent disk of {part_name}")

    # blkid -p probes the device itself. lsblk reads PTTYPE from the udev
    # database, which the storage-node container does not mount.
    out, _, rc = shell_utils.run_command(f"blkid -p -o value -s PTTYPE /dev/{parent}")
    if rc != 0 or out.strip() != "gpt":
        raise ValueError(
            f"disk {parent} has partition table {out.strip() or 'unknown'!r}; "
            f"splitting a partition for the journal requires GPT")

    sys_part = f"/sys/block/{parent}/{part_name}"
    try:
        part_number = int(_read_sysfs(f"{sys_part}/partition"))
        start_512 = int(_read_sysfs(f"{sys_part}/start"))
        size_512 = int(_read_sysfs(f"{sys_part}/size"))
    except (ValueError, TypeError):
        raise ValueError(f"cannot read geometry of {part_name} from sysfs")

    sector = _logical_block_size(parent)
    start_sector = start_512 * 512 // sector
    size_sectors = size_512 * 512 // sector
    # 1 MiB alignment of the journal size, in logical sectors.
    align = max(1, (1024 * 1024) // sector)
    jm_sectors = int(math.ceil(jm_bytes / sector / align) * align)
    end_sector = start_sector + size_sectors - 1
    data_start = start_sector + jm_sectors
    if data_start + align > end_sector:
        raise ValueError(
            f"partition {part_name} ({size_512 * 512} bytes) is too small "
            f"to split into a {jm_bytes}-byte journal plus a data partition")

    # The journal partition must keep the PARTUUID: the partition was selected
    # by it (/dev/disk/by-partuuid/...), and a configure runs again on every
    # start of the storage node pod. The inventory has none in the
    # storage-node container (lsblk reads PARTUUID from the udev database,
    # which is not mounted there), so the device itself is asked.
    partuuid = part.get("partuuid") or _probe_partuuid(part_name)
    if not partuuid:
        raise ValueError(
            f"cannot read the PARTUUID of partition {part_name}; it is not split, because the "
            f"journal partition could not keep it and the partition would not be found again")
    guid = f" -u {part_number}:{partuuid}"
    cmds = [
        f"sgdisk -d {part_number} /dev/{parent}",
        (f"sgdisk -a 1 -n {part_number}:{start_sector}:{data_start - 1} "
         f"-t {part_number}:{SB_GPT_PARTITION_TYPECODE} -c {part_number}:{journal_name}{guid} /dev/{parent}"),
        (f"sgdisk -a 1 -n 0:{data_start}:{end_sector} "
         f"-t 0:{SB_GPT_PARTITION_TYPECODE} -c 0:{SB_DATA_PARTITION_NAME} /dev/{parent}"),
    ]
    for cmd in cmds:
        out, err, rc = shell_utils.run_command(cmd)
        if rc != 0:
            raise ValueError(f"{cmd} failed (rc={rc}): {err or out}")

    _, _, rc = shell_utils.run_command(f"partprobe /dev/{parent}")
    if rc != 0:
        _, err, rc = shell_utils.run_command(f"partx -u /dev/{parent}")
        if rc != 0:
            raise ValueError(f"failed to re-read partition table of {parent}: {err}")
    shell_utils.run_command("udevadm settle -t 5")

    # Identify the two new partitions by their start, in sysfs (512-byte) units.
    jm_start_512 = start_sector * sector // 512
    data_start_512 = data_start * sector // 512
    jm_name = data_name = ""
    try:
        for entry in os.listdir(f"/sys/block/{parent}"):
            if not entry.startswith(parent):
                continue
            e_start = _read_sysfs(f"/sys/block/{parent}/{entry}/start")
            if not e_start:
                continue
            if int(e_start) == jm_start_512:
                jm_name = entry
            elif int(e_start) == data_start_512:
                data_name = entry
    except OSError:
        pass
    if not jm_name or not data_name:
        raise ValueError(
            f"split of {part_name} completed but the new partitions were not "
            f"found on {parent} (journal at sector {start_sector}, data at "
            f"{data_start}, {sector}-byte sectors)")

    inventory = {d["name"]: d for d in get_block_devices_info()}
    if jm_name not in inventory or data_name not in inventory:
        raise ValueError(
            f"new partitions {jm_name}/{data_name} missing from inventory "
            f"after split of {part_name}")
    return inventory[jm_name], inventory[data_name]


# blkid -p reads the device. One that is present and does not answer (every
# path down, a failing drive) blocks the read, and the inventory with it: the
# call that tells the control plane which devices of a node are still there
# would stop answering exactly when one of them is failing.
_BLKID_PROBE_TIMEOUT_S = 5


def _probe_partuuid(part_name: str) -> str:
    """PARTUUID of one partition, probed from the device (``blkid -p``), or
    "" when it cannot be read. lsblk reads PARTUUID from the udev database,
    which the storage-node container does not mount, and prints none there."""
    out, _, rc = shell_utils.run_command(
        f"blkid -p -o value -s PART_ENTRY_UUID /dev/{part_name}", timeout=_BLKID_PROBE_TIMEOUT_S)
    if rc == shell_utils.TIMED_OUT:
        logger.warning(f"partition {part_name}: the PARTUUID probe got no answer from the device "
                       f"within {_BLKID_PROBE_TIMEOUT_S}s")
    return (out or "").strip() if rc == 0 else ""


def _partition_entry_fields(part_name: str) -> dict:
    """GPT entry name and type of one partition, probed from the device
    (``blkid -p``): lsblk reads PARTLABEL/PARTTYPE from the udev database,
    which the storage-node container does not mount."""
    out, _, rc = shell_utils.run_command(
        f"blkid -p -o export /dev/{part_name}", timeout=_BLKID_PROBE_TIMEOUT_S)
    if rc != 0:
        return {}
    fields = {}
    for line in (out or "").splitlines():
        key, sep, value = line.partition("=")
        if sep:
            fields[key.strip()] = value.strip()
    return {"name": fields.get("PART_ENTRY_NAME", ""),
            "type": fields.get("PART_ENTRY_TYPE", "").lower()}


def journal_split_partitions(disk_name: str, devices: list[dict]) -> tuple[dict, dict] | None:
    """The ``(journal, data)`` partitions of a whole disk that
    partition_disk_for_journal laid out, or None.

    A disk qualifies only when it carries exactly two partitions, both of the
    simplyblock GPT type, labelled ``sb_jm`` and ``sb_data``. A disk with any
    other partition belongs, at least in part, to someone else, and is never
    taken for a previous journal split. ``devices`` is a
    get_block_devices_info() inventory of the host."""
    parts = [d for d in devices if d.get("type") == "part" and d.get("parent_name") == disk_name]
    if len(parts) != 2:
        return None
    jm = data = None
    for part in parts:
        entry = _partition_entry_fields(part["name"])
        if entry.get("type") != SB_GPT_PARTITION_TYPECODE:
            return None
        if entry.get("name") in _SB_JOURNAL_PARTITION_NAMES:
            jm = part
        elif entry.get("name") == SB_DATA_PARTITION_NAME:
            data = part
    if jm is None or data is None:
        return None
    return jm, data


def partition_disk_for_journal(disk_name: str, jm_bytes: int,
                               journal_name: str = SB_JOURNAL_PARTITION_NAME) -> tuple[dict, dict]:
    """Lay out an unpartitioned whole disk as a journal partition of
    ``jm_bytes`` followed by a data partition covering the rest.

    Used by lblk nodes that run on a single disk per journal, typically a
    RAID-protected LUN of a storage array, where a separate journal device is
    neither needed nor wanted. The disk must be idle (unmounted, no holders,
    not backing root) and carry no partition table. Sizes are given to sgdisk
    in MiB, so the layout is correct on 512-byte and on 4K-native disks, and
    both partitions start on a 1 MiB boundary. Returns ``(jm_device,
    data_device)`` in the get_block_devices_info() shape. Raises ValueError
    on any precondition or tool failure.

    ``journal_name`` is the GPT name the journal partition is given:
    ``sb_jm`` for a node's single journal, ``sb_jmr`` for a member of its
    journal raid.
    """
    import math

    journal_name = _checked_journal_partition_name(journal_name)
    inventory = {d["name"]: d for d in get_block_devices_info()}
    disk = inventory.get(disk_name)
    if disk is None or disk.get("type") != "disk":
        raise ValueError(f"disk {disk_name} not found")
    if disk.get("mounted_in_subtree"):
        raise ValueError(f"disk {disk_name} is mounted (busy)")
    if disk.get("holders"):
        raise ValueError(f"disk {disk_name} is held by {disk['holders']} (busy)")
    if disk.get("is_root_disk"):
        raise ValueError(f"disk {disk_name} backs the root filesystem")
    if disk.get("has_partitions"):
        raise ValueError(f"disk {disk_name} already carries partitions")
    if simplyblock_data_signature(disk_name) is not False:
        raise ValueError(f"disk {disk_name} carries simplyblock data or cannot be read; "
                         f"it is not partitioned")

    jm_mib = math.ceil(jm_bytes / (1024 * 1024))
    # 1 MiB at the start for the GPT, 1 MiB at the end for its backup, and at
    # least 1 MiB of data.
    if (jm_mib + 3) * 1024 * 1024 > int(disk.get("size") or 0):
        raise ValueError(
            f"disk {disk_name} ({disk.get('size')} bytes) is too small to hold a "
            f"{jm_bytes}-byte journal plus a data partition")

    dev = f"/dev/{disk_name}"
    cmds = [
        f"sgdisk -o {dev}",
        f"sgdisk -n 1:0:+{jm_mib}M -t 1:{SB_GPT_PARTITION_TYPECODE} -c 1:{journal_name} {dev}",
        f"sgdisk -n 2:0:0 -t 2:{SB_GPT_PARTITION_TYPECODE} -c 2:{SB_DATA_PARTITION_NAME} {dev}",
    ]
    for cmd in cmds:
        out, err, rc = shell_utils.run_command(cmd)
        if rc != 0:
            raise ValueError(f"{cmd} failed (rc={rc}): {err or out}")

    _, _, rc = shell_utils.run_command(f"partprobe {dev}")
    if rc != 0:
        _, err, rc = shell_utils.run_command(f"partx -u {dev}")
        if rc != 0:
            raise ValueError(f"failed to re-read partition table of {disk_name}: {err}")
    shell_utils.run_command("udevadm settle -t 5")

    # Identify the two partitions by their numbers: nvme1n1p1 and sdb1 alike.
    by_number = {}
    try:
        for entry in os.listdir(f"/sys/block/{disk_name}"):
            if not entry.startswith(disk_name):
                continue
            number = _read_sysfs(f"/sys/block/{disk_name}/{entry}/partition")
            if number:
                by_number[int(number)] = entry
    except (OSError, ValueError) as e:
        # Reported below as missing partitions.
        logger.warning("could not list the partitions of %s: %s", disk_name, e)
    jm_name, data_name = by_number.get(1, ""), by_number.get(2, "")
    if not jm_name or not data_name:
        raise ValueError(
            f"partitioning of {disk_name} completed but the journal and data "
            f"partitions were not found")

    inventory = {d["name"]: d for d in get_block_devices_info()}
    if jm_name not in inventory or data_name not in inventory:
        raise ValueError(
            f"new partitions {jm_name}/{data_name} missing from inventory "
            f"after partitioning {disk_name}")
    return inventory[jm_name], inventory[data_name]


def wipe_block_device_signatures(device_name: str) -> tuple[bool, str]:
    """Wipe partition-table / filesystem signatures from a whole disk
    (`--force-format` on lblk add-node). Re-validates that the device is not
    busy before touching it: any mountpoint in the subtree or any holder
    refuses the wipe. Wipes partitions first, then the disk itself."""
    import re as _re
    if not _re.match(r"^[a-zA-Z0-9_\-]+$", device_name):
        return False, f"invalid device name {device_name!r}"
    for dev in get_block_devices_info():
        if dev["name"] == device_name:
            if dev["mounted_in_subtree"]:
                return False, f"device {device_name} has mounted filesystems"
            if dev["holders"]:
                return False, (f"device {device_name} is held by "
                               f"{dev['holders']}")
            if dev["is_root_disk"]:
                return False, f"device {device_name} backs the root filesystem"
            break
    else:
        return False, f"device {device_name} not found"

    out, _, rc = shell_utils.run_command(
        f"lsblk -nro NAME -x NAME /dev/{device_name}")
    if rc != 0:
        return False, f"lsblk failed for {device_name}"
    # Children (partitions) first, whole disk last.
    names = [n for n in out.split() if n and n != device_name]
    for name in names + [device_name]:
        _, err, rc = shell_utils.run_command(f"wipefs -a /dev/{name}")
        if rc != 0:
            return False, f"wipefs /dev/{name} failed: {err}"
    return True, ""


def _write_sysfs(path: str, value: str) -> None:
    with open(path, "w") as f:
        f.write(value)


def rescan_block_device(device_path: str) -> dict:
    """Make the kernel re-read the size of a whole-disk block device that
    grew underneath it (a LUN resized on the storage array), and return the
    size the kernel reports afterwards.

    SCSI disks (FC, iSCSI, SAS) are rescanned through
    ``/sys/block/<dev>/device/rescan``; NVMe namespaces through
    ``rescan_controller`` of every controller that reaches them, which also
    covers the head device of native NVMe multipathing. A dm-multipath map
    (``dm-N`` with an ``mpath-`` uuid) has each of its path devices
    rescanned, then ``multipathd resize map``. Other devices, such
    as virtio-blk, pick up a resize on their own, so their size is just
    read. Partitions are refused: growing one is a partition-table change,
    not a rescan.

    Returns ``{"device", "size", "rescanned"}`` with ``size`` in bytes.
    Raises ValueError for unusable input."""
    import glob as _glob
    import re as _re
    real = os.path.realpath(device_path)
    if not real.startswith("/dev/"):
        raise ValueError(f"{device_path} is not a device path")
    name = real[len("/dev/"):]
    if not _re.match(r"^[a-zA-Z0-9_\-]+$", name):
        raise ValueError(f"invalid device name {name!r}")
    sys_dev = f"/sys/class/block/{name}"
    if not os.path.exists(sys_dev):
        raise ValueError(f"block device {name} not found")
    if os.path.exists(f"{sys_dev}/partition"):
        raise ValueError(f"{name} is a partition, which cannot be resized online")

    rescanned: list[str] = []

    def _rescan_disk(disk: str, sys_disk: str) -> None:
        if _re.match(r"^nvme\d+n\d+$", disk):
            # A plain namespace links device -> its controller; the head
            # device of native multipathing links device -> the subsystem,
            # whose controllers are its nvme* children.
            candidates = [f"{sys_disk}/device/rescan_controller"]
            candidates += sorted(_glob.glob(f"{sys_disk}/device/nvme*/rescan_controller"))
            for path in candidates:
                if os.path.exists(path):
                    _write_sysfs(path, "1")
                    rescanned.append(path)
        elif os.path.exists(f"{sys_disk}/device/rescan"):
            _write_sysfs(f"{sys_disk}/device/rescan", "1")
            rescanned.append(f"{sys_disk}/device/rescan")

    if _re.match(r"^dm-\d+$", name):
        # A dm-multipath map (array LUN over several paths): every path
        # device is rescanned first, then multipathd resizes the map, which
        # only grows once all its paths report the new size.
        slaves = sorted(os.listdir(f"{sys_dev}/slaves")) if os.path.isdir(f"{sys_dev}/slaves") else []
        for slave in slaves:
            if _re.match(r"^[a-zA-Z0-9_\-]+$", slave):
                _rescan_disk(slave, f"/sys/class/block/{slave}")
        map_name = _read_sysfs(f"{sys_dev}/dm/name")
        uuid = _read_sysfs(f"{sys_dev}/dm/uuid")
        if map_name and uuid.startswith("mpath-") and _re.match(r"^[A-Za-z0-9_.\-]+$", map_name):
            out, err, rc = shell_utils.run_command(f"multipathd resize map {map_name}")
            if rc != 0 or "fail" in (out or "").lower():
                raise ValueError(f"multipathd resize map {map_name} failed: {err or out}")
            rescanned.append(f"multipathd:{map_name}")
    else:
        _rescan_disk(name, sys_dev)

    sectors = _read_sysfs(f"{sys_dev}/size")
    if not sectors:
        raise ValueError(f"could not read the size of {name}")
    # /sys/block/<dev>/size counts 512-byte sectors, whatever the block size.
    return {"device": name, "size": int(sectors) * 512, "rescanned": rescanned}


def _get_mem_info():
    logger.debug("function:_get_mem_info start")
    out, err, rc = shell_utils.run_command("cat /proc/meminfo")

    if rc != 0:
        raise ValueError('Failed to get memory info')

    entry_regex = r'^(?P<name>[\w\(\)]+):\s+(?P<size>\d+)( (?P<kb>kB))?'
    logger.debug("function:_get_mem_info end")

    return {
            m.group('name'): int(m.group('size')) * (1024 if m.group('kb') else 1)
            for line in out.splitlines()
            if (m := re.match(entry_regex, line)) is not None
    }


def get_memory():
    return _get_mem_info().get('MemTotal', 0)


def get_huge_memory():
    return _get_mem_info().get('Hugetlb', 0)


def get_memory_details():
    mem_info = _get_mem_info()
    result = {}

    if 'MemTotal' in mem_info:
        result['total'] = mem_info['MemTotal']

    if 'MemAvailable' in mem_info:
            result['free'] = mem_info['MemAvailable']

    if 'Hugetlb' in mem_info:
            result['huge_total'] = mem_info['Hugetlb']

    if 'HugePages_Free' in mem_info and 'Hugepagesize' in mem_info:
        result['huge_free'] = mem_info['HugePages_Free'] * mem_info['Hugepagesize']

    return result


def get_host_arch():
    out, err, rc = shell_utils.run_command("uname -m")
    return out

def get_region():
    try:
        response = requests.get("http://169.254.169.254/latest/meta-data/placement/region", timeout=2)
        response.raise_for_status()
        region = response.text
        logger.info(f"Dynamically retrieved region: {region}")
        return region
    except Exception as e:
        logger.error(f"Failed to retrieve region: {e!s}")
        return ""


def detach_ebs_volumes(instance_id):
    detached_volumes = []

    try:
        region = get_region()
        session = boto3.Session(region_name=region)

        ec2 = session.resource("ec2")
        client = session.client("ec2")

        instance = ec2.Instance(instance_id)
        volumes = instance.volumes.all()

        logger.info(f"Checking volumes attached to instance {instance_id}.")

        for volume in volumes:
            for tag in (volume.tags or []):
                logger.debug(f"Tags for volume {volume.id}: {tag}")
                if "simplyblock-jm" in tag['Value'] or "simplyblock-storage" in tag['Value']:
                    volume_id = volume.id
                    logger.info(f"Found volume {volume_id} with matching tags on instance {instance_id}.")

                    # Detach the volume
                    client.detach_volume(VolumeId=volume_id, InstanceId=instance_id, Force=True)
                    logger.info(f"Successfully detached volume {volume_id} from instance {instance_id}.")
                    
                    detached_volumes.append(volume_id)

        if detached_volumes:
            logger.info(f"Detached volumes: {detached_volumes}")
        else:
            logger.info(f"No volumes with matching tags found on instance {instance_id}.")

    except Exception as e:
        logger.error(f"Failed to detach EBS volumes: {e!s}")

    return detached_volumes

def attach_ebs_volumes(instance_id, volume_ids):
    try:
        region = get_region()
        session = boto3.Session(region_name=region)  
        client = session.client("ec2")

        logger.info(f"Attaching volumes to instance {instance_id}. Volumes: {volume_ids}")

        for volume_id in volume_ids:
            device_name = get_available_device_name(instance_id)
            
            if not device_name:
                logger.error(f"Could not find an available device name for volume {volume_id}.")
                continue

            # Attach the volume to the instance
            client.attach_volume(VolumeId=volume_id, InstanceId=instance_id, Device=device_name)
            logger.info(f"Successfully attached volume {volume_id} to instance {instance_id} with device name {device_name}.")

        logger.info("All volumes attached successfully.")
        return True 
    except Exception as e:
        logger.error(f"Failed to attach EBS volumes: {e!s}")
        return False

def get_available_device_name(instance_id):
    region = get_region()
    session = boto3.Session(region_name=region)  
    ec2 = session.client('ec2')

    try:
        response = ec2.describe_instances(InstanceIds=[instance_id])
        instance = response['Reservations'][0]['Instances'][0]

        block_device_mappings = instance.get('BlockDeviceMappings', [])
        
        in_use_devices = [device['DeviceName'] for device in block_device_mappings]
        
        logger.info(f"Current devices in use by instance {instance_id}: {in_use_devices}")

        device_letter = ord('f')
        while True:
            device_name = f'/dev/sd{chr(device_letter)}'
            
            if device_name not in in_use_devices:
                logger.info(f"Available device name for attachment: {device_name}")
                return device_name

            device_letter += 1

    except Exception as e:
        logger.error(f"Failed to get available device name: {e!s}")
        return None


# Device paths the SMART reader accepts: an absolute /dev path of plain name
# characters. The value comes from a request, and although run_command does
# not go through a shell, it is still split on whitespace and handed to a
# privileged tool -- so it is validated, not trusted.
_DEVICE_PATH_RE = re.compile(r"^/dev/[A-Za-z0-9._:/+-]+$")
# A partition carries no health log of its own; the disk it lives on does.
_NVME_PARTITION_RE = re.compile(r"^(nvme\d+n\d+)p\d+$")
_SD_PARTITION_RE = re.compile(r"^((?:sd|vd|xvd)[a-z]+)\d+$")

#: smartctl exit-status bits 0 and 1: the command line did not parse, or the
#: device could not be opened / its type not detected. Every higher bit
#: reports a finding ABOUT the disk (failing, prefail attributes, logged
#: errors) and comes with a complete JSON document, so only these two mean
#: "no health log was read".
_SMARTCTL_FATAL_BITS = 0x03


def _smart_target(device_path: str) -> str:
    """The whole-disk node whose health log describes ``device_path``."""
    real = os.path.realpath(device_path)
    name = os.path.basename(real)
    for pattern in (_NVME_PARTITION_RE, _SD_PARTITION_RE):
        m = pattern.match(name)
        if m:
            return os.path.join(os.path.dirname(real), m.group(1))
    return real


def _smart_unsupported(path: str, reason: str) -> dict:
    return {"supported": False, "source": "", "device_path": path,
            "data": None, "reason": reason}


def read_device_smart(device_path: str) -> dict:
    """Read a kernel block device's health log, raw, for the control plane.

    Kernel NVMe namespaces (``/dev/nvme*``) are read with ``nvme smart-log``
    (nvme-cli ships in the agent image); anything else with ``smartctl -a``
    when it is installed. A device that exposes no health log at all -- a
    virtio disk in a VM, or no smartctl -- is ``supported: False`` with the
    reason, not an error: it is a property of the device, and the caller
    reports it as such. The raw tool output is returned in ``data`` and
    mapped to the SPDK field names on the control-plane side, so one mapping
    serves both agent flavours.
    """
    if not _DEVICE_PATH_RE.match(device_path or "") or ".." in device_path:
        raise ValueError(f"invalid device path {device_path!r}")

    target = _smart_target(device_path)
    if os.path.basename(target).startswith("nvme"):
        out, err, rc = shell_utils.run_command(f"nvme smart-log -o json {target}")
        if rc == 0:
            try:
                return {"supported": True, "source": "nvme-cli", "device_path": target,
                        "data": json.loads(out), "reason": ""}
            except json.JSONDecodeError as e:
                logger.error("nvme smart-log %s: unparseable output: %s", target, e)
        else:
            logger.warning("nvme smart-log %s failed (rc=%s): %s", target, rc, err)
        # Fall through: smartctl reads NVMe too, and is the only other way in.

    if shutil.which("smartctl") is None:
        return _smart_unsupported(target, "smartctl is not installed on the storage node")

    out, err, rc = shell_utils.run_command(f"smartctl -j -a {target}")
    try:
        data = json.loads(out) if out else None
    except json.JSONDecodeError:
        data = None
    if data is None or rc & _SMARTCTL_FATAL_BITS:
        messages = [m.get("string", "") for m in
                    ((data or {}).get("smartctl", {}).get("messages") or [])]
        return _smart_unsupported(
            target, "; ".join(m for m in messages if m) or f"smartctl failed (rc={rc})")
    if (data.get("smart_support") or {}).get("available") is False:
        return _smart_unsupported(target, "device does not support SMART")
    return {"supported": True, "source": "smartctl", "device_path": target,
            "data": data, "reason": ""}
