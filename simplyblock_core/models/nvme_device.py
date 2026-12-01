from typing import ClassVar

from simplyblock_core.models.base_model import BaseModel, default_factory


class NVMeDevice(BaseModel):

    STATUS_JM = "JM_DEV"

    STATUS_NEW = "new"
    STATUS_ONLINE = 'online'
    STATUS_UNAVAILABLE = 'unavailable'
    STATUS_REMOVED = 'removed'
    STATUS_FAILED = 'failed'
    STATUS_FAILED_AND_MIGRATED = 'failed_and_migrated'
    STATUS_READONLY = 'read_only'
    STATUS_CANNOT_ALLOCATE = 'cannot_allocate'

    _STATUS_CODE_MAP: ClassVar[dict] = {
        STATUS_ONLINE: 1,
        STATUS_NEW: 2,
        STATUS_UNAVAILABLE: 3,
        STATUS_REMOVED: 4,
        STATUS_FAILED: 5,
        STATUS_READONLY: 6,
        STATUS_JM: 7,
        STATUS_CANNOT_ALLOCATE: 8

    }

    alceml_bdev: str = ""
    alceml_name: str = ""
    bdev_stack: list = default_factory(list)
    capacity: int = -1
    cluster_device_order: int = -1
    cluster_id: str = ""
    device_name: str = ""
    # None => not applicable (owning node not in ONLINE/DOWN)
    health_check: bool | None = True
    io_error: bool = False
    is_partition: bool = False
    model_id: str = ""
    node_id: str = ""
    nvme_bdev: str = ""
    nvme_controller: str = ""
    nvmf_ip: str = ""
    nvmf_nqn: str = ""
    nvmf_port: int = 0
    nvmf_multipath: bool = False
    pcie_address: str = ""
    physical_label: int = 0
    pt_bdev: str = ""
    qos_bdev: str = ""
    remote_bdev: str = ""
    retries_exhausted: bool = False
    # Bounded self-repair of an `unavailable` device, see
    # device_controller.device_repair(). Counts only attempts that actually had
    # something local to rebuild -- a device whose local stack is fully intact
    # is unavailable for a REMOTE reason (the consensus is a remote-reachability
    # verdict) and burning attempts on it would strand a healthy device once the
    # count exhausted. Both fields are cleared whenever the device goes ONLINE,
    # which covers `sn restart-device` and a node restart alike.
    repair_attempts: int = 0
    #: Wall-clock epoch (seconds) of the last counted repair attempt, for the
    #: backoff schedule in constants.DEVICE_REPAIR_BACKOFF_SEC.
    last_repair_tsc: float = 0.0
    #: True when the device reached STATUS_REMOVED by an explicit operator
    #: request (CLI `sn remove-device`, API v1/v2 remove) rather than by an
    #: unsolicited SPDK removal. Self-repair must never resurrect a device the
    #: operator removed on purpose, so this is the one removal that is not
    #: repairable. Cleared when the device next reaches ONLINE, which is what
    #: `sn add-device` / a node restart do after the operator puts it back.
    admin_removed: bool = False
    serial_number: str = ""
    size: int = -1
    # Size in bytes the device had when it entered the cluster map. The
    # distrib placement weight of the device is derived from it, and distrib
    # requires a weight never to change once set (a change re-places 50% or
    # more of the data). ``size`` follows an online growth of an lblk device
    # (device_controller.grow_cluster_devices); this field keeps the weight
    # frozen. 0 means the device was never grown, so ``size`` is still the
    # weight.
    placement_size: int = 0
    # Size in bytes of the device's block device (the LUN) when the cluster
    # last rescanned it (device_controller.grow_cluster_devices); 0 = never
    # rescanned. alceml always uses the whole block device, but all devices
    # grow by the same factor only, so ``size`` may stay below this value; the
    # rest is unused and left out of the capacity. A value below ``size`` means
    # the block device shrank, which raises an alert.
    backend_size: int = 0
    # NVMe per-block metadata size in bytes, as reported by the bound SPDK bdev.
    # >=8 means alceml can run in cv_md_method (no read/write amplification).
    # 0 means alceml must use cv_fallback_method (extra md page per 2 MiB extent).
    md_size: int = 0
    md_supported: bool = False
    testing_bdev: str = ""
    hang_bdev: str = ""
    connecting_from_node: str = ""
    previous_status: str = ""
    # Passthrough bdev UUID for cross-node nvme bdev identification,
    # meaning that remote bdev to this bdev would share the same uuid.
    pt_bdev_uuid: str = ""
    # Base-bdev type discriminator: "nvme" (SPDK nvme bdev over a PCIe
    # controller) or "aio" (SPDK AIO bdev over a Linux block device, lblk
    # cluster mode). For "aio" devices, pcie_address and nvme_controller stay
    # empty and nvme_bdev holds the AIO bdev name; identity is serial_number
    # (lsblk SERIAL/WWN or a synthetic stable id), with device_path /
    # by_id_path re-resolved from the live host on every restart.
    bdev_type: str = "nvme"
    # Current kernel device path (e.g. /dev/sdb) — informational; re-learned
    # each restart, never used as identity when a serial is available.
    device_path: str = ""
    # Stable /dev/disk/by-id/... symlink when the device has one; preferred
    # as the AIO bdev filename so udev renames cannot bite mid-flight.
    by_id_path: str = ""
    # Block size in bytes the AIO base bdev of an lblk device was created
    # with, and must be re-created with on every restart: alceml's on-disk
    # layout depends on the base bdev block size, so data written at one
    # size cannot be read at another. 0 means the bdev was created without a
    # block size (SPDK used the device's logical block size): every device
    # created before this field existed, which keeps being created that way.
    # Also kept in the node's ``lblk_devices`` entries (see
    # utils.recorded_aio_block_size).
    aio_block_size: int = 0
    # I/O engine of the base bdev of an lblk device: "aio" (bdev_aio) or
    # "uring" (bdev_uring, for device-mapper nodes such as multipath maps,
    # which refuse the RWF_NOWAIT submits of bdev_aio). Only the
    # create/delete/rescan RPCs differ; the bdev name and bdev_type "aio"
    # are the same. Does not change the on-disk format. Also kept in the
    # node's ``lblk_devices`` entries (see utils.recorded_lblk_io_engine).
    lblk_io_engine: str = "aio"
    # The latest disk-health assessment an external assessor (the Kubernetes
    # operator) recorded through PUT .../devices/{id}/health-assessment,
    # stored verbatim: {"reporter", "reported_at", "valid_seconds",
    # "performance": {...} | None, "smart": {...} | None}. The control plane
    # does not compute it; alerts_controller turns it into device_slow /
    # device_unhealthy while it is fresh. Empty until first reported.
    health_assessment: dict = default_factory(dict)
    # Multi-attach array LUN mode (cluster.multi_attach). All "off" by
    # default, so a device of a regular cluster is unchanged.
    #: The device is an array LUN presented to several storage nodes; its
    #: subsystem NQN is host-independent (``<cluster nqn>:lun:<uuid>``) and
    #: every distrib, the owner's included, reaches it as
    #: ``remote_alceml_<uuid>n1`` over NVMe-oF.
    multi_attach: bool = False
    #: World-wide name (or serial) of the LUN, the same on every node.
    lun_wwn: str = ""
    #: Node whose alceml currently serves the LUN; "" means the owner
    #: (``node_id``).
    serving_node_id: str = ""
    #: Epoch ms the serving node last took the LUN over (lun_takeover);
    #: 0 before any takeover.
    served_since: int = 0
    #: node_id -> {"path": by-id path of the LUN on that node, "bdev": the
    #: base bdev name there}. The owner's entry, plus the LVS secondary and
    #: tertiary once an array-managed LUN is attached to them (bdev "").
    node_paths: dict = default_factory(dict)
    #: Nodes a LUN takeover fenced from this LUN at the array. Phase 3 never
    #: unfences on its own: a fenced node's host may still hold queued
    #: writes. Such a node is no takeover candidate for this LUN.
    fenced_node_ids: list = default_factory(list)
    #: The LUN's alceml instances run with persistent reservation keys
    #: (multi_attach.reservation_key): the serving one holds the reservation
    #: and a takeover fences by preempting it. Decided once, when the device
    #: is first marked a LUN (multi_attach.mark_lun_devices): a LUN formatted
    #: with a key cannot be opened without one.
    lun_reservations: bool = False
    #: The array's id of the LUN when the cluster's array plugin created it
    #: (controllers/array_controller); "" for a LUN the operator presented.
    #: Only such LUNs are attached, detached, grown and deleted by simplyblock.
    array_lun_id: str = ""
    #: Nodes the array presents the LUN to, as last applied by
    #: array_controller.reconcile_lun_attachments (owner, LVS secondary and
    #: tertiary, serving node).
    array_attached_node_ids: list = default_factory(list)

    def serving_node(self) -> str:
        """The node whose alceml serves this device now (the owner unless a
        multi-attach takeover moved it)."""
        return self.serving_node_id or self.node_id

    def weight_size(self) -> int:
        """Bytes the cluster-map weight of this device is derived from: the
        size it had when it was placed, unchanged by later growth."""
        return self.placement_size if self.placement_size > 0 else self.size

    def unused_size(self) -> int:
        """Bytes of the block device beyond ``size``: grown on the storage
        array, but not usable because the other data devices of the cluster
        grew by a smaller factor."""
        return max(0, self.backend_size - self.size) if self.size > 0 else 0

    def is_shrunk(self) -> bool:
        """The block device was last seen smaller than the device."""
        return 0 < self.backend_size < self.size

    def __change_dev_connection_to(self, connecting_from_node):
        # Targeted single-record write. The previous implementation scanned
        # the WHOLE node table and full-object-wrote the owning node record
        # for this one debounce field — per device connect. Under parallel
        # node restarts (16 nodes × ~34 devices → 500+ concurrent connect
        # threads, 2026-07-16 half-cluster incident) that saturated FDB with
        # conflicting transactions (error 1031) and the whole-object writes
        # raced the restart flow's own remote_devices updates. The owning
        # node is always known (node_id); atomic_update confines the write
        # to this field on a fresh copy. Best-effort: the flag is only a
        # debounce, so on any failure we skip it rather than propagate.
        if not self.node_id:
            return
        from simplyblock_core.db_controller import DBController
        db = DBController()
        dev_id = self.get_id()

        def _set(n):
            for d in n.nvme_devices or []:
                if d.get_id() == dev_id:
                    d.connecting_from_node = connecting_from_node
                    return None
            return False  # device not on the fresh record — skip the write

        try:
            owner = db.get_storage_node_by_id(self.node_id)
            if owner is not None:
                db.atomic_update(owner, _set)
        except Exception:
            pass

    def lock_device_connection(self, node_id):
        self.__change_dev_connection_to(node_id)

    def release_device_connection(self):
        self.__change_dev_connection_to("")

    def is_connection_in_progress_to_node(self, node_id):
        if self.connecting_from_node and self.connecting_from_node == node_id:
            return True


class JMDevice(NVMeDevice):

    device_data_dict: dict = default_factory(dict)
    jm_bdev: str = ""
    jm_nvme_bdev_list: list[str] = default_factory(list)
    raid_bdev: str = ""
    # RAID 0+1 layout: the two leg bdev names fed to the top raid1 (each is a
    # raid0 over a drive group, or a bare device for a single-drive leg), and
    # the per-leg member partitions. Empty for single-device (no-raid) JMs.
    jm_leg_bdevs: list[str] = default_factory(list)
    jm_leg_members: list = default_factory(list)
    # Top-raid1 base bdevs (see jm_raid.leg_of) taken out of the raid while the
    # JM kept writing to the others, so their content is stale. The raid has no
    # superblock, so this record is the only thing that stops a restart from
    # mounting such a leg as current; a leg leaves it only once its rebuild is
    # seen complete (SFAM-2843).
    stale_jm_legs: list[str] = default_factory(list)
    # The member list this JM was built over, written by the rebuild of the
    # raid (device_controller.reshape_jm_raid) in the moment before it takes
    # the first piece of the stack down. While it is set, the JM is down or
    # being built anew. It is gone with the record that replaces this one: the
    # one the rebuild writes, or the one a node restart writes when it puts
    # the stack back over the recorded members.
    reshape_from: list[str] = default_factory(list)


class RemoteDevice(BaseModel):

    remote_bdev: str = ""
    alceml_name: str = ""
    node_id: str = ""
    size: int = -1
    nvmf_multipath: bool = False


class RemoteJMDevice(RemoteDevice):

    jm_bdev: str = ""

