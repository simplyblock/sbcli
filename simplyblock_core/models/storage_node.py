import hashlib
import json
import time
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, ClassVar
from uuid import uuid4

from pydantic import SecretStr

from simplyblock_core import constants, utils
from simplyblock_core.models.base_model import (
    BaseModel,
    BaseNodeObject,
    default_factory,
)
from simplyblock_core.models.hublvol import HubLVol
from simplyblock_core.models.iface import IFace
from simplyblock_core.models.indices import Index
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.nvme_device import (
    JMDevice,
    NVMeDevice,
    RemoteDevice,
    RemoteJMDevice,
)
from simplyblock_core.rpc_client import RPCClient, RPCException
from simplyblock_core.settings import Settings
from simplyblock_core.snode_client import SNodeClient
from simplyblock_core.utils import rpc_budget

if TYPE_CHECKING:
    from simplyblock_core.models.cluster import Cluster

logger = utils.get_logger(__name__)

# One DNS label, which a hostname in a headless Service is, and the digest a
# label cut to fit it carries.
_MAX_DNS_LABEL = 63
_HOSTNAME_DIGEST = 8


class StorageNode(BaseNodeObject):

    _WATCHED = True

    #: Multi-attach LUN ownership fields of a device. Only atomic_update
    #: changes them (lun_takeover: takeover, fence, unfence; array_controller:
    #: attachment reconcile); a full-object write keeps their stored values.
    #: A restart's full writes from a copy loaded before an unfence restored
    #: fenced_node_ids, and the reintegrated node stayed fenced for good
    #: (2026-11-20 FTT2 bed, net cut + SPDK kill of the owner).
    LUN_OWNERSHIP_FIELDS = ("serving_node_id", "served_since", "fenced_node_ids", "array_attached_node_ids")

    #: The per-node restart claim. Only the claim's own transactions change
    #: it (try_set_node_restarting, refresh_node_restart_claim,
    #: release_node_restart_claim); a full-object write keeps the stored
    #: values. A restart writes the node back whole, from the copy it read
    #: when it began, and each such write put restart_claim_ts back to the
    #: moment the claim was taken: three minutes into a restart the claim of a
    #: live driver read as expired until its next heartbeat.
    RESTART_CLAIM_FIELDS = ("restart_claim_owner", "restart_claim_ts")

    def needs_full_write_merge(self) -> bool:
        """Every node: any of them can be written whole under a restart claim."""
        return True

    @staticmethod
    def merge_on_full_write(stored: dict, value: bytes) -> bytes:
        """``value`` (a full-object write) with the stored restart claim, and
        the stored LUN ownership fields of every multi-attach device present
        in both."""
        new = json.loads(value)
        claim_kept = False
        for f in StorageNode.RESTART_CLAIM_FIELDS:
            held = stored.get(f, "")
            if new.get(f, "") != held:
                new[f] = held
                claim_kept = True
        old = {d.get("uuid"): d for d in stored.get("nvme_devices") or []
               if isinstance(d, dict) and d.get("multi_attach") is True}
        kept = []
        for d in new.get("nvme_devices") or []:
            o = old.get(d.get("uuid")) if isinstance(d, dict) else None
            if o is None:
                continue
            for f in StorageNode.LUN_OWNERSHIP_FIELDS:
                if f in o and d.get(f) != o.get(f):
                    kept.append(f"{d.get('uuid')}.{f}: {d.get(f)!r} -> kept {o.get(f)!r}")
                    d[f] = o[f]
        if kept:
            from simplyblock_core import utils
            utils.get_logger(__name__).warning(
                "[NODE-WRITE] full-object write of %s from a stale copy: LUN ownership kept from the "
                "stored record (%s)", new.get("uuid"), "; ".join(kept))
        if not kept and not claim_kept:
            return value
        return json.dumps(new).encode()

    # A JM built on a whole device inherits that device's uuid
    # (storage_node_ops._create_jm_stack_on_device), so a bare device id does
    # not say which kind of device it names. The kind is the second segment of
    # the `device_id` key, which leaves the one-segment prefix meaning "whoever
    # holds this device, either kind" and the full key meaning one kind only.
    DEVICE_KIND_NVME = "nvme"
    DEVICE_KIND_JM = "jm"

    # NVMeDevice and JMDevice are not rows of their own — they live inside this
    # record — so `device_id` is what makes a device lookup two point reads
    # instead of a scan of every node and every device on it.
    _INDEXES: ClassVar[tuple] = (
        Index('cluster_id'),
        Index('system_uuid'),
        Index('hostname'),
        Index('device_id', arity=2, extract=lambda node: (
            [(device.get_id(), StorageNode.DEVICE_KIND_NVME) for device in node.nvme_devices]
            + ([(node.jm_device.get_id(), StorageNode.DEVICE_KIND_JM)] if node.jm_device else [])
        )),
        Index('failover_for', arity=1, extract=lambda node: [
            (peer,) for peer in (node.secondary_node_id, node.tertiary_node_id) if peer
        ]),
    )

    # Restart phase constants (per-LVS)
    RESTART_PHASE_PRE_BLOCK = "pre_block"
    RESTART_PHASE_BLOCKED = "blocked"
    RESTART_PHASE_POST_UNBLOCK = "post_unblock"


    alceml_cpu_cores: list[int] = default_factory(list)
    alceml_cpu_index: int = 0
    alceml_worker_cpu_cores: list[int] = default_factory(list)
    alceml_worker_cpu_index: int = 0
    api_endpoint: str = ""
    app_thread_mask: str = ""
    # Set when the node is stopped on purpose via `sn shutdown` (CLI/API),
    # with or without --force. While True the monitor's auto-restart is
    # refused for this node: a deliberate stop must stay stopped until an
    # operator deliberately brings it back. Cleared automatically the moment
    # the node transitions to ONLINE (which only a deliberate `sn restart`
    # can achieve while auto-restart is blocked). See add_node_to_auto_restart.
    auto_restart_disabled: bool = False
    # When the control plane last restarted this node because one of its
    # lvstore copies kept failing registrations after a reload
    # (controllers/lvs_member_repair). Persisted, so a restart of the monitor
    # or the task runner cannot reset the limit of one such restart per
    # LVS_MEMBER_AUTO_RESTART_INTERVAL_SEC.
    lvs_member_auto_restart_at: float = 0.0
    baseboard_sn: str = ""
    cloud_instance_id: str = ""
    cloud_instance_public_ip: str = ""
    cloud_instance_type: str = ""
    cloud_name: str = ""
    cluster_id: str = ""
    cpu: int = 0
    cpu_hz: int = 0
    ctrl_secret: SecretStr = SecretStr("")
    data_nics: list[IFace] = default_factory(list)
    # Dumped storage_network.NetworkAttachment entries; empty on the host network.
    networks: list[dict] = default_factory(list)
    distrib_cpu_cores: list[int] = default_factory(list)
    distrib_cpu_index: int = 0
    distrib_cpu_mask: str = ""
    enable_ha_jm: bool = False
    ha_jm_count: int = 3
    enable_test_device: bool = False
    # None => health check is not applicable (node not in ONLINE/DOWN);
    # health is only measured/shown for ONLINE or DOWN nodes.
    health_check: bool | None = True
    host_nqn: str = ""
    host_secret: SecretStr = SecretStr("")
    hostname: str = ""
    # The Kubernetes node the pod runs on; "" on a record that predates it, which the
    # hostname (<node>_<rpc_port>) then stands in for.
    k8s_node_name: str = ""
    hugepages: int = 0
    ib_devices: list[IFace] = default_factory(list)
    id_device_by_nqn: bool = False
    iobuf_large_bufsize: int = 0
    iobuf_large_pool_count: int = 0
    iobuf_small_bufsize: int = 0
    iobuf_small_pool_count: int = 0
    is_secondary_node: bool = False
    jc_singleton_mask: str = ""
    compression_cpu_mask: str = ""
    jm_cpu_mask: str = ""
    jm_device: JMDevice = None # type: ignore[assignment]
    jm_percent: int = 3
    jm_vuid: int = 0
    lvols: int = 0
    lvstore: str = ""
    lvstore_stack: list[dict] = default_factory(list)
    # Despite the names, these hold the UUID of the primary whose LVS this node
    # serves as a peer for — not a bdev stack.
    lvstore_stack_secondary: str = ""
    lvstore_stack_tertiary: str = ""
    lvol_subsys_port: int = 9090
    lvstore_ports: dict = default_factory(dict)  # {lvs_name: {"lvol_subsys_port": N, "hublvol_port": M}}
    max_lvol: int = 0
    max_prov: int = 0
    max_snap: int = 0
    memory: int = 0
    mgmt_ip: str = ""
    # SPDK RPC address of a pod on attached networks; mgmt_ip stays the worker's address.
    namespace: str = ""
    node_lvs: str = "lvs"
    num_partitions_per_dev: int = 1
    number_of_devices: int = 0
    number_of_distribs: int = 4
    number_of_alceml_devices: int = 0
    nvme_devices: list[NVMeDevice] = default_factory(list)
    online_since: str = ""
    # ISO timestamp of when this node entered STATUS_DOWN (cleared on any other
    # status). Used to apply a grace window before a DOWN node counts toward the
    # cluster suspend threshold — a transient DOWN must not suspend the cluster.
    down_since: str = ""
    # ISO timestamp of when this node entered STATUS_IN_SHUTDOWN (cleared on any
    # other status). The monitor uses it to reconcile a node stranded in
    # in_shutdown back to OFFLINE if the shutdown never completed and its SPDK is
    # dead — defense against a lost-update reverting the offline flip (incident
    # 2026-06-18).
    shutdown_since: str = ""
    partitions_count: int = 0  # Unused
    poller_cpu_cores: list[int] = default_factory(list)
    ssd_pcie: list = default_factory(list)
    # lblk cluster mode: the configured block-device selection for this node,
    # entries {name, serial, by_id, size, numa}. Parallel to ssd_pcie (which
    # stays empty in lblk mode). Persisted so restart re-resolves devices
    # (serial-first) without depending on the host config file.
    lblk_devices: list[dict] = default_factory(list)
    pollers_mask: str = ""
    primary_ip: str = ""
    raid: str = ""
    # Per-node restart claim: owner token + ISO timestamp of the actor
    # currently driving this node's restart. Written atomically by
    # try_set_node_restarting, heartbeated by the restart_storage_node
    # wrapper, released on exit. A claim older than
    # constants.RESTART_CLAIM_TTL_SEC is stale (driver died) and may be
    # taken over. Only meaningful while status is RESTARTING/IN_SHUTDOWN.
    restart_claim_owner: str = ""
    restart_claim_ts: str = ""
    remote_devices: list[RemoteDevice] = default_factory(list)
    remote_jm_devices: list[RemoteJMDevice] = default_factory(list)
    rpc_password: SecretStr = SecretStr("")
    rpc_port: int = -1
    rpc_username: str = ""
    secondary_node_id: str = ""
    # Two-node arbitration: positive fencing evidence for this node from the
    # edge operator (BMC fence done, or the out-of-service taint present).
    # Lets the arbiter grant the peer solo operation even when THIS node is the
    # preferred one (docs/design/two-node-arbitration.md, invariant 3).
    remediation_fenced: bool = False
    # Kernel NVMe host NQNs of the Kubernetes node this storage node runs on
    # (the kernel default and the simplyblock form), reported by the operator;
    # revoked on the peer by a host fence
    # (docs/design/two-node-kubernetes-fencing.md, section 3.2).
    client_host_nqns: list[str] = default_factory(list)
    tertiary_node_id: str = ""
    sequential_number: int = 0  # Unused
    jm_ids: list[str] = default_factory(list)
    spdk_cpu_mask: str = ""
    l_cores: str = ""
    spdk_debug: bool = False
    spdk_image: str = ""
    spdk_mem: int = 0
    minimum_sys_memory: int = 0
    partition_size: int = 0
    subsystem: str = ""
    system_uuid: str = ""
    lvstore_status: str = ""
    cr_name: str = ""
    cr_namespace: str = ""
    cr_plural: str = ""
    # The cluster's workload names (Cluster.snode_api_service and its
    # siblings), copied onto the node when it is added so that building a
    # client needs no cluster read.
    snode_api_service: str = constants.K8S_SNODE_API_SERVICE
    spdk_proxy_service: str = constants.K8S_SPDK_PROXY_SERVICE
    spdk_proxy_tls_secret: str = constants.K8S_SPDK_PROXY_TLS_SECRET
    node_label_suffix: str = ""
    # Per-LVS restart phase tracking: {lvs_name: phase_string}
    # Phases: "pre_block", "blocked", "post_unblock", "" (not in restart)
    # Used by other services to gate sync deletes and create/clone/resize registrations.
    restart_phases: dict = default_factory(dict)
    nvmf_port: int = 4420
    physical_label: int = 0
    # Operator-supplied failure-domain id (rack/cabinet/DC). 32-bit integer,
    # default -1 (unset); a value >= 0 activates failure-domain placement for
    # the node. Mandatory when the cluster has enable_failure_domain set.
    # Used both as the control-plane anti-affinity key for JM/secondary/tertiary
    # placement and emitted verbatim into the distrib cluster map for the data
    # plane.
    failure_domain: int = -1
    # Multi-attach array LUN clusters only: this node's stable controller-ID
    # block (multi_attach.cntlid_range). -1 = not assigned; claimed at
    # add-node or lazily when a multi-attach device subsystem is created.
    cntlid_block: int = -1
    # Multi-attach clusters with a registered array: the array's id of this
    # node's host (ArrayPlugin.ensure_host; the EC2 instance id on EBS). ""
    # = not known; the fence then names the host by its hostname.
    array_host_id: str = ""
    # Cluster.array_journal "lun": the array's id of this node's journal LUN
    # ("" = its journal is local). Released with the node, deleted with the
    # cluster, like its data LUN.
    array_journal_lun_id: str = ""
    # Sync-replication site of the node (operator-supplied at add-node).
    # Mandatory on a cluster with sync_replication, empty everywhere else.
    site: str = ""
    # Sync replication: the remote triplet of the LVS this node owns (the
    # primary of an LVS stores them, like secondary_node_id /
    # tertiary_node_id for the home triplet). Empty on non-sync clusters.
    remote_primary_node_id: str = ""
    remote_secondary_node_id: str = ""
    remote_tertiary_node_id: str = ""
    # Sync replication, on the owner node of an LVS: the remote-triplet
    # members whose instance of this LVS has not been built since the refs
    # above named them. Written together with the refs, cleared by the build.
    remote_instances_pending: list[str] = default_factory(list)
    # Sync replication, on the owner node of an LVS: the site whose triplet
    # currently leads the LVS. Empty means the home site (this node's site).
    lvs_active_site: str = ""
    hublvol: HubLVol = None  # type: ignore[assignment]
    active_tcp: bool = True
    active_rdma: bool = False
    socket: int = 0
    lvol_poller_mask: str = ""
    spdk_proxy_image: str = ""
    transfer_hublvol: HubLVol = None  # type: ignore[assignment]

    def get_lvol_subsys_port(self, lvs_name=None):
        """Get the client-facing NVMeoF port for a specific lvstore.

        Falls back to node-level lvol_subsys_port for backward compat.
        """
        if lvs_name and lvs_name in self.lvstore_ports:
            return self.lvstore_ports[lvs_name].get("lvol_subsys_port", self.lvol_subsys_port)
        return self.lvol_subsys_port

    def get_hublvol_port(self, lvs_name=None):
        """Get the hublvol NVMeoF port for a specific lvstore.

        Falls back to node-level hublvol.nvmf_port for backward compat.
        """
        if lvs_name and lvs_name in self.lvstore_ports:
            return self.lvstore_ports[lvs_name].get("hublvol_port", 0)
        if self.hublvol:
            return self.hublvol.nvmf_port
        return 0

    def lvstore_cluster_size(self, lvs_name: str) -> int | None:
        """The ``cluster_sz`` this node's lvstore ``lvs_name`` was created with,
        in bytes, or None when the persisted stack has no such lvstore.

        ``lvstore_stack`` is written once by create_lvstore with the exact
        parameters sent to SPDK and replayed verbatim on every restart, so this
        is the running lvstore's real cluster size whatever release created it.
        Anything that turns ``num_allocated_clusters`` into bytes must use this
        rather than recompute the size from the current cluster settings: the
        formula has changed between releases (page size x1 before 26.3.2, x ndcs
        since) and an lvstore keeps the size it was born with.
        """
        for entry in self.lvstore_stack:
            if entry.get("type") == "bdev_lvstore" and entry.get("name") == lvs_name:
                cluster_sz = (entry.get("params") or {}).get("cluster_sz")
                if cluster_sz:
                    return int(cluster_sz)
        return None

    def watch_scope(self):
        return (self.cluster_id,)

    def client(self, **kwargs):
        """Return API client to this node
        """
        host = self.api_endpoint
        if Settings().tls_connect != "disabled":
            port = self.api_endpoint.rsplit(":", 1)[1]
            host = f"{self._k8s_service_host(self.snode_api_service)}:{port}"
        client = SNodeClient(host, **kwargs)
        client.recorded_lblk_devices = self.lblk_devices
        return client

    def from_dict(self, data):
        # lvstore_stack_secondary/_tertiary were a secondary bdev STACK
        # (List[dict], default []) until the 2026-04-16 restart refactor
        # (d48c2d78e) repurposed them as the UUID of the primary this node
        # peers for — without migrating existing records. Records written
        # before that carry [] (or, once loaded and re-persisted by a
        # str-annotated 26.3.0 control plane, the coerced string "[]"), and
        # the generic str() coercion in BaseModel.from_dict turns the falsy
        # legacy list into a TRUTHY garbage string: get_storage_node_by_id
        # then aborts the first post-upgrade node restart with
        # "StorageNode [] not found" (customer incident 2026-09-04).
        # Normalize legacy values to "" on every read — heals stored records
        # the moment they are loaded, with no one-shot migration to miss.
        # A non-empty legacy list also maps to "": any record carrying one
        # would have crashed every restart since 2026-04-16 already, so
        # surviving records hold only [] / "[]" / a valid UUID.
        if data:
            for attr in ("lvstore_stack_secondary", "lvstore_stack_tertiary"):
                value = data.get(attr)
                if isinstance(value, list) or value == "[]":
                    data = dict(data)
                    for a in ("lvstore_stack_secondary", "lvstore_stack_tertiary"):
                        v = data.get(a)
                        if isinstance(v, list) or v == "[]":
                            data[a] = ""
                    break
        return super().from_dict(data)

    @property
    def pod_network(self) -> bool:
        """Whether the SPDK pod serves on the pod network itself, fronted by a Service,
        with no attachment: its one data NIC is the CNI's interface."""
        from simplyblock_core.storage_network import POD_NET_TYPE

        return any(nic.net_type == POD_NET_TYPE for nic in self.data_nics)

    @property
    def on_pod_network(self) -> bool:
        """Whether the SPDK pod is off the host network: attached to extra networks, or
        serving on the pod network itself."""
        return bool(self.networks) or self.pod_network

    @property
    def socket_bind_device(self) -> str | None:
        """The device SPDK pins its sockets to with SO_BINDTODEVICE, or None for no pin.

        A node with one data NIC on the host or an attached network keeps every socket
        on it. On the pod network the one NIC is fronted by a Service whose traffic the
        CNI delivers on the pod's interface, and a pin would refuse it, so none is set.
        """
        if len(self.data_nics) != 1 or self.pod_network:
            return None
        return self.data_nics[0].if_name

    @property
    def rpc_host(self) -> str:
        """Where the control plane dials the SPDK proxy: a name for a pod, whose address
        changes on every restart, and the worker's address for a pod on the host network.

        Under TLS or on attached networks it is the node's name in the proxy's headless
        Service, which resolves to the pod's primary address. On the pod network it is
        the node's own Service, the one peers and clients hold the address of."""
        if Settings().tls_connect != "disabled" or self.networks:
            return self._k8s_service_host(self.spdk_proxy_service)
        if self.pod_network:
            from simplyblock_core.storage_network import service_name
            return f"{service_name(self.rpc_port, self.cluster_id)}.{self.namespace}.svc"
        return self.mgmt_ip

    def rpc_client(self, **kwargs) -> RPCClient:
        """Return rpc client to this node

        While a port-fence budget is active on this thread (see
        utils/rpc_budget), a caller that does not ask for a specific timeout
        gets the fence budget instead of the 180s/retry=3 default. The fenced
        region reaches this constructor through model methods it does not own
        -- recreate_hublvol, connect_to_hublvol, create_transfer_hublvol and
        expose_bdev below them -- so bounding it here is the only way to cover
        them without threading a timeout through every signature. Callers that
        pass an explicit timeout keep it: bdev_wait_for_examine needs longer
        than the default and asks for it.
        """
        budget = rpc_budget.current_budget()
        if budget is not None:
            timeout, retry = budget
            kwargs.setdefault("timeout", timeout)
            kwargs.setdefault("retry", retry)
        return RPCClient(
            self.rpc_host, self.rpc_port,
            self.rpc_username, self.rpc_password, **kwargs)

    def _k8s_node_label(self) -> str:
        return self.k8s_node_name or self.hostname.removesuffix(f"_{self.rpc_port}")

    def _k8s_service_host(self, service: str) -> str:
        """The node's hostname in one of its cluster's headless Services.

        A label too long to take the suffix within the 63 characters of one
        DNS label is cut and carries an eight-character digest of the whole
        label, which is the rule the operator publishes the hostname under
        (atlas-lib kube.WorkloadNames.Hostname): both sides have to build the
        same name.
        """
        label = self._k8s_node_label()
        suffix = self.node_label_suffix
        if len(label) + len(suffix) > _MAX_DNS_LABEL:
            keep = _MAX_DNS_LABEL - len(suffix) - _HOSTNAME_DIGEST - 1
            digest = hashlib.sha256(label.encode()).hexdigest()[:_HOSTNAME_DIGEST]
            label = f"{label[:keep].rstrip('-')}-{digest}"
        return f"{label}{suffix}.{service}.{self.cr_namespace}.svc"

    def record_workload_names(self, cluster: "Cluster") -> None:
        """Copy the cluster's workload names onto this node."""
        self.snode_api_service = cluster.snode_api_service
        self.spdk_proxy_service = cluster.spdk_proxy_service
        self.spdk_proxy_tls_secret = cluster.spdk_proxy_tls_secret
        self.node_label_suffix = cluster.node_label_suffix

    def expose_bdev(self, nqn, bdev_name, model_number, uuid, nguid, port,
                    ana_state=None, min_cntlid=1):
        """Expose `bdev_name` via NVMe-oF on `nqn` at `port`, one listener per data NIC.

        Idempotent: if the subsystem, a matching listener, or the namespace (by uuid)
        already exists, the corresponding RPC is skipped. This matters during
        activation/restart where the same subsystem can be re-examined by multiple
        paths (secondary hublvol shares the primary's NQN; multi-NIC nodes loop per
        NIC), and unconditional create_listener / add_ns would return -32602
        "Listener already exists" / "Invalid parameters" for state that is correct.

        ``min_cntlid`` controls the lowest controller-id the subsystem will hand
        out on Connect. When two nodes expose the SAME shared hublvol NQN
        (primary + sec_1 with ANA multipath), they must allocate from
        non-overlapping cntlid ranges so a downstream multipath attach to
        both targets does not produce ``bdev_nvme_check_multipath: cntlid N
        are duplicated``. Mirror of the lvol_controller pattern at
        lvol_controller.py:841-848 (primary=1, sec=1000, tert=2000). The
        primary's hublvol stays at 1; sec_1's hublvol uses 1000.
        """
        rpc_client = self.rpc_client()

        try:
            subsys = rpc_client.subsystem_get(nqn)
            if subsys is None:
                if not rpc_client.subsystem_create(
                        nqn=nqn,
                        serial_number='sbcli-cn',
                        model_number=model_number,
                        min_cntlid=min_cntlid,
                ):
                    logger.error(f"Failed to create subsystem for {nqn}")
                    raise RPCException(f'Failed to create subsystem for {nqn}')
                existing_listeners: set = set()
                existing_ns_uuids: set = set()
            else:
                existing_listeners = {
                    (la.get("trtype", "").upper(),
                     la.get("traddr"),
                     str(la.get("trsvcid")))
                    for la in (subsys.get("listen_addresses") or [])
                }
                existing_ns_uuids = {
                    ns.get("uuid")
                    for ns in (subsys.get("namespaces") or [])
                    if ns.get("uuid")
                }

            for iface in self.data_nics:
                ip = iface.listen_address
                if self.active_rdma:
                    if iface.trtype != "RDMA":
                        logger.debug("Skipping non-RDMA iface %s (active_rdma=True)", ip)
                        continue
                    trtype = "RDMA"
                else:
                    if iface.trtype != "TCP":
                        logger.debug("Skipping non-TCP iface %s (active_tcp=True)", ip)
                        continue
                    trtype = "TCP"

                if (trtype, ip, str(port)) in existing_listeners:
                    logger.info(
                        f"Listener on {nqn} at {trtype}/{ip}:{port} already present, skipping"
                    )
                    continue
                rpc_client.listeners_create(
                    nqn=nqn,
                    trtype=trtype,
                    traddr=ip,
                    trsvcid=port,
                    ana_state=ana_state,
                )

            if uuid in existing_ns_uuids:
                logger.info(
                    f"Namespace {uuid} already present on {nqn}, skipping add_ns"
                )
            else:
                rpc_client.nvmf_subsystem_add_ns(
                    nqn=nqn,
                    dev_name=bdev_name,
                    uuid=uuid,
                    nguid=nguid,
                )
        except RPCException as e:
            logger.exception(e)

    @staticmethod
    def hublvol_nqn_for_lvstore(cluster_nqn, lvstore_name):
        """Deterministic shared hublvol NQN for a given LVStore group.

        Primary and sec_1 both expose the same NQN so that downstream
        nodes can use NVMe multipath (ANA) to failover between them.
        """
        return f"{cluster_nqn}:hublvol:{lvstore_name}"

    @staticmethod
    def lvs_hublvol_nqn(lvs_node, cluster_nqn):
        """The NQN the hublvol of ``lvs_node.lvstore`` is served under, on
        every node that exposes it (primary, sec_1, a takeover leader).

        Peers attach every hublvol path with the NQN the LVS's primary
        recorded (``HublvolReconnectCoordinator.reconcile``), so a node that
        exposes the same hublvol under any other name serves a subsystem
        nobody connects to. The record wins over the shared scheme: a primary
        whose hublvol was created on R25 holds the per-node
        ``{host_nqn}:lvol:{uuid}`` NQN, and re-deriving the scheme for sec_1
        left every tertiary of an upgraded cluster with a single hublvol path
        (its failover attach rejected with -5). The scheme is only the
        fallback for a record that carries no NQN.
        """
        if lvs_node.hublvol and lvs_node.hublvol.nqn:
            return lvs_node.hublvol.nqn
        return StorageNode.hublvol_nqn_for_lvstore(cluster_nqn, lvs_node.lvstore)

    def prestage_hublvol_subsystem(self, nqn, model_number, port,
                                   ana_state=None, min_cntlid=1):
        """Create the NVMf subsystem + listeners for a hublvol NQN WITHOUT
        its namespace.

        The subsystem/listener half of :meth:`expose_bdev` has no lvstore or
        bdev dependency, so the restart flow runs it BEFORE the client-port
        block window; the in-window ``expose_bdev`` then reduces to one probe
        plus ``add_ns`` (measured 2026-07-21: subsystem+listener creation was
        ~4 RPCs x ~50ms inside every blocked window). Idempotent — guarded by
        ``subsystem_get``; parameters MUST match the later ``expose_bdev``
        call (same nqn/model/port/ana/min_cntlid — see the disjoint-cntlid
        requirement in ``create_secondary_hublvol``)."""
        rpc_client = self.rpc_client()
        subsys = rpc_client.subsystem_get(nqn)
        if subsys is None:
            if not rpc_client.subsystem_create(
                    nqn=nqn,
                    serial_number='sbcli-cn',
                    model_number=model_number,
                    min_cntlid=min_cntlid,
            ):
                raise RPCException(f'Failed to pre-create subsystem for {nqn}')
            existing_listeners: set = set()
        else:
            existing_listeners = {
                (la.get("trtype", "").upper(),
                 la.get("traddr"),
                 str(la.get("trsvcid")))
                for la in (subsys.get("listen_addresses") or [])
            }
        for iface in self.data_nics:
            ip = iface.listen_address
            if self.active_rdma:
                if iface.trtype != "RDMA":
                    continue
                trtype = "RDMA"
            else:
                if iface.trtype != "TCP":
                    continue
                trtype = "TCP"
            if (trtype, ip, str(port)) in existing_listeners:
                continue
            rpc_client.listeners_create(
                nqn=nqn, trtype=trtype, traddr=ip, trsvcid=port,
                ana_state=ana_state,
            )
        logger.info("Pre-staged hublvol subsystem %s on %s (port %s)",
                    nqn, self.get_id(), port)

    def create_hublvol(self, cluster_nqn=None, defer_db_write=False):
        """Create a hublvol for this node's lvstore.

        If cluster_nqn is provided, use a shared NQN scheme for multipath.
        """
        logger.info(f'Creating hublvol on {self.get_id()}')
        rpc_client = self.rpc_client()

        hublvol_uuid = None
        try:
            hublvol_uuid = rpc_client.bdev_lvol_create_hublvol(self.lvstore)
            if not hublvol_uuid:
                raise RPCException('Failed to create hublvol')
            # Use pre-allocated hublvol port from lvstore_ports if available
            hublvol_port = self.get_hublvol_port(self.lvstore)
            if not hublvol_port:
                hublvol_port = utils.next_free_hublvol_port(self.cluster_id)

            if cluster_nqn:
                nqn = self.hublvol_nqn_for_lvstore(cluster_nqn, self.lvstore)
            else:
                nqn = f'{self.host_nqn}:lvol:{hublvol_uuid}'

            self.hublvol = HubLVol({
                'uuid': hublvol_uuid,
                'nqn': nqn,
                'bdev_name': f'{self.lvstore}/hublvol',
                'model_number': str(uuid4()),
                'nguid': utils.generate_hex_string(16),
                'nvmf_port': hublvol_port,
            })

            self.expose_bdev(
                    nqn=self.hublvol.nqn,
                    bdev_name=self.hublvol.bdev_name,
                    model_number=self.hublvol.model_number,
                    uuid=self.hublvol.uuid,
                    nguid=self.hublvol.nguid,
                    port=self.hublvol.nvmf_port,
                    ana_state="optimized",
            )
        except RPCException:
            if hublvol_uuid is not None and rpc_client.bdev_get(hublvol_uuid):
                rpc_client.bdev_lvol_delete_hublvol(self.hublvol.nqn)

            if self.hublvol and rpc_client.subsystem_get(self.hublvol.nqn):
                rpc_client.subsystem_delete(self.hublvol.nqn)
                self.hublvol = None  # type: ignore[assignment]

            raise

        if not defer_db_write:
            self.write_to_db()
        return self.hublvol

    def create_transfer_hublvol(self, defer_db_write=False):
        """Create a hublvol for this node's transfer lvstore.

        ``defer_db_write=True``: skip the full-object node write (an FDB
        round-trip measured ~150ms INSIDE the port-block window, and a
        member of the stale-full-write class behind the 2026-07-21 status
        resurrection) — the caller persists ``transfer_hublvol`` atomically
        after the unblock."""
        logger.info(f'Creating transfer hublvol on {self.get_id()}')

        if not self.transfer_hublvol or not self.transfer_hublvol.bdev_name:

            ctrl_name = "transferhub"
            mig_hub_bdev = f"{self.lvstore}/{ctrl_name}"
            mig_hub_nqn = f"{constants.CLUSTER_NQN}:{self.cluster_id}:{ctrl_name}:{self.lvstore}"

            self.transfer_hublvol = HubLVol({
                'nqn': mig_hub_nqn,
                'bdev_name': mig_hub_bdev,
                'model_number': str(uuid4()),
                'nguid': utils.generate_hex_string(16),
                'nvmf_port': self.hublvol.nvmf_port,
                'hublvol_name': ctrl_name,
            })

        rpc_client = self.rpc_client()
        transfer_hub_uuid = None
        try:
            existing = rpc_client.bdev_get(self.transfer_hublvol.bdev_name)
            if not existing:
                transfer_hub_uuid = rpc_client.bdev_lvol_create_hublvol(
                    self.lvstore, name=self.transfer_hublvol.hublvol_name)
                if not transfer_hub_uuid:
                    return None, None, f"Failed to create migration hublvol on {self.get_id()}"
                logger.info(
                    f"_ensure_hub_attached: created  name={self.transfer_hublvol.bdev_name} uuid={transfer_hub_uuid}")
            else:
                transfer_hub_uuid = existing.get('uuid', '')
                logger.info(f"_ensure_hub_attached: reusing existing {self.transfer_hublvol.bdev_name}")

            self.transfer_hublvol.uuid = transfer_hub_uuid

            self.expose_bdev(
                    nqn=self.transfer_hublvol.nqn,
                    bdev_name=self.transfer_hublvol.bdev_name,
                    model_number=self.transfer_hublvol.model_number,
                    uuid=self.transfer_hublvol.uuid,
                    nguid=self.transfer_hublvol.nguid,
                    port=self.transfer_hublvol.nvmf_port,
                    ana_state="optimized",
            )
        except RPCException:
            if transfer_hub_uuid is not None and rpc_client.bdev_get(transfer_hub_uuid):
                rpc_client.bdev_lvol_delete_hublvol(transfer_hub_uuid)

            if self.transfer_hublvol and rpc_client.subsystem_get(self.transfer_hublvol.nqn):
                rpc_client.subsystem_delete(self.transfer_hublvol.nqn)
                self.transfer_hublvol = None  # type: ignore[assignment]

            raise

        if not defer_db_write:
            self.write_to_db()
        return self.transfer_hublvol


    def create_secondary_hublvol(self, primary_node, cluster_nqn):
        """Create and expose a hublvol on this node for a LVStore where this node is sec_1.

        Uses the primary's hublvol NQN (:meth:`lvs_hublvol_nqn`) so that downstream
        nodes (tertiary) can use NVMe multipath to failover from primary to sec_1.
        The listener ANA state is non_optimized.
        """
        lvstore_name = primary_node.lvstore
        logger.info(f'Creating secondary hublvol for {lvstore_name} on {self.get_id()}')
        rpc_client = self.rpc_client()

        bdev_name = f'{lvstore_name}/hublvol'
        # Check if hublvol already exists for this LVStore on this node
        if rpc_client.bdev_get(bdev_name):
            logger.info(f'Secondary hublvol already exists: {bdev_name}')
        else:
            try:
                ret = rpc_client.bdev_lvol_create_hublvol(lvstore_name)
            except RPCException as e:
                logger.error(f'Failed to create secondary hublvol for {lvstore_name}: {e}')
                return None
            if not ret:
                logger.error(f'Failed to create secondary hublvol for {lvstore_name}')
                return None

        nqn = self.lvs_hublvol_nqn(primary_node, cluster_nqn)
        hublvol_port = primary_node.hublvol.nvmf_port

        # The secondary's hublvol subsystem MUST use a cntlid range
        # disjoint from the primary's, otherwise a tertiary (downstream
        # multipath consumer) attaching to both will get the same cntlid
        # from each independent target subsystem and SPDK will reject the
        # second path with ``bdev_nvme_check_multipath: cntlid N are
        # duplicated`` (LVS_5918 incident, 2026-04-25 12:47:18).
        self.expose_bdev(
            nqn=nqn,
            bdev_name=bdev_name,
            model_number=primary_node.hublvol.model_number,
            uuid=primary_node.hublvol.uuid,
            nguid=primary_node.hublvol.nguid,
            port=hublvol_port,
            ana_state="non_optimized",
            min_cntlid=1000,
        )
        logger.info(f'Secondary hublvol exposed: {nqn} on port {hublvol_port}')
        return nqn

    def adopt_hublvol(self, lvs_node, cluster_nqn):
        """Adopt a peer's hublvol during LVS takeover.

        ``self`` is the new leader (the restarting node); ``lvs_node`` is the
        offline peer whose LVS is being taken over. The hublvol bdev must be
        created for the TAKEN-OVER lvstore (``lvs_node.lvstore``) — not
        ``self.lvstore``, which is self's own primary — and exposed via the
        same NQN/port/UUID as the original so existing client paths keep
        working after failover.

        Idempotent: safe to call across restart retries. Both the create and
        the subsystem expose layer are probe-guarded (expose_bdev filters
        out existing listeners/namespaces, and create_hublvol returns
        EEXIST on an already-existing bdev).
        """
        lvstore_name = lvs_node.lvstore
        if not lvs_node.hublvol or not lvs_node.hublvol.uuid:
            raise RPCException(
                f"lvs_node {lvs_node.get_id()} has no hublvol metadata for {lvstore_name}"
            )

        bdev_name = f'{lvstore_name}/hublvol'
        logger.info('Adopting hublvol %s on %s', bdev_name, self.get_id())
        rpc_client = self.rpc_client()

        if not rpc_client.bdev_get(bdev_name):
            if not rpc_client.bdev_lvol_create_hublvol(lvstore_name):
                raise RPCException(f'Failed to create adopted hublvol for {lvstore_name}')
        else:
            logger.info('Adopted hublvol already exists: %s', bdev_name)

        nqn = self.lvs_hublvol_nqn(lvs_node, cluster_nqn)
        self.expose_bdev(
            nqn=nqn,
            bdev_name=bdev_name,
            model_number=lvs_node.hublvol.model_number,
            uuid=lvs_node.hublvol.uuid,
            nguid=lvs_node.hublvol.nguid,
            port=lvs_node.hublvol.nvmf_port,
            ana_state="optimized",
        )
        return nqn

    def recreate_hublvol(self):
        """reCreate a hublvol for this node's lvstore.

        Returns True on success, False on failure. Callers in the restart
        flow (recreate_lvstore) gate the secondary port-unblock on this
        return value, so silent-success-on-failure would defeat the
        IO-isolation invariant.
        """

        if self.hublvol and self.hublvol.uuid:
            logger.info(f'Recreating hublvol on {self.get_id()}')
            rpc_client = self.rpc_client()

            try:
                if not rpc_client.bdev_get(self.hublvol.bdev_name):
                    ret = rpc_client.bdev_lvol_create_hublvol(self.lvstore)
                    if not ret:
                        logger.error(f'Failed to recreate hublvol on {self.get_id()}')
                        return False
                else:
                    logger.info(f'Hublvol already exists {self.hublvol.bdev_name}')

                self.expose_bdev(
                        nqn=self.hublvol.nqn,
                        bdev_name=self.hublvol.bdev_name,
                        model_number=self.hublvol.model_number,
                        uuid=self.hublvol.uuid,
                        nguid=self.hublvol.nguid,
                        port=self.hublvol.nvmf_port,
                        ana_state="optimized",
                )
                return True
            except RPCException as e:
                logger.error("RPC error recreating hublvol on %s: %s",
                             self.get_id(), getattr(e, "message", str(e)))
                return False
        else:
            try:
                self.create_hublvol()
                return True
            except RPCException as e:
                logger.error("Error establishing hublvol: %s", e)
                return False

    def connect_to_hublvol(self, primary_node, failover_node=None, *, role,
                           timeout=None, rpc_timeout=None, lvs_node=None,
                           coordinator_lock=None, attach_only=False):
        """Connect to a primary node's hublvol, optionally with multipath failover.

        ``role`` is required and must be this node's role for the LVS being
        wired up ("secondary" or "tertiary"), derived from topology
        (secondary_node_id / tertiary_node_id back-refs) — NEVER from list
        position or a default. It is stamped onto the LVS via
        bdev_lvol_set_lvs_opts; a wrong value gives two nodes the same role
        for one LVS (the old ``role="secondary"`` default did exactly that
        to activation-mode tertiary recreates, mass_create_delete_k8s
        2026-07-14: LVS_11 tertiary worker-1 stamped "secondary").

        If failover_node is provided (typically sec_1), sets up NVMe ANA
        multipath so that IO automatically fails over from the primary path
        (optimized) to the failover path (non_optimized) when the primary
        becomes unreachable.

        ``lvs_node`` separates the LVS metadata source from the hublvol
        attach target. Defaults to ``primary_node`` (the common case where
        the configured primary is also the hublvol target). Pass an
        explicit ``lvs_node`` when the hublvol target is a *peer* that
        took over leadership for an LVS not owned by it — typical example
        is a tertiary (re)connecting through the secondary (sec_1) when
        the configured primary is offline. In that case ``primary_node``
        is the peer (acting leader, host of the takeover hublvol bdev),
        but the LVS-name / jm_vuid / port / subsystem-NQN must come from
        the configured primary of the LVS we're connecting for. Without
        this distinction the call uses ``primary_node``'s OWN primary-LVS
        metadata, producing e.g. ``Set groupid 4729`` while we're trying
        to wire up LVS_6207 (incident 2026-05-02, 15:53:42).

        Returns True iff all three required steps succeed:
          1. at least one NVMe controller attach established the remote bdev
          2. bdev_lvol_set_lvs_opts committed
          3. bdev_lvol_connect_hublvol committed
        Returns False otherwise.

        The NVMe-oF attach itself is delegated to
        :class:`HublvolReconnectCoordinator`, which serializes across
        control-plane services on an FDB advisory lock keyed on
        ``(self.id, primary.lvstore)`` and enforces a cooldown between
        attempts.

        ``rpc_timeout`` (seconds) bounds each underlying SPDK
        ``bdev_nvme_attach_controller`` HTTP call. The LVS rejoin uses
        a sub-second value so a single in-freeze attach must land fast
        or abort fast — the freeze must not hang on a stale listener.
        ``timeout`` is the legacy alias for the same intent and is honored
        when ``rpc_timeout`` is not provided.
        """
        if rpc_timeout is None and timeout is not None:
            rpc_timeout = timeout

        if lvs_node is None:
            lvs_node = primary_node

        logger.info(
            f'Connecting node {self.get_id()} to hublvol on {primary_node.get_id()}'
            f' for {lvs_node.lvstore}'
            + (f' (lvs_node={lvs_node.get_id()})' if lvs_node is not primary_node else '')
            + (f' with failover to {failover_node.get_id()}' if failover_node else '')
        )

        if lvs_node.hublvol is None:
            raise ValueError(
                f"HubLVol of lvs_node {lvs_node.get_id()} is not present "
                f"(lvstore={lvs_node.lvstore})")

        rpc_client = self.rpc_client()
        # Remote bdev / subsystem-NQN are keyed by LVS name, not by the
        # peer's identity. The takeover hublvol on a peer that became
        # acting leader uses the *original* lvstore name (and the same
        # NQN/port/UUID) — see create_secondary_hublvol.
        remote_bdev = f"{lvs_node.hublvol.bdev_name}n1"

        if not rpc_client.bdev_get(remote_bdev):
            # All hublvol NVMe-oF attach/detach now flows through a single
            # cross-process coordinator (FDB-locked, cooldown-gated,
            # detach-and-wait-gone). Previously two services could fire
            # bdev_nvme_attach_controller on the same subnqn within a few
            # ms and race SPDK's async destroy, producing
            # "bdev_nvme_check_multipath: cntlid N are duplicated" and
            # leaving the hublvol torn down — after which the tertiary's
            # failover poller could claim leadership and cause a writer
            # conflict. The coordinator is the one place that issues the
            # attach.
            from simplyblock_core.db_controller import DBController
            from simplyblock_core.utils.hublvol_reconnect import (
                HublvolReconnectCoordinator,
            )
            peers = [primary_node] + ([failover_node] if failover_node else [])
            coordinator = HublvolReconnectCoordinator(DBController())
            # coordinator_lock: pre-entered advisory lock from
            # HublvolReconnectCoordinator.acquire_lock — the restart
            # port-block window acquires it BEFORE blocking the client port
            # (the acquire txn measured avg 858ms inside the window,
            # 2026-07-21) and releases it after the unblock. Ownership stays
            # with the caller.
            if not coordinator.reconcile(self, lvs_node, peers, role=role,
                                         rpc_timeout=rpc_timeout,
                                         lock=coordinator_lock):
                logger.error(
                    "Hublvol reconcile failed for %s on %s (role=%s)",
                    lvs_node.hublvol.bdev_name, self.get_id(), role,
                )
                return False

        if attach_only:
            # Pre-block staging (2026-07-22): the NVMe-oF controller attach is
            # inert until bdev_lvol_connect_hublvol registers the hub as the
            # LVS redirect target — so the attach (the coordinator round-trips
            # above) runs BEFORE the client-port-block window and only
            # set_lvs_opts + connect_hublvol remain inside it. When the target
            # subsystem is still namespace-less (a restarting leader whose
            # hublvol bdev is created only after the in-window examine), the
            # controller attaches empty and the n1 bdev surfaces via AER after
            # the in-window add_ns — the wait below covers that.
            return True

        if not rpc_client.bdev_get(remote_bdev):
            # Attach done (either just now or pre-staged with attach_only)
            # but the namespace bdev has not surfaced yet — the target's
            # add_ns may have completed only milliseconds ago and the AER
            # hot-add propagates asynchronously. Poll briefly, then PROCEED
            # either way (pre-existing semantics: connect_hublvol below is
            # the arbiter and fails loudly if the bdev is truly absent).
            for _ in range(10):
                time.sleep(0.1)
                if rpc_client.bdev_get(remote_bdev):
                    break
            else:
                logger.warning(
                    "Hublvol bdev %s not surfaced on %s yet after attach; "
                    "proceeding — connect_hublvol will verify",
                    remote_bdev, self.get_id())

        try:
            lvs_opts_ok = rpc_client.bdev_lvol_set_lvs_opts(
                    lvs_node.lvstore,
                    groupid=lvs_node.jm_vuid,
                    subsystem_port=lvs_node.get_lvol_subsys_port(lvs_node.lvstore),
                    hublvol_port=lvs_node.get_hublvol_port(lvs_node.lvstore),
                    role=role,
            )
        except RPCException as e:
            logger.error("bdev_lvol_set_lvs_opts failed for %s on %s: %s",
                         lvs_node.lvstore, self.get_id(), e)
            return False
        if not lvs_opts_ok:
            logger.error("bdev_lvol_set_lvs_opts failed for %s on %s",
                         lvs_node.lvstore, self.get_id())
            return False

        try:
            connected = rpc_client.bdev_lvol_connect_hublvol(lvs_node.lvstore, remote_bdev)
        except RPCException as e:
            logger.error("bdev_lvol_connect_hublvol failed for %s on %s: %s",
                         lvs_node.lvstore, self.get_id(), e)
            return False
        if not connected:
            logger.error("bdev_lvol_connect_hublvol failed for %s on %s",
                         lvs_node.lvstore, self.get_id())
            return False

        # Assert the hublvol multipath policy on the way out. The coordinator
        # already does this, but it is skipped entirely when the remote bdev
        # already exists (the guard at the top of this method), which leaves a
        # window where a re-attached hublvol runs at SPDK's ACTIVE_PASSIVE
        # default and one NIC of the leader carries all hub IO. Observed on a
        # non-outaged peer during soak 2026-08-11 (LVS_14 at active_passive
        # until a later reconcile re-asserted it). wait=False: this is the last
        # step of the in-freeze / port-block path, so it must not poll.
        from simplyblock_core.utils.hublvol_reconnect import (
            ensure_hublvol_active_active,
        )
        ensure_hublvol_active_active(
            rpc_client, lvs_node.hublvol.bdev_name, self.get_id(), role,
            wait=False, request_timeout=rpc_timeout)

        return True

    def add_hublvol_failover_path(self, primary_node, failover_node, lvs_node=None):
        """Ensure this node's hublvol controller for primary_node's LVStore
        has both ``primary_node`` and ``failover_node`` paths attached.

        ``lvs_node`` separates the LVS metadata source (lvstore name, NQN,
        port) from the path target, as in connect_to_hublvol: pass it when
        ``primary_node`` leads an LVS it does not own. Defaults to
        ``primary_node``.

        Delegated to :class:`HublvolReconnectCoordinator` so attach / detach
        is serialized (FDB lock) and cooldown-gated across all callers. The
        coordinator handles the non-multipath → multipath rebuild on its
        own: if the currently-attached controller is in anything other than
        ``enabled``, or is missing paths that can't be added to it (e.g. a
        non-multipath ctrlr rejecting a multipath extension), it detaches,
        waits for SPDK's async destroy to finish, and reattaches all
        expected peer paths. That is the safe version of the detach+retry
        idiom this method used to implement inline — the inline version
        could race SPDK's destroy and fail with
        ``bdev_nvme_check_multipath: cntlid N are duplicated``.

        Returns True if the resulting controller is enabled with at least
        one path to ``failover_node``.
        """
        from simplyblock_core.db_controller import DBController
        from simplyblock_core.utils.hublvol_reconnect import (
            HublvolReconnectCoordinator,
        )
        coordinator = HublvolReconnectCoordinator(DBController())
        return coordinator.reconcile(
            self, lvs_node or primary_node, [primary_node, failover_node],
            role="failover_repair",
        )

    def create_alceml(self, name, nvme_bdev, uuid, **kwargs):
        logger.info(f"Adding {name}")
        alceml_cpu_mask = ""
        alceml_worker_cpu_mask = ""
        if self.alceml_cpu_cores:
            alceml_cpu_mask = utils.decimal_to_hex_power_of_2(self.alceml_cpu_cores[self.alceml_cpu_index])
            self.alceml_cpu_index = (self.alceml_cpu_index + 1) % len(self.alceml_cpu_cores)
        if self.alceml_worker_cpu_cores:
            alceml_worker_cpu_mask = utils.decimal_to_hex_power_of_2(
                self.alceml_worker_cpu_cores[self.alceml_worker_cpu_index])
            self.alceml_worker_cpu_index = (self.alceml_worker_cpu_index + 1) % len(self.alceml_worker_cpu_cores)

        return self.rpc_client().bdev_alceml_create(
            name, nvme_bdev, uuid,
            alceml_cpu_mask=alceml_cpu_mask,
            alceml_worker_cpu_mask=alceml_worker_cpu_mask,
            **kwargs,
        )

    def wait_for_jm_rep_tasks_to_finish(self, jm_vuid, retry=10, delay=20):
        """Wait until this node reports no in-flight JM replication for jm_vuid.

        Every exit from this loop must be bounded. The RPC target is a *peer*
        that the caller is waiting on, and that peer can die while we wait —
        so an RPC failure has to consume budget exactly like a "still busy"
        answer does.

        Incident 2026-08-17 22:03, multipath soak iteration 1: a container_kill
        on node A started JM history replication on peer B; A's restart then
        entered this wait, B answered once ("replication task found"), and B was
        host-rebooted ~1 s later. From then on every jc_get_jm_status raised,
        the old ``except`` branch neither decremented ``retry`` nor slept, and
        this loop spun for 50 minutes (only urllib3's connect-retries paced it).
        A stayed RESTARTING forever, which in turn deferred B's own restart
        (tasks_runner_restart's strict one-restart-at-a-time) and made
        StorageNodeMonitor stand down ("has an active restart task"), so B's
        SPDK was never brought back: a three-way deadlock where each party
        behaved as designed. Note the pre-check below is deliberately inside
        the guarded section too — when the peer is already gone it used to
        raise straight out of this method.
        """
        deadline = time.time() + retry * delay
        while retry > 0:
            try:
                if not self.rpc_client().get_lvstore(self.lvstore):
                    return True  # no lvstore means no need to wait
                jm_replication_tasks = False
                ret = self.rpc_client().jc_get_jm_status(jm_vuid)
                for jm in ret:
                    if ret[jm] is False:  # jm is not ready (has active replication task)
                        jm_replication_tasks = True
                        break
                if not jm_replication_tasks:
                    return True
                logger.warning(
                    f"Replication task found on node: {self.get_id()}, "
                    f"jm_vuid: {jm_vuid}, retry...")
            except Exception as e:
                # Unreachable peer: consume budget and pace the loop, and stop
                # early once the control plane agrees the peer is gone — the
                # caller has usually already seen it fail (e.g. "hublvol ...
                # no path attached") and waiting out the full budget only
                # widens the window in which our own node blocks a peer.
                logger.warning(
                    f"Failed to get replication task from {self.get_id()} "
                    f"(jm_vuid {jm_vuid}): {e}")
                if not self._is_peer_reachable_for_jm_wait():
                    logger.warning(
                        f"Node {self.get_id()} is not usable (status="
                        f"{self.status}); abandoning the JM replication wait "
                        f"for jm_vuid {jm_vuid}")
                    return False
            retry -= 1
            if retry <= 0 or time.time() >= deadline:
                break
            time.sleep(delay)
        logger.error(
            f"Gave up waiting for JM replication on {self.get_id()} "
            f"(jm_vuid {jm_vuid}) after {retry * delay if retry > 0 else 0}s budget")
        return False

    def _is_peer_reachable_for_jm_wait(self):
        """True unless the control plane already considers this node dead.

        Read fresh: the record this object was built from predates the outage
        that is making the RPCs fail.
        """
        from simplyblock_core.db_controller import DBController
        try:
            fresh = DBController().get_storage_node_by_id(self.get_id())
        except Exception:
            return True  # can't tell — keep the bounded retries
        return fresh.status not in (
            StorageNode.STATUS_OFFLINE,
            StorageNode.STATUS_REMOVED,
            StorageNode.STATUS_IN_SHUTDOWN,
            StorageNode.STATUS_SCHEDULABLE,
        )

    def lvol_sync_del(self) -> bool:
        from simplyblock_core.db_controller import DBController
        db_controller = DBController()
        lock = db_controller.get_lvol_del_lock(self.get_id())
        if lock:
            return True
        return False

    def lvol_del_sync_lock(self) -> bool:
        from simplyblock_core.db_controller import DBController
        db_controller = DBController()
        lock = db_controller.get_lvol_del_lock(self.get_id())
        if not lock:
            lock = NodeLVolDelLock({"uuid": self.uuid})
            lock.write_to_db()
            logger.info(f"Created lvol_del_sync_lock on node: {self.get_id()}")
        time.sleep(0.250)
        return True

    def lvol_del_sync_lock_reset(self) -> bool:
        from simplyblock_core.db_controller import DBController
        db_controller = DBController()
        task_found = False
        sec_ids = [self.secondary_node_id]
        if self.tertiary_node_id:
            sec_ids.append(self.tertiary_node_id)
        tasks = db_controller.get_job_tasks(self.cluster_id)
        for task in tasks:
            if task.function_name == JobSchedule.FN_LVOL_SYNC_DEL and task.node_id in sec_ids:
                if task.status != JobSchedule.STATUS_DONE and task.canceled is False:
                    task_found = True
                    break

        lock = db_controller.get_lvol_del_lock(self.get_id())
        if task_found:
            if not lock:
                lock = NodeLVolDelLock({"uuid": self.uuid})
                lock.write_to_db()
            logger.info(f"Created lvol_del_sync_lock on node: {self.get_id()}")
        else:
            if lock:
                lock.remove(db_controller.kv_store)
                logger.info(f"remove lvol_del_sync_lock from node: {self.get_id()}")
        time.sleep(0.250)
        return True

    def uptime(self) -> timedelta | None:
        return (
            datetime.now(UTC) - datetime.fromisoformat(self.online_since)
            if self.online_since and self.status == StorageNode.STATUS_ONLINE
            else None
        )


class NodeLVolDelLock(BaseModel):
    pass
