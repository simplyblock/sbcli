import os.path
from collections.abc import Mapping
from typing import Any, ClassVar

from pydantic import SecretStr, TypeAdapter

from simplyblock_core import constants
from simplyblock_core.kms import KMSSettings
from simplyblock_core.models.backup_config import BackupConfig
from simplyblock_core.models.base_model import BaseModel, default_factory

_KMS_SETTINGS_ADAPTER: TypeAdapter[Any] = TypeAdapter(KMSSettings)


def normalize_image_prefix(prefix: str | None) -> str:
    """The registry/proxy ``prefix`` in the one form it is stored and compared in.

    No surrounding whitespace and no trailing ``/``; ``""`` for none. Everything
    that takes a prefix from outside (the CLI, the API, a cluster record) goes
    through here, so the shell and compose side never sees another spelling.
    """
    return (prefix or "").strip().rstrip("/")


def prefix_image(prefix: str | None, image: str) -> str:
    """``image`` behind the registry/proxy ``prefix``.

    The prefix is a path such as ``registry-1.docker.io``, joined
    with exactly one ``/`` whether or not it carries a trailing slash. An empty
    prefix leaves the image as named. Idempotent: an image already carrying the
    prefix -- e.g. one read back from a storage node record written by an
    earlier call -- is returned unchanged, so callers can apply it to any image
    without tracking where it came from.
    """
    prefix = normalize_image_prefix(prefix)
    if not prefix or not image or image.startswith(f"{prefix}/"):
        return image
    return f"{prefix}/{image}"


class HashicorpVaultSettings(BaseModel):
    """Superseded by ``Cluster.kms_settings`` (a validated ``KMSSettings``
    union, see ``simplyblock_core.kms``). Kept only so a record written before
    that change still loads: ``Cluster.get_kms_settings`` falls back to this
    field until ``kms_settings_migration`` (``release_upgrades/``) rewrites the
    record on that cluster's next ``cluster upgrade-complete``. Nothing writes
    to this field any more."""
    base_url: str = ""
    transit_mount: str = "simplyblock/transit"
    kv_mount: str = "simplyblock/kv"
    cert_role: str = "simplyblock-webappapi"


class Cluster(BaseModel):

    _WATCHED = True

    STATUS_ACTIVE = "active"
    STATUS_READONLY = 'read_only'
    STATUS_INACTIVE = "inactive"
    STATUS_SUSPENDED = "suspended"
    STATUS_DEGRADED = "degraded"
    STATUS_UNREADY = "unready"
    STATUS_IN_ACTIVATION = "in_activation"
    STATUS_IN_EXPANSION = "in_expansion"
    #: Node removal in flight (the add/remove counterpart of IN_EXPANSION).
    #: Held only for one attempt of node_removal_orchestrate, and honoured as a
    #: restart-phase owner: the replica relocation it performs sets a phase on
    #: an ONLINE target, which get_restart_phase would otherwise judge stale and
    #: clear out from under a live rebuild.
    STATUS_IN_SHRINK = "in_shrink"

    #: ``lost_site_state`` values (sync replication). Written by the
    #: storage-node monitor: the site is beyond its FTT and what is left of it
    #: is being shut down (DRAINING), or every node of it is gone and it may
    #: return (DOWN). Written by a disaster fail-over (a forced promote): its
    #: site steps are running - a retry redoes them (FENCING) - or they are
    #: complete (DONE). The one definition - every reader compares against these.
    LOST_SITE_DRAINING = "draining"
    LOST_SITE_DOWN = "down"
    LOST_SITE_FENCING = "fencing"
    LOST_SITE_DONE = "done"

    STATUS_CODE_MAP: ClassVar[dict] = {
        STATUS_ACTIVE: 1,
        STATUS_INACTIVE: 2,
        STATUS_READONLY: 3,

        STATUS_SUSPENDED: 10,
        STATUS_DEGRADED: 11,
        STATUS_UNREADY: 12,
        STATUS_IN_ACTIVATION: 13,
        STATUS_IN_EXPANSION: 14,
        STATUS_IN_SHRINK: 15,

    }

    #: Client-visible MUTATIONS may proceed (lvol/snapshot create, resize).
    #: READONLY is excluded by definition — that is what read-only means.
    MUTABLE_STATUSES = frozenset({
        STATUS_ACTIVE, STATUS_DEGRADED, STATUS_IN_SHRINK})

    #: Background/maintenance work may proceed (health checks, monitors,
    #: device and lvol migration). Superset of MUTABLE_STATUSES: READONLY
    #: blocks client writes, not upkeep — and upkeep is often what gets a
    #: read-only cluster back to ACTIVE.
    OPERABLE_STATUSES = frozenset(MUTABLE_STATUSES | {STATUS_READONLY})

    #: A lifecycle flow owns the layout and restores the status itself; other
    #: flows must stand off rather than drive transitions or reclaim state.
    #: This is the set that decides whether a restart phase has an owner (see
    #: storage_node_ops.get_restart_phase).
    TOPOLOGY_OWNED_STATUSES = frozenset({
        STATUS_IN_ACTIVATION, STATUS_IN_EXPANSION, STATUS_IN_SHRINK})

    def allows_mutation(self) -> bool:
        """True if client-visible mutations may proceed on this cluster."""
        return self.status in self.MUTABLE_STATUSES

    def allows_operation(self) -> bool:
        """True if background/maintenance work may proceed on this cluster."""
        return self.status in self.OPERABLE_STATUSES

    def is_topology_owned(self) -> bool:
        """True while a lifecycle flow (activation/expansion/shrink) owns the
        cluster layout."""
        return self.status in self.TOPOLOGY_OWNED_STATUSES

    auth_hosts_only: bool = False
    blk_size: int = 0
    cap_crit: int = 98
    # ISO-8601 UTC timestamp of when the cluster last entered IN_ACTIVATION.
    # Stamped/cleared by cluster_ops.set_cluster_status and consumed by the
    # storage_node_monitor watchdog to detect and revert a wedged activation
    # (incident 2026-06-25). Empty string means "not currently activating".
    in_activation_since: str = ""
    #: Node ids incorporated by the last successful activation (or expansion).
    #: Empty means the cluster has never been activated. Once set, activation
    #: refuses to run with nodes present that are not in this list: growth goes
    #: through the expansion flow, never through re-activation.
    activated_node_ids: list[str] = default_factory(list)
    #: Set by "cluster op-stop": the cluster refuses creation, deletion and
    #: modification of lvols, snapshots, clones and pools while this is true.
    #: Read paths and the cluster's own maintenance are unaffected.
    object_ops_stopped: bool = False
    #: SPDK sizing, cluster-wide. These used to be set per storage node, which
    #: let nodes drift apart; a cluster is meant to be uniform. A node adopts
    #: the current values when it is added and on every restart, so changing
    #: them here takes effect node by node as they restart.
    #:
    #: max_subsys  -- nvmf subsystems per node (0 = product default)
    #: hugepages_mem -- huge-page memory floor per node in bytes (0 = computed
    #:                from the node's own iobuf/pool sizing)
    #: spdk_vcpu_count -- absolute number of vCPUs SPDK gets on a node
    #:                (0 = the previous heuristic). Replaces the old
    #:                cores-percentage: a count is what an operator can reason
    #:                about, a percentage silently means different things on
    #:                different hardware.
    max_subsys: int = 0
    hugepages_mem: int = 0
    spdk_vcpu_count: int = 0
    # ISO-8601 UTC timestamp refreshed every ~60s by the heartbeat thread that
    # cluster_activate runs for its whole duration. Lets the watchdog tell a
    # LIVE long activation (heartbeat fresh — leave it alone, up to the
    # absolute budget) from a DEAD one (driver process/container gone,
    # heartbeat stale — revert after minutes instead of the node-scaled
    # budget, which is 42 min on a 32-node cluster; incident 2026-07-13).
    # Empty on records from before this field existed -> watchdog falls back
    # to the absolute budget alone.
    activation_heartbeat: str = ""
    cap_warn: int = 80
    cli_pass: SecretStr = SecretStr("")
    cluster_max_devices: int = 0
    cluster_max_nodes: int = 0
    cluster_max_size: int = 0
    db_connection: SecretStr = SecretStr("")
    dhchap: str = ""
    distr_bs: int = 0
    distr_chunk_bs: int = 0
    distr_ndcs: int = 0
    distr_npcs: int = 0
    enable_node_affinity: bool = False
    # Undocumented chaos-testing switch: when set at cluster create, a transparent
    # SPDK delay bdev is inserted between each device's nvme bdev and its alceml so
    # a device can be made to "hang" on demand (see device_controller device-hang).
    enable_hang_device: bool = False
    grafana_endpoint: str = ""
    mode: str = "docker"
    grafana_secret: SecretStr = SecretStr("")
    contact_point: str = ""
    ha_type: str = "single"
    inflight_io_threshold: int = 4
    iscsi: str = ""
    max_queue_size: int = 128
    model_ids: list[str] = default_factory(list)
    cluster_name: str = None # type: ignore[assignment]
    nqn: str = ""
    page_size_in_blocks: int = 2097152
    prov_cap_crit: int = 190
    prov_cap_warn: int = 180
    qpair_count: int = 32
    fabric_tcp: bool = True
    fabric_rdma: bool = False
    client_qpair_count: int = 3
    secret: SecretStr = SecretStr("")
    cr_name: str = ""
    cr_namespace: str = ""
    cr_plural: str = ""
    # The Services a storage node is reached through, the SPDK proxy's
    # certificate Secret, and the suffix on a node's hostname label in both
    # Services. The operator names them at creation; a record without them
    # predates them and uses the constant names.
    snode_api_service: str = constants.K8S_SNODE_API_SERVICE
    spdk_proxy_service: str = constants.K8S_SPDK_PROXY_SERVICE
    spdk_proxy_tls_secret: str = constants.K8S_SPDK_PROXY_TLS_SECRET
    node_label_suffix: str = ""
    disable_monitoring: bool = False
    strict_node_anti_affinity: bool = False
    # Cluster-create-time, immutable declaration that every data device is
    # protected below simplyblock (hardware RAID LUN, md or dm RAID). Lowers
    # the data-device floor from n+2k to n+k (simplyblock_core.floors) and
    # lets the data plane place several chunks of a stripe on one device when
    # no other device is writable (allow_device_colocation on the distribs,
    # affinity_floor "relaxed" on migrations).
    raid_devices: bool = False
    # Cluster-create-time, immutable: multi-attach array LUN mode. Every data
    # device is an array LUN presented to several storage nodes; the cluster
    # runs 1+0 and tolerates max_fault_tolerance node failures by reopening
    # an owner's LUN on another node and adding it as an extra NVMe-oF path.
    # Requires raid_devices. Gates every multi-attach path (device NQN,
    # controller-ID ranges, hold timeouts, owner loopback).
    multi_attach: bool = False
    # Multi-attach clusters, opt-in: keep a warm standby alceml (standby=true,
    # page map kept warm in hugepages) of every LUN on each attached
    # non-serving node, so a takeover activates it on the first I/O instead of
    # loading the whole page map cold (lun_takeover.ensure_warm_standbys).
    # Costs the page-map memory of every such LUN on each standby node.
    multi_attach_warm_standby: bool = False
    # Multi-attach clusters: the storage array the LUNs live on. A LUN is
    # taken over by another node only after its serving node is fenced at the
    # array, through the plugin named here (entry point in the group
    # simplyblock.array_plugins, see simplyblock_core.array). Empty = no
    # plugin: a takeover is refused (never reopen a LUN unfenced). The array
    # is registered through controllers/array_controller (POST
    # /clusters/{id}/arrays). Its credentials are never kept here, only a
    # reference to them (array_credential_ref).
    array_plugin: str = ""
    array_endpoint: str = ""
    array_options: dict = default_factory(dict)
    # Id of the registered array ("" = none, or configured before arrays were
    # registered) and whether credentials were stored for it in the KMS.
    array_id: str = ""
    array_has_credentials: bool = False
    # Where the array's credentials are (simplyblock_core.credentials): a
    # "managed" reference (wrapped by the cluster's credentials key in its
    # KMS, bound to array id + endpoint), or an external "vault-kv" /
    # "kmip-secret" secret. {} with array_has_credentials = an array
    # registered before references existed: its secret is in the KMS at
    # cluster/<id>/array/<array_id>.
    array_credential_ref: dict = default_factory(dict)
    # Size in bytes of the LUN created for each node added to the cluster
    # while an array is registered; 0 = node adds create no LUN (the LUNs are
    # presented by the operator, as in phase 2/3).
    array_lun_size: int = 0
    # Where each node's journal is kept when the array plugin creates the
    # nodes' LUNs (array_lun_size > 0):
    # - "local": a disk or partition of the node's host, named at sn configure
    #   (--lblk-journal-only); never shared.
    # - "lun": a LUN of its own the plugin creates at node add, next to the
    #   data LUN, presented to that node only (never multi-attached). It is
    #   created with array_options updated by array_journal_options (e.g.
    #   {"pool": "fast-pool"}: a pool of higher performance or priority) and
    #   array_journal_lun_size bytes (0 = 3% of array_lun_size, at least
    #   2 GiB). The node's host then needs no local device
    #   (sn configure --lblk-array-only).
    array_journal: str = "local"
    array_journal_lun_size: int = 0
    array_journal_options: dict = default_factory(dict)
    tls: bool = False
    tls_config: dict = default_factory(dict)
    is_re_balancing: bool = False
    # is_re_balancing covers every data-moving task, the cluster's own volume
    # migrations included. is_data_rebalancing covers only the device and
    # balancing tasks -- data the cluster is moving by itself -- so a caller
    # that drives volume migrations (a node drain) can wait for the one
    # without waiting on its own work. active_lvol_migrations counts the rest.
    is_data_rebalancing: bool = False
    active_lvol_migrations: int = 0
    # A node removal is in progress: some node is between pending_removal and
    # in_removal. A flag beside the status, not a status: the status stays the
    # calculated one (active, degraded, ...), which leaves the removal's own
    # node out once its data is rebuilt, so "active + shrinking" (and
    # rebalancing) can hold at once. Recomputed from the node statuses on every
    # monitor tick; it replaces the IN_SHRINK status, which new code never sets.
    is_shrinking: bool = False
    # The calculated status is DEGRADED only because of the node being removed
    # (its devices are not all rebuilt yet); without that node it would be
    # ACTIVE. A removal driver must not pause on that degraded state.
    is_degraded_by_removal: bool = False
    # The resource floors (simplyblock_core.floors) the online resources are
    # below, as the monitor last found them; empty when none. The cluster is
    # DEGRADED for them, and this says why. Written by the monitor only when
    # the set changes.
    floor_violations: list[str] = default_factory(list)
    # Client LVS ports left fenced because SPDK re-fenced them after every
    # release (controllers/port_release_budget): lvstore -> {"node_ids": the
    # nodes whose path was released inside the window, "until": epoch seconds
    # the loop is reported to last}. A loop still going is reported again
    # before `until`, which moves it; an entry whose `until` passed is over,
    # and is pruned on the next write.
    fence_loops: dict[str, dict] = default_factory(dict)
    # Migrations that ended with errors while every node and device was online,
    # so retrying them would only hit the same errors: "<node_id>/<distr_name>"
    # -> {"error", "ft_impacted_pages", "time"}. Only entries whose pages are not
    # fully fault tolerant are kept (ft_impacted_pages None: the data plane does
    # not report it, counted as impacted); while any is kept the cluster is
    # DEGRADED instead of ACTIVE. A later migration of the distrib that completes
    # without error removes its entry.
    migration_ft_impact: dict = default_factory(dict)
    # Suspend-recovery drain phase marker.
    #
    # When a cluster becomes SUSPENDED, recovering it by auto-restarting nodes
    # piecemeal is unsafe (stale/half state, e.g. a node left lvstore_status
    # "in_creation" by a failed activation that then never gets health-checked).
    # Instead the monitor first force-shuts-down every still-up node so the
    # cluster reaches a clean all-offline slate, and PAUSES auto-restart until
    # then; only afterwards is the existing auto-restart allowed to bring the
    # nodes back (all of them except the ones deliberately stopped by an
    # operator, i.e. auto_restart_disabled).
    #
    # False  -> drain still in progress (or no suspension): auto-restart paused,
    #           auto-shutdown actively draining ONLINE/DOWN nodes.
    # True   -> the all-offline drain completed for this suspension episode:
    #           auto-restart resumes and the auto-shutdown stops (it must not
    #           re-kill nodes that are restarting back up).
    # Reset to False when the cluster returns to a healthy status
    # (active/degraded/read_only) in cluster_ops.set_cluster_status.
    suspend_drain_complete: bool = False
    # Cluster-wide data placement-binding mode for distrib bdevs.
    #   False = legacy per-page placement binding (default, safe everywhere)
    #   True  = new per-chunk placement binding (opt-in, propagated to every
    #           bdev_distrib_create at restart and flipped at runtime via the
    #           distr_shared_placement RPC)
    # Set by cluster_ops.set_shared_placement after a preflight check
    # (status=active, not rebalancing, all nodes online). Persisted here so
    # subsequent restarts re-create distrib bdevs with the same flag.
    shared_placement: bool = False
    # Armed when the cluster should be auto-switched to per-chunk placement
    # once it is fully settled (ACTIVE, not rebalancing, all nodes online):
    #   * set at cluster creation (new clusters migrate after first rebalance)
    #   * set by cluster_ops.update_cluster ONLY after every node restart of an
    #     upgrade has completed — never mid rolling-restart, so the monitor
    #     cannot fire on a transiently-quiet cluster
    # storage_node_monitor consumes this flag, calls set_shared_placement once,
    # and clears it. shared_placement (above) is the durable "done" marker.
    shared_placement_migration_pending: bool = False
    # Which generation of distrib write protection this cluster runs.
    #   False (NO)  -> v1: distribs are created with `write_protection`
    #   True  (YES) -> v2: distribs are created with `write_protection_v2`
    #
    # Cluster-wide because a distrib must be re-created with the same
    # generation it was created with, and an already-existing distrib can only
    # be moved to v2 by the runtime distr_write_protection_v2 RPC -- not by a
    # create parameter. So the flag says "every distrib in this cluster has
    # been switched to v2", which is the only state in which it is correct to
    # create new ones that way.
    #
    # Default is deliberately False: a cluster row written by an older release
    # has no such key, and reading it back must mean "not switched yet".
    # Fresh clusters set it True at create (create_cluster / _add_cluster_impl);
    # update_cluster stamps it back to False because an upgraded cluster's
    # pre-existing distribs are still v1 until `sbctl cluster
    # switch-write-protection` runs the RPC on every online node.
    write_protection_v2: bool = False
    # One-shot request to run switch_write_protection once the cluster has
    # settled after an upgrade. Armed by cluster_ops.upgrade_complete (the
    # documented final upgrade step); storage_node_monitor consumes it, runs
    # the switch once, and clears it. write_protection_v2 (above) is the
    # durable "done" marker. Mirrors shared_placement_migration_pending.
    write_protection_migration_pending: bool = False
    full_page_unmap: bool = True
    #: JM RAID geometry this cluster's journals were built with, and must be
    #: rebuilt with forever (jm_raid.LAYOUT_LEGACY / LAYOUT_RAID01). The geometry
    #: is not stored on disk (raid superblock=False), so rebuilding a journal
    #: under a different geometry reads the same bytes back scrambled and the
    #: alceml/distrib superblock fails to parse (prod incident 2026-09-08).
    #:
    #: This cluster-level value is authoritative and overrides the per-JMDevice
    #: leg record, which a failed rebuild attempt can pollute. Empty means "not
    #: pinned yet": a fresh cluster sets LAYOUT_RAID01 at create; an upgrade
    #: pins it from the pre-restart JMDevice records; and _create_jm_stack_on_raid
    #: falls back to the per-device record when it is still empty.
    jm_raid_layout: str = ""
    is_single_node: bool = False
    # Whether the cluster's fresh activation made it non-HA: set when it was
    # flagged single-node or activated with exactly one online node. Volume
    # creation reads it to default a volume's ha_type the way the activation
    # decided, without deciding again from how many nodes are online now.
    activated_single_node: bool = False
    # Two-node arbitration (docs/design/two-node-arbitration.md). Off by default:
    # a dual-node cluster then keeps today's tolerance without the hold.
    two_node_arbitration: bool = False
    # Share (percent) of the data plane's IO scheduling given to the service
    # class reserved for snapshot replication (constants.QOS_REPLICATION_CLASS_ID).
    qos_replication_weight: int = constants.qos_class_replication_weight_percent
    # Who decides on a two-node cluster (docs/design/two-node-kubernetes-fencing.md):
    # "witness" (the arbiter) or "pacemaker" (the nodes follow Pacemaker's fence;
    # the arbiter does not act on the cluster).
    two_node_fencing_authority: str = "witness"
    # Mode witness: revoke a lost node's client host NQN on the winner and let
    # Kubernetes remediate it (StorageFenced condition, out-of-service taint).
    two_node_host_fencing: bool = False
    # Failure-domain anti-affinity. When True, every storage node carries an
    # operator-supplied failure_domain tag (rack/cabinet/DC) and placement
    # spreads data/parity chunks, HA journal copies and secondary/tertiary
    # nodes across distinct failure domains (best-effort: falls back to
    # host-disjoint placement when a domain-disjoint placement is impossible).
    # Deploy-time only — set at cluster create/add, never toggled at runtime;
    # an existing cluster must be redeployed to gain the feature.
    enable_failure_domain: bool = False
    # LVol geometry: new lvols inherit distr_ndcs/distr_npcs (or the values
    # passed at create). When False every new lvol is created with
    # ndcs=npcs=0, i.e. the distrib's own layout. Toggled at runtime with
    # `cluster set-lvol-geometry`; existing lvols keep their geometry.
    lvol_geometry_enabled: bool = True
    # Site-level synchronous replication (two sites, one cluster). Deploy-time
    # only, like enable_failure_domain: set at cluster create, never toggled.
    # Every storage node then carries a `site`, and every LVS is replicated to
    # the other site.
    sync_replication: bool = False
    # The site recorded as out ("" = both sites in service) and its state:
    # LOST_SITE_DRAINING / LOST_SITE_DOWN when the storage-node monitor judged
    # it beyond its FTT / gone as a whole (no fail-over involved), or how far
    # the site-level fencing of a disaster fail-over got - LOST_SITE_FENCING
    # while its steps run (a retry redoes them, they are idempotent),
    # LOST_SITE_DONE once they completed. One site at a time; only the site
    # return clears a record, except that a suspension clears the monitor's.
    lost_site: str = ""
    lost_site_state: str = ""
    # The site whose Kubernetes operator leads the cluster's cluster-scoped
    # lifecycle (activate, expand, cluster-wide restarts) on a stretched
    # deployment ("" = unset); the other site's operator follows
    # (design-stretched-sync-replication-ramen §5.1). Set by the create, read
    # by a follower's adoption, moved by the hub's role swap (§11.1) through
    # sync_replication_controller.set_leader_site - only to a site the cluster
    # has and never to the recorded lost site. A record for the operators:
    # the data plane never reads it.
    leader_site: str = ""
    # The site activation running for the recorded site ("" = none): the site
    # it builds, the ISO time it began - the token its holder checks at every
    # step and ends with - and the heartbeat its wrapper stamps every ~60s.
    # Written only by sync_replication_controller.begin_site_activation /
    # stamp_site_activation / end_site_activation, and by
    # clear_site_activation, the storage-node monitor's watchdog. While it is
    # set, the monitor's handling of a stored SUSPENDED waits for it, as it
    # waits behind IN_ACTIVATION.
    site_activation_site: str = ""
    site_activation_since: str = ""
    site_activation_heartbeat: str = ""
    # Stretched control plane (docs/stretched-control-plane.md): a control
    # plane on each of the cluster's two sites over one FoundationDB, one of
    # them leading (ControlPlaneLease). Deploy-time only, like
    # sync_replication. Allowed with sync_replication (any n+k, two sites),
    # or with enable_failure_domain and 1+1 (two sites) / 1+2 (three
    # storage sites) where the failure domain of a node is its site
    # (site_failure_domains). leader_site is then the site that should lead
    # the control plane as well: the lease follows it, moved by an operator.
    stretched_control_plane: bool = False
    # site -> failure-domain id, assigned at the first add-node of a site on
    # a stretched cluster without sync replication; never reassigned.
    site_failure_domains: dict = default_factory(dict)
    # site -> the API endpoint of that site's control plane
    # ("https://host:port"), where a standby control plane sends the
    # mutating calls it receives. Set at create / control-plane add.
    site_api_endpoints: dict = default_factory(dict)
    # Lease timing of the stretched control plane; 0 = the constants.
    control_plane_lease_ttl_sec: int = 0
    # Storage-device mode for the whole cluster. "nvme" (default): NVMe PCIe
    # controllers auto-detected and attached through the SPDK nvme bdev.
    # "lblk": arbitrary Linux block devices wrapped in SPDK AIO bdevs (one
    # per device); everything from alceml upward is identical. Deploy-time
    # only — set at cluster create/add, never toggled at runtime. Inter-node
    # fabric (nvme-tcp/rdma) is unaffected by this mode.
    device_mode: str = "nvme"
    # Inline CRC checksum validation for silent-data-error protection.
    # Frozen at cluster create time; no upgrade path for existing clusters.
    inline_checksum: bool = False
    # Page copy: a snapshot copy-on-write is done in the distribution layer as
    # a metadata-only page copy (no data copy), merged back when the snapshot
    # is deleted. Frozen at cluster create time: create_lvstore sets it on every
    # distrib stack entry, so restarts re-create the distribs the same way.
    page_copy: bool = False
    # Device guarantees 4K write atomicity despite a <4K logical block size
    # (e.g. AWS NVMe, which is 512B but atomic at 4K). When set, alceml creation
    # sends force_4k_atomic so the data plane skips its >=4K block-size gate for
    # fallback-mode inline checksum. Frozen at cluster create time.
    atomic_4k: bool = False
    # Flex geometry: the lvstore cluster size (and the raid0 strip under it) is
    # a fixed 8 MiB instead of ndcs pages. Frozen at cluster create time.
    flex_geometry: bool = False
    # Journal blobstore metadata pages so a write torn by a power loss cannot
    # leave a half-written page behind. Needed when a device is not 4K-write
    # atomic. The lvstore records it in its super block at creation, so it is
    # frozen at cluster create time. Both create paths turn it on unless told
    # otherwise; False here is what a record written before the field existed
    # reads as, a cluster whose lvstores were created without it.
    md_journal: bool = False
    snapshot_replication_target_cluster: str = ""
    snapshot_replication_target_pool: str = ""
    snapshot_replication_timeout: int = 60*10
    client_data_nic: str = ""
    max_fault_tolerance: int = 1
    backup_config: dict = default_factory(dict)
    backup_timeout_seconds: int = 14400  # 4 hours default
    nvmf_base_port: int = 4420
    rpc_base_port: int = 8080
    snode_api_port: int = 50001
    container_image_prefix: str = ""
    # Validated via get_kms_settings()/set_kms_settings() into a KMSSettings
    # union (simplyblock_core.kms) -- stays an untyped dict on the record for
    # the same reason backup_config does: BaseModel cannot nest a pydantic
    # union, so validating on read/write gives the typing without an FDB
    # migration for every create/update. Empty dict = no external KMS (LocalKMS).
    kms_settings: dict = default_factory(dict)
    hashicorp_vault_settings: HashicorpVaultSettings | None = None
    # Explicit opt-in to keep credentials for external systems (storage
    # arrays, ...) with no external KMS configured. LocalKMS only encodes, so
    # such credentials would sit effectively in plaintext in FoundationDB;
    # without this flag simplyblock_core.credentials refuses to store or read
    # them unless a Vault or KMIP backend is configured.
    allow_local_kms_credentials: bool = False

    # Single-node-expansion resumability cursor. Empty dict means no expansion
    # is in flight. Populated/advanced/cleared via the helpers in
    # ``simplyblock_core.controllers.cluster_expansion.planner``. See the feature plan
    # ``single_node_expansion_plan.md`` for the schema.
    expand_state: dict = default_factory(dict)
    # State owned by release-specific upgrade plug-ins (see
    # simplyblock_core/release_upgrades/). Keys are plugin STATE_KEYs; a key
    # is set by the plugin's pre_update step (first thing `cluster update`
    # does) and cleared by its upgrade_complete step (`cluster
    # upgrade-complete`). Empty dict = no release upgrade in flight.
    release_upgrade_state: dict = default_factory(dict)
    # Release stamped by the last completed `cluster upgrade-complete`.
    # Consumed by release_upgrades plugins with a from_release restriction.
    # Empty on clusters that never completed an upgrade under this framework.
    installed_release: str = ""
    backup_local_path: str = constants.KVD_DB_BACKUP_PATH
    backup_frequency_seconds: int = 3*60*60
    backup_retention_days: int = 7
    backup_s3_bucket: str = ""
    backup_s3_region: str = ""
    backup_s3_cred: str = ""
    # Cluster Virtual IP, this is used for the load balancer,
    # and it is used for gelf address in the storage nodes' containers.
    # If not defined, then gelf address will be the first mgmt node's address
    cluster_vip: str = ""

    def lvs_cluster_size(self) -> int:
        """The lvstore cluster size this cluster creates its lvstores with
        (utils.lvstore_cluster_size); also their raid0 strip."""
        from simplyblock_core.utils import lvstore_cluster_size
        return lvstore_cluster_size(self.flex_geometry, self.distr_ndcs, self.page_size_in_blocks)

    def get_status_code(self):
        if self.status in self.STATUS_CODE_MAP:
            return self.STATUS_CODE_MAP[self.status]
        else:
            return -1

    def is_qos_set(self) -> bool:
        # Import is here is to avoid circular import dependency
        from simplyblock_core.db_controller import DBController
        db_controller = DBController()
        qos_classes = db_controller.get_qos(self.get_id())
        # Any user class: Default alone, or nothing at all, is no QoS.
        return any(c.class_name != "Default" for c in qos_classes)

    def default_backup_bucket_name(self) -> str:
        """The bucket this cluster backs up to when its configuration names none.

        A config that names no bucket gets the one the bucket name used to be
        derived from at device-creation time, so a cluster configured before
        ``bucket_name`` existed keeps addressing the bucket it has been writing
        to. Callers that configure a bucket per cluster (``StorageCluster``'s
        ``spec.backup`` has no bucket field at all) never name one, so this is
        the normal case rather than a fallback.
        """
        return f"simplyblock-backup-{self.uuid}"

    def _resolve_backup_config(self, config: Mapping[str, Any]) -> BackupConfig:
        return BackupConfig.model_validate({
            "bucket_name": self.default_backup_bucket_name(),
            **config,
        })

    def get_backup_config(self) -> BackupConfig:
        """Validate and return this cluster's volume-backup configuration.

        ``backup_config`` stays an untyped dict on the record because
        ``BaseModel`` cannot nest pydantic models; validating on read gives the
        typing without an FDB migration. Stored configs are never rewritten by
        reading them, so :meth:`default_backup_bucket_name` stays derived rather
        than frozen into the record.

        Raises:
            ValueError: The cluster has no backup configuration, or the stored
                one is not valid. ``ValidationError`` is a ``ValueError``, so one
                except clause covers both.
        """
        if not self.backup_config:
            raise ValueError(f"Cluster {self.get_id()} has no backup configuration")

        return self._resolve_backup_config(self.backup_config)

    def prefixed_image(self, image: str) -> str:
        """``image`` as this cluster pulls it, behind ``container_image_prefix``."""
        return prefix_image(self.container_image_prefix, image)

    def set_backup_config(self, config: Mapping[str, Any]) -> None:
        """Validate a raw backup configuration and store it on this record.

        The only way to put a configuration on a cluster. Validating on write as
        well as on read is what stops a configuration no cluster could act on
        from being accepted at cluster-create and then failing activation on
        every node, arbitrarily long after the mistake was made and with nothing
        in the failure pointing back at it.

        What gets stored is what the caller passed, so an absent ``bucket_name``
        stays absent and keeps resolving through
        :meth:`default_backup_bucket_name`.

        Raises:
            ValueError: The configuration is not one this cluster could act on.
        """
        self._resolve_backup_config(config)
        self.backup_config = dict(config)

    def _resolve_kms_settings(self, config: Mapping[str, Any]):
        if "provider" not in config and "base_url" in config:
            # The flat shape HashicorpVaultSettings used before kms_settings
            # existed, with no discriminator -- legacy cluster records (and
            # anything still posting the old hashicorp_vault_settings shape)
            # carry this.
            config = {"provider": "vault", **config}
        return _KMS_SETTINGS_ADAPTER.validate_python(config)

    def get_kms_settings(self):
        """Validate and return this cluster's KMS configuration, or ``None``
        for the default (``LocalKMS``, keys held in FoundationDB).

        ``kms_settings`` stays an untyped dict on the record for the same
        reason ``backup_config`` does (see ``get_backup_config``); validating
        on read gives the typing without an FDB migration for every write.
        A cluster written before this field existed has no ``kms_settings``
        but may have the legacy ``hashicorp_vault_settings`` field populated
        -- read from there until ``kms_settings_migration``
        (``release_upgrades/``) rewrites the record on this cluster's next
        ``cluster upgrade-complete``.

        Raises:
            ValueError: The stored configuration is not valid. ``ValidationError``
                is a ``ValueError``, so one except clause covers both.
        """
        if self.kms_settings:
            return self._resolve_kms_settings(self.kms_settings)
        if self.hashicorp_vault_settings is not None:
            legacy = self.hashicorp_vault_settings
            # Not legacy.to_dict(): HashicorpVaultSettings is a BaseModel
            # subclass, so that also carries id/uuid/name/status/... from the
            # base class, which KMSSettings' extra="forbid" would then reject.
            return self._resolve_kms_settings({
                "base_url": legacy.base_url,
                "transit_mount": legacy.transit_mount,
                "kv_mount": legacy.kv_mount,
                "cert_role": legacy.cert_role,
            })
        return None

    def set_kms_settings(self, config: Mapping[str, Any] | None) -> None:
        """Validate a raw KMS configuration and store it on this record.

        The only way to put a KMS configuration on a cluster going forward --
        nothing writes to the legacy ``hashicorp_vault_settings`` field any
        more. ``config=None`` clears it back to the default (``LocalKMS``).

        Raises:
            ValueError: The configuration does not match any known KMS provider.
        """
        if not config:
            self.kms_settings = {}
            return
        self._resolve_kms_settings(config)
        self.kms_settings = dict(config)

    def get_backup_path(self, path=""):
        if self.backup_s3_bucket and self.backup_s3_cred:
            backup_path = f"blobstore://{self.backup_s3_cred}@s3.{self.backup_s3_region}.amazonaws.com/{path}?bucket={self.backup_s3_bucket}" \
                          + f"&region={self.backup_s3_region}&sc=0"
        elif self.backup_local_path:
            backup_path = os.path.join(self.backup_local_path, path)
        else:
            backup_path = os.path.join(constants.KVD_DB_BACKUP_PATH, self.uuid, path)
        return backup_path


class PortReservation(BaseModel):
    """Short-lived reservation of an NVMe-oF port during node add.

    ``add_node`` allocates a node's rpc/nvmf ports long before the node record
    is persisted (SPDK boots in between), so two concurrent adds would otherwise
    read the same "next free" port. A reservation makes the chosen port visible
    to other allocators immediately and transactionally. Once the node record is
    persisted its own port fields keep the port reserved; the reservation is
    redundant after that and is reclaimed by ``created_at`` TTL
    (``PORT_RESERVATION_TTL_SEC``) — no explicit release is required, and a
    crashed add self-heals when the reservation goes stale.

    ``slot`` names what the port is for, when that is something an add can be
    retried for: the rpc port of one storage node on one host. A second
    reservation for the same slot gets the same port back instead of the next
    free one. The SPDK pod is named after its rpc port, so a retry that kept
    the port replaces the pod of the attempt before it; a retry that took a new
    port started a second pod beside it, which nothing owned and which held the
    host's huge pages. A slot reservation therefore lives much longer
    (``PORT_RESERVATION_SLOT_TTL_SEC``).
    """

    cluster_id: str = ""
    port: int = 0
    owner: str = ""
    created_at: int = 0
    slot: str = ""

    def get_id(self):
        return "%s/%s" % (self.cluster_id, self.port)

    def expired(self, now: int) -> bool:
        """Whether the reservation is old enough to be treated as abandoned."""
        ttl = constants.PORT_RESERVATION_SLOT_TTL_SEC if self.slot else constants.PORT_RESERVATION_TTL_SEC
        return (now - self.created_at) > ttl


class DeployConfig(BaseModel):
    """Cluster-wide configuration settings."""
    grafana_endpoint: str = ""
    db_connection: SecretStr = SecretStr("")
    grafana_secret: SecretStr = SecretStr("")
    mode: str = "docker"
    disable_monitoring: bool = False

    def get_id(self):
        return "uuid"
