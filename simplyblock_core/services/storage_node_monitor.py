import threading
import time
from datetime import UTC, datetime
from typing import NamedTuple

import fdb

from simplyblock_core import (
    cluster_ops,
    constants,
    db_controller,
    floors,
    multi_attach,
    storage_network,
    storage_node_ops,
    utils,
)
from simplyblock_core.controllers import (
    activation_gate,
    cluster_events,
    control_plane_controller,
    device_controller,
    health_controller,
    port_release_budget,
    storage_events,
    sync_replication_controller,
    tasks_controller,
)
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.events import EventObj
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.nvme_device import NVMeDevice
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.rpc_client import RPCException
from simplyblock_core.utils.ttl_cache import TTLCache

logger = utils.get_logger(__name__)


# get DB controller
db = db_controller.DBController()

utils.init_sentry_sdk()

node_rpc_timeout_threads: dict[str, threading.Thread] = {}

# A cluster_activate() that wedges — started before all nodes were back, or
# blocked/aborted partway through its per-node recreate RPCs — leaves the
# cluster stuck in IN_ACTIVATION. The monitor early-returns on IN_ACTIVATION
# and add_node_to_auto_restart refuses to queue restarts while the cluster is
# not SUSPENDED, so the cluster can never recover on its own (incident
# 2026-06-25: ~2h11m hang). If the cluster has been IN_ACTIVATION longer than
# the budget, revert it to SUSPENDED so the gated activation + auto-restart
# re-queue paths run again.
#
# The budget MUST scale with cluster size: activation runs sequential per-node
# passes, so a legitimate activation takes minutes-per-node at scale (observed
# 2026-07-08: 22 min for 32 nodes — a flat 600 s watchdog would have declared
# it wedged at the 10-minute mark and kicked the cluster back to SUSPENDED,
# triggering a full drain + restart + re-activation lap, forever). Flat base
# covers small clusters and mgmt overhead; the per-node term covers the
# sequential recreate/hublvol/ANA work.
CLUSTER_ACTIVATION_WATCHDOG_SEC = 600
CLUSTER_ACTIVATION_WATCHDOG_PER_NODE_SEC = 60
# A live cluster_activate stamps Cluster.activation_heartbeat every ~60s.
# Older than this => the activation driver is dead; revert immediately
# instead of waiting out the node-scaled budget above.
ACTIVATION_HEARTBEAT_STALE_SEC = 300


def _activation_watchdog_budget_sec(cluster):
    """Activation watchdog budget scaled by storage-node count."""
    try:
        n_nodes = len(db.get_storage_nodes_by_cluster_id(cluster.get_id()))
    except Exception:
        n_nodes = 0
    return CLUSTER_ACTIVATION_WATCHDOG_SEC + CLUSTER_ACTIVATION_WATCHDOG_PER_NODE_SEC * n_nodes

# In-flight suspend-recovery force-shutdowns, keyed by node_id. A force shutdown
# (kill + ANA failover) can take many seconds; this keeps the monitor tick from
# re-spawning one for the same node before it has flipped to in_shutdown/offline.
recovery_shutdown_threads: dict[str, threading.Thread] = {}


def is_new_migrated_node(cluster_id, node, tasks=None):
    """``tasks`` lets the caller pass an already-fetched job-task list.
    get_next_cluster_status calls this once per ONLINE node — fetching the
    full per-cluster task table inside that loop made a single status verdict
    O(n·T), amplified further by concurrent update_cluster_status callers
    (2026-07-13 audit)."""
    dev_lst = []
    for dev in node.nvme_devices:
        if dev.status == NVMeDevice.STATUS_ONLINE:
            dev_lst.append(dev.get_id())

    distr_names = []
    for item in node.lvstore_stack:
        if item["type"] == "bdev_distr":
            distr_names.append(item["name"])

    if dev_lst:
        tasks = tasks if tasks is not None else db.get_job_tasks(cluster_id)
        for task in tasks:
            # A sync-replication task (it has lvs_owner) runs on the primary of
            # the LVS's active triplet, which can be another node. Its device
            # and distr show that it migrates data of this node.
            if task.function_name == JobSchedule.FN_NEW_DEV_MIG and (
                    "lvs_owner" in task.function_params or task.node_id == node.get_id()):
                if task.device_id not in dev_lst:
                    continue
                if task.status != JobSchedule.STATUS_DONE and task.canceled is False:
                    if "distr_name" in task.function_params and task.function_params["distr_name"] in distr_names:
                        return True
    return False


# How long a node may sit in IN_SHUTDOWN before the monitor treats it as a
# stranded shutdown and reconciles it to OFFLINE. A graceful shutdown (device
# events + SPDK kill + ANA failover) completes well within this; anything longer
# means the shutdown crashed or its offline flip was lost (incident 2026-06-18).
IN_SHUTDOWN_RECONCILE_GRACE_SEC = 120


def _in_shutdown_longer_than(node, seconds):
    """True if a node has been IN_SHUTDOWN for at least ``seconds``.

    Keyed off ``node.shutdown_since`` (stamped by set_node_status on the
    ->IN_SHUTDOWN transition). A missing/blank/unparseable timestamp is treated
    as NOT long enough — be conservative and never reconcile a node whose entry
    time we can't establish (e.g. a still-running shutdown on an old row).
    """
    ss = getattr(node, "shutdown_since", "") or ""
    if not ss:
        return False
    try:
        return (datetime.now(UTC) - datetime.fromisoformat(ss)).total_seconds() >= seconds
    except Exception:
        return False


def _down_longer_than(node, seconds):
    """True if a DOWN node has been DOWN for at least ``seconds``.

    Keyed off ``node.down_since`` (stamped by set_node_status on the ->DOWN
    transition). A missing/blank/unparseable timestamp is treated as
    "long enough" so we stay conservative: an old row without the field still
    suspends + auto-restarts rather than being silently ignored forever.
    """
    ds = getattr(node, "down_since", "") or ""
    if not ds:
        return True
    try:
        return (datetime.now(UTC) - datetime.fromisoformat(ds)).total_seconds() >= seconds
    except Exception:
        return True


def _fd_aware_cluster_status(cluster, snodes, affected_ips, n, k, jm_replication_tasks):
    """Failure-domain-aware cluster status.

    Implements the operator-agreed availability contract for clusters created
    with ``--enable-failure-domain`` (where data/parity chunks are spread
    across distinct domains):

      (A) Losing ALL nodes and/or any combination of devices within a SINGLE
          failure domain is tolerated — the cluster stays serving (DEGRADED),
          never SUSPENDED.
      (B) Losing a whole failure domain AND one additional node/device outage
          (>=1 devices on a SINGLE node) on ONE other domain is also tolerated,
          but ONLY when FTT == 2 (``distr_npcs`` == 2) AND the cluster spans at
          least ndcs (``distr_ndcs``) independent failure domains.

    Anything broader than (A)/(B) -> SUSPENDED.

    ``affected_ips`` is the list of distinct physical-host mgmt IPs that have a
    device/node outage (the same set the flat per-node logic counts).

    Failure-domain ids are 32-bit ints: ``-1`` means "unset", ``>= 0`` is a
    real domain (0 is a valid domain — never test truthiness here).

    Returns a ``Cluster.STATUS_*`` string, or ``None`` to signal "this is not a
    usable failure-domain layout — fall back to the flat per-node suspend
    logic": fewer than 2 tagged domains, or an affected host carrying no domain
    tag (mixed/partially-tagged cluster — be safe, don't reason FD-wise).
    """
    all_fds = {nd.failure_domain for nd in snodes if nd.failure_domain >= 0}
    if len(all_fds) < 2:
        return None

    fd_by_ip = {nd.mgmt_ip: nd.failure_domain for nd in snodes}
    # Group the affected physical hosts by their failure domain.
    damaged: dict[int, set] = {}
    for ip in affected_ips:
        fd = fd_by_ip.get(ip, -1)
        if fd < 0:
            return None
        damaged.setdefault(fd, set()).add(ip)

    num_damaged_fds = len(damaged)
    if num_damaged_fds == 0:
        # No FTT-affecting damage; an in-flight JM replication still degrades.
        return Cluster.STATUS_DEGRADED if jm_replication_tasks else Cluster.STATUS_ACTIVE

    # Any surviving damage means reduced redundancy -> at best DEGRADED.
    # (A) Damage confined to one domain is always tolerated.
    if num_damaged_fds == 1:
        return Cluster.STATUS_DEGRADED

    # (B) One whole domain + at most one extra affected node on exactly one
    # other domain, gated on FTT==2 and >=ndcs independent domains.
    if num_damaged_fds == 2 and k == 2 and len(all_fds) >= n:
        nodes_in_smaller_domain = min(len(ips) for ips in damaged.values())
        if nodes_in_smaller_domain <= 1:
            return Cluster.STATUS_DEGRADED

    # Damage spans more domains (or more than one extra node on the second
    # domain) than the contract permits.
    return Cluster.STATUS_SUSPENDED


# RPC-dependent signals feeding get_next_cluster_status, cached briefly so a
# burst of update_cluster_status calls (every escalation triggers one) does
# not re-probe the same nodes with 10s-class timeouts.
_status_probe_cache = TTLCache()
_JM_REPL_PROBE_TTL_SEC = 10
_DP_QUORUM_PROBE_TTL_SEC = 8


def _probe_jm_replication(node):
    """Does ``node`` report an active JM replication task? RPC-backed."""
    try:
        if node.rpc_client(timeout=10).get_lvstore(node.lvstore):
            ret = node.rpc_client(timeout=8).jc_get_jm_status(node.jm_vuid)
            for jm in ret:
                if ret[jm] is False:  # jm not ready (active replication task)
                    return True
        return False
    except Exception:
        logger.warning("Failed to get replication task!")
        return False


def _collect_status_probes(snodes):
    """Gather every RPC-dependent signal for get_next_cluster_status —
    in parallel across nodes, TTL-cached per node.

    These probes carry 8-10 s timeouts each; running them inline and
    sequentially inside the status computation made one verdict take
    minutes during a mass outage (2026-07-10: 32-host reboot reported
    ACTIVE for ~2 extra minutes because verdicts were computed from
    snapshots taken before the escalations they overlapped). Probing
    first, in parallel, keeps the verdict pass pure DB state.

    Returns (jm_replication_by_node_id, dp_disconnected_by_node_id).
    """
    jm_repl: dict = {}
    dp_quorum: dict = {}

    def _jm(n):
        jm_repl[n.get_id()] = bool(_status_probe_cache.get_or_compute(
            ("jm_repl", n.get_id()), _JM_REPL_PROBE_TTL_SEC,
            lambda: _probe_jm_replication(n)))

    def _q(n):
        dp_quorum[n.get_id()] = bool(_status_probe_cache.get_or_compute(
            ("dp_quorum", n.get_id()), _DP_QUORUM_PROBE_TTL_SEC,
            lambda: is_node_data_plane_disconnected_quorum(n)))

    threads = []
    for node in snodes:
        if node.status == StorageNode.STATUS_ONLINE:
            target = _jm
        elif node.status not in [StorageNode.STATUS_ONLINE, StorageNode.STATUS_REMOVED,
                                 StorageNode.STATUS_DOWN, StorageNode.STATUS_OFFLINE,
                                 StorageNode.STATUS_IN_CREATION, StorageNode.STATUS_SUSPENDED]:
            # Transient states (UNREACHABLE / SCHEDULABLE / ...) may need the
            # data-plane quorum answer in the verdict pass below.
            target = _q
        else:
            continue
        t = threading.Thread(target=target, args=(node,),
                             name=f"status-probe-{node.get_id()[:8]}")
        t.start()
        threads.append(t)
    for t in threads:
        t.join()
    return jm_repl, dp_quorum


_SITE_GONE_PROBED_STATUSES = (StorageNode.STATUS_UNREACHABLE, StorageNode.STATUS_SCHEDULABLE,
                              StorageNode.STATUS_IN_SHUTDOWN, StorageNode.STATUS_RESTARTING)


def _collect_site_gone(snodes) -> dict[str, bool]:
    """The veto dict of a sync-replication cluster's verdict: for each node in
    UNREACHABLE / SCHEDULABLE / IN_SHUTDOWN, whether it is gone - no answering
    peer reports its JM link enabled (data_plane_seen_votes; ``0/0`` vetoes
    nothing). In parallel across nodes, like _collect_status_probes, whose
    majority dict reads the same peers. It reuses the cached vote
    (_count_data_plane_votes) and has no cache of its own."""
    gone: dict[str, bool] = {}

    def _probe(n):
        enabled, _total = data_plane_seen_votes(n)
        gone[n.get_id()] = enabled == 0

    threads = []
    for node in snodes:
        if node.status not in _SITE_GONE_PROBED_STATUSES:
            continue
        t = threading.Thread(target=_probe, args=(node,), name=f"site-gone-probe-{node.get_id()[:8]}")
        t.start()
        threads.append(t)
    for t in threads:
        t.join()
    return gone


class SyncVerdict(NamedTuple):
    """The verdict of one status pass. ``status``: the calculated cluster
    status; ``status_without_removal``: the status the cluster would have if
    no node removal were happening - DEGRADED with an ACTIVE here means the
    removal alone causes it (Cluster.is_degraded_by_removal). ``site`` /
    ``state``: the lost-site record it proposes ("" when none - always on a
    cluster without sync replication); ``gone``: the transient nodes the site
    drain and the ``down`` sweep may escalate (_apply_site_record) - on a
    sync-replication cluster never one an answering peer still reports
    enabled. The record and ``gone`` follow ``status`` alone."""
    status: str
    status_without_removal: str
    site: str
    state: str
    gone: dict


def _next_cluster_verdict(cluster_id) -> SyncVerdict:
    logger.info(f"get_next_cluster_status for cluster_id: {cluster_id}")
    cluster = db.get_cluster_by_id(cluster_id)
    if cluster.status == cluster.STATUS_UNREADY:
        return SyncVerdict(Cluster.STATUS_UNREADY, Cluster.STATUS_UNREADY, "", "", {})

    # Phase 1: slow, RPC-dependent signals on a throwaway snapshot.
    probe_snapshot = db.get_primary_storage_nodes_by_cluster_id(cluster_id)
    jm_repl_by_node, dp_quorum_by_node = _collect_status_probes(probe_snapshot)
    sync = cluster.sync_replication is True
    site_gone_by_node = _collect_site_gone(probe_snapshot) if sync else {}

    # Phase 2: the verdict, computed from a FRESH snapshot with no RPCs —
    # milliseconds, so the returned status describes the cluster as it is
    # NOW, not as it was when a slow probe pass started.
    snodes = db.get_primary_storage_nodes_by_cluster_id(cluster_id)

    # One task-table fetch for the whole verdict: is_new_migrated_node runs
    # once per ONLINE node below and used to re-fetch the full per-cluster
    # task list each time (O(n·T) per verdict).
    cluster_tasks = db.get_job_tasks(cluster_id)

    if sync:
        return _sync_cluster_status(cluster, snodes, jm_repl_by_node, dp_quorum_by_node,
                                    site_gone_by_node, cluster_tasks)
    status, status_without_removal = _count_status(cluster, snodes, jm_repl_by_node, dp_quorum_by_node,
                                                   cluster_tasks)
    return SyncVerdict(status, status_without_removal, "", "", dp_quorum_by_node)


def get_next_cluster_status(cluster_id):
    return _next_cluster_verdict(cluster_id).status


#: The status changes a node going down can cause, by current status.
_NODE_LOSS_TRANSITIONS = {
    Cluster.STATUS_ACTIVE: (Cluster.STATUS_DEGRADED, Cluster.STATUS_SUSPENDED),
    Cluster.STATUS_DEGRADED: (Cluster.STATUS_SUSPENDED,),
}


def apply_node_loss_status(cluster_id):
    """Record a node loss in the cluster status now, for callers outside
    the monitor that take a node down themselves (shutdown_storage_node).

    Only the downgrades in _NODE_LOSS_TRANSITIONS are applied, through the
    same _set_cluster_status the monitor writes them with. Everything else --
    recovery, re-activation of a suspended cluster, the rebalancing flags --
    stays with update_cluster_status in the monitor: a CLI shutdown must not
    start a cluster activation or wait on one."""
    cluster = db.get_cluster_by_id(cluster_id)
    allowed = _NODE_LOSS_TRANSITIONS.get(cluster.status)
    if not allowed:
        return
    next_status = get_next_cluster_status(cluster_id)
    if next_status in allowed:
        _set_cluster_status(cluster, next_status)


def _cluster_status_verdicts(cluster_id):
    """``(status, status_without_removal)`` for the cluster (SyncVerdict)."""
    verdict = _next_cluster_verdict(cluster_id)
    return verdict.status, verdict.status_without_removal


_STATUS_RANK = {Cluster.STATUS_ACTIVE: 0, Cluster.STATUS_DEGRADED: 1, Cluster.STATUS_SUSPENDED: 2}


def _worst(statuses):
    return max(statuses, key=lambda st: _STATUS_RANK.get(st, 2))


def _sync_cluster_status(cluster, snodes, jm_repl_by_node, dp_quorum_by_node, site_gone_by_node,
                         cluster_tasks) -> SyncVerdict:
    """The verdict of a sync-replication cluster, judged per site: every LVS
    keeps one zone per site, so each site's nodes are judged on their own
    (_count_status), and a site that is out is served by the other one.

    1. By the veto rule (``site_gone_by_node``, _collect_site_gone): a site
       is out when it is recorded (``cluster.lost_site``), when every counted
       node of it is gone (_site_lost) or when its verdict is SUSPENDED; it is
       healthy when it is not out and its verdict is ACTIVE or DEGRADED. Every
       site healthy -> the worst of their verdicts. One site out and the other
       healthy -> DEGRADED at least, and for an out site not recorded yet a
       record is proposed: ``down`` when every node of it is gone,
       ``draining`` otherwise (the status returned is the one that holds after
       the record, so SUSPENDED is never written for one pass).
    2. No healthy site by the veto rule - which is also what a management node
       cut off from both sites sees, where every vote is ``0/0`` - drops the
       veto dict: main's majority dict (``dp_quorum_by_node``) decides, a
       recorded site counts as lost, both sites lost -> SUSPENDED, one lost ->
       DEGRADED at least. Nothing is proposed. The majority dict decides the
       status only: the nodes a recorded site's drain / ``down`` sweep may
       escalate (``gone``) are those gone by both dicts - a vetoed node is
       left alone in this step too, and a ``0/0`` one (never gone by the
       majority) as well.

    The rule runs over each half of the per-site verdicts _count_status
    returns: ``status`` - the only run that proposes a record and picks
    ``gone`` - and ``status_without_removal``."""
    sites = sorted({n.site for n in snodes if n.site})
    by_site = {site: [n for n in snodes if n.site == site] for site in sites}

    def _recorded(site):
        return bool(cluster.lost_site) and site == cluster.lost_site

    veto_pairs = {site: _count_status(cluster, by_site[site], jm_repl_by_node, site_gone_by_node, cluster_tasks)
                  for site in sites}
    all_gone = {site: _site_lost(by_site[site], site_gone_by_node) for site in sites}
    majority_pairs: dict = {}

    def _judge(half):
        """``(status, site, state, by_veto)`` over ``half`` of the verdicts
        (0: status, 1: status without removal)."""
        # 1. the veto rule
        verdicts = {site: pair[half] for site, pair in veto_pairs.items()}
        out = [site for site in sites
               if _recorded(site) or all_gone[site] or verdicts[site] == Cluster.STATUS_SUSPENDED]
        healthy = [site for site in sites
                   if site not in out and verdicts[site] in (Cluster.STATUS_ACTIVE, Cluster.STATUS_DEGRADED)]
        if healthy and len(healthy) == len(sites):
            return _worst(verdicts.values()), "", "", True
        if healthy and len(out) == 1 and len(healthy) == len(sites) - 1:
            site = out[0]
            status = _worst([*(verdicts[s] for s in healthy), Cluster.STATUS_DEGRADED])
            if _recorded(site):
                return status, "", "", True
            state = Cluster.LOST_SITE_DOWN if all_gone[site] else Cluster.LOST_SITE_DRAINING
            return status, site, state, True

        # 2. no healthy site: the majority dict for the status
        if not majority_pairs:
            majority_pairs.update(
                {site: _count_status(cluster, by_site[site], jm_repl_by_node, dp_quorum_by_node, cluster_tasks)
                 for site in sites})
        verdicts = {site: pair[half] for site, pair in majority_pairs.items()}
        lost = [site for site in sites if _recorded(site) or _site_lost(by_site[site], dp_quorum_by_node)]
        live = [status for site, status in verdicts.items() if site not in lost]
        if not live:
            return Cluster.STATUS_SUSPENDED, "", "", False
        worst = _worst(live)
        if lost:
            if half == 0:
                logger.warning("Sync replication: site(s) %s lost as a whole — not suspending", lost)
            worst = _worst([worst, Cluster.STATUS_DEGRADED])
        return worst, "", "", False

    status, site, state, by_veto = _judge(0)
    status_without_removal = _judge(1)[0]
    if by_veto:
        if site:
            logger.warning("Sync replication: site %s is out (%s) - not suspending", site, state)
        return SyncVerdict(status, status_without_removal, site, state, site_gone_by_node)
    # both dicts for escalation
    gone = {node_id: True for node_id, by_majority in dp_quorum_by_node.items()
            if by_majority and site_gone_by_node.get(node_id)}
    return SyncVerdict(status, status_without_removal, "", "", gone)


def _site_lost(site_nodes, gone_by_node) -> bool:
    """Whether a site is lost as a whole: it has counted nodes (not in
    creation / suspended / removed) and every one of them is gone - OFFLINE
    (a terminal escalation), or in a transient state (UNREACHABLE,
    SCHEDULABLE, IN_SHUTDOWN) that ``gone_by_node`` reports gone (the veto or
    the majority dict, _sync_cluster_status). A node that is ONLINE, DOWN
    (SPDK alive) or RESTARTING (coming back) keeps its site, and device
    failures never count: they are the per-site verdict's business. A node in
    a removal shut-down status (its SPDK already stopped) is gone."""
    counted = [n for n in site_nodes
               if n.status not in (StorageNode.STATUS_IN_CREATION, StorageNode.STATUS_SUSPENDED,
                                   StorageNode.STATUS_REMOVED)]

    def _gone(node):
        if node.status == StorageNode.STATUS_OFFLINE or node.status in StorageNode.REMOVAL_SHUT_DOWN_STATUSES:
            return True
        if node.status in (StorageNode.STATUS_ONLINE, StorageNode.STATUS_DOWN, StorageNode.STATUS_RESTARTING):
            return False
        return bool(gone_by_node.get(node.get_id()))
    return bool(counted) and all(_gone(n) for n in counted)


def _count_status(cluster, snodes, jm_repl_by_node, dp_quorum_by_node, cluster_tasks) -> tuple[str, str]:
    """``(status, status_without_removal)`` over ``snodes`` (all nodes, or one
    site's on a sync-replication cluster) from DB state and the precomputed
    probes.

    ``status`` is the calculated status. A node in a removal shut-down status
    (migrating_devices .. removed_failed) counts only while some of its
    devices are not yet failed_and_migrated -- until then its data really has
    one replica fewer -- and not at all once its data is rebuilt. It used to
    count until it was REMOVED, which kept a k=1 cluster DEGRADED for the
    whole removal and stalled any driver that waits for ACTIVE.

    A PENDING_REMOVAL node is counted like any other node -- it may still be
    serving -- but when it counts as affected, it counts as the removal's.

    ``status_without_removal`` leaves those nodes out entirely: the status
    the cluster would have if the removal were not happening.
    """
    cluster_id = cluster.get_id()

    online_nodes = 0
    offline_nodes = 0
    affected_nodes = 0
    online_devices = 0
    offline_devices = 0
    jm_replication_tasks = False

    affected_physical_nodes: list[str] = []
    # Hosts affected only through a node that is being removed (see above).
    removal_affected_ips: list[str] = []

    for node in snodes:

        node_online_devices = 0
        node_offline_devices = 0

        if node.status in [StorageNode.STATUS_IN_CREATION, StorageNode.STATUS_SUSPENDED]:
            continue

        if node.status in StorageNode.REMOVAL_SHUT_DOWN_STATUSES:
            pending = [d for d in node.nvme_devices
                       if d.status != NVMeDevice.STATUS_FAILED_AND_MIGRATED]
            if pending:
                offline_nodes += 1
                offline_devices += len(pending)
                if node.mgmt_ip not in removal_affected_ips:
                    removal_affected_ips.append(node.mgmt_ip)
            continue

        # A PENDING_REMOVAL node may still be serving, so it goes through the
        # ordinary counting below. But once it does count as affected, that is
        # the removal's own shutdown (prepare_node_for_removal stops it before
        # it reaches MIGRATING_DEVICES), not an outage beside the removal.
        affected_hosts = (removal_affected_ips
                          if node.status == StorageNode.STATUS_PENDING_REMOVAL
                          else affected_physical_nodes)

        if node.status == StorageNode.STATUS_ONLINE:
            if is_new_migrated_node(cluster_id, node, tasks=cluster_tasks):
                continue
            online_nodes += 1
            # JM-replication signal precomputed by _collect_status_probes;
            # a node that turned ONLINE after the probe pass defaults to
            # False and is picked up by the next (now fast) tick.
            if jm_repl_by_node.get(node.get_id()):
                jm_replication_tasks = True
                logger.warning("Replication task found!")
        elif node.status == StorageNode.STATUS_REMOVED:
            pass
        else:
            offline_nodes += 1
        for dev in node.nvme_devices:
            if dev.status in [NVMeDevice.STATUS_ONLINE, NVMeDevice.STATUS_JM,
                              NVMeDevice.STATUS_READONLY, NVMeDevice.STATUS_CANNOT_ALLOCATE]:
                node_online_devices += 1
            elif dev.status == NVMeDevice.STATUS_FAILED_AND_MIGRATED:
                pass
            else:
                node_offline_devices += 1

        if (node_offline_devices > 0
                or (node_online_devices == 0 and node.status != StorageNode.STATUS_REMOVED)
                or node.status == StorageNode.STATUS_OFFLINE):
            affected_nodes += 1
            if node.mgmt_ip not in affected_hosts:
                affected_hosts.append(node.mgmt_ip)
        elif node.status == StorageNode.STATUS_OFFLINE:
            # OFFLINE is a terminal mgmt escalation: data-plane loss was
            # already confirmed (_check_data_plane_and_escalate), the node
            # aborted, or an operator shut it down. Its device records may
            # still read ONLINE (host_reboot flips node status first), but
            # nothing is serving — count it unconditionally. Re-running the
            # peer quorum here (as the branch below does for the transient
            # states) gates suspension on RPC probes against a node that is
            # already declared gone, and returns ACTIVE for whole-domain
            # outages (2026-07 failure-domain suspend regressions).
            if node.mgmt_ip not in affected_hosts:
                affected_hosts.append(node.mgmt_ip)
        elif node.status not in [StorageNode.STATUS_ONLINE, StorageNode.STATUS_REMOVED,
                                 StorageNode.STATUS_DOWN]:
            # Non-ONLINE (UNREACHABLE / SCHEDULABLE / IN_SHUTDOWN / RESTARTING)
            # with devices still flagged online in the DB (e.g. UNREACHABLE
            # before _check_data_plane_and_escalate fires).
            #
            # Suspension must be driven by DATA-PLANE truth only. UNREACHABLE
            # is a mgmt-plane verdict (ping / SnodeAPI / RPC from the CP); the
            # storage network is a different plane, and an API blip or mgmt-NIC
            # flap leaves the node's NVMe-TCP targets serving IO perfectly.
            # Counting such a node toward affected_nodes > k suspends the whole
            # cluster while clients see zero impact. So only count it if a peer
            # majority actually lost the node's data plane; once the outage is
            # real, _check_data_plane_and_escalate flips its devices unavailable
            # and the branch above counts it from device state anyway.
            #
            # DOWN is intentionally excluded and never counts toward suspension:
            # it is a temporary, self-recovering state — SPDK and its devices are
            # alive, only the client-facing LVS port is firewall-blocked
            # (set_node_down flips node status only). Recovery is a port-unblock,
            # not a destructive restart, so a DOWN node must not tip the cluster
            # toward SUSPENDED.
            # Quorum verdict precomputed by _collect_status_probes; a node
            # that entered a transient state after the probe pass defaults
            # to "connected" (don't count) — same conservative bias as the
            # inline probe had, and the next fast tick re-evaluates it.
            if (node.mgmt_ip not in affected_hosts
                    and dp_quorum_by_node.get(node.get_id(), False)):
                affected_hosts.append(node.mgmt_ip)

        online_devices += node_online_devices
        offline_devices += node_offline_devices

    affected_all = affected_physical_nodes + [
        ip for ip in removal_affected_ips if ip not in affected_physical_nodes]
    logger.debug(f"online_nodes: {online_nodes}")
    logger.debug(f"offline_nodes: {offline_nodes}")
    logger.debug(f"affected_nodes: {len(affected_all)} "
                 f"({len(removal_affected_ips)} through a removal)")
    logger.debug(f"online_devices: {online_devices}")
    logger.debug(f"offline_devices: {offline_devices}")
    status = _status_verdict(cluster, snodes, affected_all, online_nodes,
                             online_devices, jm_replication_tasks)
    if not removal_affected_ips:
        return status, status
    return status, _status_verdict(cluster, snodes, affected_physical_nodes,
                                   online_nodes, online_devices, jm_replication_tasks)


# cluster id -> the floor violations last reported for it (the event and the
# warning are emitted when the set changes, not on every 3s tick).
_floor_violations_reported: dict = {}


def _apply_floors(cluster, snodes, status):
    """DEGRADED, naming the floor, while the ONLINE resources are below a
    floor (simplyblock_core.floors) and the existing rules did not already
    SUSPEND the cluster. The suspension rules are untouched: an outage may
    take a running cluster below the floors, nothing is suspended for that
    alone -- the data plane keeps serving and migrating and the rebalance
    restores the protection. The floor is recorded as a cluster event and a
    warning whenever the set of violated floors changes."""
    violations = floors.evaluate(cluster, snodes)
    key = cluster.get_id()
    previous = _floor_violations_reported.get(key)
    if violations != previous:
        if violations:
            logger.warning("Cluster %s below resource floor: %s", key, "; ".join(violations))
            try:
                cluster_events.cluster_floor_violation(cluster, violations)
            except Exception as e:  # noqa: BLE001 - the status verdict must not fail on an event
                logger.debug("floor event not recorded: %s", e)
        elif previous:
            logger.info("Cluster %s back at or above every resource floor", key)
            try:
                cluster_events.cluster_floor_restored(cluster)
            except Exception as e:  # noqa: BLE001
                logger.debug("floor event not recorded: %s", e)
        _floor_violations_reported[key] = violations
    if violations and status != Cluster.STATUS_SUSPENDED:
        return Cluster.STATUS_DEGRADED
    return status


def _status_verdict(cluster, snodes, affected_physical_nodes, online_nodes,
                    online_devices, jm_replication_tasks):
    """The cluster status for one set of affected hosts: the suspension /
    degradation rules (``_status_verdict_rules``), then the floors."""
    status = _status_verdict_rules(cluster, snodes, affected_physical_nodes, online_nodes,
                                   online_devices, jm_replication_tasks)
    return _apply_floors(cluster, snodes, status)


def _status_verdict_rules(cluster, snodes, affected_physical_nodes, online_nodes,
                          online_devices, jm_replication_tasks):
    """The suspension / degradation rules for one set of affected hosts."""
    affected_nodes = len(affected_physical_nodes)
    # ndcs n = 2
    # npcs k = 1
    n = cluster.distr_ndcs
    k = cluster.distr_npcs
    if getattr(cluster, "multi_attach", False) is True:
        # Multi-attach array LUNs run 1+0: no parity, but a lost node's LUN is
        # taken over by a standby (controllers/lun_takeover), so the cluster
        # survives as many lost nodes as its FTT. With k = npcs = 0 the first
        # node loss suspended the cluster, which shut the other nodes down
        # and with them the takeover's standby (found on the multi-attach bed).
        k = max(k, int(getattr(cluster, "max_fault_tolerance", 0) or 1))

    # Failure-domain-aware suspend criteria. When the cluster was created with
    # --enable-failure-domain, chunks are spread across distinct domains, so it
    # can survive losing whole domains that the flat per-node count below would
    # treat as a fatal FTT breach (affected_nodes > k). The helper returns None
    # when the layout isn't a usable FD layout (<2 tagged domains, or an
    # affected host without a domain tag), in which case we fall through to the
    # legacy node-count logic unchanged.
    if cluster.enable_failure_domain:
        fd_status = _fd_aware_cluster_status(
            cluster, snodes, affected_physical_nodes, n, k, jm_replication_tasks)
        if fd_status is not None:
            return fd_status

    # if number of devices in the cluster unavailable on DIFFERENT nodes > k --> I cannot read and in some cases cannot write (suspended)
    #
    # affected_nodes > 0 guard: "we are exactly at the parity limit" only
    # means degraded when something is actually affected. Without it a
    # no-parity cluster (npcs=0, k=0 — the natural single-node schema)
    # reports DEGRADED while perfectly healthy, because 0 == 0.
    if affected_nodes > 0 and affected_nodes == k and (
            not cluster.strict_node_anti_affinity or online_nodes >= (n + k)):
        return Cluster.STATUS_DEGRADED
    elif jm_replication_tasks:
        return Cluster.STATUS_DEGRADED
    elif (affected_nodes > k or online_devices < (n + k) or (
            online_nodes < (n + k) and cluster.strict_node_anti_affinity)):
        return Cluster.STATUS_SUSPENDED
    elif cluster.migration_ft_impact:
        # Migrations that ended with errors with every node online left pages
        # without full fault tolerance (see Cluster.migration_ft_impact).
        logger.warning("Cluster %s degraded: migrations left pages without full fault tolerance: %s",
                       cluster.get_id(), cluster.migration_ft_impact)
        return Cluster.STATUS_DEGRADED
    else:
        return Cluster.STATUS_ACTIVE


# Backstop grace before the reconciler re-admits a stranded device: the normal
# recovery paths (node-ONLINE clear, port_allow, restart raw-write) get this
# long to do their job first, and legitimate mid-recovery flaps (a device
# bouncing while its node is actively recovering) never live this long on an
# ONLINE node.
STRANDED_DEVICE_READMIT_GRACE_SEC = 30

# (cluster_id, node_id, device_id) -> first tick we saw the device stranded.
_stranded_first_seen: dict = {}


def _readmit_stranded_devices(cluster_id):
    """Backstop reconciler: no UNAVAILABLE device may survive on an ONLINE node.

    Every observed path into the 2026-07-02 suspend series ended the same way:
    a device left UNAVAILABLE (io_error=False) on a node that reads ONLINE, with
    no recovery path responsible for it — it then counts toward affected_nodes
    forever and the next unrelated outage suspends the cluster. The targeted
    fixes close the known entry points (node-ONLINE clear, port_allow); this
    sweep closes ALL of them, including one-shot failures of those fixes and
    entry points nobody has hit yet: if a device stays stranded for longer than
    the grace window on an ONLINE node, re-admit it and say so loudly.

    Deliberately narrow: only UNAVAILABLE devices without io_error /
    retries_exhausted. FAILED / REMOVED / NEW and io_error devices are owned by
    the device-restart, removal, and auto-restart paths respectively.
    """
    now = time.time()
    live_keys = set()
    try:
        for node in db.get_storage_nodes_by_cluster_id(cluster_id):
            if node.status != StorageNode.STATUS_ONLINE:
                continue
            for dev in node.nvme_devices:
                if dev.status != NVMeDevice.STATUS_UNAVAILABLE:
                    continue
                if dev.io_error or dev.retries_exhausted:
                    continue
                key = (cluster_id, node.get_id(), dev.get_id())
                live_keys.add(key)
                first = _stranded_first_seen.setdefault(key, now)
                if now - first < STRANDED_DEVICE_READMIT_GRACE_SEC:
                    continue
                logger.warning(
                    f"Reconciler: device {dev.get_id()} stranded UNAVAILABLE on "
                    f"ONLINE node {node.get_id()} for {now - first:.0f}s with no "
                    f"recovery path; re-admitting")
                if device_controller.device_set_online(dev.get_id()):
                    _stranded_first_seen.pop(key, None)
                else:
                    logger.error(
                        f"Reconciler: re-admit of stranded device {dev.get_id()} "
                        f"was refused; will retry next tick")
    except Exception as e:
        logger.error(f"Stranded-device reconciler failed: {e}")
    # Forget devices that are no longer stranded (recovered, node went down,
    # device removed) so a later re-strand starts a fresh grace window.
    for key in [k for k in _stranded_first_seen
                if k[0] == cluster_id and k not in live_keys]:
        _stranded_first_seen.pop(key, None)


def _requeue_stuck_auto_restarts(cluster_id):
    """Re-queue auto-restart for any OFFLINE / SCHEDULABLE node that does
    not currently have an active FN_NODE_RESTART task.

    Why this exists: ``set_node_offline`` only queues once (it guards on
    the OFFLINE -> OFFLINE no-op), so if ``add_node_to_auto_restart`` was
    refused at that moment — typically because too many peers were
    non-online while the cluster was still DEGRADED — nothing else
    retries it, and the cluster stays in SUSPENDED / DEGRADED forever
    with no path back. Running this scan every monitor tick closes the
    loop: once the cluster transitions to SUSPENDED (via the non-ONLINE
    counting in ``get_next_cluster_status``), the queue lands on the
    next tick. Also handles SCHEDULABLE recoveries that bypassed the
    queue for the same reason.
    """
    try:
        # While a suspended cluster is still draining to all-offline, auto-restart
        # is paused (add_node_to_auto_restart would refuse anyway); skip the scan
        # so it does not log a misleading "re-queuing" line every tick. Uses
        # tasks_controller.is_auto_restart_paused so the operator-caused-
        # suspension exception (which never drains but must still allow
        # per-node restarts of genuinely-failed nodes) stays in one place.
        cluster = db.get_cluster_by_id(cluster_id)
        if tasks_controller.is_auto_restart_paused(cluster):
            return
        for node in db.get_storage_nodes_by_cluster_id(cluster_id):
            if node.status != StorageNode.STATUS_OFFLINE:
                continue
            # Nodes stopped on purpose (`sn shutdown`) land in OFFLINE just
            # like a failure-detected node, but must NOT be auto-restarted.
            # add_node_to_auto_restart enforces this too, but skip them here
            # so the scan does not log a misleading "re-queuing" line every
            # tick for a node that is intentionally down.
            if node.auto_restart_disabled:
                continue
            # Sync replication: a site being drained (record ``draining``)
            # keeps its restarts paused while the other site's run.
            if cluster.sync_replication is True and tasks_controller.is_auto_restart_paused(cluster, node):
                continue
            if tasks_controller.get_active_node_restart_task(cluster_id, node.get_id()):
                continue
            logger.info(
                "Node %s is %s with no active restart task; re-queuing auto-restart",
                node.get_id(), node.status,
            )
            try:
                tasks_controller.add_node_to_auto_restart(node)
            except Exception as e:
                logger.error("Failed to re-queue auto-restart for %s: %s", node.get_id(), e)
    except Exception as e:
        logger.error("Auto-restart re-queue scan failed for cluster %s: %s", cluster_id, e)


def _activation_node_gate(cluster_id, nodes, max_fault_tolerance):
    """Decide whether the storage nodes are settled enough to (re)activate.

    Returns ``(can_activate: bool, reason: str)``.

    Auto-reactivation must NOT start until the outage has fully recovered —
    all nodes brought back ONLINE one-by-one — otherwise it either fires
    uselessly while nodes are still UNREACHABLE (race #1) or wedges the
    cluster in IN_ACTIVATION when it runs against a not-yet-online node
    (race #2). Both were observed in incident 2026-06-25. Rules:

      * No node may be mid-transition (IN_SHUTDOWN / IN_CREATION / RESTARTING)
        or UNREACHABLE — recovery is still in flight; activating now races the
        still-restarting nodes.
      * Every node must be ONLINE, EXCEPT up to ``max_fault_tolerance`` nodes
        that an operator *deliberately* shut down (``auto_restart_disabled``):
        those are not coming back on their own and the cluster is designed to
        run without up-to-FTT of them.
      * A node that is OFFLINE / DOWN / SCHEDULABLE but was NOT a deliberate
        shutdown is still recovering (auto-restart will bring it back) — wait.
      * Prior guards preserved: a node with an active restart task, or one
        ONLINE for < 30s (not yet settled), block activation.

    The status rules are activation_gate.activation_node_status_problem; the
    restart-task check of the ONLINE nodes follows them.
    """
    problem = activation_gate.activation_node_status_problem(nodes, max_fault_tolerance)
    if problem:
        return False, problem
    for node in nodes:
        if (node.status == StorageNode.STATUS_ONLINE
                and tasks_controller.get_active_node_restart_task(cluster_id, node.get_id())):
            return False, f"node {node.get_id()} has an active restart task"
    return True, ""


def _watchdog_stuck_activation(cluster):
    """Revert a cluster wedged in IN_ACTIVATION back to SUSPENDED.

    ``cluster_activate`` runs in the monitor's own status thread; if a tick's
    activation died or returned without completing the transition, the status
    stays IN_ACTIVATION, every later tick early-returns, and
    ``add_node_to_auto_restart`` refuses to queue restarts while the cluster
    is not SUSPENDED — a deadlock that never clears on its own (incident
    2026-06-25). After the node-count-scaled budget (see
    ``_activation_watchdog_budget_sec``) with no completion, flip back to
    SUSPENDED so the gated activation and the auto-restart re-queue scan run
    again.
    """
    since = getattr(cluster, "in_activation_since", "")
    if not since:
        return
    try:
        elapsed = (datetime.now(UTC) - datetime.fromisoformat(since)).total_seconds()
    except (ValueError, TypeError):
        return

    # Fast path: cluster_activate heartbeats every ~60s for its whole
    # duration (cluster_ops wrapper). A stale heartbeat means the driving
    # process/container is GONE (e.g. monitor replaced mid-activation) — no
    # point waiting out the node-scaled budget (42 min at 32 nodes,
    # incident 2026-07-13); revert after a few missed beats. A fresh
    # heartbeat means the activation is alive: leave it alone until the
    # absolute budget below, which stays as the backstop for a live-but-
    # stuck activation (and for pre-heartbeat records, where the field is
    # empty and only the budget applies).
    heartbeat = getattr(cluster, "activation_heartbeat", "")
    if heartbeat:
        try:
            hb_age = (datetime.now(UTC)
                      - datetime.fromisoformat(heartbeat)).total_seconds()
        except (ValueError, TypeError):
            hb_age = None
        if hb_age is not None and hb_age >= ACTIVATION_HEARTBEAT_STALE_SEC:
            logger.error(
                "Cluster %s IN_ACTIVATION but activation heartbeat is %.0fs old "
                "(> %ds): the activation driver is gone; reverting to SUSPENDED "
                "so activation re-gates and auto-restart can re-queue",
                cluster.get_id(), hb_age, ACTIVATION_HEARTBEAT_STALE_SEC)
            _set_cluster_status(cluster, Cluster.STATUS_SUSPENDED)
            return

    budget = _activation_watchdog_budget_sec(cluster)
    if elapsed < budget:
        return
    logger.error(
        "Cluster %s stuck in IN_ACTIVATION for %.0fs (> %ds budget for this node count); "
        "reverting to SUSPENDED so activation re-gates and auto-restart can re-queue",
        cluster.get_id(), elapsed, budget)
    _set_cluster_status(cluster, Cluster.STATUS_SUSPENDED)


# The site activations of sync-replication clusters running in this process,
# keyed by cluster id. An entry counts only while its thread is alive; a dead
# one is dropped where it is read. The starter inserts the entry and starts the
# thread under _site_activation_lock, and the thread removes its own entry when
# it ends. _site_activation_running and _start_site_activation take the lock
# (not reentrant): never call them while holding it.
_site_activation_lock = threading.Lock()
_site_activation_threads: dict[str, threading.Thread] = {}


def _live_site_activation(cluster_id) -> threading.Thread | None:
    """The live site activation thread of the cluster in this process, None
    when there is none (a dead entry is dropped). Call under _site_activation_lock."""
    thread = _site_activation_threads.get(cluster_id)
    if thread is not None and not thread.is_alive():
        del _site_activation_threads[cluster_id]
        thread = None
    return thread


def _site_activation_running(cluster_id) -> bool:
    """True while a live thread of this process runs a site activation of the cluster."""
    with _site_activation_lock:
        return _live_site_activation(cluster_id) is not None


def _run_site_activation(cluster_id, site):
    """The body of a site activation thread: cluster_ops.cluster_activate for
    ``site``, its failures logged; the thread's registry entry removed at the end."""
    try:
        cluster_ops.cluster_activate(cluster_id, force=True, site=site)
        logger.info("Sync replication: the activation of site %s on cluster %s ended", site, cluster_id)
    except sync_replication_controller.SiteActivationCancelled as e:
        logger.warning("Sync replication: the activation of site %s on cluster %s stopped: %s",
                       site, cluster_id, e)
    except (ValueError, storage_node_ops.LVSRestartRequiredError, RPCException) as e:
        logger.error("Sync replication: the activation of site %s on cluster %s failed: %s",
                     site, cluster_id, e)
    finally:
        with _site_activation_lock:
            if _site_activation_threads.get(cluster_id) is threading.current_thread():
                del _site_activation_threads[cluster_id]


def _start_site_activation(cluster_id, site) -> bool:
    """Start the site activation of ``site`` in a daemon thread unless a live
    one of this process runs for the cluster; True when one was started. The
    flag's compare-and-set (begin_site_activation, inside the thread) keeps it
    single-flight across processes."""
    with _site_activation_lock:
        if _live_site_activation(cluster_id) is not None:
            return False
        thread = threading.Thread(target=_run_site_activation, args=(cluster_id, site), daemon=True,
                                  name=f"site-activation-{cluster_id[:8]}")
        _site_activation_threads[cluster_id] = thread
        thread.start()
    return True


def _site_return_problem(cluster, nodes) -> str:
    """The site gate of a sync-replication cluster whose site ``cluster.lost_site``
    is recorded ready to return; "" when open. main's activation gate, split by
    scope:

    * the stored cluster status serves (SITE_ACTIVATION_STATUSES) and no
      FN_SYNC_PROMOTE task of the cluster is open (a canceled one included:
      its leadership moves are not settled yet), nor an FN_SYNC_SITE_FENCE
      task (it sets the site's nodes offline after its proof);
    * no node of the cluster is in transition, and no ONLINE one has an
      active restart task - an OFFLINE node of the other site always has one
      queued and does not hold the site back;
    * _activation_node_gate over the site's nodes;
    * at least SYNC_JC_MIN_LOCAL_JMS of the site's nodes ONLINE."""
    cluster_id, site = cluster.get_id(), cluster.lost_site
    if cluster.status not in sync_replication_controller.SITE_ACTIVATION_STATUSES:
        return f"cluster {cluster_id} is {cluster.status}"
    if db.get_active_sync_promote_tasks(cluster_id):
        return "a sync promote task is not done"
    if db.get_active_sync_site_fence_tasks(cluster_id):
        return "a sync site fence task is not done"
    problem = activation_gate.nodes_in_transition_problem(nodes)
    if problem:
        return problem
    site_nodes = [n for n in nodes if n.site == site]
    can_activate, problem = _activation_node_gate(cluster_id, site_nodes, cluster.max_fault_tolerance)
    if not can_activate:
        return problem
    for node in nodes:
        if (node.site != site and node.status == StorageNode.STATUS_ONLINE
                and tasks_controller.get_active_node_restart_task(cluster_id, node.get_id())):
            return f"node {node.get_id()} has an active restart task"
    return activation_gate.site_jc_floor_problem(nodes, site)


def _drive_site_return(cluster):
    """The return of the site a sync-replication cluster records lost in a
    state other than ``draining``: once the site gate (_site_return_problem)
    opens, the site activation - cluster_ops.cluster_activate(force=True,
    site=S) - starts in a background thread and the pass goes on at once.
    Nothing happens while a site activation runs (the flag is set, or a live
    thread of this process drives one); a closed gate is logged on every
    pass, as main's activation gate is."""
    if (cluster.sync_replication is not True
            or cluster.lost_site_state not in sync_replication_controller.SITE_ACTIVATION_STATES):
        return
    cluster_id, site = cluster.get_id(), cluster.lost_site
    if cluster.site_activation_site or _site_activation_running(cluster_id):
        return
    problem = _site_return_problem(cluster, db.get_storage_nodes_by_cluster_id(cluster_id))
    if problem:
        logger.warning("can not activate site %s: %s", site, problem)
        return
    if _start_site_activation(cluster_id, site):
        logger.info("Sync replication: site %s of cluster %s is back; its activation started", site, cluster_id)


def _watchdog_stuck_site_activation(cluster):
    """Reclaim the site activation flag of a sync-replication cluster whose
    activation driver is gone; the lost-site record and the cluster status are
    left as they are, so the site gate judges the site again.

    A heartbeat older than ACTIVATION_HEARTBEAT_STALE_SEC means the driving
    process is gone: cleared at once. Past the node-scaled budget of
    _watchdog_stuck_activation the flag is cleared only when no live thread of
    this process runs the cluster's site activation. A live one that stops
    making progress keeps the flag, as a cluster activation running in the
    monitor's own pass keeps IN_ACTIVATION."""
    if cluster.sync_replication is not True or not cluster.site_activation_site:
        return
    cluster_id, site = cluster.get_id(), cluster.site_activation_site
    try:
        hb_age = (datetime.now(UTC)
                  - datetime.fromisoformat(cluster.site_activation_heartbeat)).total_seconds()
    except (ValueError, TypeError):
        hb_age = None
    if hb_age is not None and hb_age >= ACTIVATION_HEARTBEAT_STALE_SEC:
        sync_replication_controller.clear_site_activation(cluster_id)
        logger.error(
            "Sync replication: the activation of site %s on cluster %s has a heartbeat %.0fs old "
            "(> %ds): its driver is gone; activation flag cleared, the site gate re-judges the site",
            site, cluster_id, hb_age, ACTIVATION_HEARTBEAT_STALE_SEC)
        return
    try:
        elapsed = (datetime.now(UTC)
                   - datetime.fromisoformat(cluster.site_activation_since)).total_seconds()
    except (ValueError, TypeError):
        return
    budget = _activation_watchdog_budget_sec(cluster)
    if elapsed < budget or _site_activation_running(cluster_id):
        return
    sync_replication_controller.clear_site_activation(cluster_id)
    logger.error(
        "Sync replication: the activation of site %s on cluster %s has run %.0fs (> %ds budget for "
        "this node count) with no thread of this process driving it; activation flag cleared, the "
        "site gate re-judges the site", site, cluster_id, elapsed, budget)


# Node statuses that mean a node is NOT yet drained for suspend recovery:
# either still up/serving or mid-transition. The drain is complete only once
def _watchdog_stuck_shrink(cluster):
    """Release a cluster wedged in IN_SHRINK with no removal task driving it.

    ``node_removal_orchestrate`` holds IN_SHRINK for one attempt and restores
    the previous status in a ``finally``. If the process driving it dies, that
    restore never runs: the status sticks, every later tick early-returns, the
    topology gates keep refusing, and ``get_restart_phase`` stops reclaiming
    genuinely leaked phases — none of which clears on its own.

    The removal task is the liveness signal. It is created with max_retry=-1 and
    only reaches DONE when the removal completes, so "IN_SHRINK held but no open
    FN_NODE_REMOVAL task" means the flow is gone, not slow. No time budget is
    needed (contrast ``_watchdog_stuck_activation``, whose driver is a thread
    with no task row of its own).
    """
    if tasks_controller.get_active_node_removal_task_for_cluster(cluster.get_id()):
        return
    next_status = get_next_cluster_status(cluster.get_id())
    logger.error(
        "Cluster %s is IN_SHRINK but no node-removal task is open: the removal "
        "driver is gone. Reverting to %s so topology gates and stale-phase "
        "reclamation resume.", cluster.get_id(), next_status)
    _set_cluster_status(cluster, next_status)


# every (non operator-stopped) node has left all of these for OFFLINE/REMOVED.
_DRAIN_PENDING_STATUSES = (
    StorageNode.STATUS_ONLINE,
    StorageNode.STATUS_DOWN,
    StorageNode.STATUS_UNREACHABLE,
    StorageNode.STATUS_IN_SHUTDOWN,
    StorageNode.STATUS_RESTARTING,
    StorageNode.STATUS_IN_CREATION,
    StorageNode.STATUS_SCHEDULABLE,
)


def _spawn_recovery_shutdown(node):
    """Force-shutdown a node for suspend recovery in a daemon thread (so the
    kill / ANA-failover work does not block the monitor tick). keep_auto_restart
    leaves auto_restart_disabled unset, so once the whole cluster has drained
    the existing auto-restart brings this node back."""
    node_id = node.get_id()
    existing = recovery_shutdown_threads.get(node_id)
    if existing is not None and existing.is_alive():
        return

    def _run():
        try:

            # hand_over_luns=False: the whole cluster drains to offline.
            storage_node_ops.shutdown_storage_node(
                node_id, force=True, keep_auto_restart=True, hand_over_luns=False)
        except Exception as e:
            logger.error("Suspend-recovery shutdown of %s failed: %s", node_id, e)

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    recovery_shutdown_threads[node_id] = t


def _force_offline_lost_site_node(node):
    """Force a gone node of a lost site to OFFLINE when ``set_node_offline`` would
    skip it (RESTARTING / IN_SHUTDOWN, where the restart runner normally owns the
    transition). The node is proven gone this pass (its SPDK does not answer and no
    peer reports its JM link), so its restart is stuck forever on a site that is not
    coming back: cancel the pending restart, record the node OFFLINE, and mark its
    devices unavailable, so the site drain converges (``draining -> down``) and the
    forced promote's fence can run instead of looping on "being shut down by the
    monitor" (2026-10-16 unplanned failover)."""
    if node.status in (StorageNode.STATUS_OFFLINE, StorageNode.STATUS_REMOVED):
        return
    tasks_controller.cancel_pending_node_restart_tasks(node.cluster_id, node.get_id())
    storage_node_ops.set_node_status(node.get_id(), StorageNode.STATUS_OFFLINE,
                                     caused_by="sync_site_lost")
    _set_node_devices_unavailable(node, "site lost")


def _drain_nodes(nodes, what, gone=None) -> bool:
    """The node loop of a recovery drain - main's suspend drain over the whole
    cluster (_drive_suspend_recovery), the site drain of a sync-replication
    cluster over one site (_drive_site_drain). ``what`` prefixes the log lines.

    ONLINE / DOWN nodes are force-shut down, UNREACHABLE ones escalated to
    OFFLINE - every one with ``gone`` None (the cluster-wide drain), only those
    ``gone`` reports gone otherwise (any other one is left alone this tick);
    operator-stopped nodes (auto_restart_disabled) are left alone and not
    waited for. True when nothing of ``nodes`` - as read before this tick's
    actions - is still in _DRAIN_PENDING_STATUSES."""
    for node in nodes:
        if node.auto_restart_disabled:
            continue
        if node.status in (StorageNode.STATUS_ONLINE, StorageNode.STATUS_DOWN):
            logger.info(
                "%s: force-shutting-down node %s (status %s) "
                "for clean recovery drain",
                what, node.get_id(), node.status)
            _spawn_recovery_shutdown(node)
            continue
        if node.status == StorageNode.STATUS_UNREACHABLE:
            if gone is not None and not gone.get(node.get_id()):
                logger.info("%s: unreachable node %s is not judged gone in this pass; left alone",
                            what, node.get_id())
                continue
            logger.info(
                "%s: escalating unreachable node %s to OFFLINE "
                "to converge recovery drain", what, node.get_id())
            try:
                set_node_offline(node)
            except Exception as e:
                logger.error("Failed to escalate unreachable node %s to OFFLINE: %s",
                             node.get_id(), e)
            continue
        # A site drain (gone is not None) must also converge the not-reachably-up
        # states a cluster-wide drain leaves to their runners: a node this pass
        # judged gone is forced OFFLINE, or a frozen site never leaves `draining`
        # and the forced promote loops forever (2026-10-16 unplanned failover).
        # SCHEDULABLE takes the normal path; RESTARTING / IN_SHUTDOWN are skipped
        # by set_node_offline (the restart runner owns them), so their stuck
        # restart is cancelled and the node is forced OFFLINE.
        if gone is None or not gone.get(node.get_id()):
            continue
        try:
            if node.status == StorageNode.STATUS_SCHEDULABLE:
                logger.info("%s: escalating gone schedulable node %s to OFFLINE", what, node.get_id())
                set_node_offline(node)
            elif node.status in (StorageNode.STATUS_RESTARTING, StorageNode.STATUS_IN_SHUTDOWN):
                logger.warning("%s: forcing gone node %s (%s) OFFLINE, cancelling its stuck restart",
                               what, node.get_id(), node.status)
                _force_offline_lost_site_node(node)
        except Exception as e:
            logger.error("Failed to escalate node %s to OFFLINE: %s", node.get_id(), e)

    return all(
        node.auto_restart_disabled or node.status not in _DRAIN_PENDING_STATUSES
        for node in nodes
    )


def _drive_suspend_recovery(cluster):
    """Drive a SUSPENDED cluster to a clean all-offline slate before any
    auto-restart runs (auto-restart stays paused via
    tasks_controller.is_auto_restart_paused until this finishes).

    Per tick while the drain is incomplete:
      * ONLINE / DOWN nodes (reachable and up) -> force-shutdown.
      * UNREACHABLE nodes -> escalate to OFFLINE directly. We cannot reach them
        to shut SPDK down, and once peers have drained there is no online quorum
        left for the normal data-plane escalation, so without this the drain
        would stall forever on a stranded UNREACHABLE node. (Nodes that move
        UNREACHABLE -> OFFLINE on their own simply reach OFFLINE first; this is
        just the convergence backstop.)
      * Operator-stopped nodes (auto_restart_disabled) are left alone and
        excluded from both the drain wait and the later restart.
    Once every node has settled to OFFLINE/REMOVED, flip
    suspend_drain_complete so the existing auto-restart resumes. After that this
    is a no-op, so it never re-kills nodes that are restarting back up."""
    if cluster.suspend_drain_complete:
        return

    nodes = db.get_storage_nodes_by_cluster_id(cluster.get_id())
    if _drain_nodes(nodes, f"Cluster {cluster.get_id()} suspended"):
        fresh = db.get_cluster_by_id(cluster.get_id())
        if fresh.status == Cluster.STATUS_SUSPENDED and not fresh.suspend_drain_complete:
            fresh.suspend_drain_complete = True
            fresh.write_to_db()
            logger.info(
                "Cluster %s drained to all-offline; suspend-recovery auto-restart "
                "unpaused", cluster.get_id())


def _drive_site_drain(cluster, gone):
    """The site drain of a sync-replication cluster whose record is ``draining``
    (a site beyond its FTT while the other one is healthy): main's drain loop
    (_drain_nodes) over the recorded site's nodes, an UNREACHABLE node escalated
    only when ``gone`` - this pass's SyncVerdict.gone, which leaves a vetoed
    node out - reports it gone. Once nothing of the site is pending the record
    goes ``draining -> down`` and the site's restarts resume
    (tasks_controller.is_auto_restart_paused). ``suspend_drain_complete`` is
    the cluster-wide drain's flag: neither read nor written here."""
    cluster_id, site = cluster.get_id(), cluster.lost_site
    nodes = [n for n in db.get_storage_nodes_by_cluster_id(cluster_id) if n.site == site]
    if not _drain_nodes(nodes, f"Sync replication: site {site} of cluster {cluster_id} draining", gone):
        return
    if sync_replication_controller.set_lost_site_state(
            cluster_id, site, Cluster.LOST_SITE_DOWN, (Cluster.LOST_SITE_DRAINING,)):
        logger.warning("Sync replication: site %s drained, recorded down (cluster %s)", site, cluster_id)


# Debounce state for update_cluster_status: during a mass outage every
# per-node thread re-enters it synchronously on each status flip — up to n
# concurrent full recomputes of the same cluster verdict (each doing
# full-table scans, job-task scans and probe fan-outs): O(n²) DB pressure at
# the worst possible moment (2026-07-13 audit, 32-node whole-cluster reboot).
# All callers want the same thing — "recompute the verdict, something
# changed" — so one thread computes while contemporaries just mark the
# cluster dirty; the computing thread re-runs while dirty, so no caller's
# change is ever missed, and the n-way recompute collapses to at most two
# sequential passes.
_ucs_state_lock = threading.Lock()
_ucs_running: dict = {}
_ucs_pending: dict = {}


def update_cluster_status(cluster_id):
    with _ucs_state_lock:
        if _ucs_running.get(cluster_id):
            _ucs_pending[cluster_id] = True
            return
        _ucs_running[cluster_id] = True
    try:
        # AT MOST two passes -- what the comment above always promised, now
        # enforced. The unbounded re-run turned into permanent capture the
        # moment one pass grew slower than the callers' re-arm period: the
        # main loop marks the cluster dirty every NODE_MONITOR_INTERVAL_SEC
        # (3s), and in run mass_create_delete_docker-20260821 a pass took
        # ~4.3s at 12k entities, so `pending` was ALWAYS set again before a
        # pass ended. The per-node thread that happened to be computing
        # (sn-1's) looped cluster passes for 10.6 HOURS while its node's
        # SPDK was killed 30 times undetected -- the node sat "online" in
        # the DB with no SPDK process, and every delete returned "No leader
        # available". Exiting after the second pass is safe: a dropped
        # pending flag only means the next caller (at most 3s away) becomes
        # the computing thread and recomputes.
        for _ in range(2):
            _update_cluster_status_impl(cluster_id)
            with _ucs_state_lock:
                if not _ucs_pending.pop(cluster_id, False):
                    break
    finally:
        with _ucs_state_lock:
            _ucs_running[cluster_id] = False
            _ucs_pending.pop(cluster_id, None)


def _delete_old_tasks(tasks: list[JobSchedule]):
    now_in_seconds = int(time.time())
    for task in tasks:
        if now_in_seconds - task.date > constants.TASKS_RETENTION_PERIOD_SEC:
            task.remove(db.kv_store)


def _delete_old_logs(cluster_id: str):
    """Drop the cluster's events older than the retention period.

    Event keys are ``<cluster_uuid>/<date ms>/<uuid>``, so the expired events
    of one cluster are one contiguous key range and a single range clear
    removes them, however many there are. This used to read the whole events
    table (every cluster) and clear one key per event: the first sweep after
    an upgrade from a release that never pruned events deleted months of
    them while the cluster status went unrefreshed (2026-10-19, 7 min).
    The date is a 13-digit millisecond count, so key order is date order."""
    cutoff_ms = (int(time.time()) - constants.TASKS_RETENTION_PERIOD_SEC) * 1000
    begin = EventObj().get_db_id(f"{cluster_id}/").encode()
    end = EventObj().get_db_id(f"{cluster_id}/{cutoff_ms}").encode()
    db.kv_store.clear_range(begin, end)


def _maybe_enable_shared_placement(cluster, cluster_id, current_cluster_status):
    """One-shot auto-migration to shared (per-chunk) data placement.

    Runs only for a settled cluster (ACTIVE, not rebalancing, every storage
    node ONLINE) whose shared_placement is still off, and fires on either of
    two triggers:

      * shared_placement_migration_pending — armed at cluster creation on
        releases that still created legacy clusters, and by
        `sbctl cluster upgrade-complete` after an upgrade's rolling restart;
      * a data-plane capability probe
        (cluster_ops.all_nodes_support_shared_placement): every node's
        running SPDK advertises the runtime shared-placement RPCs. This
        retro-heals clusters whose upgrade never armed the flag — the
        original arming sat behind an update_cluster(restart=True) path no
        CLI invocation reaches, which stranded every CLI-upgraded cluster on
        per-page placement (customer incident 2026-09-04).

    Why not fire on a bare shared_placement==False: during a rolling upgrade
    the cluster passes through transient ACTIVE / all-online windows between
    node restarts. The capability probe is what makes evaluating those
    windows safe — a node still on a pre-shared-placement image does not
    expose the RPCs, so the flip waits for the last restart; and
    set_shared_placement aborts wholesale (nothing persisted) if any node
    rejects the runtime RPC, so a race lost anyway cannot half-flip the
    cluster. On success the flip is self-terminating: shared_placement=True
    ends the condition for good.
    """
    if (cluster.shared_placement
            or current_cluster_status != Cluster.STATUS_ACTIVE
            or cluster.is_re_balancing):
        return
    sp_nodes = db.get_storage_nodes_by_cluster_id(cluster_id)
    if not sp_nodes or any(n.status != StorageNode.STATUS_ONLINE for n in sp_nodes):
        return
    armed = cluster.shared_placement_migration_pending
    if not armed and not cluster_ops.all_nodes_support_shared_placement(sp_nodes):
        return
    logger.info(
        "Auto-enabling shared (per-chunk) placement on cluster %s: %s, "
        "ACTIVE, all nodes online, not rebalancing", cluster_id,
        "armed" if armed else "data plane capable")
    try:
        if cluster_ops.set_shared_placement(cluster_id, enable=True):
            # set_shared_placement persisted shared_placement=True; disarm the
            # request so it runs exactly once. Atomic so it doesn't clobber a
            # concurrent cluster.status change.
            db.atomic_update(
                db.get_cluster_by_id(cluster_id),
                lambda c: setattr(c, "shared_placement_migration_pending", False))
            logger.info("shared_placement enabled on cluster %s", cluster_id)
        else:
            logger.warning(
                "set_shared_placement returned False for cluster %s; "
                "will retry next monitor cycle", cluster_id)
    except Exception:
        logger.exception(
            "Auto shared_placement enable raised for cluster %s", cluster_id)


def _maybe_switch_write_protection(cluster, cluster_id, current_cluster_status):
    """One-shot auto-migration to v2 distrib write protection — the exact
    sibling of _maybe_enable_shared_placement above; see there for the full
    trigger rationale.

    update_cluster deliberately stamps write_protection_v2 back to False
    before an upgrade's rolling restart, so after EVERY upgrade the runtime
    switch has to run again. It used to be a manual
    `sbctl cluster switch-write-protection`; the monitor now runs it once the
    cluster settles, fired by the pending flag (armed by upgrade-complete) or
    by the data-plane capability probe (which also heals clusters whose
    upgrade never armed it). switch_write_protection aborts wholesale if any
    online node rejects the runtime RPC and is idempotent, so a lost race is
    a plain retry on the next cycle.
    """
    if (cluster.write_protection_v2
            or current_cluster_status != Cluster.STATUS_ACTIVE
            or cluster.is_re_balancing):
        return
    wp_nodes = db.get_storage_nodes_by_cluster_id(cluster_id)
    if not wp_nodes or any(n.status != StorageNode.STATUS_ONLINE for n in wp_nodes):
        return
    armed = cluster.write_protection_migration_pending
    if not armed and not cluster_ops.all_nodes_support_write_protection_v2(wp_nodes):
        return
    logger.info(
        "Auto-switching write protection to v2 on cluster %s: %s, ACTIVE, "
        "all nodes online, not rebalancing", cluster_id,
        "armed" if armed else "data plane capable")
    try:
        if cluster_ops.switch_write_protection(cluster_id):
            db.atomic_update(
                db.get_cluster_by_id(cluster_id),
                lambda c: setattr(c, "write_protection_migration_pending", False))
            logger.info("write-protection v2 enabled on cluster %s", cluster_id)
        else:
            logger.warning(
                "switch_write_protection returned False for cluster %s; "
                "will retry next monitor cycle", cluster_id)
    except Exception:
        logger.exception(
            "Auto write-protection switch raised for cluster %s", cluster_id)


def _set_cluster_status(cluster, status):
    """cluster_ops.set_cluster_status, the monitor's way: on a sync-replication
    cluster a write of SUSPENDED clears a monitor record of a site (draining /
    down) first - the record must not outlive a suspension (a restart under it
    brings a node ONLINE without lvstores, and the activation refuses a leader
    on a recorded site). A failed clear propagates: no SUSPENDED without it."""
    if status == Cluster.STATUS_SUSPENDED and cluster.sync_replication is True:
        sync_replication_controller.clear_monitor_lost_site(cluster.get_id())
    cluster_ops.set_cluster_status(cluster.get_id(), status)


def _clear_site_record_under_suspension(cluster_id):
    """The level rule of the monitor's record: a sync-replication cluster
    stored SUSPENDED - by this monitor, by `sbctl cluster restart` or by
    anybody else - keeps no draining / down record."""
    cluster = db.get_cluster_by_id(cluster_id)
    if (cluster.sync_replication is True and cluster.status == Cluster.STATUS_SUSPENDED
            and cluster.lost_site_state in sync_replication_controller.MONITOR_LOST_SITE_STATES):
        sync_replication_controller.clear_monitor_lost_site(cluster_id)


#: The stored statuses of a working cluster - the only ones under which the
#: monitor writes a record of a site and acts on it.
_SITE_RECORD_STATUSES = (Cluster.STATUS_ACTIVE, Cluster.STATUS_DEGRADED, Cluster.STATUS_READONLY)


def _apply_site_record(cluster, current_cluster_status, verdict: SyncVerdict):
    """The monitor's part of the lost-site record on a working sync-replication
    cluster: write the record the verdict proposes; while the record is
    ``draining``, drive the site drain (_drive_site_drain), which ends it at
    ``down``; while it is ``down``, escalate the site's UNREACHABLE /
    SCHEDULABLE nodes gone by this pass's ``verdict.gone`` to OFFLINE
    (set_node_offline: devices unavailable, ANA failover, auto-restart), so that
    the data plane sees the zone lost. Level rules: a drain or a sweep cut short
    completes on a later pass, and a vetoed node is never escalated."""
    if cluster.sync_replication is not True or current_cluster_status not in _SITE_RECORD_STATUSES:
        return
    cluster_id = cluster.get_id()
    if verdict.site:
        expect = ("",) if verdict.state == Cluster.LOST_SITE_DRAINING else ("", Cluster.LOST_SITE_DRAINING)
        if sync_replication_controller.set_lost_site_state(cluster_id, verdict.site, verdict.state, expect):
            logger.warning("Sync replication: site %s recorded %s (cluster %s)",
                           verdict.site, verdict.state, cluster_id)
        else:
            logger.warning("Sync replication: site %s not recorded %s - the record changed (cluster %s)",
                           verdict.site, verdict.state, cluster_id)
    cluster = db.get_cluster_by_id(cluster_id)
    if cluster.lost_site and cluster.lost_site_state == Cluster.LOST_SITE_DRAINING:
        _drive_site_drain(cluster, verdict.gone)
        cluster = db.get_cluster_by_id(cluster_id)
    if not cluster.lost_site or cluster.lost_site_state != Cluster.LOST_SITE_DOWN:
        return
    for node in db.get_storage_nodes_by_cluster_id(cluster_id):
        if (node.site == cluster.lost_site
                and node.status in (StorageNode.STATUS_UNREACHABLE, StorageNode.STATUS_SCHEDULABLE)
                and verdict.gone.get(node.get_id())):
            logger.info("Sync replication: site %s is down, setting its gone node %s (%s) OFFLINE",
                        cluster.lost_site, node.get_id(), node.status)
            set_node_offline(node)


_DATA_REBALANCING_TASKS = frozenset({
    JobSchedule.FN_DEV_MIG,
    JobSchedule.FN_NEW_DEV_MIG,
    JobSchedule.FN_FAILED_DEV_MIG,
    JobSchedule.FN_BALANCING_AFTER_NODE_RESTART,
    JobSchedule.FN_BALANCING_AFTER_DEV_REMOVE,
    JobSchedule.FN_BALANCING_AFTER_DEV_EXPANSION,
})
_LVOL_MIGRATION_TASKS = frozenset({JobSchedule.FN_LVOL_MIG, JobSchedule.FN_LVOL_BATCH_MIG})


def _rebalancing_flags(tasks):
    """``(is_re_balancing, is_data_rebalancing, active_lvol_migrations)`` for
    the cluster's tasks.

    is_re_balancing keeps its meaning -- any data-moving task, volume
    migrations included -- for the guards that must wait on those too
    (shared-placement toggle, write-protection switch, shutdown headroom).
    is_data_rebalancing is the device and balancing tasks alone: a node drain
    migrates volumes itself and must not pause on its own migrations, which
    it did for the whole of every removal (2026-09-29)."""
    data = lvol = 0
    for task in tasks:
        if task.canceled or task.status == JobSchedule.STATUS_DONE:
            continue
        if task.function_name in _DATA_REBALANCING_TASKS:
            data += 1
        elif task.function_name in _LVOL_MIGRATION_TASKS:
            lvol += 1
    return (data + lvol) > 0, data > 0, lvol


def _update_cluster_status_impl(cluster_id):
    # Sync replication: a suspended cluster carries no monitor record of a
    # site (draining / down) - whoever wrote the suspension. Cleared before
    # anything of this pass reads the record. DB-only; retried next pass.
    try:
        _clear_site_record_under_suspension(cluster_id)
    except (KeyError, fdb.FDBError) as e:  # type: ignore[attr-defined]  # injected by fdb.api_version()
        logger.error("Sync-replication site record clear failed for cluster %s: %s", cluster_id, e)
    # Sync replication: the flag of a site activation whose driver is gone is
    # reclaimed before anything of this pass reads it. DB-only; retried next pass.
    try:
        _watchdog_stuck_site_activation(db.get_cluster_by_id(cluster_id))
    except (KeyError, fdb.FDBError) as e:  # type: ignore[attr-defined]  # injected by fdb.api_version()
        logger.error("Sync-replication site activation watchdog failed for cluster %s: %s", cluster_id, e)
    # Run the re-queue scan FIRST, before any of the transition branches
    # that may early-return. Otherwise OFFLINE/SCHEDULABLE nodes can stay
    # stranded whenever the cluster takes a recovery path (e.g.
    # DEGRADED -> ACTIVE).
    _requeue_stuck_auto_restarts(cluster_id)
    # Same reasoning for stranded devices: sweep before the status decision so
    # a re-admitted device stops counting toward affected_nodes on this tick.
    _readmit_stranded_devices(cluster_id)
    # Sync replication: a recorded site whose nodes are back gets its site
    # activation started in the background; this pass does not wait for it.
    # DB-only here; retried next pass.
    try:
        _drive_site_return(db.get_cluster_by_id(cluster_id))
    except (KeyError, fdb.FDBError) as e:  # type: ignore[attr-defined]  # injected by fdb.api_version()
        logger.error("Sync-replication site return failed for cluster %s: %s", cluster_id, e)
    # Sync replication: an LVS left "moving:" by a promote that ended without
    # settling it (every member must answer) gets settled here - nothing else
    # retries it while nobody deletes, resizes or snapshots on it. Its own
    # boundary, and one per owner inside it.
    # Per-owner operational failures are handled inside; here only the
    # cluster-level DB reads can fail (a record gone, the database).
    try:
        sync_replication_controller.reconcile_abandoned_moves(cluster_id)
    except (KeyError, fdb.FDBError) as e:  # type: ignore[attr-defined]  # injected by fdb.api_version()
        logger.error("Sync-replication move reconcile failed for cluster %s: %s", cluster_id, e)

    verdict = _next_cluster_verdict(cluster_id)
    next_current_status = verdict.status
    status_without_removal = verdict.status_without_removal
    logger.info("cluster_new_status: %s", next_current_status)
    degraded_by_removal = (next_current_status == Cluster.STATUS_DEGRADED
                           and status_without_removal == Cluster.STATUS_ACTIVE)
    shrinking = any(n.status in StorageNode.REMOVAL_IN_PROGRESS_STATUSES
                    for n in db.get_storage_nodes_by_cluster_id(cluster_id))

    is_re_balancing, is_data_rebalancing, active_lvol_migrations = _rebalancing_flags(
        db.get_job_tasks(cluster_id))
    cluster = db.get_cluster_by_id(cluster_id)
    # Atomic: a full write here would clobber a concurrent cluster.status change
    # committed by set_cluster_status (same lost-update class as incident
    # 2026-06-18). Mutate only the flags on the freshly-read row.
    def _set_rebalancing_flags(c, rb=is_re_balancing, drb=is_data_rebalancing, lm=active_lvol_migrations,
                               sh=shrinking, dbr=degraded_by_removal):
        c.is_re_balancing = rb
        c.is_data_rebalancing = drb
        c.active_lvol_migrations = lm
        c.is_shrinking = sh
        c.is_degraded_by_removal = dbr

    cluster = db.atomic_update(cluster, _set_rebalancing_flags)

    current_cluster_status = cluster.status
    logger.info("cluster_status: %s", current_cluster_status)

    # Retention housekeeping happens in _run_periodic_housekeeping (its own
    # thread, every few minutes), NOT here. It used to run on every pass: the
    # event sweep is an unbounded full read of the events table, and at 12k
    # entities it alone pushed a pass past the callers' 3s re-arm period --
    # the capture described in update_cluster_status. On an hours-old
    # cluster with 30-day retention it also deleted precisely nothing for
    # that cost.

    # Suspend recovery: while the cluster is SUSPENDED, first drain every node
    # to OFFLINE (auto-restart is paused until then), so recovery restarts from
    # a clean slate instead of one-by-one onto stale/half-initialized peers.
    #
    # NOT when the suspension is operator-caused (deliberate `sn shutdown`s
    # pushed the cluster over FTT): auto recovery would force-shutdown and
    # restart the surviving healthy nodes to "fix" an intentional state.
    # Recovery is the operator's call — restart the stopped nodes, or run
    # `cluster restart` (clears the deliberate-shutdown markers, which
    # re-arms this path).
    # Sync replication: while a site activation runs, a suspension waits for
    # it - no drain, no re-activation, no status write - as it waits behind
    # IN_ACTIVATION. The activation stops by itself at its next step (the
    # stored status no longer serves) and clears its flag.
    if (current_cluster_status == Cluster.STATUS_SUSPENDED and cluster.sync_replication is True
            and cluster.site_activation_site):
        logger.info("Cluster %s suspended while site %s is being activated; the suspension is "
                    "handled once the site activation has stopped", cluster_id, cluster.site_activation_site)
        return

    if current_cluster_status == Cluster.STATUS_SUSPENDED:
        if tasks_controller.is_suspension_operator_caused(cluster):
            logger.info(
                "Cluster %s suspension is operator-caused (deliberate node "
                "shutdowns); auto drain/restart suppressed — restart the "
                "stopped nodes or run `cluster restart`", cluster_id)
        else:
            try:
                _drive_suspend_recovery(cluster)
            except Exception:
                logger.exception("Suspend-recovery drive failed for cluster %s", cluster_id)

    _maybe_enable_shared_placement(cluster, cluster_id, current_cluster_status)
    _maybe_switch_write_protection(cluster, cluster_id, current_cluster_status)

    if current_cluster_status == Cluster.STATUS_IN_ACTIVATION:
        # Don't drive transitions while an activation is in flight, but check
        # whether it has wedged (incident 2026-06-25) and revert if so.
        _watchdog_stuck_activation(cluster)
        return

    # IN_SHRINK, like IN_EXPANSION, is owned by a topology flow that restores
    # the previous status itself; driving transitions under it would clobber
    # that ownership. _watchdog_stuck_shrink below covers a flow that dies
    # holding it.
    if current_cluster_status in [Cluster.STATUS_UNREADY,
                                  Cluster.STATUS_IN_EXPANSION,
                                  Cluster.STATUS_IN_SHRINK]:
        if current_cluster_status == Cluster.STATUS_IN_SHRINK:
            _watchdog_stuck_shrink(cluster)
        return

    _apply_site_record(cluster, current_cluster_status, verdict)

    if current_cluster_status == Cluster.STATUS_DEGRADED and next_current_status == Cluster.STATUS_ACTIVE:
        # if cluster.status not in [Cluster.STATUS_ACTIVE, Cluster.STATUS_UNREADY] and cluster_current_status == Cluster.STATUS_ACTIVE:
        # cluster_ops.cluster_activate(cluster_id, True)
        cluster_ops.set_cluster_status(cluster_id, Cluster.STATUS_ACTIVE)
        return
    elif current_cluster_status == Cluster.STATUS_READONLY and next_current_status in [
        Cluster.STATUS_ACTIVE, Cluster.STATUS_DEGRADED]:
        return
    elif current_cluster_status == Cluster.STATUS_SUSPENDED and next_current_status \
            in [Cluster.STATUS_ACTIVE, Cluster.STATUS_DEGRADED]:
        # needs activation — but only once the outage has fully recovered.
        # Auto-reactivation must NOT start while nodes are still UNREACHABLE
        # or mid-restart: it either fires uselessly (race #1) or wedges the
        # cluster in IN_ACTIVATION against a not-yet-online node (race #2).
        # Wait until every node is back ONLINE one-by-one, allowing up to FTT
        # deliberately shut-down nodes to stay down (incident 2026-06-25).
        can_activate, reason = _activation_node_gate(
            cluster_id,
            db.get_storage_nodes_by_cluster_id(cluster_id),
            cluster.max_fault_tolerance,
        )
        if not can_activate:
            logger.warning("can not activate cluster: %s", reason)
        else:
            cluster_ops.cluster_activate(cluster_id, force=True)
    else:
        _set_cluster_status(cluster, next_current_status)


# Note: a `set_node_online` helper used to live here. It flipped DOWN /
# UNREACHABLE / SCHEDULABLE -> ONLINE on health-check pass. That violated
# the state-machine rule that ONLINE may only be reached from RESTARTING
# (or IN_CREATION / SUSPENDED via the dedicated paths) and contributed
# to the iteration-77 hang where a half-completed restart left the node
# DB-online while peer reconnects had silently failed.
#
# Recovery for nodes stuck in OFFLINE / UNREACHABLE / SCHEDULABLE flows
# through the auto-restart task (FN_NODE_RESTART) -> the restart impl,
# which is the only authority for the ONLINE flip.
#
# DOWN is NOT routed through auto-restart: SPDK is still alive and
# cluster-internal traffic works -- only the client-facing port is
# blocked. Recovery is port-unblock, not a destructive restart.


#: Node ids whose ANA failover has already been applied for the CURRENT
#: offline episode. Without this, the OFFLINE branch of check_node re-ran
#: trigger_ana_failover_for_node on EVERY monitor cycle for as long as the
#: node stayed offline: incident 2026-08-09 iteration 28 produced 2789
#: nvmf_subsystem_listener_set_ana_state RPCs in 16 minutes (170/min, one
#: per subsystem per cycle) against a single peer. Each of those is a real
#: spdk_nvmf_subsystem_pause of a live subsystem (see _set_lvol_ana_on_node),
#: so the churn lands on client-facing volumes exactly while the cluster is
#: least able to absorb it. The promotion is idempotent in effect, so it only
#: needs to run once per offline transition; the entry is dropped as soon as
#: the node is observed in any non-OFFLINE state, so a later offline episode
#: re-arms it.
_ana_failover_applied: set = set()


def _ana_failover_once(node) -> bool:
    """Run ANA failover for ``node`` at most once per offline episode.

    Returns True when a failover was attempted this call. The episode marker
    is set only then: a call that was SKIPPED -- the first secondary not
    online yet, as when it is restarting after the crash that took the
    cluster down -- leaves the marker clear so the next cycle tries again once
    the secondary is back (2026-10-14 run 63). An attempt that failed still
    consumes the one shot, as it always did: retrying it every cycle against
    a peer that cannot take the flips is the 2026-08-09 pause storm."""
    node_id = node.get_id()
    if node_id in _ana_failover_applied:
        return False
    if not storage_node_ops.trigger_ana_failover_for_node(node):
        return False
    _ana_failover_applied.add(node_id)
    return True


#: lvstore key -> monotonic time of the last takeover attempt (rate limit).
_leaderless_takeover_tried: dict[tuple, float] = {}
LEADERLESS_TAKEOVER_INTERVAL_SEC = 30
#: lvstore key -> monotonic time the restart-time precheck last ran (it asks
#: the node agent; the monitor cycles every few seconds).
_leaderless_precheck_tried: dict[tuple, float] = {}
LEADERLESS_PRECHECK_INTERVAL_SEC = 10


def _member_lvstores(snode):
    """``(lvs_name, members)`` for every lvstore ``snode`` belongs to: its own
    (as primary) and those it holds a secondary or tertiary role in."""
    from simplyblock_core.controllers.lvol_controller import role_secondary_ids
    result = []
    for owner in db.get_storage_nodes_by_cluster_id(snode.cluster_id):
        if not owner.lvstore:
            continue
        ids = [owner.get_id()] + role_secondary_ids(owner)
        if snode.get_id() not in ids:
            continue
        members = []
        for nid in ids:
            try:
                members.append(owner if nid == owner.get_id() else db.get_storage_node_by_id(nid))
            except KeyError:
                continue
        result.append((owner.lvstore, members))
    return result


def _take_over_leaderless_lvstores(snode):
    """Give a leader to an lvstore that lost it with an OFFLINE member.

    Leadership moves to a secondary only on client IO: SPDK promotes the
    member a write arrives on. An lvstore without client IO (a replication
    TARGET: the hub rejects receive IO on a non-leader) therefore stays
    leaderless for as long as its primary is down, and nothing can land on it
    (bf11 2026-11-03: LVS_2 had no leader for the whole 42 min shutdown of its
    primary; replication stalled with "Error creating remote lvol").

    The takeover goes through find_leader_with_failover, which since #1592
    makes a node leader only after every other member is proven non-leader or
    SPDK-dead, twice, LEADERSHIP_SAFETY_WINDOW_SEC apart. Replication itself
    still never grants leadership; this is the node-offline handling of the
    control plane.

    A CRASHED member is restarted automatically, so it is OFFLINE only for
    seconds and its restart task exists from then on -- and an active restart
    task blocked every grant (_leadership_moving_tasks_active). bf24
    2026-11-14 (also bf21, bf23): the target primary of LVS_22 crashed, its
    restart started 12 s later, and the lvstore had no leader until the
    restarted node took it back ~110 s after the crash; replication into it
    sat suspended all along. The restart owns the leadership only once its
    handoff can run, i.e. once the node's SPDK runs again: until then
    (restart_before_lvstore_handoff: SPDK confirmed down by the node agent,
    no restart phase for the lvstore) the takeover runs during the restart
    too, and the restart's handoff later treats the new leader as the acting
    leader it quiesces and demotes. Not done:
      * for an lvstore whose restart handoff can have begun (the node's SPDK
        runs, cannot be confirmed down, or a phase is recorded);
      * on sync-replication clusters (sites; the passive triplet must stay
        leaderless) and on two-node arbitrated clusters (the arbiter owns
        leadership there);
      * more often than every LEADERLESS_TAKEOVER_INTERVAL_SEC per lvstore.
    """
    if storage_node_ops._sync_site(snode):
        return
    if storage_node_ops._cluster_two_node_arbitrated(snode.cluster_id, db=db):
        return
    try:
        restarting = bool(tasks_controller.get_active_node_restart_task(
            snode.cluster_id, snode.get_id()))
    except Exception as e:                                  # noqa: BLE001
        logger.debug("Restart-task lookup for %s failed: %s", snode.get_id(), e)
        return
    for lvs_name, members in _member_lvstores(snode):
        if not any(m.status == StorageNode.STATUS_ONLINE for m in members):
            continue
        key = (snode.cluster_id, lvs_name)
        now = time.monotonic()
        if now - _leaderless_takeover_tried.get(key, -1e9) < LEADERLESS_TAKEOVER_INTERVAL_SEC:
            continue
        kwargs = {}
        if restarting:
            if now - _leaderless_precheck_tried.get(key, -1e9) < LEADERLESS_PRECHECK_INTERVAL_SEC:
                continue
            _leaderless_precheck_tried[key] = now
            ok, why = storage_node_ops.restart_before_lvstore_handoff(snode.get_id(), lvs_name)
            if not ok:
                logger.debug("No leader takeover for %s: %s", lvs_name, why)
                continue
            kwargs["pre_handoff_restart_of"] = snode.get_id()
        _leaderless_takeover_tried[key] = now
        try:
            leader, _ = storage_node_ops.find_leader_with_failover(members, lvs_name, **kwargs)
        except Exception as e:                              # noqa: BLE001
            logger.error("Leader takeover for %s (member %s %s) failed: %s",
                         lvs_name, snode.get_id(), snode.status, e)
            continue
        if leader is None:
            logger.warning("%s has no leader while member %s is %s; no member "
                           "could be proven safe to lead yet", lvs_name, snode.get_id(),
                           snode.status)
        else:
            logger.info("%s is led by %s while member %s is %s",
                        lvs_name, leader.get_id(), snode.get_id(), snode.status)


#: Device states that are lost with their node (set unavailable).
_DEV_SERVING_STATES = (NVMeDevice.STATUS_ONLINE, NVMeDevice.STATUS_READONLY,
                       NVMeDevice.STATUS_CANNOT_ALLOCATE)

#: device id -> running LUN takeover thread (multi-attach clusters).
lun_takeover_threads: dict[str, threading.Thread] = {}


def _lun_takeover_worker(device_id, failed_node_id, reason, started):
    """Take over one LUN; mark the device unavailable when it was not taken
    over (the regular node-loss behaviour). When the LUN was fenced but no
    standby could read it, the peers keep holding I/O: the device is marked
    unavailable only when their hold has run out."""
    from simplyblock_core.controllers import lun_takeover
    try:
        outcome = lun_takeover.take_over_lun_outcome(device_id, failed_node_id, reason)
    except Exception as e:                                  # noqa: BLE001
        logger.error("LUN takeover of %s raised: %s", device_id, e)
        outcome = lun_takeover.FAILED
    if outcome in (lun_takeover.TAKEN_OVER, lun_takeover.IN_PROGRESS):
        return
    if outcome == lun_takeover.NO_STANDBY:
        wait = started + constants.MULTI_ATTACH_HOLD_SEC - time.monotonic()
        if wait > 0:
            time.sleep(wait)
    try:
        dev = db.get_storage_device_by_id(device_id)
    except KeyError:
        return
    if dev.serving_node() != failed_node_id or dev.status not in _DEV_SERVING_STATES:
        return
    logger.warning("LUN of device %s not taken over (%s); setting it unavailable",
                   device_id, outcome)
    device_controller.device_set_unavailable(device_id)


def _start_lun_takeover(device_id, failed_node_id, reason):
    existing = lun_takeover_threads.get(device_id)
    if existing is not None and existing.is_alive():
        logger.info("LUN takeover of %s already running", device_id)
        return
    t = threading.Thread(target=_lun_takeover_worker,
                         args=(device_id, failed_node_id, reason, time.monotonic()),
                         name=f"lun-takeover-{device_id[:8]}", daemon=True)
    lun_takeover_threads[device_id] = t
    t.start()


def _set_node_devices_unavailable(node, reason):
    """The devices lost with ``node``: set unavailable, as always.

    Multi-attach clusters (only): a LUN the node served -- its own or one it
    had taken over -- is taken over by a standby instead, each in its own
    thread, started before anything else so the fence comes first and the
    takeover fits in the peers' hold; a LUN of the node that another node
    serves is not lost with it and is left alone. Only devices whose takeover
    fails are set unavailable (by the takeover thread)."""
    try:
        cluster = db.get_cluster_by_id(node.cluster_id)
    except Exception as e:                                  # noqa: BLE001
        # Unknown cluster mode: the regular behaviour (never a takeover).
        logger.warning("Cluster of %s not read (%s); devices set unavailable", node.get_id(), e)
        cluster = None
    if not multi_attach.is_multi_attach(cluster):
        for dev in node.nvme_devices:
            if dev.status in _DEV_SERVING_STATES:
                # Default cause is correct: node going offline cascades
                # to all its devices, that does not count as a flap.
                device_controller.device_set_unavailable(dev.get_id())
        return
    node_id = node.get_id()
    for _owner, dev in multi_attach.devices_served_by(
            db.get_storage_nodes_by_cluster_id(node.cluster_id), node_id):
        if dev.status in _DEV_SERVING_STATES:
            _start_lun_takeover(dev.get_id(), node_id, reason)
    for dev in node.nvme_devices:
        if dev.status in _DEV_SERVING_STATES and not multi_attach.is_multi_attach(dev):
            device_controller.device_set_unavailable(dev.get_id())


#: lvstore key -> monotonic time of the last healthy-leaderless probe.
_healthy_leaderless_checked: dict[tuple, float] = {}
#: lvstore key -> monotonic time it was first seen leaderless with every
#: member online (cleared by any other observation).
_healthy_leaderless_since: dict[tuple, float] = {}
#: lvstore keys whose recovery runs right now (a background thread each).
_healthy_leaderless_running: set = set()
_healthy_leaderless_lock = threading.Lock()
HEALTHY_LEADERLESS_CHECK_INTERVAL_SEC = 30
HEALTHY_LEADERLESS_CONFIRM_SEC = 60


def _restore_leadership_if_leaderless(snode):
    """Give the own lvstore of ONLINE primary ``snode`` its leader back when it
    has none while every member is online and healthy.

    Leadership is placed by the restart, creation and activation flows, and
    the offline takeover (_take_over_leaderless_lvstores) covers a DOWN
    member; nothing covered a leaderless lvstore whose members are all up.
    bf32 2026-11-21 (R6): with two of five nodes' SPDK gone, a write to LVS_7
    and LVS_10 failed and each primary's SPDK dropped the leadership itself
    (it takes it back only on the next IO, and both were replication targets
    without client IO). The restarts of the other members then rebuilt them
    as non-leaders behind the demoted primaries, and the lvstores stayed
    leaderless for 76 min with every member online.

    Probed at most every HEALTHY_LEADERLESS_CHECK_INTERVAL_SEC by the
    primary's own monitor thread (one lvstore, three get_lvstore RPCs); acted
    on only after it was seen leaderless for HEALTHY_LEADERLESS_CONFIRM_SEC,
    so a hand-off in flight is not mistaken for a lost leader. The grant is
    storage_node_ops.restore_healthy_lvs_leadership (the guarded
    reload-then-grant of _recover_leaderless_lvs, which also refuses while a
    restart or port-allow task is active on a member), run on a background
    thread: it waits out a safety window and must not stall this node's
    liveness checks. Not on sync-replication or two-node arbitrated clusters
    (healthy_lvs_leadership_state)."""
    if not snode.lvstore or snode.is_secondary_node:
        return
    key = (snode.cluster_id, snode.lvstore)
    now = time.monotonic()
    if now - _healthy_leaderless_checked.get(key, -1e9) < HEALTHY_LEADERLESS_CHECK_INTERVAL_SEC:
        return
    _healthy_leaderless_checked[key] = now
    with _healthy_leaderless_lock:
        if key in _healthy_leaderless_running:
            return
    state, _, why = storage_node_ops.healthy_lvs_leadership_state(snode.get_id())
    if state != "leaderless":
        _healthy_leaderless_since.pop(key, None)
        return
    since = _healthy_leaderless_since.setdefault(key, now)
    if now - since < HEALTHY_LEADERLESS_CONFIRM_SEC:
        logger.warning("%s; restoring its leadership if it stays so for %ss",
                       why, HEALTHY_LEADERLESS_CONFIRM_SEC)
        return
    with _healthy_leaderless_lock:
        if key in _healthy_leaderless_running:
            return
        _healthy_leaderless_running.add(key)

    def _run():
        try:
            leader, result = storage_node_ops.restore_healthy_lvs_leadership(
                snode.get_id(), reason=f"leaderless for {int(time.monotonic() - since)}s, "
                                       f"seen by the node monitor")
            logger.info("Leadership recovery of %s: %s", snode.lvstore, result)
            if leader is not None:
                _healthy_leaderless_since.pop(key, None)
        except Exception as e:                              # noqa: BLE001
            logger.error("Leadership recovery of %s failed: %s", snode.lvstore, e)
        finally:
            with _healthy_leaderless_lock:
                _healthy_leaderless_running.discard(key)

    threading.Thread(target=_run, daemon=True,
                     name=f"lvs-leadership-{snode.lvstore}").start()


def _ana_failover_rearm(node_id) -> None:
    """Forget the one-shot marker so the next offline episode re-triggers."""
    _ana_failover_applied.discard(node_id)


def set_node_offline(node):
    node = db.get_storage_node_by_id(node.get_id())
    # Do not flip to OFFLINE while the node is mid-restart / mid-shutdown:
    # the runner owns the status transitions during those phases, and an
    # external flip here would race with it. Observed failure mode:
    # HealthCheck/monitor's spdk_process_is_up probe catches the runner's
    # shutdown→restart window and returns False, so set_node_offline fires
    # with status==IN_RESTART and clobbers the runner's progress — also
    # marking devices unavailable, which then fails the runner's
    # post-restart check and forces a full retry loop.
    #
    # UNREACHABLE is intentionally NOT in this skip list: the legitimate
    # escalation path UNREACHABLE → OFFLINE runs through here (via
    # _check_data_plane_and_escalate). Skipping it leaves the node stuck
    # in UNREACHABLE and auto-restart never gets queued.
    if node.status not in [StorageNode.STATUS_OFFLINE,
                           StorageNode.STATUS_IN_SHUTDOWN,
                           StorageNode.STATUS_RESTARTING]:
        try:
            storage_node_ops.set_node_status(node.get_id(), StorageNode.STATUS_OFFLINE)
            # Multi-attach: LUN takeovers start here, before the LVS ANA
            # failover below (they run in parallel with it).
            _set_node_devices_unavailable(node, "node offline")
        except Exception as e:
            logger.debug("Setting node to OFFLINE state failed")
            logger.error(e)
            return

        # Cluster-status refresh and ANA failover are best-effort. They must
        # not gate the auto-restart queue: if either throws (e.g., a peer
        # node's RPC times out inside cluster_activate's reach), we would
        # leave the node OFFLINE with no restart queued and the cluster
        # stuck. Isolate each step.
        #
        # node.cluster_id (not the module-level free variable cluster_id):
        # the original code relied on a name set by the main loop in
        # __main__, which makes the function only correct when called
        # transitively from that loop. Bind to the node's own field so
        # the function is callable from any context (and unit-testable).
        try:
            update_cluster_status(node.cluster_id)
        except Exception as cs_e:
            logger.error("update_cluster_status after %s went offline failed: %s",
                         node.get_id(), cs_e)

        try:
            logger.info(f"Triggering ANA failover for node {node.get_id()}")
            _ana_failover_once(node)
        except Exception as ana_e:
            logger.error("ANA failover for node %s failed: %s", node.get_id(), ana_e)

        try:
            logger.info(f"Node {node.get_id()} set to OFFLINE, adding to auto-restart")
            tasks_controller.add_node_to_auto_restart(node)
        except Exception as ar_e:
            logger.error("add_node_to_auto_restart for %s failed: %s", node.get_id(), ar_e)


def _take_over_luns_of_unreachable(node):
    """Multi-attach clusters (only): start the takeover of the LUNs a node
    serves as soon as it is UNREACHABLE. Usually the fast probe
    (services/lun_watchdog) has started it seconds earlier; this is its
    backstop. The takeover fences the node at the array first; each LUN gets
    one thread (_start_lun_takeover is idempotent across monitor cycles)."""
    node_id = node.get_id()
    try:
        cluster = db.get_cluster_by_id(node.cluster_id)
    except Exception as e:                                  # noqa: BLE001
        logger.warning("Cluster of %s not read (%s); no LUN takeover", node_id, e)
        return
    if not multi_attach.is_multi_attach(cluster):
        return
    for _owner, dev in multi_attach.devices_served_by(
            db.get_storage_nodes_by_cluster_id(node.cluster_id), node_id):
        if dev.status in _DEV_SERVING_STATES:
            _start_lun_takeover(dev.get_id(), node_id, "node unreachable")


#: device id -> time.monotonic() the stopped-node backstop last started its
#: takeover; it starts one at most every STOPPED_NODE_TAKEOVER_INTERVAL_SEC.
_stopped_node_takeover_last: dict = {}
STOPPED_NODE_TAKEOVER_INTERVAL_SEC = 60
#: An IN_SHUTDOWN node's LUNs are left this long to its own shutdown, which
#: hands them over right after it stops SPDK (shutdown_storage_node).
STOPPED_NODE_IN_SHUTDOWN_GRACE_SEC = 30


def _take_over_luns_of_stopped_node(node) -> list:
    """Multi-attach clusters (only): backstop for a node that is OFFLINE, or
    IN_SHUTDOWN with its SPDK stopped, and still the serving node of a LUN in
    a serving state: start that LUN's takeover, as when the node is lost.

    The node-loss takeovers run only when the monitor itself declares the
    node lost (set_node_offline, set_node_unreachable, the LUN watchdog); a
    node whose OFFLINE is written by anything else -- a planned shutdown
    whose handover did not complete (its process exited, a takeover failed
    to settle), the failed-restart cleanup of restart_storage_node -- left
    its LUN unserved for good (2026-11-26 bed: one `sn shutdown` on a 1+0
    cluster, LVS_2/LVS_8 leaderless, cluster suspended).

    Never while a restart owns the node: RESTARTING is not acted on, nor an
    OFFLINE / IN_SHUTDOWN node with a live restart claim (the restart may be
    building the LUN's stack this moment). A restart that comes after the
    takeover finds the LUN served elsewhere and comes back as a standby
    (multi_attach.not_servable_here, lun_takeover.reintegrate_fenced_node),
    as after a crash. A device that is already unavailable (a whole-cluster
    stop, a takeover given up) is left alone. Idempotent: one takeover
    thread per LUN (_start_lun_takeover) and one lease across processes
    (lun_takeover). Returns the ids of the devices whose takeover it
    started."""
    if node.status not in (StorageNode.STATUS_OFFLINE, StorageNode.STATUS_IN_SHUTDOWN):
        return []
    node_id = node.get_id()
    try:
        cluster = db.get_cluster_by_id(node.cluster_id)
    except Exception as e:                                  # noqa: BLE001
        logger.debug("LUN backstop of %s: cluster not read: %s", node_id, e)
        return []
    if not multi_attach.is_multi_attach(cluster) or cluster.status == Cluster.STATUS_IN_ACTIVATION:
        return []
    served = [dev for _owner, dev in multi_attach.devices_served_by(
        db.get_storage_nodes_by_cluster_id(node.cluster_id), node_id)
        if dev.status in _DEV_SERVING_STATES]
    if not served:
        return []
    holder = db_controller.restart_claim_active(node)
    if holder:
        logger.info("LUN backstop of %s: a restart owns the node (%s); its LUNs are left to it",
                    node_id, holder)
        return []
    if node.status == StorageNode.STATUS_IN_SHUTDOWN and not (
            _in_shutdown_longer_than(node, STOPPED_NODE_IN_SHUTDOWN_GRACE_SEC)
            and _spdk_is_dead(node)):
        return []
    now = time.monotonic()
    started = []
    for dev in served:
        device_id = dev.get_id()
        if now - _stopped_node_takeover_last.get(device_id, -1e9) < STOPPED_NODE_TAKEOVER_INTERVAL_SEC:
            continue
        _stopped_node_takeover_last[device_id] = now
        logger.warning("LUN %s (device %s) is still served by node %s, which is %s; taking it over",
                       dev.lun_wwn, device_id, node_id, node.status)
        _start_lun_takeover(device_id, node_id, f"node {node.status}, still serving the LUN")
        started.append(device_id)
    return started


def set_node_unreachable(node):
    # Same rationale as set_node_offline: when the runner owns the node's
    # status transitions (IN_SHUTDOWN → OFFLINE → IN_RESTART → ONLINE), the
    # monitor must not race those writes with its own UNREACHABLE flip.
    if node.status not in [StorageNode.STATUS_UNREACHABLE,
                           StorageNode.STATUS_IN_SHUTDOWN,
                           StorageNode.STATUS_RESTARTING]:
        try:
            storage_node_ops.set_node_status(node.get_id(), StorageNode.STATUS_UNREACHABLE)
            update_cluster_status(node.cluster_id)
        except Exception as e:
            logger.debug("Setting node to UNREACHABLE state failed")
            logger.error(e)

    try:
        _take_over_luns_of_unreachable(node)
    except Exception as e:                                  # noqa: BLE001
        logger.error("LUN takeover trigger for unreachable node %s failed: %s", node.get_id(), e)

    # Check data-plane health from surviving nodes.  If all online peers
    # report the unreachable node's remote JM as disconnected, the data
    # plane is truly down and we can escalate to offline.
    try:
        _check_data_plane_and_escalate(node)
    except Exception as e:
        logger.error("Data-plane check for unreachable node %s failed: %s", node.get_id(), e)


def _data_plane_votes(node, fresh):
    """The ``(disconnected, total)`` votes about *node*'s JM: the cached ones
    (_count_data_plane_votes) or, with ``fresh``, taken now - which also
    refreshes the cache."""
    if not fresh:
        return _count_data_plane_votes(node)
    votes = _count_data_plane_votes_uncached(node)
    _status_probe_cache.put(("dp_votes", node.get_id()), votes)
    return votes


def is_node_data_plane_disconnected(node, *, fresh=False):
    """Return True if all other online nodes report *node*'s remote JM as disconnected.

    Returns False if no peers are available to check (conservative).
    ``fresh`` bypasses the vote cache (and refreshes it): a decision that
    fences a site on the answer must not reuse a vote up to
    _DP_QUORUM_PROBE_TTL_SEC old.
    """
    disconnected, total = _data_plane_votes(node, fresh)
    return total > 0 and disconnected == total


def is_node_data_plane_disconnected_quorum(node, lvs_peer_ids=None, *, fresh=False):
    """Return True if a majority of online nodes report *node*'s remote JM as disconnected.

    Returns False if no peers are available to check (conservative).
    ``fresh`` bypasses the vote cache (and refreshes it), as in
    is_node_data_plane_disconnected: a leadership granted on the answer
    must not reuse a vote taken before the grant waited for its locks.
    """
    disconnected, total = _data_plane_votes(node, fresh)
    return total > 0 and disconnected > total // 2


def data_plane_seen_votes(node, *, fresh=False) -> tuple[int, int]:
    """``(enabled, total)``: of the ``total`` peers that answered about
    *node*'s remote JM, how many still report it ``enabled``.

    The veto reading of the same vote (``fresh`` as in
    is_node_data_plane_disconnected): a caller that has its own evidence of
    the node being gone is stopped by ``enabled > 0`` only. ``(0, 0)`` - no
    peer to ask, none that holds the link, none that answered - vetoes
    nothing, where the two predicates above read it as "not disconnected".
    """
    disconnected, total = _data_plane_votes(node, fresh)
    return total - disconnected, total


def _count_data_plane_votes(node):
    """Query all other online storage nodes for *node*'s JM connectivity.

    For each online peer, check the state of its NVMe controller that points
    at *node*'s JM subsystem (controller name = ``remote_jm_{node_id}``, or
    ``remote_xs_jm_{node_id}`` from a peer on the other site of a sync cluster).
    A peer reports "connected" only if the controller exists AND is in the
    ``enabled`` SPDK state (``deleting``/``failed``/``resetting``/
    ``reconnect_is_delayed``/``disabled`` all count as disconnected).

    Peers that never attached a controller for *node* (no topology link)
    are ignored — they don't have a meaningful vote.

    Why not ``jc_get_jm_status``: that RPC reads ``mjm_stat``, a sync-health
    map updated only by the JC's replication/leveling state machine. It is
    never flipped to ``false`` when the underlying NVMe controller is lost
    (bdev-remove / keep-alive timeout / peer death), so a quietly-dead peer
    perpetually votes "connected" and the quorum gets stuck.

    Returns (disconnected_count, total_peers_checked).

    Peers are probed IN PARALLEL and the whole vote is TTL-cached per target
    node: the previous serial loop cost up to ~16s per down peer (two 8s
    RPCs) — ~8 minutes at 31 peers — inside EVERY unreachable-node thread,
    each recomputing the identical vote (2026-07-13 audit). The cache
    collapses the N concurrent escalation threads onto one computation;
    parallelism bounds it to the slowest single peer.
    """
    node_id = node.get_id()
    return _status_probe_cache.get_or_compute(
        ("dp_votes", node_id), _DP_QUORUM_PROBE_TTL_SEC,
        lambda: _count_data_plane_votes_uncached(node))


def _count_data_plane_votes_uncached(node):
    node_id = node.get_id()
    cluster_nodes = db.get_storage_nodes_by_cluster_id(node.cluster_id)

    # ONLINE in the DB is not proof a peer can answer: node status lags reality
    # by seconds. On 2026-09-01 this list still contained a node that had been
    # host-rebooted 6s earlier, and dialling it cost a full RPC timeout inside
    # a restart's port fence. health_controller.repairs_allowed() is the same
    # gate the repair paths use; a peer that cannot answer contributes nothing
    # to a liveness vote anyway.
    from simplyblock_core.controllers import health_controller as _hc
    online_peers = [
        n for n in cluster_nodes
        if n.get_id() != node_id
        and n.status == StorageNode.STATUS_ONLINE
        and n.jm_vuid
        and _hc.repairs_allowed(n)
    ]

    if not online_peers:
        logger.debug("No online peers to verify data plane for %s", node_id)
        return 0, 0

    # Vote per peer: True = disconnected, False = connected, None = abstain.
    votes: dict = {}

    def _vote_one_peer(peer):
        # The peer's own name for node's JM: on a sync-replication cluster it
        # depends on whether the two share a site.
        ctrl_name = storage_node_ops.remote_jm_controller_name(peer.site, node.site, f"jm_{node_id}")
        bdev_name = f"{ctrl_name}n1"
        # A liveness vote must not outlive its usefulness: a timeout here IS
        # a failure to answer, and the caller treats a missing vote as an
        # abstain. See constants.DP_VOTE_RPC_TIMEOUT_SEC.
        peer_rpc = peer.rpc_client(timeout=constants.DP_VOTE_RPC_TIMEOUT_SEC,
                                   retry=constants.DP_VOTE_RPC_RETRY)

        # Fast path: does the namespace bdev still exist on the peer?
        # A missing bdev means the controller has been torn down / is being
        # torn down, which is unambiguously "disconnected". We check this
        # first because bdev_get_bdevs is a pure registry lookup and can't
        # block on a degraded controller's internal state, whereas
        # bdev_nvme_get_controllers on a `resetting` / `reconnect_is_delayed`
        # ctrlr can sit on locks during reset.
        try:
            bdevs = peer_rpc.bdev_get(bdev_name)
        except Exception as e:
            logger.debug("bdev_get(%s) on peer %s failed: %s", bdev_name, peer.get_id(), e)
            return

        if not bdevs:
            # If the peer never had a topology link to this node, it never
            # created this bdev either. We can't distinguish "never had it"
            # from "had it and it's gone" just from a missing bdev, so abstain
            # -- callers that know the topology (lvs_peer_ids) are the right
            # place to assert "this peer SHOULD have seen it".
            logger.debug("Data-plane check: peer %s has no %s bdev; abstaining",
                         peer.get_id(), bdev_name)
            return

        # Bdev exists -> controller must exist too. Now check its state.
        try:
            ret = peer_rpc.bdev_nvme_controller_list(ctrl_name)
        except Exception as e:
            logger.debug("bdev_nvme_controller_list(%s) on peer %s failed: %s",
                         ctrl_name, peer.get_id(), e)
            return

        if not ret:
            logger.info("Data-plane check: peer %s has %s bdev but no controller -> disconnected",
                        peer.get_id(), bdev_name)
            votes[peer.get_id()] = True
            return

        paths = ret[0].get("ctrlrs") or []
        enabled = any((p.get("state") == "enabled") for p in paths)
        if enabled:
            logger.info("Data-plane check: peer %s sees %s controller enabled",
                        peer.get_id(), node_id)
            votes[peer.get_id()] = False
        else:
            states = [p.get("state") for p in paths] or ["no-paths"]
            logger.info("Data-plane check: peer %s reports %s controller state=%s -> disconnected",
                        peer.get_id(), node_id, states)
            votes[peer.get_id()] = True

    vote_threads = []
    for peer in online_peers:
        t = threading.Thread(target=_vote_one_peer, args=(peer,),
                             name=f"dp-vote-{peer.get_id()[:8]}")
        t.start()
        vote_threads.append(t)
    # Bounded join. An unbounded one made this the single biggest cost inside
    # a restart's port fence (7.95s of 12.2s on 2026-09-01) because one vote
    # thread was dialling a rebooting node. A thread still running when the
    # ceiling expires simply never records a vote, and a missing vote is an
    # abstain -- the same outcome as a peer that could not answer.
    deadline = time.time() + constants.DP_VOTE_JOIN_TIMEOUT_SEC
    for t in vote_threads:
        t.join(timeout=max(0.0, deadline - time.time()))
    slow = [t.name for t in vote_threads if t.is_alive()]
    if slow:
        logger.warning(
            "Data-plane vote for %s: %d peer(s) did not answer within %.1fs "
            "(%s); counting them as abstain",
            node_id, len(slow), constants.DP_VOTE_JOIN_TIMEOUT_SEC,
            ", ".join(slow))

    disconnected = sum(1 for v in votes.values() if v)
    total = len(votes)
    logger.info("Data-plane check for %s: %d/%d peers report disconnected", node_id, disconnected, total)
    return disconnected, total


def _check_data_plane_and_escalate(unreachable_node):
    """Escalate to offline if data plane is confirmed down."""
    node = db.get_storage_node_by_id(unreachable_node.get_id())
    if node.status == StorageNode.STATUS_RESTARTING:
        logger.debug("Node %s is restarting, skipping data-plane escalation", node.get_id())
        return

    disconnected, total = _count_data_plane_votes(node)
    if total > 0 and disconnected == total:
        logger.info("Data-plane check: all peers report %s JM disconnected, escalating to offline",
                    node.get_id())
        set_node_offline(node)
        return

    if total > 0:
        # Some peers still see the controller — don't escalate yet.
        return

    # No online peers available to vote. Cluster has lost so many nodes that
    # the peer-quorum check can't decide. Fall back to probing the node's
    # own SnodeAPI for SPDK liveness: if SPDK is confirmed gone, we have
    # enough signal to escalate to OFFLINE and unblock auto-restart. Without
    # this fallback, a node whose SPDK died during a multi-node outage stays
    # UNREACHABLE forever (and the cluster stays SUSPENDED with no recovery
    # path), because every peer is also non-online.
    try:
        snode_api = node.client(timeout=10, retry=1)
        is_up, _ = snode_api.spdk_process_is_up(node.rpc_port, node.cluster_id)
        if not is_up:
            logger.info(
                "Data-plane check: no peers to vote, but SnodeAPI confirms SPDK gone on %s; escalating to offline",
                node.get_id(),
            )
            set_node_offline(node)
    except Exception as e:
        logger.debug("Fallback SnodeAPI SPDK probe for %s failed: %s", node.get_id(), e)


def set_node_schedulable(node):
    node = db.get_storage_node_by_id(node.get_id())
    if node.status not in [StorageNode.STATUS_SCHEDULABLE, StorageNode.STATUS_IN_SHUTDOWN]:
        try:
            storage_node_ops.set_node_status(node.get_id(), StorageNode.STATUS_SCHEDULABLE)
            # initiate shutdown
            # initiate restart
            # tasks_controller.add_node_to_auto_restart(node)
            _set_node_devices_unavailable(node, "node schedulable")
            update_cluster_status(node.cluster_id)
        except Exception as e:
            logger.debug("Setting node to SCHEDULABLE state failed")
            logger.error(e)


def set_node_down(node):
    node = db.get_storage_node_by_id(node.get_id())
    if node.status not in [StorageNode.STATUS_DOWN, StorageNode.STATUS_SUSPENDED, StorageNode.STATUS_IN_SHUTDOWN]:
        storage_node_ops.set_node_status(node.get_id(), StorageNode.STATUS_DOWN)
        update_cluster_status(node.cluster_id)


def node_rpc_timeout_check_and_report(node):
    start_time = time.time()
    try:
        rpc_client = node.rpc_client(timeout=60, retry=5)
        ret = rpc_client.get_version()
        if ret:
            logger.debug(f"SPDK version: {ret['version']}")
            return True
    except Exception as e:
        logger.debug(e)
    # RPC timeout detected, send to cluster log
    storage_events.snode_rpc_timeout(node, int(time.time() - start_time))
    return False


#: Node id -> (cluster id, monotonic time) of its last failed port check, for
#: the correlation guard below. Cleared by a passing check.
_port_failed_at: dict = {}
_port_failed_lock = threading.Lock()
#: A failed port check counts toward the correlation for this long: a few node
#: check cycles.
PORT_FAILURE_CORRELATION_SEC = 30.0
_correlated_event_at: dict = {}


def _multi_attach_cluster(cluster_id) -> bool:
    try:
        return multi_attach.is_multi_attach(db.get_cluster_by_id(cluster_id))
    except Exception:                                       # noqa: BLE001
        return False


def _note_port_check(snode, result):
    with _port_failed_lock:
        if result is False:
            _port_failed_at[snode.get_id()] = (snode.cluster_id, time.monotonic())
        elif result is True:
            _port_failed_at.pop(snode.get_id(), None)


def _correlated_port_failure(cluster, snode) -> str:
    """Multi-attach clusters (only): why a failed port check of ``snode`` must
    not set it DOWN, or "". Nodes that pass every liveness probe and fail only
    the port check, more of them at once than the cluster tolerates, point at a
    device or data-path condition (one bad LUN fences every LVS of a 1+0
    cluster), not at the nodes: setting them DOWN breaks the node floor and
    suspends the cluster (2026-11-20 FTT2 bed). Same rule as the LUN
    watchdog's observer guard."""
    if not multi_attach.is_multi_attach(cluster):
        return ""
    now = time.monotonic()
    cid = cluster.get_id()
    with _port_failed_lock:
        failing = sorted(nid for nid, (c, t) in _port_failed_at.items()
                         if c == cid and now - t <= PORT_FAILURE_CORRELATION_SEC)
    ftt = max(1, int(getattr(cluster, "max_fault_tolerance", 1) or 1))
    if len(failing) <= ftt:
        return ""
    reason = (f"{len(failing)} nodes fail only their port check at once ({failing}), more "
              f"than the cluster tolerates ({ftt}): a data-path condition, not node failures")
    if now - _correlated_event_at.get(cid, 0) > 60:
        _correlated_event_at[cid] = now
        try:
            storage_events.snode_port_check_correlated(snode, reason)
        except Exception as e:                              # noqa: BLE001
            logger.warning("Correlated port-check event not sent: %s", e)
    return reason


def node_port_check_fun(snode):
    node_port_check = True
    if snode.lvstore_status == "ready":
        ports = [snode.nvmf_port]
        port_lvs_owner: dict = {}
        #: Ports that are checked and fed to the leak remediation but that
        #: must NOT contribute to this node's health verdict — see below.
        advisory_ports: set = set()
        if snode.lvstore_stack_secondary or snode.lvstore_stack_tertiary:
            for n in db.get_primary_storage_nodes_by_secondary_node_id(snode.get_id()):
                if n.lvstore_status != "ready":
                    continue
                # Advisory during failback: if the primary or the OTHER
                # follower (sec_1 / tertiary) for this lvstore is
                # online/restarting, the port on this node may be
                # intentionally blocked (recreate_lvstore and the port-allow
                # failback both block follower ports for the re-wiring
                # window), so a False here is not evidence that THIS node is
                # unhealthy. Both follower directions must be covered: a
                # restarting tertiary blocks the acting-leader secondary's
                # port just like a restarting secondary blocks the
                # tertiary's — checking only secondary_node_id flipped the
                # healthy secondary DOWN during a tertiary restart.
                #
                # The port is still CHECKED. It used to be dropped from the
                # list altogether, which silently disabled leak detection on
                # exactly the ports most likely to leak: k8s 2026-09-11
                # 13:46, worker-5 held a fence on 4442 (worker-3's LVS_16)
                # from 13:46:14. worker-3 flipped to in_restart at 13:47:05,
                # 4442 dropped out of the list, and worker-5 "recovered" to
                # online at 13:47:08 — not because the fence had lifted (it
                # ran to 13:47:28) but because nobody was looking any more.
                # The gate belongs on the verdict, not on the observation.
                advisory = False
                if n.status in [StorageNode.STATUS_ONLINE, StorageNode.STATUS_RESTARTING]:
                    advisory = True
                elif n.secondary_node_id and n.secondary_node_id != snode.get_id():
                    sec1 = db.get_storage_node_by_id(n.secondary_node_id)
                    if sec1 and sec1.status in [StorageNode.STATUS_ONLINE, StorageNode.STATUS_RESTARTING]:
                        advisory = True
                if not advisory and n.tertiary_node_id and n.tertiary_node_id != snode.get_id():
                    tert = db.get_storage_node_by_id(n.tertiary_node_id)
                    if tert and tert.status in [StorageNode.STATUS_ONLINE, StorageNode.STATUS_RESTARTING]:
                        advisory = True
                _p = n.get_lvol_subsys_port(n.lvstore)
                ports.append(_p)
                port_lvs_owner[_p] = n.get_id()
                if advisory:
                    advisory_ports.add(_p)
        own_port = None
        if not snode.is_secondary_node:
            _p = snode.get_lvol_subsys_port(snode.lvstore)
            ports.append(_p)
            port_lvs_owner[_p] = snode.get_id()
            own_port = _p

        # Multi-attach (1+0): a port SPDK reports blocked is its own fence
        # (failed IO queued, leadership change), and one bad device fences
        # every LVS of the cluster at once. The node's own port gets the
        # grace peer-owned ports have, so the leak remediation can act before
        # the block counts against the node (2026-11-20 FTT2 bed: three
        # healthy nodes set DOWN within 4 s of such a fence).
        own_port_grace = _multi_attach_cluster(snode.cluster_id)

        # Batched: one nvmf_get_blocked_ports fetch answers every port, so
        # carrying the advisory ports costs no extra RPC.
        try:
            port_results = health_controller.check_ports_on_node(snode, ports)
            if own_port is not None and port_results.get(own_port) is False and not own_port_grace:
                _reread_blocked_own_port(snode, own_port, port_results)
            for port, ret in port_results.items():
                if port in advisory_ports:
                    logger.info(
                        f"Check: node port {snode.mgmt_ip}, {port} ... {ret} "
                        f"(advisory: peer owns this LVS and may be fencing it)")
                    continue
                owner_id = port_lvs_owner.get(port)
                if ret is False and owner_id and (owner_id != snode.get_id() or own_port_grace):
                    held = _blocked_port_age(snode, port)
                    if held < PEER_PORT_FENCE_GRACE_SEC:
                        whose = "peer-owned" if owner_id != snode.get_id() else "own"
                        logger.info(
                            f"Check: node port {snode.mgmt_ip}, {port} ... {ret} "
                            f"({whose} LVS fenced {held:.0f}s, within the "
                            f"{PEER_PORT_FENCE_GRACE_SEC:.0f}s fence grace; not counted)")
                        continue
                logger.info(f"Check: node port {snode.mgmt_ip}, {port} ... {ret}")
                node_port_check &= ret
            _remediate_stale_port_blocks(db, snode, port_results, port_lvs_owner)
        except Exception as e:
            for port in ports:
                health_controller._log_port_check_failure(db, snode, port, e)

        # Data-NIC reachability via the node agent. _check_ping_from_node is
        # tri-state: True (up), False (agent ran ping, it failed / carrier down),
        # None (SnodeAPI ping_ip timed out -> inconclusive). A timeout must NOT
        # flip the node DOWN: ignore it and re-evaluate next cycle. Only a
        # definitive False with no NIC confirmed up is a real data-NIC failure.
        data_results = []
        for data_nic in snode.data_nics:
            if data_nic.ip4_address:
                data_ping_check = health_controller._check_ping_from_node(data_nic.listen_address, ifname=data_nic.if_name, node=snode)
                logger.info(f"Check: ping data nic {data_nic.ip4_address} ... {data_ping_check}")
                data_results.append(data_ping_check)

        if any(r is True for r in data_results):
            pass  # at least one data NIC confirmed reachable
        elif any(r is False for r in data_results):
            node_port_check = False  # node reports its data NIC down
        else:
            logger.info(
                f"Data-nic ping for {snode.mgmt_ip} inconclusive "
                f"(SnodeAPI ping_ip timed out); ignoring this cycle")

    return node_port_check


#: How long to wait before re-reading a node's own lvstore port that read
#: blocked. A fence nobody announced -- SPDK's own, on a writer conflict or a
#: leadership change -- can last well under a second, so one sample can land
#: inside it; a real fence is still there a second later. Must stay well
#: inside PORT_CHECK_JOIN_TIMEOUT_SEC.
PORT_BLOCK_CONFIRM_SEC = 1.0


def _reread_blocked_own_port(snode, own_port, port_results):
    """The node's own lvstore port read blocked: read it once more before the
    sample counts against the node.

    One blocked sample used to be enough for set_node_down, which broadcasts
    the DOWN to every distrib. A block the control plane makes on purpose is
    announced instead -- a replica rebuild sets the leader's lvstore_status to
    "in_creation" first, and check_node skips the leader for that window --
    but a fence nobody announced gets no such cover. A block that has cleared
    on the re-read is recorded as open, which also keeps the stale-fence
    remediation from aging it.
    """
    time.sleep(PORT_BLOCK_CONFIRM_SEC)
    again = health_controller.check_ports_on_node(snode, [own_port]).get(own_port)
    if again is True:
        logger.info(f"Check: node port {snode.mgmt_ip}, {own_port} ... blocked only "
                    f"momentarily (open {PORT_BLOCK_CONFIRM_SEC:.0f}s later); not a port-down")
        port_results[own_port] = True


# Bounded wait (s) for the parallel port/data-nic check to finish before we
# read its result. The probe started in parallel with the liveness checks, so
# by the time we collect it it has usually completed; if not, we treat it as
# inconclusive for this cycle rather than blocking node-status evaluation.
PORT_CHECK_JOIN_TIMEOUT_SEC = 5


def _spawn_port_check(snode):
    """Run node_port_check_fun in a background daemon thread so the LVS-port /
    data-nic probes — which matter ONLY for an otherwise-online node and can
    hang on a rebooting host's SnodeAPI — run in PARALLEL with the liveness
    checks instead of serializing after them. Returns (thread, holder); read
    holder['result'] after a bounded join (None = errored/never-finished)."""
    holder = {"result": None}

    def _run():
        try:
            holder["result"] = node_port_check_fun(snode)
        except Exception as e:
            logger.debug(f"Port check thread failed for {snode.get_id()}: {e}")

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    return t, holder


class State:
    counter = 0
def increment():
    State.counter = 1
def decrement():
    State.counter = 0
def value():
    return State.counter

#: How long a node's RPC interface may stay unreachable -- while SNodeAPI
#: answers and the SPDK process is still running -- before the monitor aborts
#: SPDK so auto-restart can rebuild it.
#:
#: This exists because a hung RPC channel is invisible to every other recovery
#: path. On 2026-09-01 13:22 node 22f365ef handled its last RPC
#: (bdev_distrib_status_events_update -> api_bdev_distrib_status_events_notify)
#: and never completed it: the target JM lived on 172.31.98.212, which the
#: soak had just shut down, and the notify blocked on that peer with no
#: timeout. SPDK's JSON-RPC server reads one request at a time per connection,
#: so the whole channel wedged -- 0 successful RPCs for 15 minutes while every
#: poller kept running normally. Nothing escalated until 13:37, when the socket
#: finally went from hanging to refusing and HealthCheck saw a connection
#: error. A restart fixed it in ~70s.
#:
#: 60s is comfortably longer than a legitimately slow RPC (the proxy's own
#: socket timeout is ~2s) and far shorter than the 900s a test waits for paths
#: to heal.
RPC_HANG_ABORT_SEC = 60

#: node_id -> monotonic time of the first consecutive RPC failure. Per node on
#: purpose: the older `State.counter` guard below is a single process-global
#: int shared by every node's monitor thread, so a healthy node's decrement()
#: clears a broken node's increment() and the ":FAILED" escalation is never
#: reached (32 x ":TIMEOUT", 0 x ":FAILED" in the incident above).
_rpc_hang_since: dict[str, float] = {}
_rpc_hang_lock = threading.Lock()


def _note_rpc_ok(node_id):
    """Forget any recorded hang -- the node answered."""
    with _rpc_hang_lock:
        _rpc_hang_since.pop(node_id, None)


def _rpc_hang_seconds(node_id):
    """Seconds this node's RPC has been failing without interruption."""
    with _rpc_hang_lock:
        now = time.monotonic()
        return now - _rpc_hang_since.setdefault(node_id, now)


#: A client LVS port that SPDK fenced and nobody lifted. Keyed by
#: (node_id, port) -> monotonic time first seen blocked.
_blocked_port_since: dict = {}

#: How long a port must stay blocked on an ONLINE node before the monitor
#: treats it as a leak. Long enough that a legitimate in-flight fence (the
#: restart flow holds one for well under a second, and SPDK's own conflict
#: fence is expected to be resolved by the control plane) is never touched,
#: far short of the client's ctrl_loss_tmo (30 x 2s = 60s) after which the
#: kernel deletes the controller and the namespace starts failing IO.
#:
#: 25s was too close to that 60s budget to survive a missed observation: the
#: monitor polls at ~6s, so detection at 25s plus one unblock RPC left about
#: five ticks of margin in theory and ONE in practice, because the node has
#: to be seen ONLINE on the same tick that crosses the threshold. 12s keeps
#: a whole missed poll cycle inside the budget and is still ~20x longer than
#: any legitimate fence the restart flow holds. The restart-owns-LVS gate,
#: not this timeout, is what keeps the remediation off deliberate fences.
STALE_PORT_BLOCK_SEC = 12.0

#: How long a PEER-owned LVS port may read blocked on a follower before the
#: block counts against the follower's own health verdict.
#:
#: A follower fences the client port of the lvstore it is taking over -- that
#: is the takeover, not a fault. The advisory in node_port_check_fun covers it
#: only while the owner or another follower is ONLINE/RESTARTING, so when the
#: owner had just gone UNREACHABLE (the exact moment a takeover runs) one
#: sample of the fresh fence flipped the healthy follower DOWN. Docker lab
#: 2026-11-09 08:59 (SFAM-2851): vm203 was cut, vm204 fenced LVS_2's 4430 at
#: 08:59:01.79 as it took over, the monitor sampled 4430 at 08:59:05.42 with
#: ping, API, SPDK and RPC all passing, set vm204 DOWN at 08:59:07 and left
#: LVS_2's 23 volumes with no path at all. The fence was gone by 08:59:19.
#:
#: Peer statuses are not enumerated again here; age is. A takeover fence is
#: short-lived, a leaked one is not. Twice STALE_PORT_BLOCK_SEC gives the leak
#: remediation at least one chance to lift the fence (plus a missed poll)
#: before the block is allowed to count against the node.
PEER_PORT_FENCE_GRACE_SEC = 2 * STALE_PORT_BLOCK_SEC


def _blocked_port_age(snode, port):
    """Seconds ``port`` has read blocked on ``snode``; starts the clock on the
    first observation. Shares _blocked_port_since with the leak remediation,
    which clears the entry once the port reads open again."""
    now = time.monotonic()
    return now - _blocked_port_since.setdefault((snode.get_id(), port), now)

#: Node statuses in which a stale fence may be lifted.
#:
#: ONLINE alone was a deadlock, and a self-inflicted one: it excluded exactly
#: the case this remediation exists for. When SPDK fences a node's OWN lvstore
#: port, that port is not advisory, so node_port_check_fun returns False on the
#: very next tick and set_node_down flips the node DOWN -- at t+6s, half the
#: 12s the fence needs to age into "stale". The node is therefore never ONLINE
#: on the tick that crosses the threshold, the `continue` here skips it on
#: every pass thereafter, and the DOWN->ONLINE clear at the end of the node
#: check cannot fire because it needs the port check to pass. Each side waits
#: for the other for ever.
#:
#: Live on k8s 2026-09-15: an lvol-migration subtask on 2f59f60f hit a device
#: belonging to the node being removed, the failed IO demoted LVS_16 and fenced
#: ports 4442/4443 at 17:23:58, the node went DOWN at 17:24:05, and it was
#: still fenced 70+ minutes later with SPDK up, the pod at 0 restarts and every
#: other probe passing. The peer b30f8f0c was rescued by this very function at
#: 17:24:28 -- its copy of 4442 is advisory, so it stayed ONLINE long enough to
#: qualify. Only the owner, the node that actually needed it, could not.
#:
#: DOWN is safe to admit here because reaching this loop at all means
#: check_ports_on_node just answered over JSON-RPC, so SPDK is alive and the
#: unblock RPC has somewhere to land; and because DOWN is precisely the status
#: set_node_down assigns when every liveness probe passed and only the port
#: check failed. For a DOWN node, as for an ONLINE one, three conditions
#: protect deliberate port blocks from this remediation: no restart task owns
#: the LVS; the hublvol is healthy and connected, or not required (the
#: passive triplet, whose paths the ANA fence closes); and the block has been
#: seen for at least 12 s.
_REMEDIABLE_FENCE_STATUSES = (
    StorageNode.STATUS_ONLINE,
    StorageNode.STATUS_DOWN,
)


def _remediate_stale_port_blocks(db, snode, port_results, port_lvs_owner):
    """Lift a client port that SPDK fenced and nothing ever released.

    SPDK blocks lvs->subsystem_port on a writer conflict, on a leadership
    change and when failed IO is queued (lvol.c: spdk_lvs_unfreeze_on_conflict,
    spdk_lvs_change_leader_state, spdk_lvs_queued_failed_IO). That block is
    correct and deliberate -- it is what prevents split-brain writes. But the
    10s poller registered alongside it only releases lvs->hublvol_port; nothing
    in-process ever releases the subsystem port. The release is the control
    plane's job, and until now the control plane had detection without
    remediation.

    k8s 2026-09-05 08:57 (1fb83b67, LVS_13). worker-4 was never part of the
    outage and was the surviving path for four volumes. It fenced port 4436 at
    08:57:39 after a writer conflict. This monitor logged
    "Check: node port 10.0.0.14, 4436 ... False" 78 times over 8m37s and did
    nothing; tasks-runner-port-allow was idle for the whole hour. The fence
    outlived the clients' ctrl_loss_tmo (60s), the kernel deleted every
    controller, the namespace flipped from "no usable path - requeuing" to
    "no available path - failing I/O", and four volumes took EIO. It was
    finally cleared incidentally by an unrelated restart at 09:06:16.

    Preconditions, all required:
      * the node is ONLINE or DOWN -- see _REMEDIABLE_FENCE_STATUSES. DOWN is
        usually a consequence of the fence rather than an independent fault,
        and excluding it deadlocked this remediation against the node check;
      * no restart task owns that LVS -- the restart flow is the legitimate
        author of port blocks during its phases and must not be raced;
      * the block has persisted past STALE_PORT_BLOCK_SEC;
      * and the node's hublvol for that LVS is healthy and connected, or not
        expected (the passive triplet, whose paths the ANA fence closes).

    That last one is not optional. Unblocking a peer that still has no
    redirect just re-opens the path to a node that will promote itself on the
    next write and fence itself again -- the same loop, with client IO let
    back in each time round. A member of the LVS's passive triplet (the LVS is
    led from the other site) holds no hublvol by design. Both hublvol checks
    return success for it without sending a hublvol RPC. No client IO reaches
    it, because the ANA fence publishes its paths inaccessible; this is also
    what keeps the passive triplet leaderless.
    """
    for port, ok in port_results.items():
        key = (snode.get_id(), port)
        if ok:
            _blocked_port_since.pop(key, None)
            continue
        first_seen = _blocked_port_since.setdefault(key, time.monotonic())
        held = time.monotonic() - first_seen
        if held < STALE_PORT_BLOCK_SEC:
            continue
        if snode.status not in _REMEDIABLE_FENCE_STATUSES:
            continue

        owner_id = port_lvs_owner.get(port)
        if not owner_id:
            continue
        try:
            owner = db.get_storage_node_by_id(owner_id)
        except Exception:
            continue

        if health_controller._restart_owns_lvs(owner, db):
            logger.info(
                "Port %s on %s blocked %.0fs but a restart owns %s; leaving it",
                port, snode.get_id(), held, owner.lvstore)
            continue

        # Hublvol gate: only lift the fence once this node can actually
        # redirect, or needs no redirect (the passive triplet, whose paths
        # the ANA fence closes). See the docstring -- unblocking without a
        # redirect reopens the loop.
        try:
            if owner_id == snode.get_id():
                hub_ok = health_controller._check_node_hublvol(snode)
            else:
                hub_ok = health_controller._check_sec_node_hublvol(
                    snode, auto_fix=False, primary_node_id=owner_id,
                    repair_paths=False)
        except Exception as e:
            logger.warning(
                "Port %s on %s blocked %.0fs; hublvol health check raised "
                "(%s), not unblocking", port, snode.get_id(), held, e)
            continue
        if not hub_ok:
            logger.warning(
                "Port %s on %s blocked %.0fs for %s, but its hublvol is not "
                "healthy -- NOT unblocking; a peer with no redirect would "
                "promote itself and fence again",
                port, snode.get_id(), held, owner.lvstore)
            continue

        # Two-node arbitration only (campaign c5, 07): during fence_both this
        # lifted each node's own client port at +17-21 s while the LVS was
        # still HA-fenced. That block belongs to the fence; the arbiter's
        # unfence (spdk_lvs_ha_unfence) lifts it. Regular clusters return ""
        # without a status call (remembered cluster flag).
        keep = storage_node_ops._two_node_peer_port_must_stay_blocked(
            snode, owner.jm_vuid, db, rebuild_too=False)
        if keep:
            logger.warning(
                "Port %s on %s blocked %.0fs for %s, left blocked: %s",
                port, snode.get_id(), held, owner.lvstore, keep)
            continue

        # Release budget (models/fence_release.py): a fence on an lvstore
        # whose paths this control plane has already reopened
        # FENCE_RELEASE_BUDGET times inside the window is not a leak, it is
        # SPDK re-fencing on every IO because that IO cannot be served
        # anywhere -- an unreadable stripe. Reopening the port just lets the
        # client's next retry move the leadership and the fence to a peer
        # (prod 2026-11-01: 60 leadership switches in nine minutes, and the
        # churn drove a peer's SPDK into a self-abort). Leave it fenced. The
        # lvstore's preferred path is exempt, so one route in always stays.
        if port_release_budget.exhausted(db, snode, port):
            port_release_budget.refuse(db, snode, port, owner.lvstore, held)
            continue

        logger.error(
            "Port %s on %s has been blocked %.0fs on a %s node with a "
            "hublvol that is healthy or not required and no restart owning %s -- "
            "SPDK fenced it and nothing released it. Unblocking.",
            port, snode.get_id(), held, snode.status, owner.lvstore)
        try:
            snode.rpc_client(timeout=5, retry=1).nvmf_port_unblock(port)
            _blocked_port_since.pop(key, None)
            port_release_budget.record_release(db, snode, port)
        except Exception as e:
            logger.error("Failed to unblock stale port %s on %s: %s",
                         port, snode.get_id(), e)


#: node_id -> the ``online_since`` stamp we last verified nvme options for.
#: online_since is re-stamped on every ->ONLINE transition, so this
#: re-verifies exactly once per online episode (i.e. once per SPDK restart)
#: rather than on every monitor tick.
_nvme_opts_verified: dict = {}


def _verify_nvme_options_once(snode):
    node_id = snode.get_id()
    marker = getattr(snode, "online_since", None)
    if _nvme_opts_verified.get(node_id) == marker:
        return
    try:
        ok, _drift = storage_node_ops.ensure_nvme_options(
            snode, context="monitor node check")
    except Exception as e:
        logger.warning("nvme options check on %s raised: %s", node_id[:8], e)
        return
    if ok:
        # Only remember a clean result. A drifted node is re-reported every
        # episode until it is restarted, which is the intent: a node with no
        # command timeout must not go quiet.
        _nvme_opts_verified[node_id] = marker


def _abort_hung_spdk(snode, hung_for):
    """Kill SPDK on a node whose RPC hung while the process is still alive.

    Deliberately a kill rather than a graceful shutdown: a graceful stop is
    itself driven over the RPC channel that is wedged, so it would hang too.
    The node is flipped OFFLINE afterwards, which is what arms the existing
    auto-restart.
    """
    node_id = snode.get_id()
    logger.error(
        "Node %s RPC unreachable for %.0fs while SNodeAPI answers and SPDK is "
        "running -- aborting SPDK so auto-restart can rebuild it",
        node_id, hung_for)
    # Capture WHY before destroying the evidence. A wedged RPC channel on a
    # live process leaves nothing in the logs -- the pollers keep printing
    # normally -- so without this the kill recovers the node and the cause is
    # lost, which is exactly what happened on 2026-09-01. utime frozen across
    # the samples means the thread is blocked; utime advancing means it is
    # running but never returns to the RPC poller. Best-effort: a failed
    # capture must never delay the abort.
    try:
        state = snode.client(timeout=20, retry=1).spdk_thread_state(snode.rpc_port)
        logger.error("Hung SPDK thread state for %s: %s", node_id, state)
    except Exception as e:
        logger.warning("Could not capture thread state for %s before abort: %s",
                       node_id, e)

    try:
        snode_api = snode.client(timeout=20, retry=1)
        snode_api.spdk_process_kill(snode.rpc_port, snode.cluster_id)
    except Exception as e:
        logger.error("Failed to abort hung SPDK on %s: %s", node_id, e)
        return False
    _note_rpc_ok(node_id)   # the hang is resolved; do not abort again next tick
    try:
        set_node_offline(snode)
    except Exception as e:
        logger.error("Aborted SPDK on %s but could not flip it OFFLINE: %s",
                     node_id, e)
    return True


#: An agent (SnodeAPI) that does not answer while SPDK does is reported, not
#: acted on: after this long the per-cycle event is raised at error level so
#: a dead agent is not lost among warnings, but the node stays as it is (its
#: restart / recovery flows fail on their own with the agent's error).
AGENT_DOWN_GRACE_SEC = 300
_agent_down_first_seen: dict = {}


def _note_agent_alive(snode):
    if _agent_down_first_seen.pop(snode.get_id(), None) is not None:
        logger.info("Node %s: agent answering again", snode.get_id())


def _agent_down_but_spdk_alive(snode) -> bool:
    """Whether a node whose agent does not answer keeps its status.

    The agent (SnodeAPI, its own container) and the data plane (SPDK, reached
    through the node's RPC proxy) fail independently. Outage 18 (2026-11-27
    02:36:21): vm203's s-node-api was OOM-killed, the monitor flipped the node
    UNREACHABLE and told every distrib so, and vm203's devices -- whose SPDK
    kept serving, 0/2 peers reported it disconnected -- left the read path
    23 s before another node's column was lost to a stale record. A 1+1
    stripe with no readable column is an EIO on the client.

    True when SPDK answers an RPC through the proxy AND no quorum of online
    peers reports the node's JM controller disconnected: the node keeps its
    status, an event records the agent outage. False (flip UNREACHABLE as
    before) when SPDK does not answer, or when every voting peer says the
    data path is gone -- the agent then is not the only thing down.
    """
    node_id = snode.get_id()
    rpc_ok, _ = health_controller.check_node_rpc(snode, timeout=5, retry=0)
    if not rpc_ok:
        _agent_down_first_seen.pop(node_id, None)
        return False
    try:
        disconnected, total = _count_data_plane_votes(snode)
    except Exception as e:                                  # noqa: BLE001
        logger.debug("Data-plane vote for %s failed: %s", node_id, e)
        disconnected, total = 0, 0
    if total > 0 and disconnected == total:
        logger.info("Node %s: agent down and %d/%d peers report its data path gone",
                    node_id, disconnected, total)
        _agent_down_first_seen.pop(node_id, None)
        return False
    now = time.time()
    first_seen = _agent_down_first_seen.get(node_id)
    if first_seen is None:
        _agent_down_first_seen[node_id] = first_seen = now
    down_for = now - first_seen
    logger.warning("Node %s: agent not answering for %.0fs, SPDK alive (RPC ok, %d/%d peers "
                   "report disconnected); keeping status %s",
                   node_id, down_for, disconnected, total, snode.status)
    if first_seen == now or down_for >= AGENT_DOWN_GRACE_SEC:
        try:
            storage_events.snode_agent_down(snode, down_for)
        except Exception as e:                              # noqa: BLE001
            logger.debug("agent-down event for %s not logged: %s", node_id, e)
    return True


def _spdk_is_dead(snode):
    """True if the node's SPDK is confirmed NOT running (or the node API can't
    be reached, which for our purposes means it isn't serving)."""
    try:
        snode_api = snode.client(timeout=20, retry=1)
        is_up, _ = snode_api.spdk_process_is_up(snode.rpc_port, snode.cluster_id)
        return not is_up
    except Exception as e:
        logger.debug("spdk_process_is_up probe failed for %s: %s", snode.get_id(), e)
        return True


# Leaked-"in_creation" backstop: lvstore_status == "in_creation" suppresses
# ALL monitor checks of a node. Legitimate windows are owned by a restart task
# or a manual `sn restart` and last minutes; anything older with no active
# restart task is a leak (a failed replica-rebuild phase that never restored
# the peer's marker) and must be reclaimed or the node is never monitored
# again.
LVSTORE_IN_CREATION_STALE_SEC = 600

#: How long the monitor will keep deferring to an "active" restart task before
#: it stops trusting it and resumes its own liveness handling.
#:
#: The deferral below assumed a restart task always terminates (max_retry +
#: transient-reset). Incident 2026-08-17 22:03 broke that assumption: a restart
#: wedged *inside a single execution* — an unbounded JM-replication wait against
#: a peer that had just been rebooted — so it never completed an attempt, never
#: consumed a retry and never finished. The peer's own restart was in turn
#: deferred by the one-restart-at-a-time rule, and this monitor stood down for
#: 50 minutes, so the peer's SPDK was never brought back: a three-way deadlock.
#: Comfortably longer than a healthy restart (measured 2-6 min on a 6-node
#: multipath cluster) so a legitimate restart is never fought (the 2026-06-24
#: monitor-vs-restart churn), but bounded so a wedged one cannot freeze
#: recovery for good.
RESTART_TASK_DEFER_MAX_SEC = 1200

# node_id -> monotonic-ish first time this monitor saw the marker set.
_lvstore_in_creation_first_seen: dict = {}

# node_id -> first time we deferred to that node's active restart task.
_restart_task_defer_first_seen: dict = {}


#: How often the monitor re-publishes a pod-network node's Service ports: a safety net
#: for a publish that failed where the ports changed, not the main path.
PORT_PUBLISH_INTERVAL_SEC = 60


def check_node(snode):
    snode = db.get_storage_node_by_id(snode.get_id())
    if snode.status == StorageNode.STATUS_ONLINE:
        storage_network.publish_ports(snode, at_most_every=PORT_PUBLISH_INTERVAL_SEC)
        _reintegrate_fenced_luns(snode)
        _ensure_warm_standbys(snode)

    # Self-heal a node stranded in IN_SHUTDOWN. A completed shutdown flips the
    # node to OFFLINE; if it is still IN_SHUTDOWN well past the grace window the
    # shutdown crashed or its offline flip was lost (incident 2026-06-18: a
    # concurrent full-object write reverted offline->in_shutdown, after which the
    # monitor skipped the node forever and both re-shutdown and the peer's
    # concurrent shutdown were rejected — a permanent deadlock). Reconcile to
    # OFFLINE once SPDK is confirmed dead so the node is restartable again.
    # auto_restart_disabled (set at shutdown) stays set, so this does NOT trigger
    # an unwanted auto-restart of an intentionally-stopped node.
    if snode.status in (StorageNode.STATUS_OFFLINE, StorageNode.STATUS_IN_SHUTDOWN):
        # Multi-attach: a stopped node must not stay the serving node of a LUN.
        try:
            _take_over_luns_of_stopped_node(snode)
        except Exception as e:                              # noqa: BLE001
            logger.error("LUN backstop for %s node %s failed: %s",
                         snode.status, snode.get_id(), e)

    if snode.status == StorageNode.STATUS_IN_SHUTDOWN:
        if _in_shutdown_longer_than(snode, IN_SHUTDOWN_RECONCILE_GRACE_SEC) and _spdk_is_dead(snode):
            logger.warning(
                "Node %s stuck in in_shutdown for >%ss with SPDK down; "
                "reconciling to OFFLINE",
                snode.get_id(), IN_SHUTDOWN_RECONCILE_GRACE_SEC)
            storage_node_ops.set_node_status(
                snode.get_id(), StorageNode.STATUS_OFFLINE, caused_by="monitor_reconcile")
        else:
            logger.info(f"Node status is: {snode.status}, skipping")
        return False

    # A node in a removal state past the shutdown has no SPDK, exactly like an
    # OFFLINE one, but it never comes back through OFFLINE: the drain stamps
    # MIGRATING_DEVICES over it and the OFFLINE branch below never sees it
    # again. Its volumes still have to be served by the first secondary until
    # the drain has migrated them, so the failover is owed here as well.
    # Normally the shutdown itself issued it; the one-shot marker keeps this
    # from re-flipping every cycle, and it is only set by a promotion that
    # ran. 2026-10-14 run 63: the secondary's SPDK aborted during the
    # primary's removal shutdown, the shutdown-time promotion went nowhere,
    # and the primary moved OFFLINE -> PENDING_REMOVAL -> MIGRATING_DEVICES
    # before the secondary was back; the drain then re-created and
    # auto-cancelled migrations for 25 minutes because nothing served the
    # volumes, until the failover was triggered by hand.
    if snode.status in StorageNode.REMOVAL_SHUT_DOWN_STATUSES:
        try:
            if _ana_failover_once(snode):
                logger.info("ANA failover applied for node %s in removal (%s)",
                            snode.get_id(), snode.status)
        except Exception as e:
            logger.error("ANA failover for node %s in removal failed: %s", snode.get_id(), e)
        logger.info(f"Node status is: {snode.status}, skipping")
        return False

    # A crashed node is restarted automatically: it is OFFLINE for seconds and
    # IN_RESTART after that, and the restart task makes this monitor skip the
    # node altogether (both below). Its lvstores without client IO still need
    # a leader while its SPDK is down; _take_over_leaderless_lvstores runs
    # only for those whose restart handoff cannot have begun.
    if snode.status in (StorageNode.STATUS_OFFLINE, StorageNode.STATUS_RESTARTING):
        try:
            if tasks_controller.get_active_node_restart_task(snode.cluster_id, snode.get_id()):
                _take_over_leaderless_lvstores(snode)
        except Exception as e:                              # noqa: BLE001
            logger.error("Leaderless takeover for restarting node %s failed: %s",
                         snode.get_id(), e)

    if snode.status not in [StorageNode.STATUS_ONLINE, StorageNode.STATUS_UNREACHABLE,
                            StorageNode.STATUS_SCHEDULABLE, StorageNode.STATUS_DOWN,
                            StorageNode.STATUS_OFFLINE]:
        logger.info(f"Node status is: {snode.status}, skipping")
        return False

    if snode.status == StorageNode.STATUS_ONLINE and snode.lvstore_status == "in_creation":
        # Bounded skip. "in_creation" is a restart-window marker owned by a
        # (possibly remote) restart flow; while it is set the monitor runs no
        # checks at all, so a leaked marker turns into a permanent monitoring
        # blackout: the node stays 'online/health True' even with SPDK dead
        # (incident 2026-07-07 13:52 — peer d277d436 segfaulted inside the
        # window of a failed replica-rebuild, marker never restored, node
        # zombie-online for 1.5h while every dependent restart kept failing
        # against it). Skip only while a restart task owns the node or the
        # marker is younger than the grace window; past that, reclaim it and
        # resume checking.
        node_id = snode.get_id()
        first_seen = _lvstore_in_creation_first_seen.setdefault(node_id, time.time())
        owned = None
        try:
            owned = tasks_controller.get_active_node_restart_task(
                snode.cluster_id, node_id)
        except Exception as e:
            logger.debug("Restart-task lookup for %s failed: %s", node_id, e)
        if owned or (time.time() - first_seen) < LVSTORE_IN_CREATION_STALE_SEC:
            logger.info(f"Node lvstore is in creation: {snode.get_id()}, skipping")
            return False
        logger.error(
            "Node %s lvstore_status has been 'in_creation' for >%ss with no "
            "active restart task — reclaiming to 'ready' and resuming checks "
            "(leaked restart-window marker)",
            node_id, LVSTORE_IN_CREATION_STALE_SEC)
        _lvstore_in_creation_first_seen.pop(node_id, None)
        fresh = db.get_storage_node_by_id(node_id)
        if fresh.lvstore_status == "in_creation":
            fresh.lvstore_status = "ready"
            fresh.write_to_db()
            snode = fresh
    else:
        _lvstore_in_creation_first_seen.pop(snode.get_id(), None)

    # A restart task already owns this node's full lifecycle (shutdown ->
    # IN_RESTART -> recreate_lvstore -> ONLINE). The monitor must not run its
    # own liveness probes against a node in that window: while the restart
    # impl brings SPDK back up (notably during recreate_lvstore) the JSON-RPC
    # unix socket has not begun accept()ing yet, so spdk_process_is_up /
    # check_node_rpc transiently fail and the monitor would flip the node
    # OFFLINE and queue a SECOND restart that fights the one already in flight
    # (incident 2026-06-24: device-25 JC abort, then ~90s of monitor-vs-restart
    # kill/restart churn). Defer until the task reaches DONE/canceled; the
    # restart runner owns recovery and has its own max_retry + transient-reset.
    #
    # That is true only for a task that keeps making attempts. A task wedged
    # inside one execution never consumes a retry, so the deferral is bounded
    # by RESTART_TASK_DEFER_MAX_SEC — see that constant for the 2026-08-17
    # deadlock this guards against.
    if tasks_controller.get_active_node_restart_task(snode.cluster_id, snode.get_id()):
        deferred_since = _restart_task_defer_first_seen.setdefault(
            snode.get_id(), time.time())
        deferred_for = time.time() - deferred_since
        if deferred_for < RESTART_TASK_DEFER_MAX_SEC:
            logger.info(
                "Node %s has an active restart task; monitor deferring liveness "
                "checks until it completes (%.0fs so far)",
                snode.get_id(), deferred_for)
            return True
        logger.error(
            "Node %s has had an active restart task for %.0fs (> %ds) — the "
            "task is not progressing. Resuming monitor liveness handling so a "
            "wedged restart cannot block this node's recovery indefinitely.",
            snode.get_id(), deferred_for, RESTART_TASK_DEFER_MAX_SEC)
    else:
        _restart_task_defer_first_seen.pop(snode.get_id(), None)

    logger.info(f"Checking node {snode.hostname}")

    # If the node is offline, ensure ANA failover was processed.
    # Another service may have set the node offline without triggering it.
    # Note: do NOT add auto-restart here — the node may have been
    # intentionally shut down via sbctl.  Auto-restart is only added by
    # set_node_offline() when the monitor itself detects a failure.
    if snode.status == StorageNode.STATUS_OFFLINE:
        # One-shot per offline episode. This branch exists because another
        # service may have set the node offline without triggering the
        # failover, so it must stay — but re-issuing it on every cycle turns
        # a one-time promotion into a sustained pause storm on the peer
        # (incident 2026-08-09: 2789 set_ana_state calls over 16 minutes).
        try:
            if _ana_failover_once(snode):
                logger.info("ANA failover applied for offline node %s "
                            "(not previously triggered)", snode.get_id())
        except Exception as e:
            logger.error("ANA failover for offline node %s failed: %s", snode.get_id(), e)
        try:
            _take_over_leaderless_lvstores(snode)
        except Exception as e:                              # noqa: BLE001
            logger.error("Leaderless takeover for offline node %s failed: %s", snode.get_id(), e)
        return True

    # Any non-OFFLINE observation ends the episode: re-arm so a future
    # offline transition triggers the promotion again.
    _ana_failover_rearm(snode.get_id())

    # 1- check node ping
    ping_check = health_controller._check_node_ping(snode.mgmt_ip)
    logger.info(f"Check: ping mgmt ip {snode.mgmt_ip} ... {ping_check}")
    if not ping_check:
        logger.info(f"Check: ping mgmt ip {snode.mgmt_ip} ... {ping_check}: FAILED")
        set_node_unreachable(snode)
        return False

    # Kick off the LVS-port / data-nic check NOW so it runs in parallel with
    # the liveness checks below (its result is only consumed at the end, and
    # only matters for an otherwise-online node). If a liveness check fails
    # first we return early and this daemon thread is simply abandoned.
    port_check_thread, port_check_holder = _spawn_port_check(snode)

    # 2- check node API
    agent_alive = False
    try:
        # Liveness probe: short timeout, no connect retries — a host that is
        # rebooting stops accepting connections, and retrying with backoff only
        # delays flipping it not-online (incident 2026-06-25: ~21s of detection
        # latency on a host_reboot came from stacked SnodeAPI retries/timeouts).
        snode_api = snode.client(timeout=5, retry=1, connect_retry=0)
        ret, _ = snode_api.is_live()
        logger.info(f"Check: node API {snode.mgmt_ip}:5000 ... {ret}")
        agent_alive = bool(ret)
    except Exception as e:
        logger.debug(e)
    if agent_alive:
        _note_agent_alive(snode)
    elif not _agent_down_but_spdk_alive(snode):
        logger.info("Check: node API failed, setting node unreachable")
        set_node_unreachable(snode)
        return False
    # else: the agent is not the data plane. Step 3 is asked through the
    # agent and is skipped; SPDK is still checked directly in step 4.

    # 3- check spdk process through node API
    if agent_alive:
        try:
            snode_api = snode.client(timeout=10, retry=1, connect_retry=0)
            is_up, _ = snode_api.spdk_process_is_up(snode.rpc_port, snode.cluster_id)
            logger.info(f"Check: spdk process {snode.mgmt_ip}:5000 ... {bool(is_up)}")
            if not is_up:
                logger.info("Check: node API failed, setting node offline")
                set_node_offline(snode)
                return False
        except Exception as e:
            # The agent could not say whether SPDK runs (it could not ask the
            # Kubernetes API, or the request failed). The node keeps its
            # status: only an answer of "not running" sets it offline.
            logger.warning("Check: spdk process %s:5000 ... unknown (%s); node status unchanged",
                           snode.mgmt_ip, e)
            return False

    # 4- check node rpc interface
    node_rpc_check, node_rpc_check_1 = health_controller.check_node_rpc(snode, timeout=20, retry=1)
    logger.info(f"Check: node RPC {snode.rpc_host}:{snode.rpc_port} ... {node_rpc_check}")

    #if RPC times out, we dont know if its due to node becoming unavailable or spdk hanging
    #so we try it twice. If all other checks pass again, but only this one fails: it's the spdk process
    if not node_rpc_check:
        logger.info(f"Check: node RPC {snode.rpc_host}:{snode.rpc_port} ... {node_rpc_check}:TIMEOUT")
        # A hung RPC channel on a live SPDK recovers by nothing else: the
        # process is up, SNodeAPI answers, ping passes, so every other check
        # says healthy. Abort it once the hang outlives RPC_HANG_ABORT_SEC.
        hung_for = _rpc_hang_seconds(snode.get_id())
        if hung_for >= RPC_HANG_ABORT_SEC and not _spdk_is_dead(snode):
            _abort_hung_spdk(snode, hung_for)
            return False
        if value()==0:
           increment()
           return False
    else:
        _note_rpc_ok(snode.get_id())
        # SPDK's global nvme options can only be set before the first
        # controller attach (spdk_bdev_nvme_set_opts returns -EPERM after
        # that), so an SPDK that came up without the control plane's init
        # sequence keeps compiled-in defaults for its entire lifetime --
        # including timeout_us=0, i.e. no command timeout armed at all.
        # Checked once per online episode: one RPC per restart, not per tick.
        _verify_nvme_options_once(snode)

    decrement()
    if not node_rpc_check or not node_rpc_check_1:
        logger.info(f"Check: node RPC {snode.rpc_host}:{snode.rpc_port} ... {node_rpc_check}:FAILED")
        set_node_schedulable(snode)
        return False

    #if not node_rpc_check and snode.get_id() not in node_rpc_timeout_threads:
    #    t = threading.Thread(target=node_rpc_timeout_check_and_report, args=(snode,))
    #    t.start()
    #    node_rpc_timeout_threads[snode.get_id()] = t

    # Collect the port/data-nic check that ran in parallel with the liveness
    # checks. Bounded wait: if it hasn't finished (e.g. a slow/hung SnodeAPI on
    # a rebooting host) treat it as inconclusive and let the next cycle decide,
    # rather than pinning this node's cycle. Only a definitive False escalates.
    port_check_thread.join(PORT_CHECK_JOIN_TIMEOUT_SEC)
    if port_check_thread.is_alive():
        logger.info(
            f"Check: port/data-nic for {snode.mgmt_ip} inconclusive "
            f"(still running after {PORT_CHECK_JOIN_TIMEOUT_SEC}s); "
            f"deferring port-down decision to next cycle")
        node_port_check = None
    else:
        node_port_check = port_check_holder["result"]

    _note_port_check(snode, node_port_check)
    if node_port_check is False:
        cluster = db.get_cluster_by_id(snode.cluster_id)
        if cluster.status in [Cluster.STATUS_ACTIVE, Cluster.STATUS_DEGRADED, Cluster.STATUS_READONLY]:
            held = _correlated_port_failure(cluster, snode)
            if held:
                logger.error("Port check failed on %s, node not set down: %s", snode.get_id(), held)
                return True
            logger.error("Port check failed")
            set_node_down(snode)
            return True

    # Health checks pass. No auto-restart from this tail: the legitimate
    # auto-restart triggers (OFFLINE, SCHEDULABLE) are paired at the call
    # site that flips the status (set_node_offline, set_node_schedulable).
    #
    # UNREACHABLE / DOWN → ONLINE: a node in either of these states that
    # now passes ping / SnodeAPI / spdk_process_is_up / RPC / port checks
    # has SPDK alive end-to-end and its client-facing port reachable.
    # Peer JM keep-alive / NVMe controller reconnect rebuilds the
    # data-plane links on their own — no destructive restart needed.
    # We flip ONLINE here because nothing else closes the loop for a
    # transient mgmt-plane blip (UNREACHABLE) or a transient port flap
    # (DOWN, e.g. peer-restart cascade). OFFLINE and SCHEDULABLE are
    # intentionally NOT cleared here — those have dedicated recovery
    # via auto-restart.
    if snode.status in (StorageNode.STATUS_UNREACHABLE, StorageNode.STATUS_DOWN):
        if not agent_alive:
            # Not "end-to-end" without the agent: a node that went UNREACHABLE
            # for another reason is not cleared on the strength of SPDK alone.
            logger.info("Node %s: SPDK alive but agent down; not clearing %s",
                        snode.get_id(), snode.status)
            return
        logger.info(
            "Node %s health checks pass after %s; "
            "clearing to ONLINE (SPDK alive; peer keep-alive reconnects)",
            snode.get_id(), snode.status,
        )
        storage_node_ops.set_node_status(snode.get_id(), StorageNode.STATUS_ONLINE)
        readmit_devices_after_node_online(snode.get_id())
        _retire_taken_over_luns(snode)
        return

    if snode.status == StorageNode.STATUS_ONLINE:
        try:
            _restore_leadership_if_leaderless(snode)
        except Exception as e:                              # noqa: BLE001
            logger.error("Leadership check of %s on %s failed: %s",
                         snode.lvstore, snode.get_id(), e)


def _retire_taken_over_luns(snode):
    """Multi-attach clusters (only): a node back ONLINE without a restart
    drops what it still holds of LUNs taken over while it was unreachable
    (lun_takeover.retire_stale_local_stack)."""
    try:
        if not multi_attach.is_multi_attach(db.get_cluster_by_id(snode.cluster_id)):
            return
        from simplyblock_core.controllers import lun_takeover
        lun_takeover.retire_stale_local_stack(snode)
    except Exception as e:                                  # noqa: BLE001
        logger.error("Retiring taken-over LUN stacks on %s failed: %s", snode.get_id(), e)


_reintegrate_last: dict = {}
_reintegrate_threads: dict = {}
REINTEGRATE_INTERVAL_SEC = 30


def _reintegrate_fenced_luns(snode):
    """Multi-attach clusters (only): an ONLINE node a takeover fenced from a
    LUN becomes a standby of it again (lun_takeover.reintegrate_fenced_node),
    checked at most every REINTEGRATE_INTERVAL_SEC per node."""
    node_id = snode.get_id()
    if not any(multi_attach.fenced_from(d, node_id)
               for n in db.get_storage_nodes_by_cluster_id(snode.cluster_id)
               for d in n.nvme_devices or []):
        return
    now = time.monotonic()
    if now - _reintegrate_last.get(node_id, 0) < REINTEGRATE_INTERVAL_SEC:
        return
    t = _reintegrate_threads.get(node_id)
    if t is not None and t.is_alive():
        return
    _reintegrate_last[node_id] = now

    def _run():
        try:
            from simplyblock_core.controllers import lun_takeover
            lun_takeover.reintegrate_fenced_node(snode)
        except Exception as e:                              # noqa: BLE001
            logger.error("Reintegrating fenced LUNs of %s failed: %s", node_id, e)
    # Off the node check: its agent calls on a node that is just lost held
    # the liveness checks 30 s (2026-11-20 FTT2 bed, hard reset of sn3).
    t = threading.Thread(target=_run, name=f"reintegrate-{node_id[:8]}", daemon=True)
    _reintegrate_threads[node_id] = t
    t.start()


_warm_standby_last: dict = {}
_warm_standby_threads: dict = {}


def _ensure_warm_standbys(snode):
    """Warm-standby multi-attach clusters (only, Cluster.multi_attach_warm_standby):
    an ONLINE node keeps a standby alceml of every LUN it is an attached
    standby of, and closes the ones it is no longer a standby of
    (lun_takeover.ensure_warm_standbys), at most every
    MULTI_ATTACH_WARM_STANDBY_INTERVAL_SEC per node, in its own thread."""
    try:
        cluster = db.get_cluster_by_id(snode.cluster_id)
    except Exception as e:                                  # noqa: BLE001
        logger.debug("Warm standbys of %s: cluster not read: %s", snode.get_id(), e)
        return
    if not (multi_attach.is_multi_attach(cluster)
            and getattr(cluster, "multi_attach_warm_standby", False) is True):
        return
    node_id = snode.get_id()
    now = time.monotonic()
    if now - _warm_standby_last.get(node_id, 0) < constants.MULTI_ATTACH_WARM_STANDBY_INTERVAL_SEC:
        return
    t = _warm_standby_threads.get(node_id)
    if t is not None and t.is_alive():
        return
    _warm_standby_last[node_id] = now

    def _run():
        from simplyblock_core.controllers import lun_takeover
        lun_takeover.ensure_warm_standbys(snode)
    t = threading.Thread(target=_run, name=f"warm-standby-{node_id[:8]}", daemon=True)
    _warm_standby_threads[node_id] = t
    t.start()


#: Device states a node's return to ONLINE does not touch. ONLINE needs
#: nothing. REMOVED, FAILED and FAILED_AND_MIGRATED were decided by an operator
#: or by the failure handling, not by the outage the node came back from, and
#: have paths of their own back into the cluster (device restart, failure
#: migration, new-device-from-failed). NEW is not part of the cluster yet: it
#: has no place in the cluster map to be re-admitted to.
_NOT_READMITTED = (
    NVMeDevice.STATUS_ONLINE,
    NVMeDevice.STATUS_REMOVED,
    NVMeDevice.STATUS_FAILED,
    NVMeDevice.STATUS_FAILED_AND_MIGRATED,
    NVMeDevice.STATUS_NEW,
)


def readmit_devices_after_node_online(node_id):
    """Re-admit a recovered node's devices right after it was set ONLINE.

    Node bring-up owns device re-online (device_set_state refuses a device
    ONLINE while its node is not ONLINE -- the stale re-online guard). The
    full-restart path raw-writes its devices back online, but the fast
    DOWN/UNREACHABLE -> ONLINE clear is a recovery WITHOUT restart (transient
    mgmt blip / port flap / network outage), and no other path re-onlines
    devices that were marked unavailable during the outage window: port_allow
    runs seconds BEFORE the ONLINE flip so its re-admit is refused by the
    guard, and device_monitor auto-restart only touches io_error devices. A
    device left unavailable here counts toward affected_nodes forever, and a
    later unrelated dual outage then suspends the whole cluster (incidents
    2026-07-02, x3). So: now that the node IS online (guard passes), re-admit
    its devices -- those the outage made unavailable, not the ones in a state
    somebody decided on (_NOT_READMITTED).
    """
    try:
        fresh = db.get_storage_node_by_id(node_id)
        readmitted = 0
        for dev in fresh.nvme_devices:
            if dev.status in _NOT_READMITTED:
                continue
            logger.info(
                f"Re-admitting device {dev.get_id()} (was {dev.status}) "
                f"after node {fresh.get_id()} cleared to ONLINE")
            # connect_peers=False: the peer fan-out reconnects every ONLINE
            # peer to THIS node's devices, and all of them flip within this
            # loop — running it per device repeats the identical delta
            # reconcile d times. Coalesce to one fan-out after the loop.
            if not device_controller.device_set_online(dev.get_id(),
                                                       connect_peers=False):
                logger.error(
                    f"Re-admit of device {dev.get_id()} after node "
                    f"{fresh.get_id()} cleared to ONLINE was refused")
            else:
                readmitted += 1
        if readmitted:
            device_controller.connect_peers_to_node_devices(fresh)
    except Exception as e:
        logger.error(f"Device re-admit after node clear to ONLINE failed: {e}")


#: Retention housekeeping cadence. Housekeeping runs on its own thread
#: (_housekeeping_loop), never in the main loop or the per-status-change
#: recompute path: however long a sweep takes, it must not delay the cluster
#: status refresh.
HOUSEKEEPING_INTERVAL_SEC = 300
_housekeeping_last_run: dict = {}


def _run_periodic_housekeeping(cluster_id):
    """Delete expired tasks and events for one cluster, at most once per
    HOUSEKEEPING_INTERVAL_SEC. Runs on the housekeeping thread; a slow sweep
    here delays only the next sweep."""
    now = time.time()
    last = _housekeeping_last_run.get(cluster_id, 0)
    if now - last < HOUSEKEEPING_INTERVAL_SEC:
        return
    _housekeeping_last_run[cluster_id] = now
    try:
        _delete_old_tasks(db.get_job_tasks(cluster_id))
        _delete_old_logs(cluster_id)
    except Exception as e:
        logger.error(f"Retention housekeeping failed for {cluster_id}: {e}")


def _housekeeping_loop():
    """Retention housekeeping for every cluster, off the main loop.

    It used to run in the main loop between update_cluster_status calls, so
    a long sweep stopped the cluster status from being refreshed: a node
    shutdown on 2026-10-19 took 7 minutes to turn the cluster DEGRADED."""
    while True:
        try:
            clusters = db.get_clusters()
        except Exception as e:
            logger.error(f"Housekeeping: failed to get clusters: {e}")
            clusters = []
        for cluster in clusters:
            _run_periodic_housekeeping(cluster.get_id())
        time.sleep(HOUSEKEEPING_INTERVAL_SEC)


def _start_housekeeping():
    """Start _housekeeping_loop. A daemon, like the per-node workers: it must
    not keep the process alive once main() has failed."""
    threading.Thread(target=_housekeeping_loop, name="housekeeping", daemon=True).start()


def loop_for_node(snode):
    # Not catching errors: Failures should propagate to avoid cross-loop failures from sticking
    while True:
        control_plane_controller.wait_until_services_enabled("storage-node-monitor/node")
        check_node(snode)
        logger.info(f"Sleeping for {constants.NODE_MONITOR_INTERVAL_SEC} seconds")
        time.sleep(constants.NODE_MONITOR_INTERVAL_SEC)


#: Replacing a dead per-node thread recovers a transaction that timed out, but
#: not an FDB client that has wedged: `db` is process-global, so a replacement
#: thread inherits the same client and dies the same way. Past this many
#: replacements of one node's thread inside the window, stop replacing and let
#: the failure leave main() — the process exits and the orchestrator restarts
#: us with a fresh client.
THREAD_RESPAWN_WINDOW_SEC = 120
THREAD_RESPAWN_CEILING = 5

# node_id -> times this monitor replaced that node's thread, newest last.
_thread_respawns: dict[str, list[float]] = {}


def _record_thread_respawn(node_id) -> int:
    """Note a replacement of ``node_id``'s thread and return how many fall
    inside THREAD_RESPAWN_WINDOW_SEC."""
    now = time.time()
    recent = [
        at for at in _thread_respawns.get(node_id, [])
        if now - at < THREAD_RESPAWN_WINDOW_SEC
    ]
    recent.append(now)
    _thread_respawns[node_id] = recent
    return len(recent)


def main():
    logger.info("Starting node monitor")
    threads_maps: dict[str, threading.Thread] = {}
    _start_housekeeping()
    # Multi-attach clusters only; idle otherwise.
    from simplyblock_core.services import lun_watchdog
    lun_watchdog.start(_start_lun_takeover)

    while True:
        control_plane_controller.wait_until_services_enabled("storage-node-monitor")
        clusters = db.get_clusters()
        for cluster in clusters:
            cluster_id = cluster.get_id()
            if cluster.status == Cluster.STATUS_IN_ACTIVATION:
                logger.info(f"Cluster status is: {cluster.status}, skipping monitoring")
                continue
            logger.info(f"Looping for cluster {cluster_id}")
            nodes = db.get_storage_nodes_by_cluster_id(cluster_id)
            for node in nodes:
                node_id = node.get_id()
                if node_id not in threads_maps or threads_maps[node_id].is_alive() is False:
                    if node_id in threads_maps:
                        respawns = _record_thread_respawn(node_id)
                        if respawns > THREAD_RESPAWN_CEILING:
                            raise RuntimeError(
                                f"node {node_id}: monitor thread died {respawns} times in "
                                f"{THREAD_RESPAWN_WINDOW_SEC}s, exiting so the orchestrator "
                                "restarts this service with a fresh FDB client")
                    logger.info(f"Creating thread for node {node_id}")
                    t = threading.Thread(
                        target=loop_for_node,
                        args=(node,),
                        daemon=True,  # prevents main thread failures from keeping the process alive
                    )
                    t.start()
                    threads_maps[node_id] = t
                    logger.debug(threads_maps[node_id])

            try:
                update_cluster_status(cluster_id)
                logger.debug("Iteration has been finished...")
            except Exception:
                # cluster_activate runs inside update_cluster_status; swallowing
                # its message here left a cluster that could not re-activate
                # with 100+ identical "Error while updating cluster status"
                # lines and no reason (incident 2026-10-08 run 62).
                logger.exception("Error while updating cluster status for %s", cluster_id)
        time.sleep(constants.NODE_MONITOR_INTERVAL_SEC)


if __name__ == "__main__":
    main()
