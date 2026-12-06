import contextlib
import copy
import errno
import random
import sys
import time
import uuid
from datetime import datetime, timedelta
from typing import Any

from simplyblock_core import constants, floors, index_ops, utils
from simplyblock_core.controllers import (
    activation_gate,
    events_controller,
    lvol_events,
    object_limits,
    ops_gate,
    pool_controller,
    qos_controller,
    replication_recovery_points,
    snapshot_controller,
    snapshot_events,
    tasks_controller,
)
from simplyblock_core.controllers.host_auth import (
    _get_dhchap_group,
    _register_dhchap_keys_on_node,
    _register_pool_dhchap_keys_on_node,
)
from simplyblock_core.db_controller import DBController, SubsystemCapacityError
from simplyblock_core.exceptions import (
    PreconditionError,
    SubsystemMoveInProgressError,
    SyncLeadershipMovingError,
    SyncReplicationSiteError,
    SyncReplicationUnsupportedError,
    SyncSiteConflictError,
    reject_on_sync_replication,
)
from simplyblock_core.kms import (
    KMSException,
    create_kms_connection,
    lvol_dek_path,
    pool_kek_name,
)
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.indices import UniqueIndexViolation
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.lock import DbLock, DbLockBusyError
from simplyblock_core.models.lvol_model import LVol, LVolReplication
from simplyblock_core.models.pool import Pool
from simplyblock_core.models.snapshot import SnapShot
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.peer.client import (
    PeerError,
    PeerUnreachableError,
    peer_for_target,
)
from simplyblock_core.peer.protocol import DescribeRequest, PlaceRequest
from simplyblock_core.prom_client import PromClient
from simplyblock_core.rpc_client import RPCException, RPCRemoteError
from simplyblock_core.services import replication_final_step
from simplyblock_core.utils import capacity, nvmf_listener
from simplyblock_core.utils.nvme import HostConnectAuth, build_nvme_connect_entry

logger = utils.get_logger(__name__)

#: Refused at every point replication is enabled, because nothing downstream
#: moves the volume's data encryption key to the destination cluster. Its
#: replicated snapshots are ciphertext held beside a key path that was never
#: written, so a fail-over clone either fails to build its crypto layer or
#: comes up exporting blocks nothing can read.
ENCRYPTED_REPLICATION_REFUSAL = (
    "volume {} is encrypted: replication does not carry the encryption key to "
    "the destination cluster, so the replicated copy cannot be read"
)


def rollback_create_record(lvol) -> None:
    """Erase a failed create's record — unless a blob outlived the attempt.

    ``release_lvol_ns_slot`` removes the record (and with it the namespace-slot
    claim, which the record IS) in one transaction. That is correct only when
    the attempt left nothing on any node. Once the attempt got as far as
    creating a blob, the rollback flips the record to in_deletion
    (``_fail_after_bdev`` / ``_create_bdev_stack``) and the record MUST survive:
    lvol_monitor's delete state machine owns finishing that teardown, and
    erasing it here strands the blob in SPDK with nothing left to find it by.

    Only ``add_lvol_ha``'s leader-failure branch performed this check; every
    other create/clone rollback called ``release_lvol_ns_slot`` straight out,
    which is how a create whose rollback RPCs failed produced an lvol that
    exists in SPDK and not in FDB, with no delete event in the cluster log.
    """
    db_controller = DBController()
    try:
        fresh = db_controller.get_lvol_by_id(lvol.get_id())
    except KeyError:
        return  # already gone
    if fresh.status == LVol.STATUS_IN_DELETION:
        logger.warning(
            "LVol %s rollback left data-plane state behind; keeping the record "
            "in in_deletion for lvol_monitor to complete", lvol.get_id())
        return
    db_controller.release_lvol_ns_slot(fresh)


def lvol_bdev_absent_on_node(lvol, snode) -> bool:
    """Is ``lvol``'s bdev really gone from ``snode``'s lvstore?

    The post-condition the delete protocol never checked. A successful
    ``delete_lvol(..., sync=True)`` RPC is an acknowledgement, not proof — and
    several paths reach the record removal without having issued one at all.
    Raises on any RPC/connection failure rather than returning an ambiguous
    "unknown" — the caller must treat that the same as "not confirmed absent".
    """
    rpc_client = snode.rpc_client(timeout=5, retry=2)
    return rpc_client.bdev_get(f"{lvol.lvs_name}/{lvol.lvol_bdev}") is None


def _create_crypto_lvol(rpc_client, lvol, cluster):
    name = lvol.crypto_bdev
    base_name = f"{lvol.lvs_name}/{lvol.lvol_bdev}"
    ret = rpc_client.bdev_get(base_name)
    if not ret:
        logger.error(f"Failed to find LVol bdev {base_name}")
        return False

    # Idempotent: if the crypto bdev already exists from a prior partial
    # activation/restart pass, skip the key + crypto-bdev creates. SPDK
    # rejects duplicate creates with hard errors that would otherwise
    # break re-activation convergence.
    if rpc_client.bdev_get(name):
        logger.info("crypto LVol %s already exists, skipping create", name)
        return True

    with create_kms_connection(cluster) as kms:
        try:
            original_key1, original_key2 = kms.get_data_encryption_keys(
                lvol_dek_path(cluster.get_id(), lvol.get_id()),
                pool_kek_name(lvol.pool_uuid),
            )
        except KMSException:
            logger.exception(f"Failed to get keys for lvol: {name} from KMS")
            return False

    key_name = f'key_{name}'
    try:
        rpc_client.lvol_crypto_key_create(key_name, original_key1, original_key2)
    except RPCException as e:
        # SPDK returns failure when the key name already exists. On
        # re-activation that's the same node re-issuing the same key —
        # treat existing key as benign and proceed to the crypto-bdev
        # create below. If creation genuinely failed for another reason,
        # the next call will surface it.
        logger.warning(
            "lvol_crypto_key_create failed for %s (%s); if the key "
            "already exists from a prior pass this is expected — "
            "proceeding to crypto bdev create", key_name, e)
    ret = rpc_client.lvol_crypto_create(name, base_name, key_name)
    if not ret:
        logger.error(f"failed to create crypto LVol {name}")
        return False
    return ret


def _create_compress_lvol(rpc_client, base_bdev_name):
    pm_path = constants.PMEM_DIR
    ret = rpc_client.lvol_compress_create(base_bdev_name, pm_path)
    if not ret:
        logger.error("failed to create compress LVol on the storage node")
        return False
    return ret


def ask_for_device_number(devices_list):
    question = f"Enter the device number [1-{len(devices_list)}]: "
    while True:
        sys.stdout.write(question)
        choice = str(input())
        try:
            ch = int(choice.strip())
            ch -= 1
            return devices_list[ch]
        except Exception as e:
            logger.debug(e)
            sys.stdout.write(f"Please respond with numbers 1 - {len(devices_list)}\n")


def ask_for_lvol_vuid():
    question = "Enter VUID number: "
    while True:
        sys.stdout.write(question)
        choice = str(input())
        try:
            ch = int(choice.strip())
            return ch
        except Exception as e:
            logger.debug(e)
            sys.stdout.write("Please respond with numbers")


def validate_add_lvol_func(name, size, host_id_or_name, pool_id_or_name,
                           max_rw_iops, max_rw_mbytes, max_r_mbytes, max_w_mbytes):
    #  Validation
    #  name validation
    db_controller = DBController()
    if not name or name == "":
        return False, "Name can not be empty"

    #  size validation
    if size < utils.parse_size('100MiB'):
        return False, "Size must be larger than 100M"
    size_error = object_limits.check_lvol_size(size)
    if size_error:
        return False, size_error

    #  host validation
    # snode = db_controller.get_storage_node_by_id(host_id_or_name)
    # if not snode:
    #     snode = db_controller.get_storage_nodes_by_hostname(host_id_or_name)
    #     if not snode:
    #         return False, f"Can not find storage node: {host_id_or_name}"

    # if snode.status != snode.STATUS_ONLINE:
    #     return False, "Storage node in not Online"
    #
    # if not snode.nvme_devices:
    #     return False, "Storage node has no nvme devices"

    #  pool validation
    try:
        pool = db_controller.get_pool_by_id_or_name(pool_id_or_name)
    except KeyError:
        return False, f"Pool not found: {pool_id_or_name}"

    if pool.status != pool.STATUS_ACTIVE:
        return False, f"Pool in not active: {pool_id_or_name}, status: {pool.status}"

    if 0 < pool.lvol_max_size < size:
        return False, f"Pool Max LVol size is: {utils.humanbytes(pool.lvol_max_size)}, LVol size: {utils.humanbytes(size)} must be below this limit"

    if pool.pool_max_size > 0:
        total = pool_controller.get_pool_total_capacity(pool.get_id())
        if total + size > pool.pool_max_size:
            return False, (f"Invalid LVol size: {utils.humanbytes(size)} " \
                          f"Pool max size has reached {utils.humanbytes(total+size)} of {utils.humanbytes(pool.pool_max_size)}")

    # Name uniqueness via the per-pool name index (O(1)) instead of scanning
    # every lvol in the DB.
    if db_controller.lvol_name_taken(pool.get_id(), name):
        return False, f"LVol name must be unique: {name}"

    # If user gave a QOS and the pool also have a QOS, return error
    if (max_rw_iops or max_rw_mbytes or max_r_mbytes or max_w_mbytes) and (pool.has_qos()):
        return False, "Both Lvol and Pool have QOS settings"

    return True, ""


def count_lvol_subsystems(node, all_lvols=None):
    """Count the lvol subsystems for which ``node`` is the primary.

    Only primary subsystems count against ``max_lvol``: the node's memory
    reservation already provisions for the secondary/tertiary replica
    subsystems it hosts for other nodes' lvols, so replicas must not consume
    subsystem slots. Namespaced volumes share a single subsystem (one NQN) and
    count as one. LVols being deleted are excluded; lvols still in creation
    are counted (their subsystem is about to exist).

    ``all_lvols`` is an optional pre-fetched ``get_mini_lvols()`` result so
    hot paths that already hold the list avoid a second DB scan.
    """
    if all_lvols is None:
        all_lvols = DBController().get_mini_lvols()
    return len({
        lv.nqn for lv in all_lvols
        if lv.node_id == node.get_id()
        and lv.status not in (LVol.STATUS_IN_DELETION, LVol.STATUS_DELETED)
    })


def max_subsystems_for_node(node):
    """Effective per-node subsystem limit: the node's configured ``max_lvol``.

    ``max_lvol`` can only exceed MAX_SUBSYSTEMS_PER_NODE on a record written
    by a release that predates the cap — every configuration surface that can
    SET the value (sn configure, add-node, restart's explicit argument,
    cluster update --max-subsys, the node-configure API) clamps new values to
    the cap. Such legacy nodes were sized (huge pages, iobuf pools) for their
    configured value and must keep operating AND provisioning as configured
    after an upgrade; the previous min() against the cap retroactively froze
    their growth at the cap while they legitimately serve more. The cap is
    enforced where values are set, not where occupancy is admitted."""
    return node.max_lvol


def _get_next_3_nodes(cluster_id, lvol_size=0, all_lvols=None, namespaced=False,
                      pool_id=None, exclude_ids=None, site=None):
    """Pick candidate primary nodes for an lvol: up to three, best first,
    weighted by how little each is already carrying.

    ``pool_id`` is the pool of the lvol being placed; for namespaced creates
    it decides which existing subsystems count as joinable (a shared
    subsystem is exclusive to one pool -- see
    ``get_next_available_subsystem_on_node``). Non-namespaced placement
    ignores it.

    ``exclude_ids`` removes nodes from consideration outright. Creation has
    never needed it -- the ONLINE filter below is enough when the only
    unsuitable node is one that is down. A node DRAIN does: it walks candidates
    until one accepts the volume, so each attempt has to exclude the ones
    already tried, and it must never offer the node currently acting as the
    migration's source (an offline primary's replica stands in for it, and that
    replica is ONLINE and otherwise eligible).

    ``site`` (sync replication) restricts the candidates to the nodes of that
    site: a volume is born on the site of the caller that creates it (its LVS
    is then led from there), not on whichever site the weights pick.
    """
    db_controller = DBController()
    exclude_ids = set(exclude_ids or [])
    snodes = db_controller.get_storage_nodes_by_cluster_id(cluster_id)
    if all_lvols is None:
        all_lvols = db_controller.get_mini_lvols()

    online_nodes = []
    node_stats = {}
    nodes_at_capacity = {}
    nodes_with_ns_slot = set()
    for node in snodes:
        if node.is_secondary_node:  # pass
            continue
        if node.get_id() in exclude_ids:
            continue
        if site is not None and node.site != site:
            continue
        if node.status == node.STATUS_ONLINE:
            subsys_count = count_lvol_subsystems(node, all_lvols)
            has_ns_slot = bool(
                namespaced and get_next_available_subsystem_on_node(
                    node.get_id(), all_lvols, pool_id=pool_id))
            if subsys_count >= max_subsystems_for_node(node) and not has_ns_slot:
                # At subsystem capacity, and (for namespaced creates) no
                # existing subsystem on the node has a free namespace slot.
                nodes_at_capacity[node.get_id()] = subsys_count
                continue
            if has_ns_slot:
                nodes_with_ns_slot.add(node.get_id())
            if node.lvol_sync_del():
                logger.info(f"LVol sync delete task found on node: {node.get_id()}, proceeding anyway")
            online_nodes.append(node)
            node_st = {
                "lvol": subsys_count+1
            }
            node_stats[node.get_id()] = node_st

    if not online_nodes and nodes_at_capacity:
        logger.warning(
            "No eligible node for LVol placement: all online nodes are at max subsystem "
            "capacity (max_lvol): %s",
            ", ".join(f"{nid}={cnt}" for nid, cnt in nodes_at_capacity.items()))

    # A namespaced lvol should fill existing subsystems before opening new
    # ones — prefer nodes that have a free namespace slot when any exist.
    if nodes_with_ns_slot and len(nodes_with_ns_slot) < len(online_nodes):
        online_nodes = [n for n in online_nodes if n.get_id() in nodes_with_ns_slot]
        node_stats = {nid: st for nid, st in node_stats.items() if nid in nodes_with_ns_slot}

    if len(online_nodes) <= 1:
        return online_nodes
    cluster_stats = utils.dict_agg([node_stats[k] for k in node_stats])

    nodes_weight = utils.get_weights(node_stats, cluster_stats)

    node_start_end = {}
    n_start = 0
    for node_id in nodes_weight:
        node_start_end[node_id] = {
            "weight": nodes_weight[node_id]['total'],
            "start": n_start,
            "end": n_start + nodes_weight[node_id]['total'],
        }
        n_start = node_start_end[node_id]['end']

    for node_id in node_start_end:
        node_start_end[node_id]['%'] = int(node_start_end[node_id]['weight'] * 100 / n_start)

    ############# log
    print("Node stats")
    utils.print_table_dict({**node_stats, "Cluster": cluster_stats})
    print("Node weights")
    utils.print_table_dict({**nodes_weight, "weights": {"lvol": n_start, "total": n_start}})
    print("Node selection range")
    utils.print_table_dict(node_start_end)
    #############

    selected_node_ids: list[str] = []
    while len(selected_node_ids) < min(len(node_stats), 3):
        r_index = random.randint(0, n_start)
        print(f"Random is {r_index}/{n_start}")
        for node_id in node_start_end:
            if node_start_end[node_id]['start'] <= r_index <= node_start_end[node_id]['end']:
                if node_id not in selected_node_ids:
                    selected_node_ids.append(node_id)

                    node_start_end = {}
                    n_start = 0
                    for node in nodes_weight:
                        if node in selected_node_ids:
                            continue
                        node_start_end[node] = {
                            "weight": nodes_weight[node]['total'],
                            "start": n_start,
                            "end": n_start + nodes_weight[node]['total'],
                        }
                        n_start = node_start_end[node]['end']

                    break

    ret = []
    if selected_node_ids:
        for node_id in selected_node_ids:
            node = db_controller.get_storage_node_by_id(node_id)
            print(f"Selected node: {node_id}, {node.hostname}")
            ret.append(node)
        return ret
    else:
        return online_nodes

def _replication_node_load(db_controller, cluster_id, lvols=None):
    """Planned load of each online primary of *cluster_id* as a replication
    destination: ``{node_id: {"bytes": int, "subsystems": int, "max": int}}``.

    Planned means resident AND incoming: the provisioned bytes and subsystems
    of the volumes the node is primary of, plus every volume -- in any cluster
    -- that currently replicates into it. Those land on the node at cutover or
    fail-over, so a pick that ignores them piles a batch onto one node.
    """
    if lvols is None:
        lvols = db_controller.get_lvols()
    live = [lv for lv in lvols
            if lv.status not in (LVol.STATUS_IN_DELETION, LVol.STATUS_DELETED)]
    load = {}
    for node in db_controller.get_storage_nodes_by_cluster_id(cluster_id):
        if node.is_secondary_node or node.status != StorageNode.STATUS_ONLINE:
            continue
        node_id = node.get_id()
        resident = [lv for lv in live if lv.node_id == node_id]
        incoming = [lv for lv in live
                    if lv.do_replicate and lv.replication_node_id == node_id
                    and lv.node_id != node_id]
        load[node_id] = {
            "bytes": sum(lv.size for lv in resident + incoming),
            "subsystems": (count_lvol_subsystems(node, resident)
                           + len({lv.nqn for lv in incoming})),
            "max": max_subsystems_for_node(node),
        }
    return load


def _pick_replication_node(db_controller, cluster_id, lvol_size, exclude=(), load=None):
    """The online primary of *cluster_id* with the least planned load that
    still has a subsystem slot, or None.

    Least provisioned bytes first, then fewest subsystems, then node id: the
    choice is deterministic, unlike _get_next_3_nodes' weighted dice. Pass a
    *load* from _replication_node_load to place a batch: the pick is reserved
    in it, so the next volume sees this one.
    """
    if load is None:
        load = _replication_node_load(db_controller, cluster_id)
    candidates = [(st["bytes"], st["subsystems"], node_id)
                  for node_id, st in load.items()
                  if node_id not in exclude and st["subsystems"] < st["max"]]
    if not candidates:
        return None
    _, _, node_id = min(candidates)
    load[node_id]["bytes"] += lvol_size
    load[node_id]["subsystems"] += 1
    for node in db_controller.get_storage_nodes_by_cluster_id(cluster_id):
        if node.get_id() == node_id:
            return node
    return None


def is_hex(s: str) -> bool:
    """
    given an input checks if the value is hex encoded or not
    """
    try:
        int(s, 16)
        return True
    except ValueError:
        return False

def validate_aes_xts_keys(key1: str, key2: str) -> tuple[bool, str]:
    """
    Key Length: each key should be either 128 or 256 bits long.
    since hex values of the keys are expected, the key lengths should be either 32 or 64
    """

    if len(key1) != len(key2):
        return False, "both the keys should be of the same length"

    if len(key1) not in [32, 64] or len(key2) not in [32, 64]:
        return False, "each key should be either 16 or 32 bytes long"

    if not is_hex(key1):
        return False, "please provide hex encoded value for crypto_key1"

    if not is_hex(key2):
        return False, "please provide hex encoded value for crypto_key2"

    return True, ""


def _sibling_replication_node(lvol, cl, all_lvols=None):
    """Target node an already-replicating sibling of ``lvol``'s subsystem uses.

    Namespaced siblings MUST replicate to the same target node. A fail-over
    copy keeps the volume's NQN, so every volume of one shared subsystem lands
    in the SAME subsystem on the target. When the group is split across two
    target primaries, each primary auto-assigns nsids from only its own subset
    and the HA peers -- which hold the whole group -- reject the collision
    (soak case 7: peer held nsids 1..7 while a split-off primary asked for 1).

    Returns "" when no sibling has a target node yet.
    """
    if not (getattr(lvol, "namespaced", False) or lvol.max_namespace_per_subsys > 1):
        return ""
    for lv in (all_lvols or DBController().get_lvols(cl.get_id())):
        if (lv.nqn == lvol.nqn and lv.get_id() != lvol.get_id()
                and getattr(lv, "replication_node_id", "")):
            return lv.replication_node_id
    return ""


def _group_replication_node(lvol, group, member_lvols):
    """Target node an already-replicating member of ``lvol``'s consistency group
    uses, or "" when none has one yet.

    Members of one consistency group MUST replicate to the SAME target node, so
    the destination copies share one node/LVS and the group can be snapshotted
    (one ``bdev_lvol_snapshot_group``) and failed over as a single
    crash-consistent unit on the target -- the same co-location the source
    enforces via CG membership (``add_member_to_group`` pins the node/LVS).
    Unlike :func:`_sibling_replication_node`, which co-locates the namespaces of
    ONE shared subsystem, CG members are DISTINCT subsystems, so this keys on
    group membership instead of the NQN. Splitting a group across target nodes
    left each member's copy on its own LVS, so the target could neither take a
    group snapshot nor promote the group atomically (observed live 2026-09-26:
    ramen-e2e-cg's two members replicated to nodes 55aa5f76 and d9706433).

    Pure: the caller resolves the group and its member lvols from the DB.
    """
    if group is None:
        return ""
    open_members = group.members or {}
    for m in member_lvols:
        if m.get_id() == lvol.get_id() or m.get_id() not in open_members:
            continue
        if m.replication_node_id:
            return m.replication_node_id
    return ""


def _group_replication_node_for(lvol, db_controller):
    """DB-resolving wrapper over :func:`_group_replication_node`: the target node
    another member of ``lvol``'s consistency group already replicates to, or "".
    """
    gid = getattr(lvol, "group_id", "")
    if not gid:
        return ""
    try:
        group = db_controller.get_consistency_group_by_id(gid)
    except KeyError:
        return ""
    members = []
    for member_id in (group.members or {}):
        try:
            members.append(db_controller.get_lvol_by_id(member_id))
        except KeyError:
            continue
    return _group_replication_node(lvol, group, members)


def _realign_replication_node_after_claim(lvol, cl):
    """Re-derive the target node once the AUTHORITATIVE subsystem is known.

    ``_resolve_lvol_subsystem`` is advisory: it may hand out a fresh standalone
    nqn while ``claim_lvol_ns_slot``'s transaction -- recounting occupancy with
    concurrent creates visible -- then joins the lvol to an EXISTING shared
    subsystem instead. The target node was picked against the advisory nqn, so
    such an lvol joins a group whose other members replicate elsewhere, and it
    is exactly that member whose fail-over copy collides on the peer. Recheck
    against the nqn that was actually persisted.
    """
    if not getattr(lvol, "replication_node_id", ""):
        return
    sibling_node_id = _sibling_replication_node(lvol, cl)
    if sibling_node_id and sibling_node_id != lvol.replication_node_id:
        logger.info(
            "LVol %s was placed in subsystem %s by the claim transaction "
            "(not the advisory pick); moving its replication node from %s to "
            "%s to match the siblings already in that subsystem",
            lvol.lvol_name, lvol.nqn, lvol.replication_node_id, sibling_node_id)
        lvol.replication_node_id = sibling_node_id
        lvol.write_to_db()


def _resolve_lvol_subsystem(lvol, host_node, cl, namespaced, all_lvols,
                            internal=False):
    """ADVISORY pre-check of the subsystem pick for a new lvol — fails the
    create early (before KMS keys etc.) when the node has no room at all.

    The AUTHORITATIVE pick happens later, inside the FDB transaction of
    ``DBController.claim_lvol_ns_slot`` at record-write time, which recounts
    occupancy and persists the record atomically (two concurrent creates
    otherwise both grab the same last free namespace slot). Whatever this
    function assigns to ``lvol.nqn``/``lvol.namespace`` is overwritten there.

    A namespaced lvol joins an existing subsystem OF ITS POOL on the host node
    when one has a free namespace slot (``lvol.pool_uuid`` must already be
    set); otherwise (and for non-namespaced lvols) a new
    subsystem is claimed. The node's ``max_lvol`` subsystem cap is enforced
    only when a new subsystem would actually be created — joining an existing
    one consumes no subsystem slot.

    Returns ``(True, "")`` or ``(False, error)``.
    """
    lvol.nqn = cl.nqn + ":lvol:" + lvol.uuid
    if namespaced:
        result = get_next_available_subsystem_on_node(host_node.get_id(), all_lvols,
                                                      pool_id=lvol.pool_uuid)
        if result:
            lvol.nqn = result.nqn
            lvol.namespace = result.uuid
            lvol.max_namespace_per_subsys = result.max_namespace_per_subsys
            return True, ""

    # ``internal`` volumes (the REP_* copies a replication transfer lands in)
    # are created by the system, not admitted on a user's behalf, so the cap
    # does not refuse them. See claim_lvol_ns_slot for the authoritative check.
    subsys_count = count_lvol_subsystems(host_node, all_lvols)
    if not internal and subsys_count >= max_subsystems_for_node(host_node):
        return False, (f"Too many subsystems on node: {host_node.get_id()}, "
                       f"max subsystems reached: {max_subsystems_for_node(host_node)}")
    return True, ""


def check_lvstore_object_limit(host_node, all_lvols, all_snaps, new_objects=1):
    """Hard per-lvstore object cap: an lvstore serves at most
    constants.MAX_OBJECTS_PER_LVSTORE objects (lvols, clones, snapshots).
    Enforced on every create path — lvol create, snapshot create, clone.

    Objects are counted against their owning node (lvol.node_id /
    snap.lvol.node_id), and each node owns exactly one lvstore, so the
    owning-node count IS the per-lvstore count. This also gives the intended
    takeover semantics for free: when one host temporarily serves a second
    LVS (acting leader for a peer), that LVS's objects still count against
    its own budget, so each active lvstore on the host may hold the full
    limit independently. Replica registrations on secondary/tertiary are
    not counted — the same object would otherwise count against three
    lvstores it does not live in.

    ``all_lvols`` and ``all_snaps`` accept mini or full records — both minis
    carry everything used here (``.node_id`` / ``.status`` on lvols,
    ``.lvol.node_id`` on snapshots). Prefer minis: full SnapShot records
    embed the complete LVol dict and made this check cost a multi-second
    full-table scan per create at 10k+ snapshots (run 20260721).

    Returns None when within the limit, an error message otherwise.
    """
    limit = constants.MAX_OBJECTS_PER_LVSTORE
    node_id = host_node.get_id()
    lvol_count = sum(1 for lv in all_lvols
                     if lv.node_id == node_id and lv.status != LVol.STATUS_DELETED)
    snap_count = sum(1 for s in all_snaps
                     if s.lvol and s.lvol.node_id == node_id and not s.deleted)
    total = lvol_count + snap_count
    if total + new_objects > limit:
        return (f"Object limit reached on lvstore of node {node_id}: {total} "
                f"objects (lvols/clones: {lvol_count}, snapshots: "
                f"{snap_count}); the hard limit is {limit} per lvstore")
    return None


def _resolve_host_node(db_controller, host_id_or_name):
    """The storage node ``host_id_or_name`` names - by id, else by hostname
    (the first match) - or None when it names none."""
    try:
        return db_controller.get_storage_node_by_id(host_id_or_name)
    except KeyError:
        nodes = db_controller.get_storage_nodes_by_hostname(host_id_or_name)
        return nodes[0] if nodes else None


def check_create_site(cluster, site, host_id_or_name=None) -> None:
    """The ``site`` a volume create asks to be born on (stretched sync
    replication): a site of ``cluster``, which must be a sync-replication
    cluster, and - when the create also names its owner node - the site of
    that node. A node that does not exist is left to the create, which
    reports it as before.

    Raises SyncReplicationUnsupportedError on a cluster without sync
    replication, SyncReplicationSiteError for a site the cluster does not
    have (no node of it), SyncSiteConflictError when ``host_id_or_name``
    is a node of another site."""
    db_controller = DBController()
    if not cluster.sync_replication:
        raise SyncReplicationUnsupportedError(
            f"cluster {cluster.get_id()} is not a sync-replication cluster; a volume site "
            f"applies only there")
    sites = {n.site for n in db_controller.get_storage_nodes_by_cluster_id(cluster.get_id()) if n.site}
    if site not in sites:
        raise SyncReplicationSiteError(
            f"site {site!r} is not a site of cluster {cluster.get_id()} (sites: {sorted(sites)})")
    host = _resolve_host_node(db_controller, host_id_or_name) if host_id_or_name else None
    if host is not None and host.site != site:
        raise SyncSiteConflictError(
            f"storage node {host.get_id()} is on site {host.site!r}, the volume was requested "
            f"on site {site!r}",
            node_id=host.get_id(), node_site=host.site, site=site)


def _volume_ha_type(ha_type, cluster):
    """The HA type a new volume is created with. "default" is the cluster's,
    except in a cluster that activated as single-node, which is non-HA whatever
    ha_type it recorded: its volumes have no secondary to be served from, so
    they are "single". The activation decides that and records it
    (cluster_ops._record_activation_topology), so creation reads the same
    decision rather than making its own. An explicit choice is kept."""
    if ha_type != "default":
        return ha_type
    if cluster.is_single_node or cluster.activated_single_node:
        return "single"
    return cluster.ha_type


def _fabric_active(node, fabric):
    """Whether node serves the fabric. An unknown fabric is an error rather
    than a fabric no node serves."""
    if fabric == "tcp":
        return node.active_tcp
    if fabric == "rdma":
        return node.active_rdma
    raise ValueError(f"unknown fabric {fabric!r}")


def _fabric_error(db_controller, host_node, ha_type, fabric):
    """Why a volume of this HA type cannot be served over the fabric from
    host_node, or None. The secondary is asked about only for an "ha" volume:
    a host of a single-node cluster has none, and looking up its blank id
    raised KeyError for every create there."""
    if not _fabric_active(host_node, fabric):
        return f"Primary node fabric {fabric} is not active"
    if ha_type != "ha":
        return None
    if not host_node.secondary_node_id:
        return "HA volume requested but the host node has no secondary"
    s_node = db_controller.get_storage_node_by_id(host_node.secondary_node_id)
    if not _fabric_active(s_node, fabric):
        return f"Secondary node fabric {fabric} is not active"
    return None


def _lvstore_has_existing_leader(host_node):
    """Whether a member of ``host_node``'s lvstore leads it right now (a lookup
    without recovery: nothing is granted or forced)."""
    from simplyblock_core.storage_node_ops import find_leader_with_failover
    db_controller = DBController()
    members = [host_node]
    for sid in role_secondary_ids(host_node):
        try:
            members.append(db_controller.get_storage_node_by_id(sid))
        except KeyError:
            continue
    if not any(m.status == StorageNode.STATUS_ONLINE for m in members):
        return False
    try:
        leader, _ = find_leader_with_failover(members, host_node.lvstore, recover=False)
    except Exception as e:                                  # noqa: BLE001
        logger.warning("Leader lookup for %s failed: %s", host_node.lvstore, e)
        return False
    return leader is not None and leader.status == StorageNode.STATUS_ONLINE


def _lvol_geometry(cl, ndcs, npcs):
    """(ndcs, npcs) for a new lvol: 0x0 when the cluster has LVol geometry
    disabled, else the explicit values, else the cluster's distr geometry."""
    if not cl.lvol_geometry_enabled:
        return 0, 0
    if ndcs or npcs:
        return ndcs or 0, npcs or 0
    return cl.distr_ndcs, cl.distr_npcs


def add_lvol_ha(name, size, host_id_or_name, ha_type, pool_id_or_name, use_comp=False, use_crypto=False,
                distr_vuid=0, max_rw_iops=0, max_rw_mbytes=0, max_r_mbytes=0, max_w_mbytes=0,
                with_snapshot=False, max_size=0, lvol_priority_class=0,
                uid=None, pvc_name=None, namespaced=None, max_namespace_per_subsys=None, fabric="tcp", ndcs=0, npcs=0,
                allowed_hosts=None, do_replicate=False, replication_cluster_id=None, crypto_key=None,
                replication_policy=None, consistency_group=None, internal=False, site=None):
    """Create a volume; ``(volume id, None)`` or ``(False, the reason)``.

    ``site`` (sync replication, design-stretched §9.5): the volume is born on
    that site - the owner node is chosen among the online nodes of the site,
    and an explicit ``host_id_or_name`` must be one of them. Checked before
    anything else (check_create_site, which raises its refusals rather than
    returning them). A node a consistency group or a group policy pins the
    volume to wins over ``site``, as a clone inherits its source: the pin
    is the store every member must share."""
    db_controller = DBController()
    logger.info(f"Adding LVol: {name}")
    if site:
        try:
            site_pool = db_controller.get_pool_by_id_or_name(pool_id_or_name)
        except KeyError:
            return False, f"Pool not found: {pool_id_or_name}"
        check_create_site(db_controller.get_cluster_by_id(site_pool.cluster_id), site, host_id_or_name)
    if max_namespace_per_subsys is None:
        # A namespaced lvol whose new subsystem allows only one namespace can
        # never be joined by later namespaced lvols, silently degenerating to
        # one-subsystem-per-lvol — default to a shareable capacity instead.
        max_namespace_per_subsys = constants.LVO_MAX_NAMESPACES_PER_SUBSYS if namespaced else 1
    if max_namespace_per_subsys > constants.MAX_NAMESPACES_PER_SUBSYSTEM:
        return False, (
            f"max_namespace_per_subsys={max_namespace_per_subsys} exceeds the "
            f"hard limit of {constants.MAX_NAMESPACES_PER_SUBSYSTEM} "
            f"namespaces per subsystem")
    if use_crypto and (do_replicate or replication_cluster_id or replication_policy):
        # Replication is wired inline below rather than through
        # replication_start, so replication_start_error never sees this volume.
        return False, ENCRYPTED_REPLICATION_REFUSAL.format(name)
    if replication_policy:
        # A consistency-group policy pins placement: every member must live in
        # ONE LVS, so a volume created under such a policy is forced onto the
        # group's node BEFORE placement runs (requirement: pin to host before
        # creation). An explicit conflicting --host is an error, not a
        # preference fight.
        # Local import: consistency_group_controller from-imports
        # snapshot_controller internals, and snapshot_controller imports this
        # module — a top-level import here breaks any process that loads
        # snapshot_controller first (every tasks-runner service; see
        # tests/unit/test_controller_import_order.py).
        from simplyblock_core.controllers import consistency_group_controller as _cgc
        from simplyblock_core.controllers import replication_policy_controller as _rpc
        try:
            _policy = _rpc._resolve_policy(replication_policy)
        except KeyError:
            return False, f"Replication policy not found: {replication_policy}"
        if getattr(_policy, "consistency_group", False):
            pinned = _cgc.pinned_node_for_policy(_policy)
            if pinned:
                if host_id_or_name and host_id_or_name != pinned:
                    return False, (
                        f"Volume must be created on node {pinned} — its "
                        f"replication policy {_policy.policy_name} is a "
                        f"consistency group pinned to that node's LVS")
                host_id_or_name = pinned

    cg_group = None
    if consistency_group:
        # Standalone consistency group (design §4.1): ensure the group by name,
        # then pin this volume onto the group's node/LVS BEFORE placement runs,
        # so every member shares one store. The first labeled volume pins the
        # group; later ones are forced onto the pin. A conflicting explicit
        # --host is an error, not a preference fight.
        from simplyblock_core.controllers import consistency_group_controller as _cgc
        try:
            _cg_pool = db_controller.get_pool_by_id_or_name(pool_id_or_name)
        except KeyError:
            return False, f"Pool not found: {pool_id_or_name}"
        try:
            cg_group = _cgc.ensure_group(_cg_pool.cluster_id, consistency_group)
        except _cgc.ConsistencyGroupError as e:
            return False, str(e)
        # Reject before creating the lvol so a full group does not leave an
        # orphan volume behind (the authoritative check is add_member_to_group).
        _open_members = sum(1 for m in (cg_group.members or {}).values()
                            if m.get("removed_seq", 0) == 0)
        if _open_members >= constants.MAX_CONSISTENCY_GROUP_MEMBERS:
            return False, (
                f"consistency group {consistency_group} already has the maximum "
                f"{constants.MAX_CONSISTENCY_GROUP_MEMBERS} members")
        pinned = _cgc.pinned_node_for_group(cg_group)
        if pinned:
            if host_id_or_name and host_id_or_name != pinned:
                return False, (
                    f"Volume must be created on node {pinned} — consistency "
                    f"group {consistency_group} is pinned to that node's LVS")
            host_id_or_name = pinned

    host_node = None
    if host_id_or_name:
        try:
            host_node = db_controller.get_storage_node_by_id(host_id_or_name)
        except KeyError:
            nodes = db_controller.get_storage_nodes_by_hostname(host_id_or_name)
            if len(nodes) > 0:
                host_node = nodes[0]
            else:
                return False, f"Can not find storage node: {host_id_or_name}"
        if host_node.lvol_sync_del():
            logger.info(f"LVol sync delete task on node: {host_node.get_id()}, proceeding anyway")

    try:
        pool = db_controller.get_pool_by_id_or_name(pool_id_or_name)
    except KeyError:
        return False, f"Pool not found: {pool_id_or_name}"

    ops_gate.assert_object_ops_allowed("volume create", cluster_id=pool.cluster_id)

    # Hard product limit on the provisioned size. Deliberately NOT applied to
    # max_size: that is the thin-provisioning growth ceiling and the CLI/CSI
    # pass a large default (1000T) when the user gives none -- capping it
    # rejected every `sbctl volume add` (AWS soak 2026-09-11). Growth is
    # bounded where it happens: resize_lvol enforces MAX_LVOL_SIZE on new_size.
    size_error = object_limits.check_lvol_size(size)
    if size_error:
        events_controller.log_object_limit_reached(
            pool.cluster_id, pool, size_error, limit_key="lvol_size")
        return False, size_error

    cl = db_controller.get_cluster_by_id(pool.cluster_id)

    if not cl.lvol_geometry_enabled:
        if ndcs or npcs:
            logger.warning(f"LVol geometry is disabled on cluster {cl.get_id()}, "
                           f"ignoring ndcs={ndcs}, npcs={npcs}")
        ndcs, npcs = 0, 0

    if (fabric == "tcp" and not cl.fabric_tcp) or (fabric == "rdma" and not cl.fabric_rdma):
        return False,  f"Fabric not available in cluster: {fabric}"

    if cl.status not in Cluster.MUTABLE_STATUSES:
        return False, f"Cluster is not active, status: {cl.status}"

    if internal and lvol_priority_class == constants.QOS_REPLICATION_CLASS_ID:
        # replication receive volume, see snapshot_replication; the caller
        # checked qos_controller.replication_class_available
        pass
    elif lvol_priority_class > 0:
        class_found = False
        for qos_class in db_controller.get_qos(cl.uuid):
            if qos_class.class_id == lvol_priority_class:
                class_found = True
        if not class_found:
            return False, f"QOS class not found: {lvol_priority_class}"

    if uid:
        try:
            lvol = db_controller.get_lvol_by_id(uid)
            if pvc_name:
                lvol.pvc_name = pvc_name
            if name:
                lvol.lvol_name = name
            lvol.write_to_db()
            return uid, None
        except KeyError:
            pass

    ha_type = _volume_ha_type(ha_type, cl)

    max_rw_iops = max_rw_iops or 0
    max_rw_mbytes = max_rw_mbytes or 0
    max_r_mbytes = max_r_mbytes or 0
    max_w_mbytes = max_w_mbytes or 0

    # TTL-cached scans: these feed advisory capacity math and random-vuid
    # dedup only — name uniqueness goes through the O(1) per-pool name index
    # inside validate_add_lvol_func, so a few seconds of staleness here cannot
    # admit a duplicate name (the pool's capacity is likewise read fresh there).
    # Uncached, these two full-DB reads cost seconds per create at a few
    # thousand objects and dominate mass-create runs.
    from simplyblock_core.utils.ttl_cache import (
        cached_mini_lvols,
        cached_mini_snapshots,
    )
    all_lvols = cached_mini_lvols(db_controller)
    all_snaps = cached_mini_snapshots(db_controller)
    result, error = validate_add_lvol_func(name, size, None, pool_id_or_name,
                                           max_rw_iops, max_rw_mbytes, max_r_mbytes, max_w_mbytes)

    if error:
        logger.error(error)
        return False, error

    if pool.has_qos():
        host_node = db_controller.get_storage_node_by_id(pool.qos_host)

    # Effective (client-visible) bytes: LVol.size is the logical size the client
    # sees, never the raw cost of storing it.
    cluster_size_prov = sum([lv.size for lv in all_lvols])
    # Snapshots hold ACTUAL bytes that provisioned sizes do not cover; admit
    # against provisioned + snapshot utilisation, the same model as the
    # pool-level check (see pool_controller.get_cluster_snapshot_utilization).
    cluster_size_prov += pool_controller.get_cluster_snapshot_utilization(
        cl.get_id(), all_snaps=all_snaps)

    dev_count = 0
    snodes = db_controller.get_storage_nodes_by_cluster_id(cl.get_id())
    online_nodes = []
    cluster_size_total_raw = 0
    for node in snodes:
        if node.status == node.STATUS_ONLINE:
            online_nodes.append(node)
            for dev in node.nvme_devices:
                if dev.status == dev.STATUS_ONLINE:
                    dev_count += 1
                    cluster_size_total_raw += dev.size
                    # Inline-checksum fallback layout reserves 6 of every 510 data blocks
                    # per 2 MiB extent for the extended md page + filler. Charge that as
                    # initial utilization rather than reducing reported raw capacity;
                    # the overhead is physical, cluster_size_prov is effective.
                    if cl.inline_checksum and not dev.md_supported:
                        cluster_size_prov += capacity.to_effective(
                            utils.alceml_fallback_overhead_bytes(cl, dev.size), cl)
    # NVMeDevice.size is RAW (physical, parity-inclusive); cluster_size_prov is
    # the sum of provisioned lvol sizes, which is EFFECTIVE. Comparing them
    # directly understated provisioned utilisation by (ndcs+npcs)/ndcs -- 1.5x on
    # a 4+2 cluster -- so prov_cap_crit/prov_cap_warn admitted over-commits they
    # were configured to reject.
    cluster_size_total = capacity.to_effective(cluster_size_total_raw, cl)

    if len(online_nodes) == 0:
        logger.error("No online Storage nodes found")
        return False, "No online Storage nodes found"

    if dev_count == 0:
        logger.error("No NVMe devices found in the cluster")
        return False, "No NVMe devices found in the cluster"
    elif dev_count < 8:
        logger.warning("Number of active cluster devices are less than 8")
        # return False, "Number of active cluster devices are less than 8"

    if host_node and host_node.status != StorageNode.STATUS_ONLINE and not (
            internal and ha_type == "ha" and _lvstore_has_existing_leader(host_node)):
        # A replication landing volume (internal) may be created while the
        # recorded primary is down, on the member that LEADS the lvstore now
        # (bf11 2026-11-03: every landing on the shut-down target primary's
        # lvstore failed "Error creating remote lvol" for 42 min). Only an
        # existing leader counts: nothing is granted for this create.
        mgs = f"Storage node is not online. ID: {host_node.get_id()} status: {host_node.status}"
        logger.error(mgs)
        return False, mgs

    if host_node and host_node.lvstore_status == "in_creation":
        mgs = f"Storage node LVStore is being recreated (restart in progress). ID: {host_node.get_id()}"
        logger.error(mgs)
        return False, mgs

    # Resource floors (simplyblock_core.floors) for the volume's effective
    # scheme -- its own ndcs/npcs when given, the cluster's otherwise --
    # judged on the ONLINE nodes, their data devices and (when used) failure
    # domains. The refusal names the violated floor.
    floor_violations = floors.evaluate(cl, snodes, ndcs=ndcs, npcs=npcs, online_nodes=online_nodes)
    if floor_violations:
        eff_ndcs, eff_npcs = floors.scheme(cl, ndcs, npcs)
        mgs = (f"Cannot create the volume: the cluster is below the resource floors for the "
               f"{eff_ndcs}+{eff_npcs} scheme: " + "; ".join(floor_violations))
        logger.error(mgs)
        return False, mgs

    if cluster_size_total <= 0:
        # Every online device reported zero usable capacity: no meaningful
        # utilisation to compute, and dividing would raise. dev_count > 0 above
        # already proved there are online devices, so this is a real anomaly
        # rather than an empty cluster.
        msg = "Cluster has no effective capacity (online devices report zero size)"
        logger.error(msg)
        return False, msg

    cluster_size_prov_util = int(((cluster_size_prov+size) / cluster_size_total) * 100)

    # Provisioned-capacity thresholds are alarms (cap_monitor raises the
    # cluster_prov_cap_* events), never an admission limit: a thin cluster is
    # full when its devices are, and over-provisioning is what thin means.
    if cl.prov_cap_crit and cl.prov_cap_crit < cluster_size_prov_util:
        logger.warning(f"Cluster provisioned cap critical, util: {cluster_size_prov_util}% "
                       f"of cluster util: {cl.prov_cap_crit} (informational)")

    elif cl.prov_cap_warn and cl.prov_cap_warn < cluster_size_prov_util:
        logger.warning(f"Cluster provisioned cap warning, util: {cluster_size_prov_util}% of cluster util: {cl.prov_cap_warn}")

    if not distr_vuid:
        vuid = utils.get_random_vuid(all_lvols=all_lvols, all_snapshots=all_snaps)
    else:
        vuid = distr_vuid

    if max_size > 0:
        if max_size < size:
            return False, f"Max size:{max_size} must be larger than size {size}"
    else:
        records = db_controller.get_cluster_capacity(cl)
        if records:
            max_size = records[0]['size_total']
        else:
            max_size = size * 10

    logger.info(f"Max size: {utils.humanbytes(max_size)}")
    lvol = LVol()
    lvol.lvol_name = name
    lvol.pvc_name = pvc_name or ""
    lvol.size = int(size)
    lvol.max_size = int(max_size)
    lvol.status = LVol.STATUS_IN_CREATION
    lvol.place_in_pool(pool)
    lvol.create_dt = str(datetime.now())
    lvol.ha_type = ha_type
    lvol.bdev_stack = []
    lvol.uuid = uid or str(uuid.uuid4())
    lvol.guid = utils.generate_hex_string(16)
    lvol.vuid = vuid
    lvol.lvol_bdev = f"LVOL_{vuid}"
    lvol.crypto_bdev = ''
    lvol.comp_bdev = ''

    lvol.lvol_type = 'lvol'
    if lvol_priority_class:
        lvol.lvol_priority_class = lvol_priority_class
    else:
        lvol.lvol_priority_class = 0
    lvol.fabric = fabric

    if not host_node:
        nodes = _get_next_3_nodes(cl.get_id(), lvol.size, all_lvols, namespaced=bool(namespaced),
                                  pool_id=pool.get_id(), site=site or None)
        if not nodes:
            if site:
                return False, (f"No nodes found with enough resources to create the LVol: no online "
                               f"node of site {site} can take it")
            return False, "No nodes found with enough resources to create the LVol"
        host_node = nodes[0]
    elif site and host_node.site != site:
        # Only a pin gets here (an explicit host on another site was refused
        # by check_create_site): the group's store decides the site.
        logger.info("LVol %s: pinned to node %s on site %s; requested site %s not applied",
                    name, host_node.get_id(), host_node.site, site)

    site_activation = activation_gate.site_activation_blocks(cl, host_node)
    if site_activation:
        mgs = f"Cannot create LVol on LVS {host_node.lvstore}: {site_activation}"
        logger.error(mgs)
        return False, mgs

    limit_error = check_lvstore_object_limit(host_node, all_lvols, all_snaps)
    if limit_error:
        logger.error(limit_error)
        events_controller.log_object_limit_reached(
            pool.cluster_id, pool, limit_error,
            limit_key=f"lvstore_objects:{host_node.get_id()}")
        return False, limit_error

    # Create a new subsystem by default unless namespaced is set and an
    # existing subsystem on the host node has a free namespace slot.
    lvol.max_namespace_per_subsys = max_namespace_per_subsys
    ret, error = _resolve_lvol_subsystem(lvol, host_node, cl, namespaced, all_lvols,
                                         internal=internal)
    if not ret:
        logger.error(error)
        return False, error

    fabric_error = _fabric_error(db_controller, host_node, ha_type, fabric)
    if fabric_error:
        return False, fabric_error

    lvol.hostname = host_node.hostname
    lvol.node_id = host_node.get_id()
    lvol.lvs_name = host_node.lvstore
    lvol.subsys_port = host_node.get_lvol_subsys_port(host_node.lvstore)
    lvol.top_bdev = f"{lvol.lvs_name}/{lvol.lvol_bdev}"
    lvol.base_bdev = lvol.top_bdev
    lvol.ndcs, lvol.npcs = _lvol_geometry(cl, ndcs, npcs)
    lvol.do_replicate = bool(do_replicate)
    if lvol.do_replicate:
        if replication_cluster_id:
            replication_cluster = db_controller.get_cluster_by_id(replication_cluster_id)
            if not replication_cluster:
                return False, f"Replication cluster not found: {replication_cluster_id}"
        else:
            replication_cluster_id = cl.snapshot_replication_target_cluster
        # Namespaced siblings MUST replicate to the same target node.
        # A fail-over copy preserves the volume's NQN (its nsid is assigned
        # afresh by the destination), so all
        # volumes sharing a subsystem land in the SAME subsystem on the
        # target. Picking the destination purely by capacity scattered
        # siblings across the target cluster's nodes, which splits one
        # shared subsystem across unrelated primaries: each advertises the
        # same NQN with only its own subset of namespaces, and the copies
        # collide when a sibling's nsid is already taken there (soak case 7,
        # run 20260824_215758: 14 of 20 namespaces failed over, the 15th
        # died in add_ns).
        sibling_node_id = _sibling_replication_node(lvol, cl, all_lvols)
        if sibling_node_id:
            logger.info(
                f"LVol {lvol.lvol_name} shares subsystem {lvol.nqn} with an "
                f"already-replicating sibling; using its replication node "
                f"{sibling_node_id} so the shared subsystem is not split")
            lvol.replication_node_id = sibling_node_id
        else:
            r_node = _pick_replication_node(db_controller, replication_cluster_id, lvol.size)
            if r_node is None:
                return False, f"No replication node available in cluster {replication_cluster_id}"
            lvol.replication_node_id = r_node.get_id()

    lvol_dict: dict = {
        "type": "bdev_lvol",
        "name": lvol.lvol_bdev,
        "params": {
            "name": lvol.lvol_bdev,
            "size_in_mib": utils.convert_size(lvol.size, 'MiB'),
            "lvs_name": lvol.lvs_name,
            "lvol_priority_class": 0
        }
    }

    if lvol.ndcs or lvol.npcs:
        lvol_dict["params"]["ndcs"] = lvol.ndcs
        lvol_dict["params"]["npcs"] = lvol.npcs

    lvol_dict["params"]["lvol_priority_class"] = qos_controller.wire_priority_class(
        cl.uuid, lvol.lvol_priority_class)

    lvol.bdev_stack = [lvol_dict]

    if use_crypto:
        lvol.crypto_bdev = f"crypto_{lvol.lvol_bdev}"
        lvol.bdev_stack.append({
            "type": "crypto",
            "name": lvol.crypto_bdev,
            "params": {
                "name": lvol.crypto_bdev,
                "base_name": lvol.top_bdev
            }
        })
        lvol.lvol_type += ',crypto'
        lvol.top_bdev = lvol.crypto_bdev

    # Allowed hosts / DH-HMAC-CHAP config that applies only if this lvol ends
    # up OWNING a new subsystem — a namespaced lvol that joins an existing
    # subsystem inherits that subsystem's host configuration instead. Computed
    # up front (key generation can fail with a user-facing error); whether it
    # applies is decided inside the slot-claim transaction below.
    standalone_allowed_hosts = None
    if pool.dhchap:
        # Pool-level DHCHAP: inherit allowed hosts from pool (no per-host key generation)
        standalone_allowed_hosts = [{"nqn": h} for h in pool.allowed_hosts]
    elif allowed_hosts:
        # Legacy per-lvol host restriction with pool.sec_options key generation
        host_entries = _build_host_entries(allowed_hosts, pool.sec_options or None)
        if isinstance(host_entries, tuple):
            return host_entries  # (False, error_message)
        standalone_allowed_hosts = host_entries

    logger.info("[DHCHAP-DEBUG] create_lvol: pool_uuid=%s, pool.dhchap=%s, "
                "allowed_hosts=%s, pool.dhchap_key=%s",
                lvol.pool_uuid, pool.dhchap,
                lvol.allowed_hosts,
                bool(pool.dhchap_key) if pool.dhchap else "N/A")

    if use_crypto:
        with create_kms_connection(cl) as kms:
            try:
                if crypto_key is None:
                    kms.create_data_encryption_keys(
                        lvol_dek_path(cl.get_id(), lvol.get_id()),
                        pool_kek_name(pool.get_id()),
                    )
                else:
                    kms.import_data_encryption_keys(
                        lvol_dek_path(cl.get_id(), lvol.get_id()),
                        pool_kek_name(pool.get_id()),
                        crypto_key,
                    )
                logger.info("Created lvol keys")
            except KMSException:
                msg = "Failed to create lvol keys"
                logger.exception(msg)
                return False, msg

    # ONE FDB transaction: pick the namespace slot and persist the record
    # (STATUS_IN_CREATION) together. The record itself is the slot claim, so
    # a concurrent create/clone conflict-retries and recounts with this
    # record visible instead of racing it for the same last slot
    # (_resolve_lvol_subsystem above was only the advisory early-fail check).
    # A consistency group's member takes the group's subsystem when it has a
    # free slot (cg_colocation, design §4): create-time forcing.
    group_nqn = ""
    if cg_group is not None and namespaced:
        from simplyblock_core.controllers import cg_colocation as _cgl
        _members = []
        for _mid in (cg_group.members or {}):
            try:
                _members.append(db_controller.get_lvol_by_id(_mid))
            except KeyError:
                continue
        group_nqn = _cgl.group_subsystem_nqn(cg_group, _members)
    try:
        db_controller.claim_lvol_ns_slot(
            lvol, host_node, bool(namespaced),
            standalone_nqn=cl.nqn + ":lvol:" + lvol.uuid,
            standalone_allowed_hosts=standalone_allowed_hosts,
            internal=internal, prefer_nqn=group_nqn)
    except (SubsystemCapacityError, SyncLeadershipMovingError) as e:
        logger.error(str(e))
        return False, str(e)

    _realign_replication_node_after_claim(lvol, cl)

    if ha_type == "single":
        if host_node.status == StorageNode.STATUS_ONLINE:
            # INNER per-node lock. The create path took no lock at all,
            # although lvstore_op_lock documents that it "guarantees no two
            # object operations (create/delete/resize of any
            # lvol/snapshot/clone) mutate the lvstore on a node at the same
            # time" -- delete and resize took it, create did not, so a
            # create could interleave with another object's delete on the
            # same node and race the replica blob-tree mutation.
            with snapshot_controller.lvstore_op_lock(
                    host_node.cluster_id, lvol.lvs_name,
                    node_id=host_node.get_id()):
                lvol_bdev, error = add_lvol_on_node(lvol, host_node)
            if error:
                # Guarded: add_lvol_on_node can fail AFTER _create_bdev_stack
                # produced the blob. The HA branch below has always checked for
                # that; this one erased the record unconditionally, orphaning
                # the bdev in SPDK whenever the rollback could not remove it.
                rollback_create_record(lvol)
                return False, error

            lvol.nodes = [host_node.get_id()]
            lvol.lvol_uuid = lvol_bdev['uuid']
            lvol.blobid = lvol_bdev['driver_specific']['lvol']['blobid']
        else:
            msg = f"Host node in not online: {host_node.get_id()}"
            logger.error(msg)
            rollback_create_record(lvol)
            return False, msg

    if ha_type == "ha":
        # OUTER chain lock: serialize this create + every replica
        # registration against any other operation on the same chain.
        # The create path took no chain lock, so a create/clone could
        # interleave with a delete or resize elsewhere in the chain while
        # it walked the same blob structure -- delete and resize have held
        # this lock all along. Keyed on the chain root; for a brand new
        # volume that is its own uuid (clones go through
        # snapshot_controller, which already locks the parent chain).
        with snapshot_controller.object_mutation_lock(cl.get_id(), lvol.uuid):
            from simplyblock_core.storage_node_ops import (
                check_non_leader_for_operation,
                execute_on_leader_with_failover,
                find_leader_with_failover,
            )

            # Build nodes list (every instance of the LVS: role_secondary_ids)
            secondary_ids = role_secondary_ids(host_node)
            lvol.nodes = [host_node.get_id()] + secondary_ids

            all_nodes = [host_node]
            for sid in secondary_ids:
                try:
                    all_nodes.append(db_controller.get_storage_node_by_id(sid))
                except KeyError:
                    pass

            # Step 1: Pre-check all non-leaders BEFORE executing on leader
            if host_node.status == StorageNode.STATUS_ONLINE:
                primary_node, non_leaders = find_leader_with_failover(all_nodes, lvol.lvs_name)
            else:
                # Landing create with the primary down (admitted above only
                # with an existing leader): route to that leader, grant none.
                primary_node, non_leaders = find_leader_with_failover(
                    all_nodes, lvol.lvs_name, recover=False)
            if primary_node is None:
                msg = "No leader available for lvol create"
                logger.error(msg)
                rollback_create_record(lvol)
                return False, msg

            precheck_started = time.time()
            secondary_nodes = []
            for nl in non_leaders:
                # Under the chain lock: wait out a peer restart rather
                # than fragmenting [create + registers] across
                # processes. Bounded, so a wedged restart still falls
                # back to durable deferral.
                action = check_non_leader_for_operation(
                    nl.get_id(), lvol.lvs_name, operation_type="create",
                    leader_op_completed=False, all_nodes=all_nodes,
                    wait_for_restart=constants.DEFERRED_LEG_RESTART_WAIT_SEC)
                if action == "reject":
                    msg = f"Cannot create lvol: non-leader {nl.get_id()[:8]} unreachable but fabric healthy"
                    logger.error(msg)
                    rollback_create_record(lvol)
                    return False, msg
                elif action == "proceed":
                    secondary_nodes.append(nl)
                else:
                    # "queue", "skip", or any other non-proceed verdict: DB-backed
                    # deferral (NOT the in-memory drain queue: that is per-process
                    # and dies with it — incident 2026-07-10 lost a tertiary
                    # registration this way). "skip" used to drop the registration
                    # entirely on the assumption that node-restart recovery would
                    # rebuild it — but the verdict can be stale/wrong while the
                    # node is actually up (run 20260721-213609: LVOL_109's
                    # secondary answered add_ns 200ms later, yet was never
                    # registered; every later snapshot of it failed). The sync-op
                    # runner applies the registration once the node is
                    # serviceable; a registration the restart flow already
                    # replayed is idempotent.
                    tasks_controller.add_lvol_sync_op_task(
                        host_node.cluster_id, nl.get_id(), lvol.get_id(),
                        "register", secondary_index=_lvol_secondary_index(lvol, nl))

            # Step 2: Execute on leader (with failover on failure)
            def _create_on_leader(leader):
                with snapshot_controller.lvstore_op_lock(
                        leader.cluster_id, lvol.lvs_name,
                        node_id=leader.get_id()):
                    lvol_bdev, error = add_lvol_on_node(lvol, leader)
                if error:
                    raise RuntimeError(error)
                return lvol_bdev

            success, actual_leader, result = execute_on_leader_with_failover(
                all_nodes, lvol.lvs_name, _create_on_leader, known_leader=primary_node,
                recover=host_node.status == StorageNode.STATUS_ONLINE)
            if not success:
                logger.error(f"Failed to create lvol on leader: {result}")
                # If a leader attempt got far enough to create the blob, its
                # rollback issued the ASYNC initial delete and flipped the record
                # to in_deletion (_fail_after_bdev / _create_bdev_stack). Keep the
                # record: the lvol monitor's delete state machine owns completing
                # that delete (poll → finish → sync replicas). Erasing it here
                # orphaned the async delete with no sync follow-up — 27 open
                # delete windows in run 20260721-213609. That check now lives in
                # rollback_create_record, which every create/clone rollback uses.
                rollback_create_record(lvol)
                return False, str(result)

            lvol_bdev = result
            lvol.lvol_uuid = lvol_bdev['uuid']
            lvol.blobid = lvol_bdev['driver_specific']['lvol']['blobid']

            secondary_nodes = _replicas_after_leader_failover(
                lvol, host_node, primary_node, actual_leader, secondary_nodes)

            # Step 3: Execute registration on non-leaders that passed pre-check.
            # The Step-1 verdict is reused while fresh: re-sweeping the data-plane
            # quorum seconds after the pre-check re-verifies unchanged state and
            # doubled the probe cost of every create. Only when the leader op took
            # long enough for connectivity to plausibly have moved do we re-check
            # (and then with leader_op_completed=True, which unlocks the
            # kill_and_wait handling the second pass exists for).
            stale_precheck = (time.time() - precheck_started) > 30
            for sec in secondary_nodes:
                reg_index = _lvol_secondary_index(lvol, sec)
                action = "proceed" if not stale_precheck else check_non_leader_for_operation(
                    sec.get_id(), lvol.lvs_name, operation_type="create",
                    leader_op_completed=True, all_nodes=all_nodes,
                    wait_for_restart=constants.DEFERRED_LEG_RESTART_WAIT_SEC)
                if action == "proceed":
                    try:
                        with snapshot_controller.lvstore_op_lock(
                                sec.cluster_id, lvol.lvs_name,
                                node_id=sec.get_id()):
                            lvol_bdev, error = add_lvol_on_node(
                                lvol, sec, is_primary=False,
                                secondary_index=reg_index)
                    except Exception as e:
                        # e.g. PreconditionError from the per-node lvstore lock —
                        # the node can die while this op WAITS for the lock (the
                        # holder is stuck RPC-ing the same dead node).
                        lvol_bdev, error = None, str(e)
                    if error:
                        # Node-attributable failure between the pre-check and now
                        # (died mid-registration or while waiting on its per-node
                        # lock). Do NOT roll the whole create back: the leader op
                        # succeeded and the remaining replicas (e.g. the tertiary)
                        # must still be registered. Defer this node's registration
                        # to the durable sync-op task and CONTINUE — the volume
                        # converges to full redundancy when the node returns.
                        # WARNING, not ERROR: the create still succeeds — an
                        # ERROR line makes harnesses retry a committed create
                        # (name-unique loop, 2026-07-10 soak).
                        logger.warning(
                            "Registration of lvol %s on non-leader %s failed (%s); "
                            "deferring to sync-op task and continuing with the "
                            "remaining replicas", lvol.get_id(), sec.get_id()[:8], error)
                        tasks_controller.add_lvol_sync_op_task(
                            host_node.cluster_id, sec.get_id(), lvol.get_id(),
                            "register", secondary_index=reg_index)
                else:
                    # "kill_and_wait", "queue", "skip", "reject": the leader op is
                    # already committed, so a registration that cannot run NOW must
                    # never be dropped — defer every non-proceed verdict to the
                    # durable sync-op task (a silently skipped registration leaves
                    # the replica permanently missing and fails every later
                    # snapshot of the volume on that node; run 20260721-213609,
                    # LVOL_109).
                    if action == "kill_and_wait":
                        logger.warning("Non-leader %s needs kill+restart for lvol create", sec.get_id()[:8])
                    tasks_controller.add_lvol_sync_op_task(
                        host_node.cluster_id, sec.get_id(), lvol.get_id(),
                        "register", secondary_index=reg_index)

    lvol.status = LVol.STATUS_ONLINE
    lvol.write_to_db(db_controller.kv_store)
    lvol_events.lvol_create(lvol)

    # The volume is online and its create event is out: from here a raised
    # RPC failure must not turn into a failed create, or callers retry a
    # create that already committed (SFAM-2834).
    try:
        # set QOS
        if max_rw_iops >= 0 or max_rw_mbytes >= 0 or max_r_mbytes >= 0 or max_w_mbytes >= 0:
            set_lvol(lvol.uuid, max_rw_iops, max_rw_mbytes, max_r_mbytes, max_w_mbytes)

        if pool.allowed_hosts:
            for host_nqn in pool.allowed_hosts:
                logger.info(f"Adding host {host_nqn} to lvol {lvol.get_id()}")
                add_host_to_lvol(lvol.get_id(), host_nqn)
    except RPCException as e:
        logger.error("Volume %s created but QoS/allowed-host setup failed: %s", lvol.get_id(), e)
        return lvol.uuid, f"Volume created but QoS/allowed-host setup failed: {e}"

    if replication_policy:
        # Optional at create time: assigning a policy configures replication for
        # the volume (destination, cadence and mode all come from the policy).
        # Imported here because replication_policy_controller imports this module.
        from simplyblock_core.controllers import replication_policy_controller
        try:
            replication_policy_controller.attach_policy(lvol.get_id(), replication_policy)
        except Exception as e:
            # The volume itself is created and usable; surface the failure
            # instead of silently leaving it unreplicated.
            logger.error("Volume %s created but replication policy %s could not be "
                         "attached: %s", lvol.get_id(), replication_policy, e)
            return lvol.uuid, f"Volume created but replication policy could not be attached: {e}"

    if cg_group is not None:
        # Atomic-join (design §4.1, P0-3): the volume joined its group in the
        # same operation that created it. Placement was already pinned above, so
        # this only opens the member's epoch.
        from simplyblock_core.controllers import consistency_group_controller as _cgc
        try:
            _cgc.add_member_to_group(cg_group, lvol)
            lvol.group_id = cg_group.get_id()
            lvol.write_to_db(db_controller.kv_store)
        except _cgc.ConsistencyGroupError as e:
            logger.error("Volume %s created but could not join consistency group "
                         "%s: %s", lvol.get_id(), consistency_group, e)
            return lvol.uuid, f"Volume created but could not join consistency group: {e}"
        if group_nqn and lvol.nqn != group_nqn:
            # The group's subsystem was full: flip a non-member out of it and
            # this (brand-new, not yet attached) volume in -- when namespace
            # moves are enabled; otherwise the member stays in its own
            # subsystem (best effort, as before) and the reason is logged.
            from simplyblock_core.controllers import cg_colocation as _cgl
            outcome = _cgl.colocate_new_member(cg_group, lvol, group_nqn)
            logger.info("Consistency group %s: new member %s not in the group's "
                        "subsystem %s: %s", cg_group.get_id()[:8], lvol.get_id(),
                        group_nqn, outcome)

    return lvol.uuid, None


def _create_bdev_stack(lvol, snode, is_primary=True):
    rpc_client = snode.rpc_client()

    created_bdevs = []
    for bdev in lvol.bdev_stack:
        type = bdev['type']
        name = bdev['name']
        params = bdev['params']
        # Idempotency probe per stack bdev. A by-name bdev_get_bdevs resolves
        # names, aliases and uuids server-side and returns [] / an -ENODEV
        # error (→ None) when absent — equivalent to the previous full-dump
        # membership test, but O(1) instead of serializing every bdev on the
        # node into the response (the dump grows with lvol count and was the
        # single largest cost of mass creates).
        if rpc_client.bdev_get(name):
            continue

        ret = None
        error = None
        try:
            if type == "bmap_init":
                ret = rpc_client.ultra21_lvol_bmap_init(**params)

            elif type == "ultra_lvol":
                ret = rpc_client.ultra21_lvol_mount_lvol(**params)

            elif type == "crypto":
                db_controller = DBController()
                cluster = db_controller.get_cluster_by_id(snode.cluster_id)
                ret = _create_crypto_lvol(rpc_client, lvol, cluster)

            elif type == "bdev_lvstore":
                from simplyblock_core.storage_node_ops import lvstore_create_params
                ret = rpc_client.create_lvstore(**lvstore_create_params(params))

            elif type == "bdev_lvol":
                if is_primary:
                    try:
                        ret = rpc_client.create_lvol(**params)
                    except RPCException:
                        # The bdev may already exist from a prior pass through
                        # this function (the subsystem-full retry in
                        # add_lvol_on_node re-enters _create_bdev_stack after
                        # the bdev was created but nvmf_subsystem_add_ns
                        # failed).  The idempotency probe above uses the bare
                        # stack name which doesn't resolve for lvol bdevs
                        # (SPDK registers them as lvstore/lvol_name).
                        ret = rpc_client.bdev_get(f"{lvol.lvs_name}/{name}")
                        if not ret:
                            raise
                else:
                    from simplyblock_core.controllers.lvol_register import register_lvol
                    ret = register_lvol(
                        rpc_client, lvol.lvol_bdev, lvol.lvs_name, lvol.lvol_uuid, lvol.blobid,
                        qos_controller.wire_priority_class(snode.cluster_id, lvol.lvol_priority_class),
                        cluster_id=snode.cluster_id, node_label=snode.get_id())

            elif type == "bdev_lvol_clone":
                if is_primary:
                    try:
                        ret = rpc_client.lvol_clone(**params)
                    except RPCException:
                        # Same prior-pass adoption as the bdev_lvol branch above.
                        ret = rpc_client.bdev_get(f"{lvol.lvs_name}/{name}")
                        if not ret:
                            raise
                else:
                    ret = rpc_client.bdev_lvol_clone_register(
                        lvol.lvol_bdev, lvol.snapshot_name, lvol.lvol_uuid, lvol.blobid)
                    if ret:
                        # clone_register ACKNOWLEDGES before the bdev is
                        # examinable (the same async false-success family as
                        # remove_ns in the PVC-expand and case-3 incidents). The
                        # very next step adds this bdev to the nvmf subsystem, and
                        # racing the registration lost every time on the fail-over
                        # of namespaced volumes: peer add_ns -32602 with the
                        # subsystem EMPTY, while the bdev existed moments later
                        # (run 20260825_122423, LVS_13/LVOL_121). Poll until the
                        # bdev is really there before letting add_ns proceed.
                        bdev_name = f"{lvol.lvs_name}/{lvol.lvol_bdev}"
                        for _ in range(40):
                            if rpc_client.bdev_get(bdev_name):
                                break
                            time.sleep(0.5)
                        else:
                            logger.error(
                                f"clone_register acknowledged but {bdev_name} did "
                                f"not appear within 20s on the peer")
                            ret = None
                # bdev_lvol_clone/_clone_register take no class, so a clone
                # would run in Default regardless of its record; apply it here.
                wire_class = qos_controller.wire_priority_class(
                    snode.cluster_id, lvol.lvol_priority_class)
                if ret and wire_class:
                    try:
                        rpc_client.bdev_lvol_set_priority_class(
                            f"{lvol.lvs_name}/{lvol.lvol_bdev}", wire_class)
                    except RPCException as e:
                        logger.warning(f"Failed to set priority class {wire_class} on clone "
                                       f"{lvol.lvol_bdev} on {snode.get_id()}: {e}")

            else:
                logger.debug(f"Unknown BDev type: {type}")
                continue
        except RPCException as e:
            # Fall through to the stack rollback below — it is the only
            # thing that removes the bdevs this loop already created.
            error = str(e)

        if ret:
            bdev['status'] = "created"
            created_bdevs.append(bdev)
        else:
            if created_bdevs:
                # rollback
                _remove_bdev_stack(created_bdevs[::-1], rpc_client)
                # If the rollback tore down a blob-carrying bdev on the
                # primary, it fired the ASYNC initial delete — that delete
                # must be completed by the monitor's state machine (poll →
                # finish → sync replicas), so flip the record to in_deletion
                # here. Callers must not erase the record in this state (see
                # add_lvol_ha's leader-failure branch).
                if is_primary and any(
                        b['type'] in ("bdev_lvol", "bdev_lvol_clone")
                        for b in created_bdevs):
                    try:
                        lvol.status = LVol.STATUS_IN_DELETION
                        lvol.write_to_db(DBController().kv_store)
                    except Exception:
                        logger.exception(
                            "failed to persist in_deletion after stack "
                            "rollback for %s", lvol.get_id())
            return False, f"Failed to create BDev: {name}" + (f": {error}" if error else "")

    return True, None


def _resolve_namespaced_subsystem(lvol, rpc_client, snode):
    """Return True if ``lvol`` should follow the standalone subsystem-create
    path (i.e. ``lvol.namespace`` ends up empty), False if it should attach to
    the pre-existing subsystem named by ``lvol.nqn``.

    The gone-or-full cases (a concurrent lvol-delete tore the subsystem down
    after ``snapshot_controller.clone()`` picked it via
    ``get_next_available_subsystem_on_node``, or it filled up meanwhile) are
    handled where they surface: ``nvmf_subsystem_add_ns`` rejects the add and
    the -32602 fallback in ``add_lvol_on_node`` re-resolves to another
    subsystem (or downgrades to standalone) and retries. This function used to
    pre-verify via ``subsystem_list`` — a full ``nvmf_get_subsystems`` dump
    whose response grows with total lvol count, paid on EVERY create to catch
    a race that occurs at most once per max_namespaces creates. Trust the CP's
    own record and let the error path pay the dump only when it actually fires.

    EXCEPT that "someone else already created it" is only true PER NODE. The
    record says the volume shares a subsystem; it says nothing about whether
    THIS node has that subsystem yet. On the primary a wrong guess self-heals
    (the -32602 fallback re-resolves and retries), but a REPLICA has no such
    fallback -- its nsid is dictated by the primary -- so it fails the whole
    create/fail-over with "subsystem does not exist on <node>" (case 7,
    run 20260826_214011: the very first namespaced fail-over died this way,
    on a peer whose subsystem had never been created). So for a shared
    subsystem, ask the node itself. The probe is the nqn-FILTERED
    nvmf_get_subsystems, not the full dump this docstring warns about.
    """
    if not lvol.namespace:
        return True                     # dedicated subsystem: always create
    try:
        return not rpc_client.subsystem_get(lvol.nqn)
    except Exception as e:              # noqa: BLE001 - probe must not decide
        logger.warning("Could not probe subsystem %s on %s (%s); assuming it "
                       "exists, as the record implies", lvol.nqn,
                       snode.get_id()[:8], e)
        return False


def _fail_after_ns(lvol, rpc_client, nsid, msg, is_primary=True):
    """Rollback for a failure that happens AFTER the namespace was attached.

    _fail_after_bdev alone removes the bdev stack, which used to be the whole
    rollback because every failure it covered happened before the namespace
    existed -- the listener was published first. Now that the namespace goes on
    before the listener, leaving it behind would point a live namespace at a
    bdev the rollback is about to delete, which is the resurrected-namespace
    state the delete flow already guards against (reads on it answered INTERNAL
    DEVICE ERROR, incident 2026-07-14).
    """
    if nsid:
        # remove_ns is asynchronous inside SPDK: it can return success and
        # defer the actual removal, which is why the delete path confirms with
        # _confirm_namespace_removed rather than trusting the return. Deleting
        # the bdev while the subsystem still references its namespace is the
        # stale-namespace state this rollback exists to avoid, so an
        # unconfirmed removal must NOT fall through to the bdev delete.
        try:
            removed = bool(rpc_client.nvmf_subsystem_remove_ns(lvol.nqn, nsid))
            confirmed = False
            if removed:
                confirmed, _ = _confirm_namespace_removed(rpc_client, lvol.nqn, nsid)
        except Exception:
            logger.exception("rollback of namespace nsid=%s on %s failed for %s",
                             nsid, lvol.nqn, lvol.get_id())
            removed = confirmed = False
        if not confirmed:
            logger.error(
                "Namespace nsid=%s still on %s after rollback (removed=%s); leaving "
                "the bdev in place -- deleting it under a live namespace is the "
                "state the rollback is meant to prevent. Original failure: %s",
                nsid, lvol.nqn, removed, msg)
            lvol.status = LVol.STATUS_IN_DELETION
            try:
                lvol.write_to_db(DBController().kv_store)
            except Exception:
                logger.exception("failed to mark %s in_deletion", lvol.get_id())
            return False, (f"{msg}; rollback incomplete: namespace nsid={nsid} "
                           f"still on {lvol.nqn}")
    return _fail_after_bdev(lvol, rpc_client, msg, is_primary=is_primary)


def _mark_in_deletion(db_controller, lvol, snode):
    """Persist ``lvol``'s deletion intent (delete_lvol). Sync replication: under
    the LVS's site-rule lock and field-scoped - a promote opening the volume
    holds that lock from its status check to its record, so the transition
    never lands between the two (the opened paths would stay up while the
    volume is torn down), and this copy of the volume never overwrites the
    promote's record. Returns the volume as stored."""
    from simplyblock_core import storage_node_ops
    if not storage_node_ops._sync_site(snode):
        lvol.status = LVol.STATUS_IN_DELETION
        lvol.write_to_db(db_controller.kv_store)
        return lvol
    with storage_node_ops.sync_site_rule_locks(snode.cluster_id, [lvol.lvs_name]):
        fresh = db_controller.atomic_update(
            lvol, lambda v: setattr(v, "status", LVol.STATUS_IN_DELETION))
    if fresh is None:
        raise KeyError(f"LVol {lvol.get_id()} not found")
    return fresh


def _replicas_after_leader_failover(lvol, host_node, planned_leader, actual_leader,
                                    replicas):
    """The registration targets once the create has landed on ``actual_leader``.

    ``replicas`` was planned against ``planned_leader``. When the create failed
    there and execute_on_leader_with_failover retried it on a new leader, that
    new leader is in the plan as a replica. Registering on it again fails with
    "File exists", and the replica rollback then deleted the blob by name: the
    only copy of the volume. Run bf12 2026-11-04 23:19, LVS_22/LVOL_1744: the
    record survived without a blob, the sync-op repair failed on ENOENT
    forever, and every restart of the old leader aborted on the missing bdev.

    The new leader is dropped. The planned leader is now a replica that just
    failed an operation, so its registration goes to the durable sync-op task
    rather than being attempted inline.
    """
    if actual_leader is None or planned_leader is None \
            or actual_leader.get_id() == planned_leader.get_id():
        return replicas
    logger.warning(
        "lvol %s was created on %s after leadership moved from %s; "
        "registering the replicas against the new leader",
        lvol.get_id(), actual_leader.get_id()[:8], planned_leader.get_id()[:8])
    tasks_controller.add_lvol_sync_op_task(
        host_node.cluster_id, planned_leader.get_id(), lvol.get_id(),
        "register", secondary_index=_lvol_secondary_index(lvol, planned_leader))
    return [n for n in replicas if n.get_id() != actual_leader.get_id()]


def _replica_rollback_would_hit_leader(lvol, rpc_client):
    """Whether the node behind ``rpc_client`` leads ``lvol``'s lvstore.

    A replica rollback deletes by bdev NAME. On the leader that name is the
    volume's real blob, never a leftover of the failed registration, so the
    rollback must not run there. An unanswered query counts as not the leader,
    the behaviour this guard replaces.
    """
    try:
        lvs = rpc_client.get_lvstore(lvol.lvs_name)
    except Exception:                       # noqa: BLE001 - best effort
        return False
    return isinstance(lvs, dict) and lvs.get("lvs leadership") is True


def _fail_after_bdev(lvol, rpc_client, msg, is_primary=True):
    """Rollback an in-progress add_lvol_on_node after _create_bdev_stack has
    already produced a bdev/blob. Without this, a post-bdev-stack failure (a
    missing namespaced subsystem, a listener add error, an add_ns error) leaves
    the SPDK clone-blob in place, which then blocks the parent snapshot delete
    with "vbdev_lvol_destroy: ... has N clones". Logs but does not raise on
    rollback failure so the caller still sees the original error.

    ``is_primary`` decides HOW the bdev goes away. A REPLICA's blob is a
    registration, not the leader's copy, and the leader-gated async delete is
    refused there -- "Deleting async lvol on non-leader lvs" -- so the
    rollback silently left the bdev AND its namespace behind. Those leftovers
    poison the next attempt: the peer's shared subsystem keeps namespaces at
    nsids the primary (starting clean) later hands to OTHER volumes, and every
    subsequent fail-over is rejected with "wanted nsid=1 ... holds=[(1, <other
    volume>), ...]" -- 4 stale namespaces on the peer in case 7 run
    20260826_221806. Replicas therefore roll back with a SYNC delete, and the
    namespace is dropped first so nothing of this attempt survives in the
    subsystem.

    The deletion intent is persisted FIRST, before any teardown RPC. It used to
    be written after ``_remove_bdev_stack`` and inside the same ``try``, so a
    rollback whose RPCs raised never reached the status write -- and the
    caller's ``release_lvol_ns_slot`` then erased a record whose blob was still
    on the node, with no delete event ever logged. Persisting the intent up
    front makes that unrepresentable: from here on the record is only ever
    removed by the monitor's delete state machine, which has to confirm the
    teardown first.

    A replica rollback on the node that leads the lvstore is refused: there
    the bdev name is the volume's real blob (see _replicas_after_leader_failover).
    """
    if not is_primary and _replica_rollback_would_hit_leader(lvol, rpc_client):
        logger.error(
            "rollback: not tearing down %s for lvol %s: the node leads %s, so "
            "the bdev is the volume's own blob, not a leftover of this "
            "registration (%s)", lvol.top_bdev, lvol.get_id(), lvol.lvs_name, msg)
        return False, msg
    db_controller = DBController()
    try:
        lvol.status = LVol.STATUS_IN_DELETION
        lvol.write_to_db(db_controller.kv_store)
    except Exception:
        logger.exception(
            "rollback: could not persist in_deletion for %s -- its bdev may "
            "survive this failed create", lvol.get_id())

    try:
        try:
            subsystem = rpc_client.subsystem_get(lvol.nqn)
            for ns in ((subsystem or {}).get("namespaces") or []):
                if ns.get("bdev_name") == lvol.top_bdev:
                    logger.info("rollback: removing namespace nsid=%s (%s) left "
                                "by the failed attempt",
                                ns.get("nsid"), lvol.top_bdev)
                    rpc_client.nvmf_subsystem_remove_ns(lvol.nqn, ns.get("nsid"))
        except Exception:                       # noqa: BLE001 - best effort
            logger.exception("rollback: could not clear the namespace for %s",
                             lvol.get_id())
        if not _remove_bdev_stack(lvol.bdev_stack[::-1], rpc_client, sync=not is_primary):
            logger.error(
                "rollback of bdev stack incomplete for %s; the record stays "
                "in_deletion for lvol_monitor to finish", lvol.get_id())
    except Exception:
        logger.exception("rollback of bdev stack failed for %s", lvol.get_id())
    return False, msg


#: Width of the controller-id window reserved for each path of a shared
#: subsystem. Every path must hand out cntlids from a DISJOINT window: the
#: host rejects a controller that presents an already-seen cntlid for the
#: same subsystem ("Duplicate cntlid N with nvmeX, subsys ..., rejecting")
#: and that path is then silently missing for the lifetime of the
#: connection — `nvme connect` reports success, the target establishes
#: qpairs, but the namespace never joins the multipath head. Incident
#: 2026-08-09: volumes 78726d0e / 3f171cfb / a2d300d3 ran permanently at
#: 2 of 3 paths this way.
LVOL_CNTLID_WINDOW = 1000


def lvol_min_cntlid(path_index: int) -> int:
    """``min_cntlid`` for the subsystem path at ``path_index`` in ``lvol.nodes``.

    0 (primary) -> 1, 1 (secondary) -> 1000, 2 (tertiary) -> 2000, ...

    Single source of truth on purpose. Each call site used to carry its own
    formula — ``1000 * (secondary_index + 1)`` on the create path versus
    ``1 + 1000 * ha_inode_self`` on the restart path — so the same node could
    be given a different window depending on which flow (re)created its
    subsystem.
    """
    return 1 if path_index <= 0 else LVOL_CNTLID_WINDOW * path_index


def _lvol_path_index(lvol, node) -> int:
    """Position of ``node`` among the lvol's paths (0 = primary/leader).

    A node that is not in ``lvol.nodes`` gets the next window ABOVE every
    assigned one rather than index 0. The previous fallback collapsed every
    unknown node onto the primary's window, which is precisely the cntlid
    collision described on LVOL_CNTLID_WINDOW.
    """
    node_id = node.get_id()
    nodes = getattr(lvol, "nodes", None) or []
    if node_id in nodes:
        return nodes.index(node_id)
    # `nodes` may not be populated yet (early create, legacy record). The
    # leader is still identifiable, and it legitimately owns window 0.
    if node_id == getattr(lvol, "node_id", None):
        return 0
    fallback = max(len(nodes), 1)
    logger.error(
        "Node %s is not among lvol %s paths %s — assigning cntlid window "
        "%s to avoid colliding with an assigned path",
        node_id, lvol.get_id(), nodes, lvol_min_cntlid(fallback))
    return fallback


def _lvol_secondary_index(lvol, node):
    """Position of ``node`` among the lvol's non-leaders (0 = secondary,
    1 = tertiary) — determines the subsystem cntlid range (1000/2000)."""
    return max(_lvol_path_index(lvol, node) - 1, 0)


def add_lvol_on_node(lvol, snode, is_primary=True, secondary_index=0, min_cntlid=None, ns_uuid=None,
                     primary_nsid=None, defer_listeners=False):
    rpc_client = snode.rpc_client()

    # Refuse to attach a new namespace to a shared subsystem while any
    # existing member is being migrated. The ANA flip in PHASE_LVOL_MIGRATE
    # is subsystem-wide, so a concurrently added sibling namespace would be
    # left inaccessible with no recovery path.
    if lvol.namespace:
        from simplyblock_core.controllers import migration_controller
        active_mig = migration_controller.get_active_migration_for_nqn(
            lvol.nqn, snode.cluster_id)
        if active_mig:
            return False, (
                f"Cannot attach lvol {lvol.uuid} to subsystem {lvol.nqn}: "
                f"a member of that subsystem has an active migration "
                f"{active_mig.uuid}. Retry after the migration completes."
            )

        # A subsystem a consistency-group subsystem move holds is changing
        # shape on every node: a namespace added now would miss the move's
        # nsid assignment and the source/target switch at commit.
        if lvol.nqn in _moving_nqns_on_node(lvol.node_id):
            return False, (
                f"Cannot attach lvol {lvol.uuid} to subsystem {lvol.nqn}: "
                f"a consistency-group subsystem move holds it. Retry after the "
                f"move completes."
            )

    ret, msg = _create_bdev_stack(lvol, snode, is_primary=is_primary)
    if not ret:
        return _fail_after_bdev(lvol, rpc_client, msg, is_primary=is_primary)

    # The blob exists from here on. Every RPC below raises on failure rather
    # than returning False, so without this catch a failed subsystem create,
    # host add or namespace add escaped with the blob left behind and the
    # record never marked in_deletion (SFAM-2834).
    try:
        return _attach_lvol_after_bdev(
            lvol, snode, rpc_client, is_primary, secondary_index, min_cntlid,
            ns_uuid, primary_nsid, defer_listeners)
    except RPCException as e:
        logger.exception("add_lvol_on_node %s on %s failed after the bdev was created",
                         lvol.get_id(), snode.get_id())
        return _fail_after_bdev(lvol, rpc_client, f"RPC failed: {e}", is_primary=is_primary)


def _attach_lvol_after_bdev(lvol, snode, rpc_client, is_primary, secondary_index, min_cntlid,
                            ns_uuid, primary_nsid, defer_listeners):
    """Subsystem, hosts, namespace and listeners for an lvol whose bdev stack
    add_lvol_on_node just created. Split out only so that one handler there
    can roll the blob back on any raised RPC failure."""
    db_controller = DBController()
    pool = db_controller.get_pool_by_id(lvol.pool_uuid)
    if pool.has_qos():
        connect_lvol_to_pool(lvol.uuid, snode.get_id())

    try:
        resolve_subsys = _resolve_namespaced_subsystem(lvol, rpc_client, snode)
    except Exception as e:
        return _fail_after_bdev(lvol, rpc_client, str(e), is_primary=is_primary)

    if resolve_subsys:
        if min_cntlid is None:
            # Sync replication: the window of snode's own position in
            # lvol.nodes - the leader a volume is created on can be a
            # member of the remote triplet, never at position 0.
            from simplyblock_core.storage_node_ops import _sync_site
            min_cntlid = lvol_min_cntlid(
                _lvol_path_index(lvol, snode) if _sync_site(snode)
                else (0 if is_primary else secondary_index + 1))
        allow_any = not bool(lvol.allowed_hosts)
        logger.info("creating subsystem %s (allow_any_host=%s)", lvol.nqn, allow_any)
        ret = rpc_client.subsystem_create(lvol.nqn, lvol.ha_type, lvol.uuid, min_cntlid,
                                          max_namespaces=lvol.max_namespace_per_subsys,
                                          allow_any_host=allow_any)

        # add allowed hosts to subsystem
        if lvol.allowed_hosts:
            db_ctrl = DBController()
            cluster = db_ctrl.get_cluster_by_id(snode.cluster_id)
            pool = None # type: ignore[assignment]
            logger.info("[DHCHAP-DEBUG] add_lvol_on_node: lvol.pool_uuid=%s", lvol.pool_uuid)
            if lvol.pool_uuid:
                try:
                    pool = db_ctrl.get_pool_by_id(lvol.pool_uuid)
                    logger.info("[DHCHAP-DEBUG] add_lvol_on_node: pool found, "
                                "pool.dhchap=%s, pool.dhchap_key=%s, pool.dhchap_ctrlr_key=%s",
                                pool.dhchap, bool(pool.dhchap_key), bool(pool.dhchap_ctrlr_key))
                except KeyError:
                    logger.error("[DHCHAP-DEBUG] add_lvol_on_node: pool NOT FOUND for pool_uuid=%s",
                                 lvol.pool_uuid)
            else:
                logger.warning("[DHCHAP-DEBUG] add_lvol_on_node: lvol.pool_uuid is EMPTY — "
                               "DHCHAP target-side config will be SKIPPED")
            dhchap_group = _get_dhchap_group(cluster, pool)
            pool_key_names = {}
            if pool and pool.dhchap:
                logger.info("[DHCHAP-DEBUG] add_lvol_on_node: DHCHAP path — registering pool keys on node %s",
                            snode.get_id())
                pool_key_names = _register_pool_dhchap_keys_on_node(pool, snode, rpc_client)
                logger.info("[DHCHAP-DEBUG] add_lvol_on_node: pool_key_names=%s", pool_key_names)
            else:
                logger.info("[DHCHAP-DEBUG] add_lvol_on_node: NON-DHCHAP path (pool=%s, pool.dhchap=%s)",
                            pool is not None, getattr(pool, 'dhchap', None))
            for host_entry in lvol.allowed_hosts:
                logger.info("adding allowed host %s to subsystem %s", host_entry["nqn"], lvol.nqn)
                if pool and pool.dhchap:
                    logger.info("[DHCHAP-DEBUG] subsystem_add_host WITH dhchap_key=%s, dhchap_ctrlr_key=%s",
                                pool_key_names.get("dhchap_key"), pool_key_names.get("dhchap_ctrlr_key"))
                    rpc_client.subsystem_add_host(
                        lvol.nqn, host_entry["nqn"],
                        dhchap_key=pool_key_names.get("dhchap_key"),
                        dhchap_ctrlr_key=pool_key_names.get("dhchap_ctrlr_key"),
                        dhchap_group=dhchap_group,
                    )
                else:
                    has_keys = any(host_entry.get(k) for k in ("dhchap_key", "dhchap_ctrlr_key", "psk"))
                    logger.info("[DHCHAP-DEBUG] subsystem_add_host WITHOUT pool DHCHAP (has_keys=%s, host_entry_keys=%s)",
                                has_keys, list(host_entry.keys()))
                    if has_keys:
                        key_names = _register_dhchap_keys_on_node(snode, host_entry["nqn"], host_entry, rpc_client)
                        rpc_client.subsystem_add_host(
                            lvol.nqn, host_entry["nqn"],
                            psk=key_names.get("psk"),
                            dhchap_key=key_names.get("dhchap_key"),
                            dhchap_ctrlr_key=key_names.get("dhchap_ctrlr_key"),
                            dhchap_group=dhchap_group,
                        )
                    else:
                        logger.warning("[DHCHAP-DEBUG] subsystem_add_host PLAIN — no DHCHAP keys at all")
                        rpc_client.subsystem_add_host(lvol.nqn, host_entry["nqn"])

    logger.info("Add BDev to subsystem")
    # Cluster-consistent namespace IDs: the PRIMARY add lets the target
    # auto-assign (nsid omitted) and persists the result in lvol.ns_id;
    # every REPLICA add must pass that exact nsid. Auto-assignment on
    # replicas gives each node its own arrival-order nsid map — under a
    # concurrent mass create the maps diverge (verified 2026-07-06:
    # 10/10 shared subsystems diverged across the three replicas, first
    # mismatch as early as nsid=2), and the client kernel then rejects
    # the namespaces ("IDs don't match for shared namespace N" /
    # "duplicate IDs in subsystem for nsid M"), leaving lvols without
    # block devices. A replica running before the primary assigned the
    # nsid (ns_id == 0, e.g. a drain-queued registration firing early)
    # must fail loudly instead of guessing.
    if is_primary:
        # Two callers can dictate the primary's nsid, and both outrank
        # auto-assignment. R26.3's migration/fail-over callers pass it
        # explicitly as primary_nsid to preserve the source cluster's
        # assignment; the fail-over path additionally pre-claims one across the
        # whole target HA set and leaves it on the record (_claim_target_nsid).
        # An ordinary create has neither and lets SPDK assign.
        requested_nsid = primary_nsid or (lvol.ns_id or None)
    else:
        if not lvol.ns_id:
            return _fail_after_bdev(
                lvol, rpc_client,
                f"Replica namespace add for {lvol.get_id()} has no primary-"
                f"assigned ns_id; refusing auto-assignment (divergent nsid "
                f"maps across the shared subsystem's paths)", is_primary=is_primary)
        requested_nsid = lvol.ns_id
    try:
        ret = rpc_client.nvmf_subsystem_add_ns2(
            lvol.nqn, lvol.top_bdev, ns_uuid or lvol.get_ns_uuid(), lvol.guid,
            nsid=requested_nsid)
        err = None
    except RPCRemoteError as e:
        ret = None
        err = {"code": e.code, "message": str(e), "data": e.data}
    if err:
        def _ns_add_detail():
            """What the node actually holds for this subsystem.

            The bare "Failed to add bdev to subsystem" costs a full lab run to
            diagnose, and the cause is always in this table: the nsid is taken
            by another bdev, or max_namespaces is smaller than the nsid asked
            for."""
            try:
                subsys = rpc_client.subsystem_get(lvol.nqn)
            except Exception as diag_exc:              # noqa: BLE001
                return f" [could not read the subsystem: {diag_exc}]"
            if not subsys:
                return (f" [subsystem {lvol.nqn} does not exist on "
                        f"{snode.get_id()[:8]}]")
            existing = sorted((n.get("nsid"), n.get("bdev_name"))
                              for n in (subsys.get("namespaces") or []))
            return (f" [node {snode.get_id()[:8]} wanted nsid={requested_nsid} "
                    f"max_namespaces={subsys.get('max_namespaces')} "
                    f"holds={existing}]")

        if err["code"] == -32602 and lvol.namespace:
            # -32602 from nvmf_subsystem_add_ns has two distinct causes:
            #   A) subsystem exists on this node but the nsid slot is occupied
            #   B) subsystem does not exist on this node at all (cross-LVS:
            #      the shared subsystem's LVS has no nodes in common with this
            #      lvol's LVS - e.g. a failover clone on LVS_6 whose shared
            #      subsystem lives on LVS_1)
            # nvmf_subsystem_add_ns2 already ran the idempotency probe and
            # returned the original error, so subsystem_get here distinguishes A/B.
            subsys_here = rpc_client.subsystem_get(lvol.nqn)
            if subsys_here is None:
                # Case B - cross-LVS: subsystem not on this node.
                # Primary: the namespace cannot be registered from this LVS;
                #   log a warning so the operator can investigate placement.
                # Secondary: the primary already registered it on the subsystem's
                #   nodes; nothing more for this secondary to do.
                # Either way, skip rather than deleting the bdev and retrying forever.
                logger.warning(
                    "%s node %s: subsystem %s not present on this node "
                    "(cross-LVS namespaced lvol %s); skipping namespace add.",
                    "Primary" if is_primary else "Secondary",
                    snode.get_id(), lvol.nqn, lvol.get_id())
                # The lvol is a deepcopy of the source: lvol_uuid/blobid still
                # carry the source cluster's values. The bdev_lvol_clone just
                # created has its own uuid/blobid - read them back so the caller
                # can pass correct values to bdev_lvol_clone_register on HA peers.
                actual = rpc_client.bdev_get(f"{lvol.lvs_name}/{lvol.lvol_bdev}")
                if actual:
                    return actual, None
                return {'uuid': lvol.lvol_uuid,
                        'driver_specific': {'lvol': {'blobid': lvol.blobid}}}, None

            # Case A - subsystem IS on this node; the nsid slot is occupied.
            if lvol.node_id == snode.get_id():
                if requested_nsid is not None:
                    # The nsid was dictated - explicitly by a migration/fail-over
                    # caller, or by the control plane's claim - so re-claiming
                    # into a different subsystem would lose the shared NQN.
                    # _evict_stale_namespace should have cleared the occupant; a
                    # persistent -32602 means genuine unexpected state.
                    return _fail_after_bdev(
                        lvol, rpc_client,
                        f"Failed to add bdev to subsystem at requested nsid="
                        f"{requested_nsid}: nsid occupied and eviction did not "
                        f"clear it" + _ns_add_detail(), is_primary=is_primary)
                logger.info("Error adding namespace to subsystem, finding new subsystem for namespaced lvol")
                # Re-claim transactionally, excluding the subsystem SPDK just
                # rejected (the DB count said it had room - SPDK is the authority
                # on its own namespace table). The lvol's record is rewritten in
                # the same transaction, so its slot moves atomically from the
                # rejected subsystem to the new one (or to a standalone one).
                cluster = DBController().get_cluster_by_id(snode.cluster_id)
                try:
                    DBController().claim_lvol_ns_slot(
                        lvol, snode, True,
                        standalone_nqn=cluster.nqn + ":lvol:" + lvol.uuid,
                        exclude_nqns={lvol.nqn})
                except (SubsystemCapacityError, SyncLeadershipMovingError) as e:
                    logger.error(str(e))
                    return _fail_after_bdev(lvol, rpc_client, str(e),
                                            is_primary=is_primary)
                return add_lvol_on_node(lvol, snode, is_primary=is_primary, secondary_index=secondary_index,
                                        defer_listeners=defer_listeners)

        # A REPLICA add cannot re-claim a slot (its nsid is dictated by the
        # primary), so -32602 here ends the whole create/fail-over. Say WHY.
        detail = _ns_add_detail()
        logger.error("Namespace add rejected on %s for %s:%s",
                     snode.get_id()[:8], lvol.get_id(), detail)
        return _fail_after_bdev(
            lvol, rpc_client, "Failed to add bdev to subsystem" + detail,
            is_primary=is_primary)

    # The namespace is attached: only now may the subsystem be reachable.
    #
    # This used to run inside the resolve_subsys block above, so the listener
    # went up first and the subsystem answered on the network while this lvol's
    # namespace did not exist yet. A client reading it in that window gets
    # "Invalid Namespace or Format" with DNR set, and DNR means the kernel does
    # not try another path -- it fails the I/O to the application. See
    # tests/unit/test_listener_after_namespace.py for the incident.
    #
    # defer_listeners is for the caller that registers a whole node's lvols at
    # once: on a shared subsystem the members are registered concurrently, so
    # the first one to get here would publish a listener for a subsystem whose
    # other members are still arriving. That caller publishes once the batch is
    # complete instead.
    attached_nsid = int(ret) if is_primary else requested_nsid
    # Only the call that resolved/created the subsystem publishes its listener.
    # An lvol JOINING an existing namespaced subsystem must not: the listener is
    # already there from whoever created it, and re-adding it is a wasted RPC
    # that the attach path explicitly does not pay (see
    # tests/integration/test_clone_namespace_race.py). The gap a join leaves --
    # this member's namespace landing after a listener someone else published --
    # is the cross-member case, and it is closed by the batch barrier in
    # _register_lvols_on_node rather than here.
    if resolve_subsys and not defer_listeners:
        # No re-read of the namespace before publishing here, deliberately.
        # The batch path polls (_rpc_wait_subsystem_has_ns) because it reads
        # back state other threads wrote during a recovery; this call just
        # issued the add itself and holds the nsid the target returned. And the
        # probe's known failure is the FALSE NEGATIVE -- soak 2026-08-11 read a
        # present namespace as absent and left every lvol with a namespace and
        # zero listeners, permanently (see rpc_client.namespace_matches). There
        # that costs a listener the monitor can repair; here, with the rollback
        # below, it would delete the namespace and the blob under a create that
        # actually succeeded.
        ok, err = publish_lvol_listeners(lvol, snode, rpc_client, is_primary=is_primary,
                                         ns_id=attached_nsid)
        if not ok:
            return _fail_after_ns(lvol, rpc_client, attached_nsid, err,
                                  is_primary=is_primary)
    elif not resolve_subsys:
        # Joining an existing subsystem. Sync replication: its listeners that
        # are up yet are inaccessible for every group but the ones set
        # explicitly - set this volume's own there. A listener published
        # later sets every namespace present then (apply_sync_ana_groups),
        # so one this join does not see is not its business.
        from simplyblock_core import storage_node_ops
        if storage_node_ops._sync_site(snode):
            listener_port = snode.get_lvol_subsys_port(lvol.lvs_name)
            try:
                live = storage_node_ops.live_listener_nics(rpc_client, lvol, snode, listener_port)
            except Exception as e:
                return _fail_after_ns(
                    lvol, rpc_client, attached_nsid,
                    f"Cannot tell which listeners {lvol.nqn} has on {snode.get_id()}: {e}",
                    is_primary=is_primary)
            if live:
                ok, ana_error = storage_node_ops.apply_sync_ana_groups(
                    rpc_client, lvol, snode, listener_port, _path_ana_state(lvol, snode, is_primary),
                    ns_id=attached_nsid, promoted=is_primary, nics=live)
                if not ok:
                    return _fail_after_ns(lvol, rpc_client, attached_nsid, ana_error,
                                          is_primary=is_primary)

    if is_primary:
        # Persist the target-assigned nsid; replicas re-add with exactly
        # this value, so it must never be overwritten by a replica's
        # (identical) response.
        if requested_nsid and int(ret) != int(requested_nsid):
            # The node accepted the add but at a DIFFERENT number than the
            # control plane claimed. The replicas would then be told the
            # claimed one and collide. Trust what the node actually did.
            logger.warning(
                "Node %s placed %s at nsid %s, not the claimed %s; the "
                "replicas will follow the node",
                snode.get_id(), lvol.get_id(), ret, requested_nsid)
        lvol.ns_id = int(ret)

    if not is_primary:
        # Replica registration: the bdev was registered with the uuid/blobid
        # the primary already produced — the caller only checks for an error
        # and never reads this dict's fields, so skip the verification RPC and
        # echo back what was registered.
        return {'uuid': lvol.lvol_uuid,
                'driver_specific': {'lvol': {'blobid': lvol.blobid}}}, None

    lvol_bdev = rpc_client.bdev_get(f"{lvol.lvs_name}/{lvol.lvol_bdev}")
    if lvol_bdev:
        return lvol_bdev, None
    else:
        return False, "Failed to get lvol bdev"

def _path_ana_state(lvol, snode, is_primary):
    """The ANA state of a path outside sync replication: optimized on the
    leader / owner, non_optimized elsewhere."""
    return "optimized" if is_primary or lvol.node_id == snode.get_id() else "non_optimized"


def publish_lvol_listeners(lvol, snode, rpc_client=None, is_primary=True, ns_id=None):
    """Publish ``lvol``'s subsystem listeners on ``snode``.

    Separated from add_lvol_on_node so it can be called once a whole batch of
    namespaces is attached: see the defer_listeners note there. Returns
    ``(True, None)`` or ``(False, reason)``; "listener already exists" is a
    success, since that is what a re-registration looks like.

    Sync replication: the listener is created ``inaccessible`` and every
    namespace of the subsystem then gets its own volume's group state under
    the site rule (storage_node_ops.apply_sync_ana_groups; ``is_primary`` =
    the leader the volume is created on, the optimized path of an open site).
    ``ns_id`` is this volume's namespace id before ``lvol.ns_id`` is written.
    """
    from simplyblock_core import storage_node_ops
    rpc_client = rpc_client or snode.rpc_client()
    ana_state = _path_ana_state(lvol, snode, is_primary)
    sync = bool(storage_node_ops._sync_site(snode))

    # Use the per-lvstore port for the lvol's lvstore
    listener_port = snode.get_lvol_subsys_port(lvol.lvs_name)
    logger.info("adding listeners")
    added: list[tuple[str, str]] = []

    def _rollback():
        # A node with several matching NICs can get one listener up and
        # fail on the next. The caller rolls the namespace and the bdev
        # back, so anything published here would be left pointing at a
        # deleted bdev -- take them down again first.
        for done_trtype, done_ip in added:
            try:
                rpc_client.listeners_del(
                    lvol.nqn, done_trtype, done_ip, listener_port)
            except Exception:
                logger.exception(
                    "failed to remove listener %s %s:%s from %s during rollback",
                    done_trtype, done_ip, listener_port, lvol.nqn)
        if sync and added:
            # Volumes that joined the subsystem before its listener existed
            # relied on this publication for their group; the rollback may
            # not have removed every listener.
            storage_node_ops.queue_sync_ana_retry(snode, storage_node_ops.subsystem_volumes(lvol)[1:])

    for trtype, ip in storage_node_ops._lvol_listener_nics(lvol, snode):
        logger.info("adding listener for %s on IP %s port %s" % (lvol.nqn, ip, listener_port))
        # Created once, directly in its intended ANA state (inaccessible on a
        # sync-replication node: the site rule sets each group below); an
        # existing listener (a shared subsystem, a re-registration) is not
        # added a second time -- SPDK refuses that with "Listener already exists".
        try:
            outcome = nvmf_listener.ensure_listener(
                rpc_client, lvol.nqn, trtype, ip, listener_port,
                ana_state="inaccessible" if sync else ana_state)
        except Exception as e:
            logger.error("listener %s %s:%s for %s: %s", trtype, ip, listener_port, lvol.nqn, e)
            _rollback()
            return False, f"Failed to create listener for {lvol.get_id()}"
        if outcome == nvmf_listener.CREATED:
            added.append((trtype, ip))
    if sync:
        ok, msg = storage_node_ops.apply_sync_ana_groups(
            rpc_client, lvol, snode, listener_port, ana_state, ns_id=ns_id,
            promoted=is_primary, all_namespaces=True)
        if not ok:
            _rollback()
            return False, msg
    return True, None


def is_node_leader(snode, lvs_name):
    """Whether ``snode`` is the LVS leader for ``lvs_name``.

    Never raises: most callers use this as a gate in failover/migration
    logic where an unreachable node is exactly as actionable as a confirmed
    non-leader (skip it, try the next candidate, or retry). Returns False
    when the lvstore is absent, unreported, or the RPC itself failed.
    """
    rpc_client = snode.rpc_client()
    try:
        lvs = rpc_client.get_lvstore(lvs_name)
    except RPCException:
        return False
    if lvs and "lvs leadership" in lvs:
        is_leader = lvs["lvs leadership"]
        return is_leader
    return False

def recreate_lvol_on_node(lvol, snode, ha_inode_self=None, ana_state=None):
    """Recreate ``lvol``'s subsystem/namespace/listener on ``snode``.

    ``ha_inode_self`` is the node's path index (0 = primary). It defaults to
    None — derived from ``lvol.nodes`` — rather than 0: a caller that omitted
    it used to silently place a secondary/tertiary path in the primary's
    cntlid window, and the host then rejected that path as a duplicate.
    """
    db_controller = DBController()
    rpc_client = snode.rpc_client()

    if ha_inode_self is None:
        ha_inode_self = _lvol_path_index(lvol, snode)

    if "crypto" in lvol.lvol_type:
        cluster = db_controller.get_cluster_by_id(snode.cluster_id)
        ret = _create_crypto_lvol(rpc_client, lvol, cluster)
        if not ret:
            msg=f"Failed to create crypto lvol on node {snode.get_id()}"
            logger.error(msg)
            return False, msg

    # Same window as the create path — see lvol_min_cntlid(). This used to be
    # `1 + 1000 * ha_inode_self`, and ha_inode_self defaults to 0, so a
    # non-primary path recreated through this function landed in the
    # primary's window and the host rejected it as a duplicate cntlid.
    min_cntlid = lvol_min_cntlid(ha_inode_self)
    allow_any = not bool(lvol.allowed_hosts)
    logger.info("creating subsystem %s (allow_any_host=%s)", lvol.nqn, allow_any)
    rpc_client.subsystem_create(lvol.nqn, lvol.ha_type, lvol.uuid, min_cntlid,
                                max_namespaces=lvol.max_namespace_per_subsys,
                                allow_any_host=allow_any)

    # Re-apply allowed hosts on subsystem recreate
    if lvol.allowed_hosts:
        db_ctrl = DBController()
        cluster = db_ctrl.get_cluster_by_id(snode.cluster_id)
        pool = None
        if lvol.pool_uuid:
            try:
                pool = db_ctrl.get_pool_by_id(lvol.pool_uuid)
            except KeyError:
                pass
        dhchap_group = _get_dhchap_group(cluster, pool)
        pool_key_names = {}
        if pool and pool.dhchap:
            pool_key_names = _register_pool_dhchap_keys_on_node(pool, snode, rpc_client)
        for host_entry in lvol.allowed_hosts:
            logger.info("adding allowed host %s to subsystem %s", host_entry["nqn"], lvol.nqn)
            if pool and pool.dhchap:
                rpc_client.subsystem_add_host(
                    lvol.nqn, host_entry["nqn"],
                    dhchap_key=pool_key_names.get("dhchap_key"),
                    dhchap_ctrlr_key=pool_key_names.get("dhchap_ctrlr_key"),
                    dhchap_group=dhchap_group,
                )
            else:
                has_keys = any(host_entry.get(k) for k in ("dhchap_key", "dhchap_ctrlr_key", "psk"))
                if has_keys:
                    key_names = _register_dhchap_keys_on_node(snode, host_entry["nqn"], host_entry, rpc_client)
                    rpc_client.subsystem_add_host(
                        lvol.nqn, host_entry["nqn"],
                        psk=key_names.get("psk"),
                        dhchap_key=key_names.get("dhchap_key"),
                        dhchap_ctrlr_key=key_names.get("dhchap_ctrlr_key"),
                        dhchap_group=dhchap_group,
                    )
                else:
                    rpc_client.subsystem_add_host(lvol.nqn, host_entry["nqn"])

    # if namespace_found is False:
    logger.info("Add BDev to subsystem")
    # Recreate must present the SAME nsid as every other path of the shared
    # subsystem — pass the persisted primary-assigned value. A record with
    # ns_id unset falls back to auto-assignment: that covers legacy records
    # from before ns_id persistence, which are dedicated one-namespace
    # subsystems where auto-assignment on the freshly recreated (empty)
    # subsystem lands on the same nsid the record always had.
    ret = rpc_client.nvmf_subsystem_add_ns(
        lvol.nqn, lvol.top_bdev, lvol.get_ns_uuid(), lvol.guid,
        nsid=lvol.ns_id if lvol.ns_id else None)
    if not ret:
        # FATAL, deliberately. This used to log and fall through to the
        # listener creation below, publishing a subsystem that accepts
        # connections but has no namespace behind it. That state is invisible
        # to every layer: `nvme connect` succeeds, the target establishes
        # qpairs, the client prints "new ctrl" — but the namespace never joins
        # the multipath head, so the path silently does not exist. The kernel
        # never resets the controller (nothing is wrong with it), and the CSI
        # repair loop cannot fix it because `nvme connect` returns "already
        # connected". Incident 2026-08-09: worker-3 carried 19 such subsystems
        # (71 listeners vs 52 namespaces); volume 638be965 ran at 2 of 3 paths
        # for 11 minutes and lost all I/O when the outage took the other two.
        # Failing here leaves no listener, which IS detectable and repairable.
        msg = (f"Failed to (re)add namespace for {lvol.get_id()} to {lvol.nqn} "
               f"with nsid={lvol.ns_id or 'auto'}; refusing to publish a "
               f"listener for a subsystem with no namespace")
        logger.error(msg)
        return False, msg

    # add listeners - use per-lvstore port
    recreate_lvs_port = snode.get_lvol_subsys_port(lvol.lvs_name)
    if not ana_state:
        ana_state = _path_ana_state(lvol, snode, False)
    # Sync replication: the listener comes up inaccessible and the site rule
    # sets each namespace's group (storage_node_ops.apply_sync_ana_groups).
    from simplyblock_core import storage_node_ops
    sync = bool(storage_node_ops._sync_site(snode))
    logger.info("adding listeners")
    created = False
    for iface in snode.data_nics:
        if iface.ip4_address and lvol.fabric==iface.trtype.lower():
            logger.info("adding listener for %s on IP %s port %s" % (lvol.nqn, iface.ip4_address, recreate_lvs_port))
            logger.info(f"Setting ANA state: {ana_state}")
            # Never a second add for an existing listener (shared subsystem):
            # created once in ana_state (inaccessible on a sync-replication
            # node), otherwise left as it is.
            try:
                outcome = nvmf_listener.ensure_listener(
                    rpc_client, lvol.nqn, iface.trtype, iface.listen_address,
                    recreate_lvs_port, ana_state="inaccessible" if sync else ana_state)
            except Exception as e:
                logger.error("listener for %s on %s:%s: %s", lvol.nqn,
                             iface.ip4_address, recreate_lvs_port, e)
                if sync:
                    # A listener created above holds every group at inaccessible.
                    if created:
                        storage_node_ops.queue_sync_ana_retry(snode, storage_node_ops.subsystem_volumes(lvol))
                    raise
                continue
            created = created or outcome == nvmf_listener.CREATED
    if sync:
        return storage_node_ops.apply_sync_ana_groups(
            rpc_client, lvol, snode, recreate_lvs_port, ana_state, all_namespaces=True)

    return True, None


def recreate_lvol(lvol_id):
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError as e:
        logger.error(e)
        return False

    if lvol.ha_type == 'single':
        snode = db_controller.get_storage_node_by_id(lvol.node_id)
        is_created, error = recreate_lvol_on_node(lvol, snode)
        if error:
            logger.error(error)
            return False

    elif lvol.ha_type == "ha":
        for index, node_id in enumerate(lvol.nodes):
            sn = db_controller.get_storage_node_by_id(node_id)
            is_created, error = recreate_lvol_on_node(lvol, sn, index)
            if error:
                logger.error(error)
                return False

    return lvol


def _remove_bdev_stack(bdev_stack, rpc_client, sync=False):
    """Remove every bdev in *bdev_stack*. True only when ALL of them are gone.

    This used to ``return True`` unconditionally: a failed removal was logged
    and then the entry was stamped ``status='deleted'`` anyway, so
    ``delete_lvol_from_node`` reported success and the monitor went on to erase
    the FDB record while the bdev was still registered in SPDK. A bdev that was
    not confirmed removed now leaves its ``status`` untouched (so a retry
    re-attempts it) and drags the result to False.
    """
    all_removed = True
    for bdev in bdev_stack:
        # if 'status' in bdev and bdev['status'] == 'deleted':
        #     continue

        type = bdev['type']
        name = bdev['name']
        ret = None
        if type == "bdev_distr":
            try:
                ret = rpc_client.bdev_distrib_delete(name)
            except RPCRemoteError:
                ret = None
        elif type == "bmap_init":
            # Nothing to remove — it is a bookkeeping entry, not a bdev. It
            # fell through to the failure log below and reported "Failed to
            # delete BDev" on every single delete; now that the result is
            # honest that noise would fail the whole teardown.
            bdev['status'] = 'deleted'
            continue
        elif type == "ultra_lvol":
            ret = rpc_client.ultra21_lvol_dismount(name)
        elif type == "crypto" and not sync:
            # A retried teardown pass can reach this branch after the crypto
            # bdev (and its key) were already removed on a prior pass. The
            # already-absent case is handled inside the RPC calls themselves
            # (idempotent=True) rather than here, so a genuine failure is the
            # only thing left to turn into "not removed" below (SFAM-2826).
            try:
                present = rpc_client.bdev_get(name) is not None
            except RPCException as e:
                logger.warning(
                    f"Could not determine whether BDev {name} still exists "
                    f"({e}); attempting the delete and judging by its result")
                present = True
            if not present:
                logger.info(f"BDev {name} already deleted, skipping")
                bdev['status'] = 'deleted'
                continue
            try:
                rpc_client.lvol_crypto_delete(name, idempotent=True)
                rpc_client.lvol_crypto_key_delete(f'key_{name}', idempotent=True)
                ret = True
            except RPCRemoteError:
                ret = None

        elif type == "bdev_lvstore":
            try:
                ret = rpc_client.bdev_lvol_delete_lvstore(name)
            except RPCRemoteError:
                ret = None
        elif type in ("bdev_lvol", "bdev_lvol_clone"):
            if type == "bdev_lvol":
                name = bdev['params']["lvs_name"]+"/"+bdev['params']["name"]
            # Already gone (e.g. the monitor's finish-phase re-issues the
            # leader delete after the async pass completed)? Re-deleting walks
            # the snapshot/clone metadata a second time and errors on every
            # entry the first pass cleaned ("Clone entry not found", 1382x in
            # run mass_create_delete_docker-20260716) — skip instead.
            #
            # The probe used to be `if not rpc_client.get_bdevs(name)`, which
            # reads a failed RPC as "already deleted": one non-200 from the
            # SPDK proxy during a mass delete skipped the delete entirely,
            # stamped the entry deleted, and the record was removed with the
            # blob still on disk — leaving nothing in the log but an INFO
            # line. A failed probe must not be read as "absent". It is only an
            # optimisation, so when the probe itself fails the delete is
            # attempted anyway and ITS result decides.
            try:
                present = rpc_client.bdev_get(name) is not None
            except RPCException as e:
                logger.warning(
                    f"Could not determine whether BDev {name} still exists "
                    f"({e}); attempting the delete and judging by its result")
                present = True
            if not present:
                logger.info(f"BDev {name} already deleted, skipping")
                bdev['status'] = 'deleted'
                continue
            try:
                ret = rpc_client.delete_lvol(name, sync=sync)
            except RPCRemoteError as e:
                if e.code == -errno.ENODEV:
                    # "No such device" from the delete itself is confirmation
                    # that the bdev is gone — the one answer that closes the
                    # question.
                    logger.info(f"BDev {name} reported absent by the delete")
                    bdev['status'] = 'deleted'
                    continue
                ret = None
        else:
            logger.debug(f"Unknown BDev type: {type}")
            continue

        if not ret:
            logger.error(f"Failed to delete BDev {name}")
            all_removed = False
            continue

        bdev['status'] = 'deleted'
    return all_removed


def delete_lvol_from_node(lvol_id, node_id, clear_data=True, sync=False, force=False) -> None:
    """Tear ``lvol_id`` down on ``node_id``.

    Returns normally once the teardown is confirmed complete on this node
    (subsystem/namespace and every bdev gone), or when nothing was owed here
    in the first place. Raises ``PreconditionError`` when the teardown could
    not be attempted yet — a durable task owns it, or the node is
    disconnected. That is expected, not a failure, but the caller must not
    treat it as done. Raises ``RuntimeError`` when it was attempted and
    failed — something of the object may still be on the node.
    """
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
        snode = db_controller.get_storage_node_by_id(node_id)
    except KeyError:
        # The record (or the node) is already gone: whatever this node held
        # went with it, so nothing is owed.
        return

    # Per design: gate sync deletes on non-leader nodes.
    from simplyblock_core.storage_node_ops import check_non_leader_for_operation
    if not force:
        action = check_non_leader_for_operation(node_id, lvol.lvs_name, operation_type="delete")
        if action == "skip":
            logger.info(f"Skipping sync delete of {lvol_id} on {node_id[:8]}: node disconnected")
            lvol.deletion_status = node_id
            lvol.write_to_db(db_controller.kv_store)
            raise PreconditionError(
                f"node {node_id[:8]} is disconnected; teardown of {lvol_id} deferred")
        elif action in ("queue", "retry"):
            # Durable deferral (DB task) — the in-memory drain queue is
            # per-process and lossy (incident 2026-07-10).
            tasks_controller.add_lvol_sync_del_task(
                snode.cluster_id, node_id,
                f"{lvol.lvs_name}/{lvol.lvol_bdev}", lvol.node_id)
            raise PreconditionError(
                f"teardown of {lvol_id} on {node_id[:8]} handed to a durable task")
    # action == "proceed" — execute now

    logger.info(f"Deleting LVol:{lvol.get_id()} from node:{snode.get_id()}")
    rpc_client = snode.rpc_client(timeout=5, retry=2)

    pool = db_controller.get_pool_by_id(lvol.pool_uuid)
    if pool.has_qos():
        try:
            rpc_client.bdev_lvol_remove_from_group(pool.numeric_id, [lvol.top_bdev])
        except RPCException as e:
            logger.error("RPC failed bdev_lvol_remove_from_group: %s", e)

    # 1- remove subsystem (no-op if the pre-leader phase already removed it).
    # Deleting the bdev stack under a namespace SPDK failed to remove is what
    # dropped every connection on the shared subsystem in the 2026-06-12
    # online-expand incident (CI 27398880537) — abort so the delete is
    # retried instead of leaving surviving namespaces without a device.
    if not _remove_lvol_subsys_from_node(lvol, rpc_client) and not force:
        raise RuntimeError(
            f"Namespace/subsystem removal not confirmed for {lvol.get_id()} "
            f"on {node_id[:8]}; aborting bdev delete")

    # 2- remove bdevs
    logger.info("Removing bdev stack")
    if not _remove_bdev_stack(lvol.bdev_stack[::-1], rpc_client, sync):
        raise RuntimeError(
            f"Bdev stack of {lvol.get_id()} not fully removed on "
            f"{node_id[:8]}; the teardown is NOT complete")

    lvol.deletion_status = node_id
    lvol.write_to_db(db_controller.kv_store)


# nvmf_subsystem_remove_ns is asynchronous inside SPDK: the RPC response can
# arrive before the deferred removal (nvmf_rpc_remove_ns_paused) runs, and
# that step can still fail with no error propagated back. In the 2026-06-12
# online-expand incident (CI 27398880537) the deferred failure fired 1-6s
# after the "success" and took down every connection on the shared subsystem.
# The poll bounds below cover that window.
NS_REMOVAL_CONFIRM_TIMEOUT = 10
NS_REMOVAL_CONFIRM_INTERVAL = 0.5


def _confirm_namespace_removed(rpc_client, nqn, nsid):
    """Poll *nqn* until namespace *nsid* is no longer listed.

    Returns ``(confirmed, subsystem)`` where *subsystem* is the last
    fetched state (None/empty if the subsystem itself is gone).
    """
    deadline = time.time() + NS_REMOVAL_CONFIRM_TIMEOUT
    while True:
        subsystem = rpc_client.subsystem_get(nqn)
        if not subsystem or all(ns["nsid"] != nsid for ns in subsystem["namespaces"]):
            return True, subsystem
        if time.time() >= deadline:
            return False, subsystem
        time.sleep(NS_REMOVAL_CONFIRM_INTERVAL)


def _remove_lvol_subsys_from_node(lvol, rpc_client):
    """Remove the lvol's NVMf subsystem from one node.

    Drops just the namespace if other namespaces still live on the
    subsystem; otherwise deletes the whole subsystem. Idempotent: if the
    subsystem is already gone, this is a no-op.

    Returns True on success or when there was nothing to do. Returns
    False if an RPC returned a non-success result, or if the namespace
    is still listed on the subsystem after the confirmation window —
    the remove RPC is async inside SPDK and its deferred step can fail
    without any error reaching us. Exceptions are NOT caught here — the
    caller decides whether a slow/hung node is fatal.
    """
    subsystem = rpc_client.subsystem_get(lvol.nqn)
    if not subsystem:
        return True

    for ns in subsystem["namespaces"]:
        # Match by the WIRE identity: a failed-back volume's namespace
        # advertises ns_uuid, not the record uuid — matching the record uuid
        # here leaves the namespace behind on a shared subsystem forever.
        if ns["uuid"] == lvol.get_ns_uuid():
            logger.info("Removing namespace %s from subsystem %s", ns["uuid"], lvol.nqn)
            try:
                rpc_client.nvmf_subsystem_remove_ns(lvol.nqn, ns['nsid'])
            except RPCException as e:
                logger.error("Failed to remove namespace %s from subsystem %s: %s",
                             ns['nsid'], lvol.nqn, e)
                return False
            confirmed, subsystem = _confirm_namespace_removed(rpc_client, lvol.nqn, ns['nsid'])
            if not confirmed:
                logger.error(
                    f"Namespace {ns['nsid']} still present on {lvol.nqn} "
                    f"{NS_REMOVAL_CONFIRM_TIMEOUT}s after nvmf_subsystem_remove_ns "
                    "returned success — deferred removal failed inside SPDK")
                return False
            break

    if not subsystem or len(subsystem["namespaces"]) == 0:
        # SHARED subsystems: delete-on-empty is only safe when no other live
        # volume claims this NQN. With namespaced volumes the subsystem is
        # legitimately empty in the WINDOW between one member's teardown and
        # the next member's add -- and a stuck in_deletion member's retry
        # loop observes that window sooner or later. Run 20260825_224221:
        # 8 of 20 namespaced fail-overs landed, then a looping rollback
        # record deleted the shared subsystem on the HA peer and every
        # following member's add_ns died -32602 on a missing subsystem.
        db_controller = DBController()
        others = [x for x in db_controller.get_lvols_by_node_id(lvol.node_id)
                  if x.nqn == lvol.nqn and x.get_id() != lvol.get_id()
                  and x.status not in (LVol.STATUS_DELETED,)
                  and not getattr(x, "deleted", False)]
        if others:
            logger.info(
                f"Leaving subsystem {lvol.nqn} in place: {len(others)} other "
                f"volume(s) still claim it (shared/namespaced subsystem)")
            return True
        logger.info(f"Removing subsystem {lvol.nqn}")
        return bool(rpc_client.subsystem_delete(lvol.nqn))

    return True


# --- inline async->sync delete -------------------------------------------
#
# The leader's async delete returns as soon as the request is registered; the
# cluster unmap and the snapshot/clone metadata walk finish in the background.
# The sync legs on the non-leaders must not start before it has completed, or
# they race the leader's walk ("operation sneaked in between async and sync
# delete"). Polling that completion here — instead of leaving the whole sync
# stage to lvol_monitor's next cycle — is what keeps a delete at sub-second
# latency: in run 20260807 the data-plane delete took 202s on average (max
# 675s) purely because the API returned after the async leg and the serial
# monitor loop drained the sync legs at 72 objects/min against a submit rate
# of 153/min, building a ~2200-object backlog. Whenever that backlog was
# empty the very same monitor finished a delete 0.1-0.2s after the async leg,
# so the cost was queueing, not per-object work.
#
# Cadence is front-loaded: the create-rollback path (_rollback_snapshot_bdev),
# which has always run this protocol inline, was measured in that run
# completing the poll ~39ms after the async delete (SNAP_1635: async 33.354,
# poll 33.393, sync legs 33.596/33.633 — 0.28s end to end). A flat 0.5s
# interval would hold the leader's lvstore lock an order of magnitude longer
# than the work needs, and that lock hold time is the throughput ceiling for
# deletes on a busy lvstore.
ASYNC_DELETE_POLL_INTERVALS = (0.02, 0.05, 0.1, 0.25)
ASYNC_DELETE_POLL_INTERVAL_MAX = 0.5
# Bounded, and deliberately much shorter than the 15s _rollback_snapshot_bdev
# allows: this runs on every delete, under the leader's lvstore lock, so the
# bound is a cap on how long one slow object may block the lvstore. On expiry
# nothing fails — the lvol stays in_deletion and lvol_monitor completes it
# exactly as it did before this fast path existed.
ASYNC_DELETE_POLL_TIMEOUT = 2.0
# completed / not found — same set _rollback_snapshot_bdev accepts
ASYNC_DELETE_DONE_STATUSES = (0, 2, -2, -19)


def _wait_async_delete(rpc_client, bdev_name) -> bool:
    """Poll the leader until its async delete of *bdev_name* has completed.

    Returns True if it completed within ``ASYNC_DELETE_POLL_TIMEOUT``. False
    means "not finished yet, or leadership moved" — the caller must then leave
    the object in_deletion for lvol_monitor rather than starting the sync
    legs, because a sync delete issued while the leader's metadata walk is
    still running is the interleaving this protocol exists to prevent.
    """
    deadline = time.time() + ASYNC_DELETE_POLL_TIMEOUT
    attempt = 0
    while True:
        try:
            st = rpc_client.bdev_lvol_get_lvol_delete_status(bdev_name)
        except Exception as e:
            logger.warning(f"delete-status poll for {bdev_name} failed: {e}")
            return False
        # Strict: the RPC layer returns None (not a status) when the call
        # itself failed, and `False == 0` in Python — so a bare membership
        # test against the "done" set would read a failed poll as "completed"
        # and release the sync legs while the leader may still be walking
        # metadata. Anything that is not a real int is a failed poll.
        if isinstance(st, bool) or not isinstance(st, int):
            logger.warning(
                f"delete-status poll for {bdev_name} returned {st!r}; "
                f"leaving the sync legs to lvol_monitor")
            return False
        if st in ASYNC_DELETE_DONE_STATUSES:
            return True
        # -35 (leadership changed) and 4 (no async request registered) are not
        # retried here: both mean this node is no longer the right target, and
        # the monitor's poll owns re-resolving that (it resets deletion_status
        # and re-issues on the then-current leader).
        if st not in (1,):
            logger.info(
                f"async delete of {bdev_name} returned status {st}; leaving "
                f"the sync legs to lvol_monitor")
            return False
        if time.time() >= deadline:
            logger.info(
                f"async delete of {bdev_name} still running after "
                f"{ASYNC_DELETE_POLL_TIMEOUT}s; leaving the sync legs to "
                f"lvol_monitor")
            return False
        if attempt < len(ASYNC_DELETE_POLL_INTERVALS):
            time.sleep(ASYNC_DELETE_POLL_INTERVALS[attempt])
        else:
            time.sleep(ASYNC_DELETE_POLL_INTERVAL_MAX)
        attempt += 1


def _delete_lvol_from_all_nodes(lvol, snode, force_delete, lock=True) -> None:
    """Remove the lvol from every node that hosts it (single, or ha
    leader + non-leaders), each single-node delete wrapped in the INNER
    per-lvstore lock so it never overlaps a create/register on that node.

    Called under the OUTER per-object lock held by ``delete_lvol``.
    """
    db_controller = DBController()
    # force_delete no longer BYPASSES the locks (it used to disable both,
    # so a recovery delete ran fully unlocked and could interleave with any
    # create/delete/resize on the same chain/node). It now takes them
    # best-effort: bounded wait, then proceed with a warning.
    _inner = lock
    _inner_kw = {
        "best_effort": force_delete,
        "timeout": constants.FORCE_DELETE_LOCK_WAIT_SEC if force_delete else None,
    }

    if lvol.ha_type == 'single':
        try:
            with snapshot_controller.lvstore_op_lock(
                    snode.cluster_id, lvol.lvs_name, node_id=lvol.node_id, enabled=_inner, **_inner_kw):
                delete_lvol_from_node(lvol.get_id(), lvol.node_id, force=force_delete)
        except PreconditionError:
            # A durable task (or the monitor) owns the teardown -- the record
            # is already in_deletion, so this is not a failure to report to
            # the API caller.
            pass
        except RuntimeError:
            if not force_delete:
                raise

    elif lvol.ha_type == "ha":
        from simplyblock_core.storage_node_ops import (
            check_non_leader_for_operation,
            execute_on_leader_with_failover,
        )

        host_node = db_controller.get_storage_node_by_id(snode.get_id())

        # Pre-leader subsystem teardown in fixed role order:
        # tertiary -> secondary -> primary. Skip any role whose node is
        # not ONLINE (down / in_restart / unreachable / etc). A single
        # 2-second wait lands after the primary's subsystem delete so
        # multipath clients fail the path away before the leader's bdev
        # stack disappears (the leader's bdev stack is removed by the
        # async delete below, which may target a different node than
        # the primary if the LVS has failed over).
        primary_subsys_deleted = False
        for role_label, role_id in (
            ("tertiary",  snode.tertiary_node_id),
            ("secondary", snode.secondary_node_id),
            ("primary",   host_node.get_id()),
        ):
            if not role_id:
                continue
            try:
                peer = db_controller.get_storage_node_by_id(role_id)
            except KeyError:
                continue
            if peer.status != StorageNode.STATUS_ONLINE:
                logger.info(
                    f"Skipping subsystem delete for {lvol.uuid} on "
                    f"{role_id[:8]} ({role_label}): status={peer.status}")
                continue
            try:
                peer_rpc = peer.rpc_client(timeout=5, retry=2)
                with snapshot_controller.lvstore_op_lock(
                        snode.cluster_id, lvol.lvs_name, node_id=role_id, enabled=_inner, **_inner_kw):
                    ok = _remove_lvol_subsys_from_node(lvol, peer_rpc)
                if ok:
                    logger.info(
                        f"Removed subsystem/ns for {lvol.uuid} on "
                        f"{role_id[:8]} ({role_label})")
                    if role_label == "primary":
                        primary_subsys_deleted = True
                else:
                    logger.warning(
                        f"Subsystem/namespace removal not confirmed on "
                        f"{role_id[:8]} ({role_label}); continuing")
            except Exception:
                logger.exception(
                    f"Exception during subsystem delete on "
                    f"{role_id[:8]} ({role_label})")

        if primary_subsys_deleted:
            time.sleep(1)

        all_sec_nodes = []
        for sec_id in lvol.nodes[1:]:
            try:
                all_sec_nodes.append(db_controller.get_storage_node_by_id(sec_id))
            except KeyError:
                pass
        all_nodes = [host_node] + all_sec_nodes

        # Step 1: Execute async delete on leader (with failover). Each leader
        # attempt is one single-node op, so it takes the inner lvstore lock.
        # The completion poll runs INSIDE that lock, so the leader's delete
        # window stays exclusive until the async pass has finished and no
        # other object's create/delete interleaves with it (same rationale as
        # snapshot_controller._rollback_snapshot_bdev).
        async_completed = {"done": False}

        def _delete_on_leader(leader):
            with snapshot_controller.lvstore_op_lock(
                    snode.cluster_id, lvol.lvs_name, node_id=leader.get_id(), enabled=_inner, **_inner_kw):
                try:
                    delete_lvol_from_node(lvol.get_id(), leader.get_id(), force=force_delete)
                except PreconditionError:
                    # Not a leader failure -- a durable task (or the monitor)
                    # owns the teardown, so this must not trigger a failover
                    # onto another node (execute_on_leader_with_failover reads
                    # a raised exception as exactly that).
                    return True
                async_completed["done"] = _wait_async_delete(
                    leader.rpc_client(), f"{lvol.lvs_name}/{lvol.lvol_bdev}")
            return True

        success, actual_leader, result = execute_on_leader_with_failover(
            all_nodes, lvol.lvs_name, _delete_on_leader)
        if not success:
            msg = f"Failed to delete lvol from leader: {result}"
            if not force_delete:
                raise RuntimeError(msg)
            else:
                logger.warning(msg)

        # Step 2: Sync delete on non-leaders (leader op already completed).
        # Nodes whose sync leg completes here are recorded on the lvol so
        # lvol_monitor does not issue a second one when it finalises the
        # record.
        sync_done: list[str] = []
        non_leaders = [n for n in all_nodes if actual_leader and n.get_id() != actual_leader.get_id()]
        for nl in non_leaders:
            # Under the chain lock: same reasoning as the create path --
            # a sync leg handed to the task runner executes later, in
            # another process, holding only the per-node lock.
            action = check_non_leader_for_operation(
                nl.get_id(), lvol.lvs_name, operation_type="delete",
                leader_op_completed=True, all_nodes=all_nodes,
                wait_for_restart=constants.DEFERRED_LEG_RESTART_WAIT_SEC)
            if action == "skip":
                continue
            elif action in ("queue", "kill_and_wait"):
                # Durable deferral (DB task) — the in-memory drain queue is
                # per-process and lossy (incident 2026-07-10).
                tasks_controller.add_lvol_sync_del_task(
                    snode.cluster_id, nl.get_id(),
                    f"{lvol.lvs_name}/{lvol.lvol_bdev}", lvol.node_id)
            elif action == "proceed":
                ok = False
                synced = False
                try:
                    with snapshot_controller.lvstore_op_lock(
                            snode.cluster_id, lvol.lvs_name, node_id=nl.get_id(), enabled=_inner, **_inner_kw):
                        ok = _remove_lvol_subsys_from_node(lvol, nl.rpc_client())
                        if ok and async_completed["done"]:
                            # The sync leg this non-leader owes: it clears the
                            # peer's lvol REGISTRATION. (The leader's async
                            # delete only clears data clusters; the leader's
                            # own blob/bdev removal is the sync delete that
                            # lvol_monitor's finish phase issues.) Doing the
                            # peer legs here, rather than leaving the whole
                            # sync stage to lvol_monitor, is what keeps a
                            # delete at ~0.3s instead of minutes behind a
                            # drain backlog. ENODEV ("no such device") means
                            # this peer is already clean and counts as done.
                            try:
                                nl.rpc_client().delete_lvol(
                                    f"{lvol.lvs_name}/{lvol.lvol_bdev}", sync=True)
                                synced = True
                            except RPCRemoteError as e:
                                synced = e.code == -errno.ENODEV
                except Exception as e:
                    # Includes a per-node lock acquisition timeout: the node
                    # can die while this op WAITS for the lock. Never abort
                    # the loop — the remaining non-leaders must still be
                    # processed; this node's delete is deferred durably.
                    logger.warning(f"Failed sync delete on {nl.get_id()}: {e}")
                if not ok or (async_completed["done"] and not synced):
                    # Either the subsystem/ns removal did not confirm, or the
                    # sync delete was attempted and failed. Defer durably.
                    tasks_controller.add_lvol_sync_del_task(
                        snode.cluster_id, nl.get_id(),
                        f"{lvol.lvs_name}/{lvol.lvol_bdev}", lvol.node_id)
                elif synced:
                    sync_done.append(nl.get_id())
                # else: the leader's async delete had not completed within the
                # poll bound, so no sync leg was issued here. Deliberately NO
                # durable task either — a sync delete must never be issued
                # while the leader's metadata walk is still running. The lvol
                # stays in_deletion and lvol_monitor owns the sync legs, which
                # is exactly the behaviour before this fast path existed.

        if sync_done:
            # Atomic: a plain read-modify-write here races lvol_monitor's own
            # updates to the same record and silently clobbers them.
            db_controller.atomic_update(
                db_controller.get_lvol_by_id(lvol.get_id()),
                lambda x: x.sync_deleted_nodes.extend(
                    n for n in sync_done if n not in x.sync_deleted_nodes))


def _delete_base_unless_recovery_point(db_controller, snapshot_id):
    """Delete a deleted clone's base snapshot -- unless it is part of its
    consistency group's newest replicated generation.

    A fail-over / relocate clone is built on a replicated copy, and that copy is
    also the group's restore point on this side. Retiring the clone (a demoted
    predecessor after a relocate back, an ordinary volume delete) must not take
    the generation with it: it is what the next promote or relocate clones from
    (replication_recovery_points, 2026-10-04).
    """
    try:
        snap = db_controller.get_snapshot_by_id(snapshot_id)
    except KeyError:
        return
    if replication_recovery_points.protected_by_group(snap, db=db_controller):
        logger.info("Keeping snapshot %s: it belongs to its consistency group's newest "
                    "replicated generation", snapshot_id)
        return
    snapshot_controller.delete(snapshot_id)


def _delete_held_sources(lvol):
    """A clone of a replicated copy being deleted releases the source
    snapshots that copy's live clone held back (a failed-over volume going
    after the fail-back; snapshot_controller.delete_held_sources)."""
    if not lvol.cloned_from_snap:
        return
    try:
        snapshot_controller.delete_held_sources(lvol.cloned_from_snap)
    except Exception:
        logger.exception("Could not finish the held-back deletes of the sources of %s",
                         lvol.cloned_from_snap)


def _discard_replication_spare(lvol_id):
    """Delete the spare landing volume (replication_spare) of *lvol_id*. Best effort."""
    try:
        from simplyblock_core import replication_spare
        replication_spare.discard(lvol_id)
    except Exception as e:                              # noqa: BLE001
        logger.warning("Could not discard the spare landing volume of %s: %s", lvol_id, e)


def delete_lvol(lvol: LVol, *, force_delete: bool = False, lock: bool = True) -> None:
    db_controller = DBController()
    ops_gate.assert_object_ops_allowed("volume delete", pool_uuid=lvol.pool_uuid)

    # Block during restart Phase 5
    snode = None
    try:
        snode = db_controller.get_storage_node_by_id(lvol.node_id)
        if snode.lvstore_status == "in_creation" and not force_delete:
            raise PreconditionError(f"Cannot delete lvol {lvol.uuid}: node LVStore restart in progress")
    except KeyError:
        if not force_delete:
            raise PreconditionError(f"lvol node id not found: {lvol.node_id}")

    from simplyblock_core.controllers import migration_controller
    active_mig = migration_controller.get_active_migration_for_lvol(lvol.uuid)
    if active_mig:
        raise PreconditionError(f"Cannot delete lvol {lvol.uuid}: active migration {active_mig.uuid}")

    # A subsystem a consistency-group move holds is losing or gaining
    # namespaces on every node, and a step-2 target's non-moving root is what
    # the commit records the movers under. The move's window is bounded.
    if lvol.nqn in _moving_nqns_on_node(lvol.node_id, db_controller):
        raise PreconditionError(
            f"Cannot delete lvol {lvol.uuid}: subsystem {lvol.nqn} is held by a "
            f"consistency-group subsystem move; delete it once the move ended")

    if lvol.status == LVol.STATUS_RESTORING and not force_delete:
        raise PreconditionError(f"Cannot delete lvol {lvol.uuid}: backup restore in progress")

    if lvol.status == LVol.STATUS_DELETED:
        raise PreconditionError(f"lvol {lvol.uuid}: deleted already")

    if lvol.status == LVol.STATUS_IN_DELETION:
        logger.info(f"lvol:{lvol.get_id()} status is in deletion")
        if not force_delete:
            return

    # A deleted volume cuts over nowhere: end a cutover still running for it.
    try:
        cluster_id = (snode.cluster_id if snode
                      else db_controller.get_pool_by_id(lvol.pool_uuid).cluster_id)
        _cancel_replication_cutover(lvol.get_id(), db_controller.get_job_tasks(cluster_id))
    except Exception as e:                              # noqa: BLE001
        logger.warning("Could not cancel the cutover task of %s: %s", lvol.get_id(), e)

    # A replicating volume's spare landing volume on the destination goes
    # with it (only replicating volumes have one; others skip the look-up).
    if lvol.do_replicate or lvol.replication_policy_id or lvol.replication_node_id:
        _discard_replication_spare(lvol.get_id())

    # Consistency-group detach on delete (design §8.2): close the member's
    # epoch so future generations exclude it, but PRESERVE its snapshots in
    # prior generations. delete_lvol only removes a snapshot the volume was
    # cloned FROM, never snapshots taken OF it, so the group's generations stay
    # restorable; this just closes the epoch.
    if lvol.group_id:
        from simplyblock_core.controllers import consistency_group_controller as _cgc
        try:
            _cg = db_controller.get_consistency_group_by_id(lvol.group_id)
            _cgc.remove_member_from_group(_cg, lvol.get_id())
        except KeyError:
            logger.debug(
                "Skipping consistency-group detach for lvol %s: group %s not found",
                lvol.get_id(),
                lvol.group_id,
            )

    logger.debug(lvol)
    if snode is None:
        logger.error(f"lvol node id not found: {lvol.node_id}")

        # The PRIMARY's node record is gone — but for an HA volume the blob
        # lives on every member of the LVS, and the peers' records usually
        # still exist. This branch used to erase the record here without a
        # single RPC and without an event, so the bdev survived on each
        # surviving peer with nothing left in FDB or the cluster log to find it
        # by. Tear it down wherever we still can before letting the record go.
        unconfirmed = []
        for peer_id in lvol.nodes:
            if peer_id == lvol.node_id:
                continue
            try:
                peer = db_controller.get_storage_node_by_id(peer_id)
            except KeyError:
                continue  # gone with its lvstore; owes nothing
            if peer.status != StorageNode.STATUS_ONLINE:
                unconfirmed.append(peer_id)
                continue
            try:
                delete_lvol_from_node(lvol.get_id(), peer_id, sync=True, force=True)
            except Exception:
                logger.exception(
                    f"force delete: teardown of {lvol.get_id()} on "
                    f"{peer_id[:8]} raised")
                unconfirmed.append(peer_id)

        if unconfirmed:
            # force_delete is an explicit operator override, so the record
            # still goes — but never silently: this is the one place the
            # control plane knowingly leaves data-plane state behind, and the
            # orphan sweep has to be able to correlate it afterwards.
            logger.error(
                f"force delete of {lvol.get_id()} ({lvol.lvs_name}/"
                f"{lvol.lvol_bdev}) could not confirm teardown on "
                f"{[n[:8] for n in unconfirmed]}; removing the record anyway — "
                f"the bdev may survive in SPDK with no record referencing it")

        # Emit the delete event before the record goes. Without it this path
        # produced no cluster-log entry at all, which is why volumes removed
        # through it looked like they had simply never been deleted.
        try:
            lvol_events.lvol_delete(lvol)
        except Exception:
            logger.exception(f"failed to log delete event for {lvol.get_id()}")

        db_controller.release_lvol_ns_slot(lvol)
        db_controller.delete_lvol_stats(lvol)

        # if lvol is clone and snapshot is deleted, then delete snapshot
        if lvol.cloned_from_snap:
            try:
                snap = db_controller.get_snapshot_by_id(lvol.cloned_from_snap)
                if snap.deleted is True:
                    lvols_count = sum(
                        1 for lv in db_controller.get_mini_lvols()
                        if lv.cloned_from_snap == snap.get_id()
                    )
                    if lvols_count == 0:
                        _delete_base_unless_recovery_point(db_controller, snap.get_id())
            except KeyError:
                pass # already removed
        _delete_held_sources(lvol)

        logger.info("Done")
        return

    pool = db_controller.get_pool_by_id(lvol.pool_uuid)
    if pool.status == Pool.STATUS_INACTIVE:
        raise PreconditionError("Pool is disabled")

    # Refuse deletes while the cluster cannot complete them. The controller
    # only runs the leader-side async delete; the sync deletes on the
    # non-leaders and the record removal are driven by lvol_monitor, which
    # skips clusters in these states — accepting the delete here would
    # strand the lvol in_deletion with its teardown half done (2026-07-12
    # mass-delete run: 8.7k deletes accepted while the cluster was stuck
    # in_activation, none ever completed). read_only stays allowed: deletes
    # free space and are the way out of a capacity-critical cluster.
    cluster = db_controller.get_cluster_by_id(snode.cluster_id)
    if not force_delete and cluster.status in [
            Cluster.STATUS_SUSPENDED, Cluster.STATUS_IN_ACTIVATION,
            Cluster.STATUS_UNREADY, Cluster.STATUS_INACTIVE]:
        raise PreconditionError(
            f"Cannot delete lvol {lvol.uuid}: cluster {cluster.get_id()} "
            f"status is {cluster.status}")
    if not force_delete:
        site_activation = activation_gate.site_activation_blocks(cluster, snode)
        if site_activation:
            raise PreconditionError(f"Cannot delete lvol {lvol.uuid}: {site_activation}")

    # Persist deletion intent BEFORE any data-plane RPC. If the leader-side
    # delete then times out or errors (for example: SPDK back-pressure on
    # the leader while a peer is being container-killed in an outage soak),
    # the lvol stays in_deletion and lvol_monitor's STATUS_IN_DELETION
    # reconcile path drives it to completion. Previously the status was set
    # only after a successful leader op, so a transient leader RPC failure
    # left the lvol in 'online' state with no record of the deletion intent
    # — the API returned results=False and no background process retried.
    if lvol.status != LVol.STATUS_IN_DELETION:
        old_status = lvol.status
        lvol = _mark_in_deletion(db_controller, lvol, snode)

        try:
            lvol_events.lvol_status_change(lvol, lvol.status, old_status)
        except KeyError:
            pass

    # OUTER per-object lock: serialize this lvol's whole delete sequence
    # across all nodes and exclude a concurrent resize/clone/delete of the
    # same lvol. The INNER lvstore_op_lock (inside the helper) wraps each
    # single-node delete RPC so it never overlaps a create/register on the
    # same node, which would corrupt the replica blob tree. force_delete
    # (recovery/cleanup) bypasses the lock and pushes through.
    with snapshot_controller.object_mutation_lock(
            snode.cluster_id, lvol.uuid, enabled=lock,
            best_effort=force_delete,
            timeout=constants.FORCE_DELETE_LOCK_WAIT_SEC if force_delete else None):
        _delete_lvol_from_all_nodes(lvol, snode, force_delete, lock=lock)

    # Status was already set to STATUS_IN_DELETION above, before the
    # data-plane RPC, so we just refresh the in-memory copy in case
    # delete_lvol_from_node updated other fields (e.g. deletion_status).
    lvol = db_controller.get_lvol_by_id(lvol.get_id())

    if lvol.cloned_from_snap and lvol.delete_snap_on_lvol_delete:
        logger.info(f"Deleting snap: {lvol.cloned_from_snap}")
        _delete_base_unless_recovery_point(db_controller, lvol.cloned_from_snap)

    # if lvol is clone and snapshot is deleted, then delete snapshot
    elif lvol.cloned_from_snap:
        try:
            snap = db_controller.get_snapshot_by_id(lvol.cloned_from_snap)
            # Atomic decrement: a plain read-modify-write races a concurrent
            # clone-create's increment and loses one update, leaving ref_count
            # too high (snapshot leaks, never freed) or too low.
            if snap.snap_ref_id:
                ref_snap = db_controller.get_snapshot_by_id(snap.snap_ref_id)
                if ref_snap:
                    db_controller.atomic_update(ref_snap, lambda s: setattr(s, "ref_count", s.ref_count - 1))
            else:
                db_controller.atomic_update(snap, lambda s: setattr(s, "ref_count", s.ref_count - 1))
            if snap.deleted is True:
                _delete_base_unless_recovery_point(db_controller, snap.get_id())
        except KeyError:
            pass # already deleted
    _delete_held_sources(lvol)

    cl = db_controller.get_cluster_by_id(snode.cluster_id)

    if lvol.crypto_bdev:
        with create_kms_connection(cl) as kms:
            delete_lvol_key(kms, cl.get_id(), lvol.get_id())

    logger.info("Done")

def delete_lvol_key(kms, cluster_id, lvol_id) -> None:
    """Delete an encrypted volume's data-encryption key, which its snapshots
    are encrypted under too. A failure is logged: the volume is going
    either way."""
    try:
        kms.delete_data_encryption_keys(lvol_dek_path(cluster_id, lvol_id))
        logger.info(f"Deleted the key of lvol {lvol_id}")
    except KMSException:
        logger.exception(f"Failed to delete the key of lvol {lvol_id}")


def connect_lvol_to_pool(lvol_id, node_id):
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError as e:
        logger.error(e)
        return False
    pool = db_controller.get_pool_by_id(lvol.pool_uuid)
    if pool.status == Pool.STATUS_INACTIVE:
        logger.error("Pool is disabled")
        return False

    snode = db_controller.get_storage_node_by_id(node_id)
    rpc_client = snode.rpc_client()

    if pool.has_qos():
        # Best effort, as callers treat it: a raised RPC failure must not
        # abort the create or registration that called this.
        try:
            ret = rpc_client.bdev_lvol_add_to_group(pool.numeric_id, [lvol.top_bdev])
        except RPCException as e:
            logger.error(f"RPC failed bdev_lvol_add_to_group: {e}")
            return False
        if not ret:
            logger.error("RPC failed bdev_lvol_add_to_group")
            return False

        # re-apply the QOS limits
        try:
            ret = rpc_client.bdev_lvol_set_qos_limit(pool.numeric_id, pool.max_rw_ios_per_sec,
                                                     pool.max_rw_mbytes_per_sec, pool.max_r_mbytes_per_sec,
                                                     pool.max_w_mbytes_per_sec)
        except RPCException as e:
            logger.error(f"RPC failed bdev_set_qos_limit: {e}")
            return False
        if not ret:
            logger.error("RPC failed bdev_set_qos_limit")
            return False

    logger.info("Done")
    return True

def set_lvol(uuid, max_rw_iops, max_rw_mbytes, max_r_mbytes, max_w_mbytes, name=None):
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(uuid)
    except KeyError as e:
        logger.error(e)
        return False
    ops_gate.assert_object_ops_allowed("volume parameter change",
                                       pool_uuid=lvol.pool_uuid)
    pool = db_controller.get_pool_by_id(lvol.pool_uuid)
    if pool.status == Pool.STATUS_INACTIVE:
        logger.error("Pool is disabled")
        return False
    if pool.has_qos():
        logger.info("Pool already has QOS settings")
        return False

    if name:
        lvol.lvol_name = name

    snode = db_controller.get_storage_node_by_id(lvol.node_id)
    rpc_client = snode.rpc_client()

    if max_rw_iops is not None and max_rw_iops < 0:
        msg = "max_rw_iops can not be negative"
        logger.error(msg)
        return False

    if max_rw_mbytes is not None and max_rw_mbytes < 0:
        msg = "max_rw_mbytes can not be negative"
        logger.error(msg)
        return False

    if max_r_mbytes is not None and max_r_mbytes < 0:
        msg = "max_r_mbytes can not be negative"
        logger.error(msg)
        return False

    if max_w_mbytes is not None and max_w_mbytes < 0:
        msg = "max_w_mbytes can not be negative"
        logger.error(msg)
        return False

    rw_ios_per_sec = lvol.rw_ios_per_sec
    if max_rw_iops is not None and max_rw_iops >= 0:
        rw_ios_per_sec = max_rw_iops

    rw_mbytes_per_sec = lvol.rw_mbytes_per_sec
    if max_rw_mbytes is not None and max_rw_mbytes >= 0:
        rw_mbytes_per_sec = max_rw_mbytes

    r_mbytes_per_sec = lvol.r_mbytes_per_sec
    if max_r_mbytes is not None and max_r_mbytes >= 0:
        r_mbytes_per_sec = max_r_mbytes

    w_mbytes_per_sec = lvol.w_mbytes_per_sec
    if max_w_mbytes is not None and max_w_mbytes >= 0:
        w_mbytes_per_sec = max_w_mbytes

    ret = rpc_client.bdev_set_qos_limit(lvol.top_bdev, rw_ios_per_sec, rw_mbytes_per_sec, r_mbytes_per_sec,
                                        w_mbytes_per_sec)
    if not ret:
        return "Error setting qos limits"

    # Every other instance of the LVS (the remote triplet too on a
    # sync-replication cluster: it serves the volume after a promote).
    secondary_ids = role_secondary_ids(snode)
    for sec_id in secondary_ids:
        sec_node = db_controller.get_storage_node_by_id(sec_id)
        if sec_node and sec_node.status in [StorageNode.STATUS_ONLINE, StorageNode.STATUS_DOWN]:
            ret = sec_node.rpc_client().bdev_set_qos_limit(
                lvol.top_bdev, rw_ios_per_sec, rw_mbytes_per_sec, r_mbytes_per_sec, w_mbytes_per_sec)
            if not ret:
                return "Error setting qos limits"

    lvol.rw_ios_per_sec = rw_ios_per_sec
    lvol.rw_mbytes_per_sec = rw_mbytes_per_sec
    lvol.r_mbytes_per_sec = r_mbytes_per_sec
    lvol.w_mbytes_per_sec = w_mbytes_per_sec
    lvol.write_to_db(db_controller.kv_store)
    logger.info("Done")
    return True


def list_lvols(cluster_id, pool_id_or_name, all=False):
    db_controller = DBController()
    lvols = []
    if cluster_id:
        lvols = db_controller.get_lvols(cluster_id)
    elif pool_id_or_name:
        try:
            pool = db_controller.get_pool_by_id_or_name(pool_id_or_name)
            for lv in db_controller.get_lvols_by_pool_id(pool.get_id()):
                lvols.append(lv)
        except KeyError:
            pass
    else:
        lvols = db_controller.get_lvols()

    data = []

    # Build set of lvol UUIDs with active migrations (single DB scan)
    migrating_lvols = set()
    for m in db_controller.get_migrations(cluster_id):
        if m.is_active():
            migrating_lvols.add(m.lvol_id)

    # Build policy lookup maps (single scan of attachments + policies)
    all_attachments = db_controller.get_backup_policy_attachments(cluster_id)
    all_policies = {p.uuid: p for p in db_controller.get_backup_policies(cluster_id)}
    lvol_policy_map = {}   # lvol_id -> policy
    pool_policy_map = {}   # pool_id -> policy
    for att in all_attachments:
        pol = all_policies.get(att.policy_id)
        if not pol:
            continue
        if att.target_type == "lvol":
            lvol_policy_map[att.target_id] = pol
        elif att.target_type == "pool":
            pool_policy_map[att.target_id] = pol

    for lvol in lvols:
        if lvol.deleted is True and all is False:
            continue
        size_used = 0
        records = db_controller.get_lvol_stats(lvol, 1)
        if records:
            size_used = records[0].size_used
        if lvol.ndcs == 0 and lvol.npcs == 0:
            cid = cluster_id
            if not cid:
                try:
                    cid = db_controller.get_cluster_id_by_lvol(lvol)
                except KeyError:
                    logger.warning(
                        "Pool %s not found for lvol %s; falling back to mode 0x0",
                        lvol.pool_uuid, lvol.get_id(),
                    )
            cl = db_controller.get_cluster_by_id(cid) if cid else None
            mode = f"{cl.distr_ndcs}x{cl.distr_npcs}" if cl else "0x0"
        else:
            mode = f"{lvol.ndcs}x{lvol.npcs}"

        eff_policy = lvol_policy_map.get(lvol.get_id()) or pool_policy_map.get(lvol.pool_uuid)
        lvol_data = {
            "Id": lvol.uuid,
            "Name": lvol.lvol_name,
            "Size": utils.humanbytes(lvol.size),
            "Used": f"{utils.humanbytes(size_used)}",
            "Hostname": lvol.hostname,
            "HA": lvol.ha_type,
            "BlobID": lvol.blobid or "",
            "LVolUUID": lvol.lvol_uuid or "",
            "Status": lvol.status,
            "M": "M" if lvol.uuid in migrating_lvols else "",
            "IO Err": lvol.io_error,
            "Health": lvol.health_check,
            "NS ID": lvol.ns_id,
            "Mode": mode,
            "Policy": eff_policy.policy_name if eff_policy else "",
            "Replicated On": lvol.replication_node_id,
        }
        data.append(lvol_data)

    return data


def replication_source_online(lvol: LVol) -> bool:
    """Whether *lvol*'s own storage node is genuinely up right now.

    Distinguishes day-one protection of a volume that has always lived here
    (its source node is healthy, so a promote is a no-op) from a genuine
    unplanned fail-over (the source was never demoted BECAUSE it is
    unreachable -- the premise force=true already accepts). Both leave
    replication_demote_state empty, so that field alone cannot tell them
    apart; this mirrors the target-node check replicate_lvol_on_target_cluster
    already makes for the destination side, applied to the source instead.
    """
    db_controller = DBController()
    node = db_controller.get_storage_node_by_id(lvol.node_id)
    return bool(node) and node.status == StorageNode.STATUS_ONLINE


def _replication_role(db_controller: DBController, lvol: LVol) -> str:
    """Which end of its replication relationship *lvol* is.

    The newest relationship record involving the volume decides: failed_over
    trumps the side, because that is the state a DR orchestrator acts on.
    Without a record — which is a volume's whole healthy replicated life,
    since relationships only materialize at cutover or fail-over — the volume
    is a source as soon as replication is configured, and none otherwise.
    """
    lvol_id = lvol.get_id()
    for rep in reversed(db_controller.get_lvol_replication_objects()):
        source_id = rep.source_lvol.get_id() if rep.source_lvol else ""
        target_id = rep.target_lvol.get_id() if rep.target_lvol else ""
        if lvol_id not in (source_id, target_id):
            continue
        if rep.state == LVolReplication.STATE_FAILED_OVER:
            return "failed_over"
        return "source" if lvol_id == source_id else "secondary"
    if lvol.replication_policy_id or lvol.do_replicate:
        return "source"
    return "none"


def replication_role(lvol: LVol) -> str:
    """The replication role (source, secondary, failed_over, or none) of an
    already-fetched volume. Public entry to _replication_role for a caller that
    holds the LVol and wants only the role -- e.g. a consistency group resolving
    its single shared role once, rather than paying _replication_role's unscoped
    relationship scan once per member (get_replication_info_bulk deliberately
    omits role for the same reason)."""
    return _replication_role(DBController(), lvol)


def _task_shipped(task):
    """True when a snapshot-replication task ended by shipping its snapshot.

    The success path stores the new remote snapshot's uuid as the result
    (snap-instance replication sets no counterpart id, so the result is its
    only trace); a snapshot already on the other side ends "is already
    replicated". Every other DONE result is a give-up.
    """
    if task.status != JobSchedule.STATUS_DONE or task.canceled:
        return False
    result = str(task.function_result or "")
    if " is already replicated " in result:
        return True
    try:
        uuid.UUID(result)
    except ValueError:
        return False
    return True


def get_replication_info(lvol_id_or_name):
    db_controller = DBController()
    # Id first, then name — the order the scan this replaces used. Not
    # dispatched on UUID shape: callers pass ids that are not UUID-shaped.
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id_or_name)
    except KeyError:
        try:
            lvol = db_controller.get_lvol_by_name(lvol_id_or_name)
        except KeyError:
            logger.error(f"LVol id or name not found: {lvol_id_or_name}")
            return None

    # Heterogeneous status payload (str / int / None / list). Annotated so the
    # numeric comparisons further down ("lag > lag_budget",
    # "outstanding_count > 0") are not inferred as int-vs-object.
    out: dict[str, Any] = {
        "last_snapshot_id": "",
        "last_replication_time": "",
        "last_replication_duration": "",
        "replicated_count": 0,
        # The typed steady-state status fields. last_replicated_at is the
        # newest fully replicated snapshot's creation time (the truthful
        # lastSyncTime source for a DR orchestrator), and the last_cycle
        # figures describe THAT snapshot's shipping, numerically, where the
        # display strings above describe the newest task of any state.
        "last_replicated_at": None,
        "last_cycle_seconds": None,
        "last_cycle_bytes": None,
        "role": "none",                 # source|secondary|failed_over|none
        "resyncing": False,             # a divergence catch-up is in flight
        # Replication progress monitoring.
        "lag_seconds": None,            # how far the target is behind the source
        "lag": "",                      # human-readable lag
        "outstanding_count": 0,         # snapshots queued but not yet replicated
        "outstanding_bytes": 0,         # bytes still to transfer
        "outstanding": "0B",            # human-readable outstanding bytes
        # Backlog. The configured interval is a TARGET, not a guarantee: a full
        # initial sync, a slow link or a large delta can all take longer than
        # one interval, and that is not by itself a fault. What matters
        # operationally is whether the backlog is being worked off, so the age
        # of the oldest thing still waiting is reported next to the target.
        "oldest_outstanding_seconds": None,   # age of the oldest unreplicated snapshot
        "oldest_outstanding": "",             # human-readable
        "cadence_target_seconds": 0,          # the configured interval
        "cadence_met": True,                  # backlog within one interval
        # Health verdict — replication errors live in per-task strings, which
        # nobody reads until a fail-over returns stale data. These summarise it.
        "state": "not_replicating",      # in_sync|replicating|lagging|degraded|error
        "healthy": False,
        "last_error": "",               # newest failing task's reason
        "failing_count": 0,             # tasks retrying right now
        "max_retry_reached": 0,         # tasks that gave up
        "snaps": [],
        "tasks": [],
    }
    node = db_controller.get_storage_node_by_id(lvol.node_id)
    out["role"] = _replication_role(db_controller, lvol)
    # Resolve THIS lvol's replication work without ever walking the cluster's
    # (never-pruned) task table: the lvol's own snapshots come from the
    # lvol_uuid index, and each snapshot's shipping task from the
    # repl_snapshot_id index -- a handful of point reads scaled to the volume,
    # not to cluster history. The former code scanned every cluster task and
    # point-read a snapshot per one, which made a single volume's status read
    # ~30s on a cluster with a day of tasks (6245), over the csi-addons status
    # deadline, so lastGroupSyncTime never set and DR protect failed (2026-10-03).
    # Each replication task maps 1:1 to a source snapshot for this lvol.
    items = []  # list of (task, snap)
    for snap in db_controller.get_snapshots_by_lvol_id(lvol.get_id()):
        for task in db_controller.get_replication_tasks_for_snapshot(snap.get_id()):
            items.append((task, snap))

    # The final cutover reconciles independently of the snapshot pipeline, so it
    # flags a resync even when no shipping task is queued. Final-cutover tasks are
    # per fail-back (few), so the function-scoped index read is cheap.
    final_cutover_active = any(
        not task.canceled and task.status != JobSchedule.STATUS_DONE
        and task.function_params.get("lvol_id") == lvol.get_id()
        for task in db_controller.get_job_tasks_by_function(
            node.cluster_id, JobSchedule.FN_REPLICATION_FINAL))
    out["resyncing"] = final_cutover_active

    if items:
        policy = None
        if lvol.replication_policy_id:
            try:
                policy = db_controller.get_replication_policy_by_id(
                    lvol.replication_policy_id)
            except KeyError:
                policy = None
        cycle_stats = _replication_cycle_stats(db_controller, lvol, items, policy)
        out["resyncing"] = out["resyncing"] or cycle_stats.pop("resyncing")
        out.update(cycle_stats)

    return out


def _replication_cycle_stats(db_controller, lvol, items, policy):
    """The lag/backlog/state math for a volume with at least one
    replication-mapped (task, snapshot) pair.

    Split out of get_replication_info so get_replication_info_bulk can supply
    pre-fetched items and a pre-resolved policy instead of the per-volume
    get_job_tasks/get_replication_policy_by_id reads this block used to make
    on its own -- each an unscoped-or-worse full-table scan, safe to pay once
    per lvol lookup but not once per volume on every metrics scrape.
    """
    now = int(time.time())
    tasks = sorted((t for t, _ in items), key=lambda x: x.date)
    snaps = sorted((s for _, s in items), key=lambda x: x.created_at)
    out: dict[str, Any] = {
        "snaps": [s.to_dict() for s in snaps],
        "tasks": [t.to_dict() for t in tasks],
    }

    # A snapshot is replicated once its task is done or a counterpart exists
    # on the other side. BOTH directions count: fail-back records the copy
    # in source_replicated_snap_uuid and never sets the target one, so a
    # target-only test reported every failing-back volume as 0 replicated
    # and left lag_seconds None for ever — no gate on lag could ever pass.
    #
    # A DONE task alone is NOT a replicated snapshot: tasks that gave up
    # (max retry, cancelled, snapshot gone) are DONE too. Counting them
    # reported a fresh lag and a recent last_replicated_at for a volume of
    # which nothing had reached the target for an hour, and Ramen took it
    # as protected (2026-09-29, vm-a: 12 tasks at max retry).
    def _is_replicated(task, snap):
        return (bool(snap.target_replicated_snap_uuid)
                or bool(snap.source_replicated_snap_uuid)
                or _task_shipped(task))

    replicated_pairs = [(t, s) for (t, s) in items if _is_replicated(t, s)]
    outstanding_pairs = [(t, s) for (t, s) in items if not _is_replicated(t, s)]
    replicated = [s for (_, s) in replicated_pairs]
    outstanding = [s for (_, s) in outstanding_pairs]

    # A fail-back ships toward the recovered source under
    # replicate_to_source tasks; while one is outstanding the volume is
    # reconciling a divergence.
    out["resyncing"] = any(
        t.function_params.get("replicate_to_source")
        for (t, _) in outstanding_pairs)

    # Count what actually replicated, not every snapshot that has a task —
    # the latter reported healthy replication for volumes where nothing had
    # reached the target at all.
    out["replicated_count"] = len(replicated)

    outstanding_bytes = sum(s.used_size for s in outstanding)
    out["outstanding_count"] = len(outstanding)
    out["outstanding_bytes"] = outstanding_bytes
    out["outstanding"] = utils.humanbytes(outstanding_bytes)

    interval_sec = max(1, lvol.replication_interval_min or 1) * 60
    out["cadence_target_seconds"] = interval_sec
    out["oldest_outstanding_seconds"] = None
    out["oldest_outstanding"] = ""
    out["cadence_met"] = True
    if outstanding:
        oldest_outstanding = max(0, now - min(s.created_at for s in outstanding))
        out["oldest_outstanding_seconds"] = oldest_outstanding
        out["oldest_outstanding"] = utils.strfdelta_seconds(oldest_outstanding)
        # The interval is a target: one snapshot still in flight within its
        # own interval is the pipeline keeping up. Anything older than that
        # means the backlog is not being worked off at the requested rate.
        out["cadence_met"] = oldest_outstanding <= interval_sec

    # Time lag = age of the most recent point-in-time that exists on the
    # target (the newest successfully-replicated snapshot).
    out["lag_seconds"] = None
    out["lag"] = ""
    out["last_replicated_at"] = None
    out["last_cycle_bytes"] = None
    out["last_cycle_seconds"] = None
    if replicated:
        last_replicated_created = max(s.created_at for s in replicated)
        lag_seconds = max(0, now - last_replicated_created)
        out["lag_seconds"] = lag_seconds
        out["lag"] = utils.strfdelta_seconds(lag_seconds)
        out["last_replicated_at"] = last_replicated_created

        # The last COMPLETED cycle: what shipped, and how long it took.
        # The display fields below describe the newest task of any
        # state, which may still be in flight.
        last_done_task, last_done_snap = max(
            replicated_pairs, key=lambda pair: pair[1].created_at)
        out["last_cycle_bytes"] = last_done_snap.used_size
        done_params = last_done_task.function_params
        if "end_time" in done_params and "start_time" in done_params:
            out["last_cycle_seconds"] = max(
                0, int(done_params["end_time"]) - int(done_params["start_time"]))

    # The newest task's snapshot is already in hand -- each item pairs a task
    # with the snapshot it ships. Re-reading it by id was one point read per
    # volume on every status read and metrics scrape, which the scoped read
    # contract forbids (tests/integration/test_replication_status_read.py).
    # max over the reversed items: on equal dates the LAST one wins, as
    # tasks[-1] of the stable sort did.
    last_task, last_snap = max(reversed(items), key=lambda pair: pair[0].date)
    out["last_snapshot_id"] = last_snap.get_id()
    out["last_replication_time"] = last_task.updated_at
    if "end_time" in last_task.function_params and "start_time" in last_task.function_params:
        duration = utils.strfdelta_seconds(
            last_task.function_params["end_time"] - last_task.function_params["start_time"])
    elif "start_time" in last_task.function_params:
        duration = utils.strfdelta_seconds(now - last_task.function_params["start_time"])
    else:
        duration = ""
    out["last_replication_duration"] = duration

    # --- health verdict -------------------------------------------------
    # A task that keeps retrying is the ONLY signal that replication is
    # broken (network partition, node down, no LVS leader). It used to be
    # buried in task.function_result, so a volume could sit hours behind
    # while every status view looked normal.
    failing = [t for t in tasks
               if t.status == JobSchedule.STATUS_SUSPENDED and not t.canceled]
    # A task that gave up still matters while nothing newer reached the
    # target; once a later snapshot has, the volume is protected again and
    # the old give-up is history, not a current error.
    newest_replicated = max((s.created_at for s in replicated), default=None)
    gave_up = [t for (t, s) in items
               if t.status == JobSchedule.STATUS_DONE
               and str(t.function_result or "").startswith(("max retry", "task cancelled"))
               and (newest_replicated is None or s.created_at > newest_replicated)]
    out["failing_count"] = len(failing)
    out["max_retry_reached"] = len(gave_up)
    out["last_error"] = ""
    if failing:
        out["last_error"] = str(failing[-1].function_result or "")
    elif gave_up:
        out["last_error"] = str(gave_up[-1].function_result or "")

    # Lag budget: three snapshot intervals (one missed cycle is not an
    # incident), floor 5 min so a tiny interval does not flap the verdict.
    # A declared RPO objective on the volume's policy replaces the
    # heuristic: the operator alerts on the target they promised.
    lag_budget = max(3 * interval_sec, 300)
    if policy is not None and policy.rpo_target_seconds > 0:
        lag_budget = policy.rpo_target_seconds
    lag = out["lag_seconds"]
    oldest_outstanding = out["oldest_outstanding_seconds"]
    if gave_up:
        out["state"] = "error"
    elif failing:
        out["state"] = "degraded"
    elif lag is not None and lag > lag_budget:
        out["state"] = "lagging"
    elif oldest_outstanding is not None and oldest_outstanding > lag_budget:
        # A backlog older than the budget is lagging even when lag_seconds
        # says nothing — which is exactly the case that mattered: an initial
        # sync that never completes has NO replicated snapshot, so lag stays
        # None and the volume reported "replicating"/healthy indefinitely
        # while its transfers were stuck (lab 2026-08-20, case 4).
        out["state"] = "lagging"
    elif out["outstanding_count"] > 0:
        out["state"] = "replicating"
    else:
        out["state"] = "in_sync"
    out["healthy"] = out["state"] in ("in_sync", "replicating")
    out["lag_budget_seconds"] = lag_budget

    return out


# Fields a not-yet-shipped replicating volume reports -- the same defaults
# get_replication_info's own `out` dict starts with, for the volumes
# _replication_cycle_stats never runs on because they have no
# FN_SNAPSHOT_REPLICATION items yet.
_REPLICATION_METRICS_DEFAULTS: dict[str, Any] = {
    "lag_seconds": None,
    "outstanding_bytes": 0,
    "last_cycle_bytes": None,
    "last_cycle_seconds": None,
    "state": "not_replicating",
    "failing_count": 0,
    "max_retry_reached": 0,
}


def get_replication_info_bulk(cluster_id: str, lvols: list[LVol]) -> dict[str, dict]:
    """The subset of get_replication_info's fields the metrics exporter needs
    (lag, backlog, last-cycle size/duration, degraded/error state), for every
    do_replicate volume in *lvols*, computed with ONE get_job_tasks and ONE
    get_replication_policies/get_replication_targets read for the whole
    cluster rather than the several per-volume, effectively-global-scan reads
    get_replication_info makes on its own (get_job_tasks refetched per call,
    get_replication_policy_by_id's unscoped table scan, and
    _replication_role's unscoped get_lvol_replication_objects, which this
    function never calls at all -- none of these metrics need role).

    *lvols* and *cluster_id* are the caller's own already-fetched values
    (metrics.py's collector loop already holds both), so this never re-reads
    the lvol list itself.
    """
    replicating = [lv for lv in lvols if lv.do_replicate]
    if not replicating:
        # No cluster-wide reads for a cluster with nothing to report --
        # matches take_due_internal_snapshots' own "only load when at least
        # one volume actually replicates" reasoning (snapshot_monitor.py).
        return {}

    db_controller = DBController()

    # One range read of the cluster's snapshots, keyed by id, instead of a
    # get_snapshot_by_id point read per replication task -- the per-task point
    # reads made this O(tasks) FDB round-trips, the same scan that made the
    # single-volume status ~30s (2026-10-03). Tasks come from the function-scoped
    # index rather than a scan of the whole never-pruned task table.
    snaps_by_id = {s.get_id(): s for s in db_controller.get_snapshots(cluster_id)}
    items_by_lvol: dict[str, list[tuple[JobSchedule, SnapShot]]] = {}
    for task in db_controller.get_job_tasks_by_function(
            cluster_id, JobSchedule.FN_SNAPSHOT_REPLICATION):
        snap = snaps_by_id.get(task.function_params.get("snapshot_id"))
        if snap is not None and snap.lvol is not None:
            items_by_lvol.setdefault(snap.lvol.get_id(), []).append((task, snap))

    policies = {p.get_id(): p for p in db_controller.get_replication_policies(cluster_id)}
    targets = {t.get_id(): t for t in db_controller.get_replication_targets(cluster_id)}

    result: dict[str, dict] = {}
    for lvol in replicating:
        policy = policies.get(lvol.replication_policy_id) if lvol.replication_policy_id else None
        items = items_by_lvol.get(lvol.get_id(), [])
        info = dict(_REPLICATION_METRICS_DEFAULTS)
        if items:
            info.update(_replication_cycle_stats(db_controller, lvol, items, policy))

        info["policy_id"] = policy.get_id() if policy else ""
        info["policy_name"] = policy.policy_name if policy else ""
        info["rpo_target_seconds"] = policy.rpo_target_seconds if policy else 0
        target = targets.get(policy.target_id) if policy else None
        info["peer_cluster"] = target.target_cluster_id if target else ""

        result[lvol.get_id()] = info

    return result


def get_lvol(lvol_id_or_name):
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id_or_name)
    except KeyError:
        try:
            lvol = db_controller.get_lvol_by_name(lvol_id_or_name)
        except KeyError:
            lvol = None

    if not lvol:
        logger.error(f"LVol id or name not found: {lvol_id_or_name}")
        return False

    data = lvol.get_clean_dict()

    from simplyblock_core.controllers import migration_controller
    active_mig = migration_controller.get_active_migration_for_lvol(lvol.uuid)
    data['migrating'] = active_mig.uuid if active_mig else ""

    policy = db_controller.get_policy_for_lvol(lvol)
    data['policy'] = policy.policy_name if policy else ""

    return data


def connect_lvol(uuid, ctrl_loss_tmo=constants.LVOL_NVME_CONNECT_CTRL_LOSS_TMO, host_nqn=None,
                 site=None):
    """The connect entries of volume ``uuid``: ``(entries, None)`` or
    ``(False, reason)`` when the volume does not exist.

    Sync replication: the entries are the paths of the site the volume's LVS
    is currently led from (``lvs_active_site``, which promote and demote set),
    that site's triplet only. ``site`` is optional and defaults to that led
    site - a caller does not have to know it, and should not, since leadership
    is control-plane state. When given it is honored (the promote path asks
    for the site it just brought up) and validated against the cluster's sites.
    The first connect the host is authorized for clears the volume's
    ``sync_never_connected`` (under its LVS's site-rule lock) before any path
    is handed out: from then on a consumer may hold its paths.

    Raises:
        SyncReplicationSiteError: ``site`` unknown on a sync-replication
            cluster, or given on a cluster without sites.
        PreconditionError: the site-rule lock of a first connect not acquired
            in time.
    """
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(uuid)
        if lvol.status == LVol.STATUS_DELETED:
            raise KeyError(f"LVol {uuid} is deleted")
    except KeyError:
        logger.exception("Failed to get lvol by id: %s", uuid)
        return False, "Failed to find volume"

    site = _connect_site(db_controller, lvol, site)

    try:
        host_entry = HostConnectAuth.resolve(lvol, host_nqn, db_controller)
    except ValueError as e:
        return False, str(e)
    # A subsystem a consistency-group move holds is losing or gaining this
    # volume's namespace on every node. A host that connected now would hold a
    # path the move does not know about: never suspended, so its I/O fails in
    # the window, and still pointing at the source after the commit. The
    # move's window is bounded, so the connect is refused and retried rather
    # than answered with the source. Same guard as the attach in add_lvol.
    if lvol.nqn in _moving_nqns_on_node(lvol.node_id, db_controller):
        raise SubsystemMoveInProgressError(
            f"volume {uuid} is in subsystem {lvol.nqn}, which a consistency-group "
            f"subsystem move holds; connect again after the move completes")
    if site is not None and lvol.sync_never_connected:
        _mark_connected(db_controller, lvol)

    out = []
    for path_lvol in _connect_path_volumes(db_controller, lvol):
        entries = _connect_entries_for_volume(
            db_controller, path_lvol, ctrl_loss_tmo, host_entry, host_nqn, site=site)
        clone_id = path_lvol.get_id()
        if clone_id != uuid:
            for entry in entries:
                entry.target_lvol_id = clone_id
        out.extend(entries)

    # Device-lookup identity for the FAIL-BACK shape. A clone's wire NSUUID
    # may be borrowed from another volume (the kernel merges multipath paths
    # only on matching NSUUIDs), so the client's /dev/disk/by-id links can
    # carry an id that is not the record's own. After a forward migration the
    # requested volume is the relationship's source end, the loop above
    # redirects to the target and target_lvol_id points at the right device.
    # After a fail-back the UUID swap makes the requested volume the TARGET
    # end under its original id, clone_id == uuid for every entry, and
    # nothing would report the id the device actually advertises — the CSI
    # then cannot find the block device. The record's ns_uuid carries the
    # wire identity: for a fail-back over a still-live original it equals the
    # restored original uuid (no override needed — the CSI's own-id lookup
    # matches), while a fail-back to a fresh cluster keeps the DR source's
    # id and must be reported.
    if not any(e.target_lvol_id for e in out):
        wire_id = getattr(lvol, "ns_uuid", "")
        if wire_id:
            if wire_id != uuid:
                for entry in out:
                    entry.target_lvol_id = wire_id
        else:
            # Legacy records created before ns_uuid was persisted: the only
            # fail-back shape that existed then inherited the DR source's
            # NSUUID, recoverable from the relationship's other end (only its
            # ID is needed, so a source record since deleted still resolves).
            rep = _replication_for_lvol(db_controller, uuid)
            if (rep is not None and rep.state == LVolReplication.STATE_CUTOVER_DONE
                    and rep.target_lvol and rep.target_lvol.get_id() == uuid
                    and rep.source_lvol and rep.source_lvol.get_id() != uuid):
                for entry in out:
                    entry.target_lvol_id = rep.source_lvol.get_id()
    return out, None


def _mark_connected(db_controller, lvol) -> None:
    """Clear ``lvol``'s ``sync_never_connected`` under its LVS's site-rule
    lock, before any of its paths is handed out. A first-placement demote
    re-checks the flag under the same lock
    (sync_replication_controller._demote), so it either fences the volume
    before this connect or sees it connected and leaves it open."""
    from simplyblock_core import storage_node_ops
    owner = db_controller.get_storage_node_by_id(lvol.node_id)

    def _cleared(fresh) -> bool:
        if not fresh.sync_never_connected:
            return False
        fresh.sync_never_connected = False
        return True

    with storage_node_ops.sync_site_rule_locks(owner.cluster_id, [lvol.lvs_name]):
        db_controller.atomic_update(lvol, _cleared)


def _connect_site(db_controller, lvol, site):
    """The site whose paths ``connect_lvol`` returns.

    Outside sync replication: ``None`` (every path), and a caller-supplied
    site is rejected. On a sync-replication cluster: the site the volume's LVS
    is currently led from (``lvs_active_site``, which promote and demote set)
    when the caller names none - leadership is control-plane state, so connect
    reads it rather than being told it - or the caller's own site when given,
    validated against the cluster's sites (the promote path asks for the site
    it just brought up)."""
    owner = db_controller.get_storage_node_by_id(lvol.node_id)
    cluster = db_controller.get_cluster_by_id(owner.cluster_id)
    if not cluster.sync_replication:
        if site:
            raise SyncReplicationSiteError(
                f"site {site!r} given, but cluster {cluster.get_id()} is not a "
                f"sync-replication cluster")
        return None
    if not site:
        from simplyblock_core import storage_node_ops
        return storage_node_ops.lvs_active_site_of(owner)
    sites = {n.site for n in db_controller.get_storage_nodes_by_cluster_id(cluster.get_id()) if n.site}
    if site not in sites:
        raise SyncReplicationSiteError(
            f"site {site!r} is not a site of cluster {cluster.get_id()} (sites: {sorted(sites)})")
    return site


def _connect_path_volumes(db_controller, lvol):
    """The volume(s) whose paths a client must connect, newest role first.

    Driven purely by the replication relationship — NEVER by Cluster.status. A
    source cluster that is merely assumed dead auto-recovers within minutes when
    its SPDK containers restart, so the old "if cluster is SUSPENDED, look for a
    copy with the same NQN" redirect stopped redirecting exactly when the volume
    was still living on the target. It also consulted the single cluster-scoped
    target field (wrong as soon as a cluster has several targets) and never fired
    for a planned migration, because there the source is healthy.

      replicating / none  -> the volume itself
      cutover_pending     -> BOTH sides: the client must already hold the target
                             paths when ANA flips, which is what makes a planned
                             cutover non-disruptive
      failed_over         -> the target copy, unconditionally
      cutover_done        -> ONLY the post-move volume; the pre-migration paths
                             are not handed out any more

    The clone preserves the source NQN -- its nsid is assigned by the
    destination primary and may differ -- so every path returned here
    aggregates into one multipath device on the client.
    """
    rep = _replication_for_lvol(db_controller, lvol.get_id())

    if rep is None or rep.state == LVolReplication.STATE_REPLICATING:
        return [lvol]

    def _live(candidate):
        if candidate is None:
            return None
        try:
            fresh = db_controller.get_lvol_by_id(candidate.get_id())
        except KeyError:
            return None
        return None if fresh.status == LVol.STATUS_DELETED else fresh

    source = _live(rep.source_lvol)
    target = _live(rep.target_lvol)

    if rep.state == LVolReplication.STATE_CUTOVER_PENDING:
        return [v for v in (target, source) if v is not None] or [lvol]
    # failed_over and cutover_done: the volume now lives on the target side.
    return [target or source or lvol]


def _replication_for_lvol(db_controller, lvol_id):
    """The most recent replication relationship *lvol_id* is an end of, or None.

    Newest-first so a volume that went through several cycles (fail-over then
    fail-back) resolves to the relationship describing its CURRENT location.
    """
    for candidate in reversed(db_controller.get_lvol_replication_objects()):
        source_id = candidate.source_lvol.get_id() if candidate.source_lvol else ""
        target_id = candidate.target_lvol.get_id() if candidate.target_lvol else ""
        if lvol_id in (source_id, target_id):
            return candidate
    return None


def _connect_entries_for_volume(db_controller, lvol, ctrl_loss_tmo, host_entry, host_nqn, site=None):
    """``site`` (sync replication): only the paths on that site - a path of a
    node without a site (another, non-sync cluster) is never filtered."""
    out = []
    nodes_ids = []
    if lvol.ha_type == 'single':
        nodes_ids.append(lvol.node_id)

    elif lvol.ha_type == "ha":
        nodes_ids.extend(lvol.nodes)

    # Get the port from the primary node (first in list) — all nodes hosting
    # the same lvstore must use the same client-facing port.
    primary_snode = db_controller.get_storage_node_by_id(lvol.node_id)
    lvstore_port = primary_snode.get_lvol_subsys_port(lvol.lvs_name)

    for nodes_id in nodes_ids:
        snode = db_controller.get_storage_node_by_id(nodes_id)
        if site and snode.site and snode.site != site:
            continue
        cluster = db_controller.get_cluster_by_id(snode.cluster_id)
        for nic in snode.data_nics:
            ip = nic.ip4_address
            port = lvstore_port
            transport = "tcp"
            if nic.ip4_address and lvol.fabric == nic.trtype.lower():
                transport = nic.trtype.lower()

            out.append(build_nvme_connect_entry(
                transport=transport,
                ip=ip,
                port=port,
                nqn=lvol.nqn,
                ctrl_loss_tmo=ctrl_loss_tmo,
                cluster=cluster,
                host_entry=host_entry,
                host_nqn=host_nqn,
                ns_id=lvol.ns_id,
                allowed_hosts=[h["nqn"] for h in lvol.allowed_hosts] if lvol.allowed_hosts else [],
            ))
    return out


def _resize_lvol_on_all_nodes(lvol, snode, size_in_mib, lock=True) -> None:
    """Resize the lvol on every node that hosts it (single, or ha leader +
    secondaries), each single-node resize RPC wrapped in the INNER
    per-lvstore lock. Called under the OUTER per-object lock held by
    ``resize_lvol``."""
    db_controller = DBController()

    if lvol.ha_type == "single":
        rpc_client = snode.rpc_client()
        with snapshot_controller.lvstore_op_lock(snode.cluster_id, lvol.lvs_name,
                                                 node_id=snode.get_id(), enabled=lock):
            ret = rpc_client.bdev_lvol_resize(f"{lvol.lvs_name}/{lvol.lvol_bdev}", size_in_mib)
        if not ret:
            raise RuntimeError(f"Error resizing lvol on node: {snode.get_id()}")

    else:
        primary_node = None
        secondary_nodes = []
        host_node = db_controller.get_storage_node_by_id(snode.get_id())

        # Gather all secondary nodes from lvol.nodes[1:]
        all_sec_nodes = []
        for sec_id in lvol.nodes[1:]:
            try:
                all_sec_nodes.append(db_controller.get_storage_node_by_id(sec_id))
            except KeyError:
                pass

        from simplyblock_core.storage_node_ops import (
            _lvs_leader_candidates,
            check_non_leader_for_operation,
        )

        # Detect current leader via RPC (no status checks), among the members
        # that may lead: on a sync-replication cluster the active triplet.
        all_nodes = [host_node] + all_sec_nodes
        candidates = _lvs_leader_candidates(all_nodes, lvol.lvs_name)
        for candidate in candidates.nodes:
            try:
                if is_node_leader(candidate, lvol.lvs_name):
                    primary_node = candidate
                    break
            except Exception:
                continue
        if not primary_node:
            if candidates.owner_id is not None:
                # Sync replication: never resize "as leader" on a node that is
                # not confirmed leading - the LVS may be led from the other site.
                raise RuntimeError(
                    f"Cannot resize lvol {lvol.get_id()}: no leader of {lvol.lvs_name} found")
            primary_node = host_node

        # Check non-leader nodes (no status checks)
        for candidate in all_nodes:
            if candidate.get_id() == primary_node.get_id():
                continue
            action = check_non_leader_for_operation(
                candidate.get_id(), lvol.lvs_name, operation_type="create")
            if action == "reject":
                raise RuntimeError(f"Cannot resize: non-leader {candidate.get_id()[:8]} unreachable but fabric healthy")
            elif action == "proceed":
                secondary_nodes.append(candidate)
            elif action == "queue":
                # Durable deferral (DB task) — the in-memory drain queue is
                # per-process and lossy (incident 2026-07-10). The task
                # converges the node to the lvol's CURRENT DB size.
                tasks_controller.add_lvol_sync_op_task(
                    snode.cluster_id, candidate.get_id(), lvol.get_id(), "resize")
            # "skip" — disconnected or pre_block, skip

        if primary_node:
            logger.info(f"Resizing LVol: {lvol.get_id()} on node: {primary_node.get_id()}")
            rpc_client = primary_node.rpc_client()
            with snapshot_controller.lvstore_op_lock(snode.cluster_id, lvol.lvs_name,
                                                     node_id=primary_node.get_id(), enabled=lock):
                ret = rpc_client.bdev_lvol_resize(f"{lvol.lvs_name}/{lvol.lvol_bdev}", size_in_mib)
            if not ret:
                raise RuntimeError(f"Error resizing lvol on node: {primary_node.get_id()}")

        for sec in secondary_nodes:
            logger.info(f"Resizing LVol: {lvol.get_id()} on node: {sec.get_id()}")
            try:
                sec_rpc_client = sec.rpc_client()
                with snapshot_controller.lvstore_op_lock(snode.cluster_id, lvol.lvs_name,
                                                         node_id=sec.get_id(), enabled=lock):
                    ret = sec_rpc_client.bdev_lvol_resize(f"{lvol.lvs_name}/{lvol.lvol_bdev}", size_in_mib)
            except Exception as e:
                # Includes a per-node lock acquisition timeout: the node can
                # die while this op WAITS for the lock (the lock holder is
                # typically stuck RPC-ing the same dead node).
                ret = False
                logger.warning(f"Resize on non-leader {sec.get_id()} raised: {e}")
            if not ret:
                # The leader already resized — aborting here would leave the
                # replicas diverged AND skip the remaining non-leaders (the
                # tertiary must still be resized). Defer this node durably
                # and continue; resize_lvol persists the new size after this
                # returns, so the task converges to the right target.
                # WARNING, not ERROR: the resize still succeeds (leader
                # resized; this node converges via the sync-op task).
                logger.warning(
                    f"Error resizing lvol on non-leader {sec.get_id()}; "
                    f"deferring to sync-op task and continuing")
                tasks_controller.add_lvol_sync_op_task(
                    snode.cluster_id, sec.get_id(), lvol.get_id(), "resize")


def resize_lvol(id, new_size, lock=True) -> None:
    db_controller = DBController()
    lvol = db_controller.get_lvol_by_id(id)
    ops_gate.assert_object_ops_allowed("volume resize", pool_uuid=lvol.pool_uuid)

    size_error = object_limits.check_lvol_size(new_size, what="New size")
    if size_error:
        try:
            _snode = db_controller.get_storage_node_by_id(lvol.node_id)
            events_controller.log_object_limit_reached(
                _snode.cluster_id, lvol, size_error, limit_key="lvol_size")
        except Exception as _e:
            logger.warning("Could not log resize limit event: %s", _e)
        raise PreconditionError(size_error)

    # Block during restart Phase 5
    snode = None
    try:
        snode = db_controller.get_storage_node_by_id(lvol.node_id)
        if snode.lvstore_status == "in_creation":
            raise PreconditionError(f"Cannot resize lvol {lvol.uuid}: node LVStore restart in progress")
    except KeyError:
        pass

    from simplyblock_core.controllers import migration_controller
    active_mig = migration_controller.get_active_migration_for_lvol(lvol.uuid)
    if active_mig:
        raise PreconditionError(f"Cannot resize lvol {lvol.uuid}: active migration {active_mig.uuid}")

    pool = db_controller.get_pool_by_id(lvol.pool_uuid)
    if pool.status == Pool.STATUS_INACTIVE:
        raise PreconditionError(f"Pool is disabled {pool.get_id()}")

    # Resize grows the allocation, so it is gated like create: only an
    # operational cluster may take it (same allow-list as add_lvol_ha).
    cluster = db_controller.get_cluster_by_id(pool.cluster_id)
    if cluster.status not in Cluster.MUTABLE_STATUSES:
        raise PreconditionError(
            f"Cannot resize lvol {lvol.uuid}: cluster {cluster.get_id()} "
            f"status is {cluster.status}")
    site_activation = activation_gate.site_activation_blocks(cluster, snode) if snode else ""
    if site_activation:
        raise PreconditionError(f"Cannot resize lvol {lvol.uuid}: {site_activation}")

    if lvol.size == new_size:
        return  # Nothing to do
    elif lvol.size > new_size:
        raise PreconditionError(f"New size {new_size} must be larger than the original size {lvol.size}")

    if new_size > lvol.max_size:
        raise PreconditionError(f"New size {new_size} must not be larger than the max size {lvol.max_size}")

    if 0 < pool.lvol_max_size < new_size:
        raise PreconditionError(f"New size {new_size} must not be larger than the pool max size {pool.lvol_max_size}")

    if pool.pool_max_size > 0:
        # get_pool_total_capacity already includes THIS lvol's current
        # provisioned size, so subtract it before adding the new size.
        # `total + new_size` double-counted the volume (old + new) and
        # rejected legal resizes: a single 4G volume in a 10G pool could
        # not grow past 6G.
        total = pool_controller.get_pool_total_capacity(pool.get_id())
        total_after = total - lvol.size + new_size
        if total_after > pool.pool_max_size:
            raise PreconditionError(f"Invalid LVol size: {new_size}, Pool max size has reached {total_after} of {pool.pool_max_size}")

    snode = db_controller.get_storage_node_by_id(lvol.node_id)

    if snode.lvol_sync_del():
        logger.info(f"LVol sync delete task on node: {snode.get_id()}, proceeding with resize")

    logger.info(f"Resizing LVol: {lvol.get_id()}")
    logger.info(f"Current size: {utils.humanbytes(lvol.size)}, new size: {utils.humanbytes(new_size)}")

    size_in_mib = utils.convert_size(new_size, 'MiB')

    # OUTER per-object lock: serialize this lvol's whole resize sequence and
    # exclude a concurrent delete/clone/resize of the same lvol. The INNER
    # lvstore_op_lock (inside the helper) wraps each single-node resize RPC.
    with snapshot_controller.object_mutation_lock(snode.cluster_id, lvol.uuid, enabled=lock):
        _resize_lvol_on_all_nodes(lvol, snode, size_in_mib, lock=lock)

    lvol = db_controller.get_lvol_by_id(id)
    lvol.size = new_size
    lvol.write_to_db(db_controller.kv_store)
    logger.info("Done")


def create_snapshot(lvol_id, snapshot_name):
    return snapshot_controller.add(lvol_id, snapshot_name)


def get_capacity(lvol_uuid, history, records_count=20, parse_sizes=True):
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_uuid)
        pool = db_controller.get_pool_by_id(lvol.pool_uuid)
    except KeyError as e:
        logger.error(e)
        return False

    cap_stats_keys = [
        "date",
        "size_total",
        "size_used",
        "size_free",
        "size_util",
        "size_prov",
        "size_prov_util"
    ]
    prom_client = PromClient(pool.cluster_id)
    records_list = prom_client.get_lvol_metrics(lvol_uuid, cap_stats_keys, history)
    new_records = utils.process_records(records_list, records_count, keys=cap_stats_keys)

    if not parse_sizes:
        return new_records

    out = []
    for record in new_records:
        out.append({
            "Date": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(record['date'])),
            "Total": utils.humanbytes(record['size_total']),
            "Used": utils.humanbytes(record['size_used']),
            "Free": utils.humanbytes(record['size_free']),
            "Util %": f"{record['size_util']}%",
        })
    return out


def get_io_stats(lvol_uuid, history, records_count=20, parse_sizes=True, with_sizes=False):
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_uuid)
        pool = db_controller.get_pool_by_id(lvol.pool_uuid)
    except KeyError as e:
        logger.error(e)
        return False

    io_stats_keys = [
        "date",
        "read_bytes",
        "read_bytes_ps",
        "read_io_ps",
        "read_latency_ps",
        "write_bytes",
        "write_bytes_ps",
        "write_io_ps",
        "write_latency_ps",
    ]
    if with_sizes:
        io_stats_keys.extend(
            [
                "size_total",
                "size_prov",
                "size_used",
                "size_free",
                "size_util",
                "size_prov_util",
                "read_latency_ticks",
                "record_duration",
                "record_end_time",
                "record_start_time",
                "unmap_bytes",
                "unmap_bytes_ps",
                "unmap_io",
                "unmap_io_ps",
                "unmap_latency_ps",
                "unmap_latency_ticks",
                "write_bytes_ps",
                "write_latency_ticks",
            ]
        )
    prom_client = PromClient(pool.cluster_id)
    records_list = prom_client.get_lvol_metrics(lvol_uuid, io_stats_keys, history)
    # combine records
    new_records = utils.process_records(records_list, records_count, keys=io_stats_keys)

    if not parse_sizes:
        return new_records

    out = []
    for record in new_records:
        out.append({
            "Date": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(record['date'])),
            "Read bytes": utils.humanbytes(record["read_bytes"]),
            "Read speed": utils.humanbytes(record['read_bytes_ps']),
            "Read IOPS": record['read_io_ps'],
            "Read lat": record['read_latency_ps'],
            "Write bytes": utils.humanbytes(record["write_bytes"]),
            "Write speed": utils.humanbytes(record['write_bytes_ps']),
            "Write IOPS": record['write_io_ps'],
            "Write lat": record['write_latency_ps'],
        })
    return out


def migrate(lvol_id, node_id):

    # lvol = db_controller.get_lvol_by_id(lvol_id)
    # if not lvol:
    #     logger.error(f"lvol not found: {lvol_id}")
    #     return False
    #
    # old_node_id = lvol.node_id
    # old_node = db_controller.get_storage_node_by_id(old_node_id)
    # nodes = _get_next_3_nodes(old_node.cluster_id)
    # if not nodes:
    #     logger.error(f"No nodes found with enough resources to create the LVol")
    #     return False
    #
    # if node_id:
    #     nodes[0] = db_controller.get_storage_node_by_id(node_id)
    #
    # host_node = nodes[0]
    # lvol.hostname = host_node.hostname
    # lvol.node_id = host_node.get_id()
    #
    # if lvol.ha_type == 'single':
    #     ret = add_lvol_on_node(lvol, host_node)
    #     if not ret:
    #         return ret
    #
    # elif lvol.ha_type == "ha":
    #     three_nodes = nodes[:3]
    #     nodes_ids = []
    #     nodes_ips = []
    #     for node in three_nodes:
    #         nodes_ids.append(node.get_id())
    #         port = 10000 + int(random.random() * 60000)
    #         nodes_ips.append(f"{node.mgmt_ip}:{port}")
    #
    #     ha_address = ",".join(nodes_ips)
    #     for index, node in enumerate(three_nodes):
    #         ret = add_lvol_on_node(lvol, node, ha_address)
    #         if not ret:
    #             return ret
    #     lvol.nodes = nodes_ids
    #
    # # host_node.lvols.append(lvol.uuid)
    # # host_node.write_to_db(db_controller.kv_store)
    # lvol.write_to_db(db_controller.kv_store)
    #
    # lvol_events.lvol_migrate(lvol, old_node_id, lvol.node_id)

    return True


def move(lvol_id, node_id, force=False):
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError as e:
        logger.error(e)
        return False

    target_node = db_controller.get_storage_node_by_id(node_id)
    if not target_node:
        logger.error(f"Node not found: {target_node}")
        return False

    if lvol.node_id == target_node.get_id():
        return True

    if target_node.status != StorageNode.STATUS_ONLINE:
        logger.error(f"Node is not online!: {target_node}, status: {target_node.status}")
        return False

    src_node = db_controller.get_storage_node_by_id(lvol.node_id)

    if src_node.status == StorageNode.STATUS_ONLINE:
        if not force:
            logger.error(f"Node is online!: {src_node.get_id()}, use --force to force move")
            return False

    if migrate(lvol_id, node_id):
        if src_node.status == StorageNode.STATUS_ONLINE:
            # delete lvol. Best-effort cleanup of the source: the migrate
            # already succeeded, so a deferred/failed teardown here must not
            # fail the move -- the monitor's delete state machine owns
            # finishing it.
            try:
                if lvol.ha_type == 'single':
                    delete_lvol_from_node(lvol_id, lvol.node_id, clear_data=False)
                elif lvol.ha_type == "ha":
                    for nodes_id in lvol.nodes:
                        delete_lvol_from_node(lvol_id, nodes_id, clear_data=False)
            except Exception:
                logger.exception(
                    f"move: cleanup of {lvol_id} on the source node raised")

            # remove from storage node
            # src_node.lvols.remove(lvol_id)
            # src_node.write_to_db(db_controller.kv_store)
        return True
    else:
        logger.error("Failed to migrate lvol")
        return False


def inflate_lvol(lvol_id):

    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError as e:
        logger.error(e)
        return False

    if not lvol.cloned_from_snap:
        logger.error(f"LVol: {lvol_id} must be cloned LVol not regular one")
        return False
    pool = db_controller.get_pool_by_id(lvol.pool_uuid)
    if pool.status == Pool.STATUS_INACTIVE:
        logger.error("Pool is disabled")
        return False

    logger.info(f"Inflating LVol: {lvol.get_id()}")
    snode = db_controller.get_storage_node_by_id(lvol.node_id)

    rpc_client = snode.rpc_client()
    ret = rpc_client.bdev_lvol_inflate(lvol.top_bdev)
    if ret:
        lvol.cloned_from_snap = ""
        lvol.write_to_db(db_controller.kv_store)
        logger.info("Done")
    else:
        logger.error(f"Failed to inflate LVol: {lvol_id}")
    return ret


def reject_async_replication_on_sync(db_controller, lvol, operation):
    """Raise SyncReplicationUnsupportedError when ``lvol`` lives on a
    sync-replication cluster: the async snapshot-replication operations are
    not part of its contract (they would replicate to another cluster beside
    the site replication). Called by the DIRECT operations only, before they
    change anything; the policy paths (``from_policy=True``) are not guarded
    here."""
    node = db_controller.get_storage_node_by_id(lvol.node_id)
    reject_on_sync_replication(db_controller.get_cluster_by_id(node.cluster_id), operation)


def replication_trigger(lvol_id):
    # create snapshot and replicate it
    db_controller = DBController()
    lvol = db_controller.get_lvol_by_id(lvol_id)
    reject_async_replication_on_sync(db_controller, lvol, "Replication trigger")
    node = db_controller.get_storage_node_by_id(lvol.node_id)
    snapshot_controller.add(lvol_id, f"replication_{uuid.uuid4()}")

    tasks = []
    snaps = []
    out = {
        "lvol": lvol,
        "last_snapshot_id": "",
        "last_replication_time": "",
        "last_replication_duration": "",
        "replicated_count": 0,
        "snaps": [],
        "tasks": [],
    }
    for task in db_controller.get_job_tasks(node.cluster_id):
        if task.function_name == JobSchedule.FN_SNAPSHOT_REPLICATION:
            logger.debug(task)
            try:
                snap = db_controller.get_snapshot_by_id(task.function_params["snapshot_id"])
            except KeyError:
                continue

            if snap.lvol.get_id() != lvol_id:
                continue
            snaps.append(snap)
            tasks.append(task)

    if tasks:
        tasks = sorted(tasks, key=lambda x: x.date)
        snaps = sorted(snaps, key=lambda x: x.created_at)
        out["snaps"] = snaps
        out["tasks"] = tasks
        out["replicated_count"] = len(snaps)
        last_task = tasks[-1]
        last_snap = db_controller.get_snapshot_by_id(last_task.function_params["snapshot_id"])
        out["last_snapshot_id"] = last_snap.get_id()
        out["last_replication_time"] = last_task.updated_at
        duration = ""
        if "start_time" in last_task.function_params:
            if "end_time" in last_task.function_params:
                duration = utils.strfdelta_seconds(
                    last_task.function_params["end_time"] - last_task.function_params["start_time"])
            else:
                duration = utils.strfdelta_seconds(int(time.time()) - last_task.function_params["start_time"])
        out["last_replication_duration"] = duration

    return out


def _reset_demote_state(new_lvol):
    """A promote's clone starts its life never demoted.

    The clone is a deep copy of the SOURCE record, and the source was just
    demoted: replication_demote_state == done and the id of the source's
    demote snapshot came along with the copy. Left in place, the clone's own
    first demote -- the next planned relocate, i.e. every fail-back -- short-
    circuits on "already demoted" without fencing and without a final
    snapshot, and the peer's promote clones from the last INTERVAL copy: up
    to one replication interval of acknowledged writes is lost on a planned
    move (live 2026-10-02: WordPress relocate B->A, demote answered in 63 ms,
    the post written 50 s before the move was gone on A; the inherited
    snapshot id was the ORIGINAL A volume's demote snapshot from the day
    before).
    """
    new_lvol.replication_demote_state = ""
    new_lvol.replication_demote_snapshot_id = ""


def demote_lvol(lvol_id, superseded=False):
    """Fence the source and confirm the last write replicated (P0-3).

    ``superseded``: the caller says this volume was failed over elsewhere (the
    fence order of the control-plane split; the layer above decides it, never
    this control plane). The volume's replication is stopped and it is demoted
    at once with no demote cut: its data is stale, and the record
    of the failover is on the other site. See :func:`_demote_superseded`.

    The lossless half of a planned swap (design-csi-addons-replication.md
    §5.2): after this returns {"demoted": True}, the peer's planned promote
    is guaranteed to lose nothing. Demote never touches a target volume --
    that is a separate, later call, possibly on a different cluster, once
    Ramen has rescheduled the workload there.

    Unlike replication_commit's live cutover, there is no in-flight write to
    race: DemoteVolume is only called once Kubernetes has already unmounted
    the workload, so there is no freeze window to bound, just fence-then-ship
    to make durable. Synchronous and idempotent, re-driven by the caller
    (the driver's DemoteVolume RPC calls this repeatedly) until it reports
    done; each call does only the work its current state calls for.

    Returns {"demoted": bool} or (False, error).
    """
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError as e:
        logger.error(e)
        return False, str(e)

    if superseded:
        return _demote_superseded(db_controller, lvol)

    if lvol.replication_demote_state == LVol.REPLICATION_DEMOTE_DONE:
        return {"demoted": True}

    if lvol.replication_demote_state != LVol.REPLICATION_DEMOTE_PENDING:
        # First call: fence BEFORE triggering the final snapshot, never after --
        # a write accepted on a still-optimized path after the snapshot is the
        # delta of record is silently lost (fence_source_paths' own invariant).
        source_node = db_controller.get_storage_node_by_id(lvol.node_id)
        replication_final_step.fence_source_paths(
            source_node, source_node.lvstore, lvol.nqn, lvol.ns_id)

        rep = _replication_for_lvol(db_controller, lvol_id)

        if (rep is not None and rep.state == LVolReplication.STATE_FAILED_OVER
                and rep.source_lvol and rep.source_lvol.get_id() == lvol_id):
            # The SOURCE side of an unplanned failover being demoted: the
            # recovered old primary that Ramen is making Secondary before a
            # relocate home. It is SUPERSEDED -- the target's clone already
            # carries every post-failover write -- so there is nothing to ship.
            # Taking a demote snapshot here would wait forever for a reverse pipe
            # that does not exist. Fence (done above) and mark demoted at once,
            # the same net effect as a standalone recovered source's unprotect.
            #
            # Keyed on the relationship state alone, NOT on do_replicate: an
            # UNPLANNED failover shuts this source's data plane down, so
            # replication_stop never runs to clear do_replicate and the recovered
            # old primary comes back with it still set. Gating this branch on
            # do_replicate=False missed exactly that case -- the single volume
            # happened to come back clear, but a consistency group's members did
            # not, so demote_group fell to ship-home and never converged ("group
            # demote is still converging" indefinitely, live 2026-09-27 /
            # 2026-10-01). A planned-relocate source is never FAILED_OVER, so it
            # never enters here. Clear the stale forward flag so nothing reuses it.
            lvol.do_replicate = False
            lvol.replication_demote_state = LVol.REPLICATION_DEMOTE_DONE
            lvol.write_to_db(db_controller.kv_store)
            return {"demoted": True}

        # Relocating HOME after an unplanned failover demotes the failed-over
        # clone -- but the failover severed its forward pipe (replication_stop
        # left do_replicate=False, replication_node_id=""), so the demote
        # snapshot taken below would have nowhere to replicate and this demote
        # would wait for its target_replicated_snap_uuid forever (confirmed
        # live 2026-09-25, DRPC wedged at EnsuringVolumesAreSecondary).
        # Configure fail-back first -- point reverse replication at the
        # original source cluster -- so the demote snapshot ships home and the
        # source's own promote can clone from it. A volume still replicating
        # forward (the planned-relocate path) already has a live pipe and needs
        # none of this.
        if (not lvol.do_replicate and rep is not None
                and rep.state == LVolReplication.STATE_FAILED_OVER
                and rep.target_lvol and rep.target_lvol.get_id() == lvol_id):
            replication_failback(lvol_id)
            lvol = db_controller.get_lvol_by_id(lvol_id)

        snap_id, err = snapshot_controller.add(
            lvol_id, f"demote_{uuid.uuid4()}", snap_type=SnapShot.TYPE_INTERNAL)
        if err:
            return False, err

        lvol.replication_demote_snapshot_id = snap_id
        lvol.replication_demote_state = LVol.REPLICATION_DEMOTE_PENDING
        lvol.write_to_db(db_controller.kv_store)
        return {"demoted": False}

    # Already pending: only check whether the snapshot being waited on has
    # landed. Never re-fence (harmless but pointless) or re-trigger against a
    # snapshot still genuinely in flight (would orphan its wait and never
    # converge).
    try:
        snap = db_controller.get_snapshot_by_id(lvol.replication_demote_snapshot_id)
    except KeyError as e:
        return False, str(e)

    if not snap.target_replicated_snap_uuid:
        # A snapshot already superseded by a later one in the chain
        # (next_snap_uuid set) will never itself be individually replicated --
        # this happens when demote was first requested before replication was
        # enabled on this lvol, so the tracked snapshot predates any policy
        # attach. Once replication is enabled (do_replicate), that is proof
        # the original snapshot is stale rather than still converging, so
        # retrigger against a fresh one instead of waiting on it forever.
        if lvol.do_replicate and snap.next_snap_uuid:
            snap_id, err = snapshot_controller.add(
                lvol_id, f"demote_{uuid.uuid4()}", snap_type=SnapShot.TYPE_INTERNAL)
            if err:
                return False, err

            lvol.replication_demote_snapshot_id = snap_id
            lvol.write_to_db(db_controller.kv_store)

        return {"demoted": False}

    lvol.replication_demote_state = LVol.REPLICATION_DEMOTE_DONE
    lvol.write_to_db(db_controller.kv_store)
    return {"demoted": True}


def _demote_superseded(db_controller, lvol):
    """Demote a volume the caller says was failed over elsewhere: stop its
    replication and mark it demoted, with no demote cut and no path cut.

    The control-plane split's fence order (Michael, 2026-11-16): the returning
    old source does not detect its own supersession; the layer above orders it.
    Centrally, demote_lvol takes the same branch when it finds the failover
    record itself; in split mode that record is on the new primary's site.

    Overrides a normal demote already started (Ramen's DemoteVolume can arrive
    first): its demote cut waits on a transfer the new primary refuses, so its
    task is cancelled with the volume's other transfers. Idempotent: a volume
    already demoted with nothing replicating is left alone.
    """
    source_node = db_controller.get_storage_node_by_id(lvol.node_id)
    if (lvol.replication_demote_state == LVol.REPLICATION_DEMOTE_DONE
            and not lvol.do_replicate):
        # A repeated order finishes a withdrawal a member missed.
        _withdraw_namespace(lvol, source_node)
        return {"demoted": True}

    def _demoted(fresh):
        # Cleared before the tasks are cancelled: the cadence reads
        # do_replicate, so no new transfer is queued behind the cancel.
        fresh.do_replicate = False
        fresh.replication_demote_state = LVol.REPLICATION_DEMOTE_DONE
        return True

    db_controller.atomic_update(lvol, _demoted)
    tasks = db_controller.get_job_tasks(source_node.cluster_id)
    _cancel_snapshot_replication_tasks(db_controller, lvol.get_id(), tasks)
    _cancel_replication_cutover(lvol.get_id(), tasks)
    _withdraw_namespace(lvol, source_node)
    logger.info("Volume %s demoted as superseded (failed over elsewhere): "
                "replication stopped, no demote cut, namespace withdrawn", lvol.get_id())
    return {"demoted": True}


def _withdraw_namespace(lvol, primary_node):
    """Remove *lvol*'s namespace from its subsystem on every member that may
    still serve it: the superseded source's I/O cut.

    The cut has to fail the I/O, not queue it. The order arrives when the site
    reconnects, while its copy of the application may still run. An ANA cut
    (every path inaccessible) leaves the client's multipath with live
    controllers, so it queues the guest's I/O indefinitely: the guest hangs on
    shutdown, the site is never cleaned up, and Ramen never makes it secondary
    (bed run 20261117-0616). With the namespace gone from every controller the
    client has no path left and fails the I/O, so the guest gets an error and
    can stop.

    The subsystem itself stays: it may carry other volumes' namespaces, and
    the volume's delete removes it as usual. Peers first, the primary last,
    as in the ANA fence. A member that is offline is skipped; one that cannot
    be reached is logged and left for a repeated order. A node restart before
    the cleanup adds the namespace back (the restart recreates it from the
    record), which leaves the volume as a replication-only fence.
    """
    members = replication_final_step._lvs_members(primary_node)
    for member in members[1:] + members[:1]:
        if member.status not in replication_final_step._FENCEABLE:
            continue
        try:
            rpc_client = member.rpc_client()
            subsystem = rpc_client.subsystem_get(lvol.nqn)
            for ns in (subsystem or {}).get("namespaces", []):
                if ns.get("uuid") != lvol.get_ns_uuid():
                    continue
                rpc_client.nvmf_subsystem_remove_ns(lvol.nqn, ns["nsid"])
                confirmed, _ = _confirm_namespace_removed(rpc_client, lvol.nqn, ns["nsid"])
                if confirmed:
                    logger.info("Superseded %s: namespace %s withdrawn on %s",
                                lvol.get_id(), ns["nsid"], member.get_id()[:8])
                else:
                    logger.error("Superseded %s: namespace %s still listed on %s after "
                                 "the remove; a repeated order retries it",
                                 lvol.get_id(), ns["nsid"], member.get_id()[:8])
        except (RPCException, OSError) as e:
            logger.error("Superseded %s: namespace not withdrawn on %s (%s); a repeated "
                         "order retries it", lvol.get_id(), member.get_id()[:8], e)


def is_lvol_removal_deferred_for_pending_failover(db_controller, lvol):
    """True while *lvol* is demoted and awaiting a fail-over addressed by
    this same id.

    lvol_monitor's process_lvol_delete_finish reaps a deleted lvol's FDB
    record right after its physical data is destroyed. replicate_lvol_on_
    target_cluster (the failover REST handler's implementation) still needs
    that record's fields -- replication_node_id, nqn/ns_id, cluster ids -- to
    complete a PromoteVolume call addressed by this SAME source id, since
    this backend's DR flow has no independent identity for the destination
    side to be addressed by instead. Reaping the record the instant the data
    is gone strands every such promote with "LVol not found" (confirmed live
    2026-09-24, Ramen relocate M-02), even though nothing but a few
    bookkeeping fields is actually at stake by that point.

    Gives up (returns False) once a fail-over has actually completed for
    this lvol elsewhere, once its own fail-over point (the snapshot demote
    fenced it on) is itself already gone, or once the hold has run past
    LVOL_DEMOTE_FAILOVER_HOLD_SEC with neither -- a promote that was truly
    coming would have landed well before then.
    """
    if not lvol.replication_demote_snapshot_id:
        return False

    rep = _replication_for_lvol(db_controller, lvol.get_id())
    if rep is not None and rep.state in (LVolReplication.STATE_FAILED_OVER,
                                         LVolReplication.STATE_CUTOVER_DONE):
        return False

    try:
        snap = db_controller.get_snapshot_by_id(lvol.replication_demote_snapshot_id)
    except KeyError:
        return False

    try:
        age = (datetime.now() - datetime.fromisoformat(snap.create_dt)).total_seconds()
    except (ValueError, TypeError):
        return False

    return age <= constants.LVOL_DEMOTE_FAILOVER_HOLD_SEC


def replication_start_error(lvol_id, replication_cluster_id=None, replication_pool_id=None,
                            mode=None):
    """Why a replication start of *lvol_id* to this destination is refused, or
    None. The destination is checked here rather than discovered by the
    replication tasks, which fail on it later and retry without end:

      * the cluster must exist and must not be the volume's own;
      * a named pool must belong to that cluster and be active;
      * a volume already replicating to one cluster keeps that destination,
        because a stop does not clear it, so another cluster is refused rather
        than silently ignored;
      * an encrypted volume does not replicate at all, in either mode
        (ENCRYPTED_REPLICATION_REFUSAL).
    """
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError:
        return f"volume {lvol_id} does not exist"

    if lvol.crypto_bdev:
        return ENCRYPTED_REPLICATION_REFUSAL.format(lvol_id)

    if replication_pool_id and not replication_cluster_id:
        return "a replication pool needs replication_cluster_id naming its cluster"

    # A destination on a peer control plane is not in this database: add_target
    # confirmed it through the peer's /info, and the peer checks a pool hint.
    peer = _destination_peer(db_controller, lvol, replication_cluster_id)
    if replication_cluster_id:
        if peer is None:
            try:
                db_controller.get_cluster_by_id(replication_cluster_id)
            except KeyError:
                return f"replication cluster {replication_cluster_id} does not exist"
        source_node = db_controller.get_storage_node_by_id(lvol.node_id)
        if source_node.cluster_id == replication_cluster_id:
            return f"replication cluster {replication_cluster_id} is the volume's own cluster"
        if lvol.replication_node_id:
            try:
                current = db_controller.get_storage_node_by_id(lvol.replication_node_id).cluster_id
            except KeyError:
                current = ""
            if current and current != replication_cluster_id:
                return (f"volume {lvol_id} already replicates to cluster {current}; "
                        f"it cannot be started towards {replication_cluster_id}")

    if replication_pool_id and peer is None:
        try:
            pool = db_controller.get_pool_by_id(replication_pool_id)
        except KeyError:
            return f"replication pool {replication_pool_id} does not exist"
        if pool.cluster_id != replication_cluster_id:
            return (f"replication pool {replication_pool_id} belongs to cluster {pool.cluster_id}, "
                    f"not {replication_cluster_id}")
        if pool.status != Pool.STATUS_ACTIVE:
            return f"replication pool {replication_pool_id} is not active"
    return None


def requested_destination_pool(db_controller, lvol, cluster_id):
    """The pool the caller of replication start named for *lvol*, when it is a
    pool of *cluster_id*, the destination now in question, and no policy
    manages the volume; otherwise an empty string."""
    # A policy owns the volume's replication once attached, and its target
    # names the pool; one named by an earlier start by hand no longer applies.
    if lvol.replication_policy_id:
        return ""
    pool_uuid = lvol.replication_pool_uuid
    if not pool_uuid:
        return ""
    try:
        pool = db_controller.get_pool_by_id(pool_uuid)
    except KeyError:
        return ""
    return pool_uuid if pool.cluster_id == cluster_id else ""


def _destination_peer(db_controller, lvol, replication_cluster_id):
    """The peer client of *replication_cluster_id* when it is on a peer control
    plane; None for a destination in this control plane.

    The volume's policy target decides first. Without one naming the
    destination, a peer target for the cluster still does: a volume that came
    over by a fail-over or a relocate may name no policy toward the cluster it
    came from, and its fail-back goes there (_failback_to_peer)."""
    if not replication_cluster_id:
        return None
    if getattr(lvol, "replication_policy_id", ""):
        try:
            policy = db_controller.get_replication_policy_by_id(lvol.replication_policy_id)
            target = db_controller.get_replication_target_by_id(policy.target_id)
        except KeyError:
            target = None
        if target is not None and target.target_cluster_id == replication_cluster_id:
            return peer_for_target(target) if target.has_peer() else None
    return _peer_of_cluster(db_controller, replication_cluster_id)


def _peer_of_cluster(db_controller, cluster_id):
    """The peer client of *cluster_id* when a replication target reaches it
    through a peer control plane; None for a cluster in this control plane.

    It goes by the cluster, not by a volume's policy: a volume that came over
    by a fail-over or a relocate may name no policy toward the cluster it came
    from, and that cluster is on a peer all the same."""
    if not cluster_id:
        return None
    for target in db_controller.get_replication_targets():
        if target.target_cluster_id == cluster_id and target.has_peer():
            return peer_for_target(target)
    return None


def _ask_peer_to_place(db_controller, lvol, peer, preferred_node):
    """The peer's PlaceResponse for the volume: the peer applies the placement
    rules to its own members (peer.service.place).

    Raises:
        PeerError: the peer cannot answer, or no member can take the volume.
    """
    exclude_copy_id = ""
    if lvol.cloned_from_snap:
        with contextlib.suppress(KeyError):
            exclude_copy_id = (db_controller.get_snapshot_by_id(lvol.cloned_from_snap)
                               .source_replicated_snap_uuid or "")
    all_snaps = db_controller.get_snapshots()
    data_uuids = sorted({s.data_uuid for s in replication_backlog(db_controller, lvol, all_snaps)
                         if s.data_uuid})
    answer = peer.place(PlaceRequest(size=lvol.size, preferred_node=preferred_node or "",
                                     data_uuids=data_uuids, exclude_copy_id=exclude_copy_id))
    logger.info("Replicating on node %s of the peer destination (%s)", answer.node_id, answer.rule)
    return answer


def _place_on_peer(db_controller, lvol, peer, preferred_node):
    """The node of a peer destination the volume's copies land on.

    Raises:
        PeerError: the peer cannot answer, or no member can take the volume.
    """
    return _ask_peer_to_place(db_controller, lvol, peer, preferred_node).node_id


def _place_on_peer_preferring(db_controller, lvol, peer):
    """_place_on_peer, preferring the co-location this cluster can see: a
    subsystem sibling or a group member already replicating. The peer keeps
    that node when it is online.

    Raises:
        PeerError: as _place_on_peer.
    """
    snode = db_controller.get_storage_node_by_id(lvol.node_id)
    cluster = db_controller.get_cluster_by_id(snode.cluster_id)
    preferred = (_sibling_replication_node(lvol, cluster)
                 or _group_replication_node_for(lvol, db_controller))
    return _place_on_peer(db_controller, lvol, peer, preferred)


def place_on_peer_destination(lvol):
    """Place *lvol* on its peer destination, when it replicates there but has
    no node yet (replication_start deferred the placement). Returns the volume
    as stored, with its node set, or None when it does not replicate to a
    peer destination.

    *lvol* may be stale: a replication task holds the copy embedded in its
    snapshot's record, taken before any placement. So the stored record
    decides, and a volume another task already placed is returned as stored,
    without asking the peer again (bed run 20261113-2112-ebs-splitdr placed
    each member twice). Two tasks asking at once both get the node stored
    first: the peer may answer each differently, and a volume whose node
    changes mid-chain lands its copies apart.

    Raises:
        PeerUnreachableError: the peer still does not answer.
        PeerError: the peer answers but cannot place the volume.
    """
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol.get_id())
    except KeyError:
        return None
    if lvol.replication_node_id:
        return lvol
    if not lvol.do_replicate:
        return None
    peer = _destination_peer(db_controller, lvol, _policy_target_cluster(db_controller, lvol))
    if peer is None:
        return None
    node_id = _place_on_peer_preferring(db_controller, lvol, peer)

    def _store_unless_placed(fresh):
        if fresh.replication_node_id:
            return False
        fresh.replication_node_id = node_id
        return True

    stored = db_controller.atomic_update(lvol, _store_unless_placed)
    if stored is None:
        return None
    if stored.replication_node_id == node_id:
        logger.info("LVol %s placed on node %s of its peer destination", lvol.get_id(), node_id)
    else:
        logger.info("LVol %s was placed on node %s of its peer destination meanwhile; "
                    "keeping it (the peer answered %s)", lvol.get_id(),
                    stored.replication_node_id, node_id)
    return stored


def replication_start(lvol_id, replication_cluster_id=None, mode=None, interval_min=None,
                      from_policy=False, replication_pool_id=None, placement_load=None,
                      defer_peer_placement=False):
    """Enable replication for a volume and pick its destination node.

    This is the step a replication POLICY performs for you: attaching a policy
    calls it with the target, cadence and mode taken from the policy. Calling it
    directly on a policy-managed volume is refused, because the volume would then
    replicate on settings that silently diverge from its policy. It stays
    available for volumes that are managed without a policy.

    ``placement_load`` is a _replication_node_load map shared by a batch (a
    migration plan): each pick is reserved in it, so the batch spreads.

    A destination on a peer control plane that does not answer does not fail
    the start: the volume's first replication task places it once the peer
    answers. ``defer_peer_placement`` skips asking the peer here at all, for
    a caller that must not wait on it (the reverse attach of a fail-over).
    """
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError as e:
        logger.error(e)
        return False

    if not from_policy:
        reject_async_replication_on_sync(db_controller, lvol, "Replication start")
    if not from_policy and lvol.replication_policy_id:
        # Truthiness, NOT `is not None`: the field defaults to the empty
        # string, so an `is not None` test treats EVERY volume as
        # policy-managed and refuses all replication starts (commit
        # 95a35804a did exactly that and broke all six lab cases).
        logger.error("LVol %s follows replication policy %s; change the policy "
                     "instead of starting replication directly",
                     lvol_id, lvol.replication_policy_id)
        return False

    # A volume never replicates to its own cluster. Nothing below refuses it:
    # the chain picker, scoped to the "destination" cluster, then finds the
    # volume's OWN snapshots and aims replication at its own node, every
    # transfer lands beside the live volume, and status reads healthy while the
    # peer receives nothing (#34: a group re-protect handed the live clone's own
    # cluster as the fail-back target; the relocate back then failed on a copy
    # that was never shipped).
    if replication_cluster_id and _own_cluster_id(db_controller, lvol) == replication_cluster_id:
        logger.error("LVol %s cannot replicate to its own cluster %s",
                     lvol.get_id(), replication_cluster_id)
        return False

    refused = replication_start_error(lvol_id, replication_cluster_id, replication_pool_id, mode)
    if refused:
        logger.error(refused)
        return False

    if mode == "migration" and not (lvol.do_replicate
                                    and lvol.replication_mode == "migration"):
        # Queue position for the node's one-at-a-time turn; a volume already
        # replicating in migration mode keeps the place it has.
        lvol.migration_queued_at = int(time.time())
    lvol.do_replicate = True
    if mode in ("failover", "migration"):
        lvol.replication_mode = mode
    if replication_pool_id:
        lvol.replication_pool_uuid = replication_pool_id
    if interval_min is not None and interval_min >= 0:
        lvol.replication_interval_min = interval_min
    # Persist do_replicate/mode/interval regardless of whether a replication
    # node still needs to be selected below.
    lvol.write_to_db()
    peer = _destination_peer(db_controller, lvol, replication_cluster_id)
    if not lvol.replication_node_id and peer is not None:
        # The destination's members are on a peer control plane, so the peer
        # picks one (peer.service.place). Until it has, the volume replicates
        # with no node: its first replication task places it
        # (place_on_peer_destination), and waits while the peer does not answer.
        if defer_peer_placement:
            logger.info("LVol %s replicates to the peer destination %s; its first "
                        "replication task places it there", lvol.get_id(), replication_cluster_id)
            return True
        try:
            lvol.replication_node_id = _place_on_peer_preferring(db_controller, lvol, peer)
        except PeerUnreachableError as e:
            logger.warning("The peer destination of lvol %s does not answer (%s); its "
                           "replication task places it once the peer does", lvol.get_id(), e)
            return True
        except PeerError as e:
            logger.error("Replication node not found for lvol %s on the peer destination: %s",
                         lvol.get_id(), e)
            return False
        lvol.write_to_db()
    if not lvol.replication_node_id:
        excluded_nodes = []
        if lvol.cloned_from_snap:
            lvol_snap = db_controller.get_snapshot_by_id(lvol.cloned_from_snap)
            if lvol_snap.source_replicated_snap_uuid:
                try:
                    org_snap = db_controller.get_snapshot_by_id(lvol_snap.source_replicated_snap_uuid)
                    excluded_nodes.append(org_snap.lvol.node_id)
                except KeyError:
                    pass
        snode = db_controller.get_storage_node_by_id(lvol.node_id)
        cluster = db_controller.get_cluster_by_id(snode.cluster_id)
        if not replication_cluster_id:
            replication_cluster_id = cluster.snapshot_replication_target_cluster
        if not replication_cluster_id:
            logger.error(f"Cluster: {snode.cluster_id} not replicated")
            return False
        # Volumes sharing a subsystem MUST replicate to the same target node.
        # Two reasons, one from each branch: their failover clones have to land
        # on the same LVS (bdev_lvol_clone_register fails cross-LVS, so a split
        # group cannot share a subsystem on the target at all), and a split
        # group leaves no node advertising the whole subsystem -- soak case 7
        # run 20260826_233417 put one 10-namespace subsystem on three target
        # primaries (nsids 1,2,3,6 / 1,2,4,5,7..10 / 3..10) and the client's
        # kernel showed 0 of the 10 namespaces on one of its paths.
        #
        # add_lvol_ha enforces this for a volume created with a replication
        # cluster; this is the OTHER entry point -- attaching a policy -- which
        # used to pick purely by capacity.
        sibling_node_id = _sibling_replication_node(lvol, cluster)
        if not sibling_node_id:
            # Members of one consistency group are DISTINCT subsystems, so the
            # subsystem check above never co-locates them. Pin them to the same
            # target node by group membership instead, or the group's copies
            # scatter across target nodes and cannot be snapshotted or promoted
            # as one unit (see _group_replication_node).
            sibling_node_id = _group_replication_node_for(lvol, db_controller)
        if sibling_node_id:
            try:
                sib_node = db_controller.get_storage_node_by_id(sibling_node_id)
            except KeyError:
                sib_node = None
            if sib_node is None or sib_node.status != StorageNode.STATUS_ONLINE:
                # An offline node cannot host the clone. Fall through to the
                # capacity pick; _create_target_lvol_clone re-checks at creation
                # time and refuses to split the subsystem rather than quietly
                # building an incoherent one.
                logger.warning(
                    "LVol %s should follow subsystem %s to node %s, but that "
                    "node is not online; picking by capacity instead",
                    lvol.get_id(), lvol.nqn, sibling_node_id)
                sibling_node_id = ""
        if sibling_node_id and sibling_node_id in excluded_nodes:
            # Keeping a subsystem whole outranks the clone/origin placement
            # preference, which is only an optimisation.
            logger.warning(
                "LVol %s must replicate to %s to keep subsystem %s whole, "
                "though that node is the origin of its snapshot",
                lvol.get_id(), sibling_node_id, lvol.nqn)
        chain_node_id = "" if sibling_node_id else _chain_counterpart_node(
            db_controller, lvol, replication_cluster_id)
        if sibling_node_id:
            logger.info(
                "Replicating on node %s: it is where subsystem %s already "
                "replicates (co-locating the group's snapshots on one LVS)",
                sibling_node_id, lvol.nqn)
            lvol.replication_node_id = sibling_node_id
            lvol.write_to_db()
        elif chain_node_id:
            # The destination already holds this volume's chain (it came from
            # there: a relocate or fail-over back). Replicating anywhere else
            # re-ships the whole chain, and the copies collide with the
            # originals' names on that cluster (2026-09-29). This node lets
            # the backlog link the existing snapshots and ship only the delta,
            # like replication_failback does.
            logger.info("Replicating on node %s: it holds the chain of %s on the "
                        "destination, so only the delta is shipped", chain_node_id, lvol.get_id())
            lvol.replication_node_id = chain_node_id
            lvol.write_to_db()
        else:
            # Least planned load, counting the replicas already headed to each
            # node (docs/online-migration.md, G5).
            r_node = _pick_replication_node(
                db_controller, replication_cluster_id, lvol.size,
                exclude=set(excluded_nodes), load=placement_load)
            if r_node is not None:
                logger.info(f"Replicating on node: {r_node.get_id()}")
                lvol.replication_node_id = r_node.get_id()
                lvol.write_to_db()
        if not lvol.replication_node_id:
            logger.error(f"Replication node not found for lvol: {lvol.get_id()}")
            return False
    logger.info("Setting LVol do_replicate: True")

    all_snaps = db_controller.get_snapshots()
    # A copy counts when it is on the replication node's lvstore (any member
    # of it), not only when its volume was created on that very node: the
    # chain is shared by the lvstore, and an HA peer may have created it.
    try:
        _repl_lvs = db_controller.get_storage_node_by_id(lvol.replication_node_id).lvstore
    except KeyError:
        _repl_lvs = ""
    for snap in replication_backlog(db_controller, lvol, all_snaps):
        if not snap.target_replicated_snap_uuid:
            matched = False
            # A peer's copies are not in this database: its prepare_landing
            # links a copy of the same data when the snapshot's task runs.
            for sn in (all_snaps if peer is None else []):
                if (sn.data_uuid == snap.data_uuid and sn.get_id() != snap.get_id()
                        and (sn.lvol.node_id == lvol.replication_node_id
                             or (_repl_lvs and sn.lvol.lvs_name == _repl_lvs
                                 and sn.cluster_id != snap.cluster_id))):
                    snap = db_controller.get_snapshot_by_id(snap.get_id())
                    snap.target_replicated_snap_uuid = sn.get_id()
                    snap.write_to_db()
                    matched = True
                    break
            if not matched:
                # Only snapshots of a volume that HAS a replication destination
                # can be replicated forward. replication_backlog walks the clone
                # ancestry across volumes, and on a failed-over volume that
                # ancestry runs into the target-side REP_* receiving volumes,
                # which exist only to receive a transfer and therefore carry
                # replication_node_id="" / do_replicate=False. Queueing them
                # produced tasks that could never resolve a destination node
                # (330 x "StorageNode lookup with a blank id" in lab 2026-08-19,
                # the same bug that used to surface as "Multiple values
                # present"), and their endless retries starved the replication
                # runner and wedged every volume delete behind them.
                if not snap.lvol.replication_node_id:
                    logger.debug("Skipping backlog snapshot %s: its volume %s has no "
                                 "replication destination", snap.get_id(), snap.lvol.get_id())
                    continue
                task = tasks_controller.add_snapshot_replication_task(snap.cluster_id, snap.lvol.node_id, snap.get_id())
                # task may be None if the scheduler is at capacity; the next poll cycle will retry
                if task:
                    snapshot_events.replication_task_created(snap)
    return True


def _policy_target_cluster(db_controller, lvol):
    """The cluster *lvol*'s replication policy ships to -- the volume's own
    policy, else its consistency group's -- or "" when none resolves."""
    policy_ids = [getattr(lvol, "replication_policy_id", "")]
    if getattr(lvol, "group_id", ""):
        try:
            policy_ids.append(db_controller.get_consistency_group_by_id(lvol.group_id).policy_id)
        except KeyError:
            logger.debug("Consistency group %s not found for lvol %s; skipping group policy fallback",
                         lvol.group_id, lvol.get_id())
    for policy_id in policy_ids:
        if not policy_id:
            continue
        try:
            policy = db_controller.get_replication_policy_by_id(policy_id)
            target = db_controller.get_replication_target_by_id(policy.target_id)
        except KeyError:
            continue
        if getattr(target, "target_cluster_id", ""):
            return target.target_cluster_id
    return ""


def _own_cluster_id(db_controller, lvol):
    """The cluster *lvol* lives on, via its node; "" when the node is unknown."""
    try:
        return db_controller.get_storage_node_by_id(lvol.node_id).cluster_id
    except KeyError:
        return ""


def _chain_counterpart_node(db_controller, lvol, replication_cluster_id):
    """The online node of *replication_cluster_id* holding the newest copy of
    a snapshot of *lvol*'s chain (matched by data_uuid), or "".

    The copy's lvstore decides: its current leader among the lvstore's online
    members, else the node the copy's volume was created on.
    """
    try:
        all_snaps = db_controller.get_snapshots()
        backlog = replication_backlog(db_controller, lvol, all_snaps)
    except Exception as e:                                # noqa: BLE001
        logger.warning("Chain lookup for %s failed: %s", lvol.get_id(), e)
        return ""
    wanted = {s.data_uuid for s in backlog if s.data_uuid}
    if not wanted:
        return ""
    copies = [s for s in all_snaps
              if s.cluster_id == replication_cluster_id and s.data_uuid in wanted
              and s.status != SnapShot.STATUS_IN_DELETION and s.lvol]
    for snap_copy in sorted(copies, key=lambda s: s.created_at, reverse=True):
        try:
            node = db_controller.get_storage_node_by_id(snap_copy.lvol.node_id)
        except KeyError:
            continue
        if node.status == StorageNode.STATUS_ONLINE:
            return node.get_id()
    return ""


def replication_backlog(db_controller, lvol, all_snaps=None, max_depth=64):
    """Every snapshot the volume's data depends on, oldest first.

    A volume's data lives in a blob chain: its own clusters, plus everything
    inherited from the snapshots below it. A volume sitting on a snapshot of
    another volume is no different structurally — so the backlog is the whole
    ancestor chain, not just the snapshots recorded against this volume's uuid.

    Queueing only ``snap.lvol.uuid == lvol.uuid`` happens to be complete for a
    volume that owns its whole chain, which is why plain migration works. For a
    volume that sits on someone else's snapshot (a failed-over volume is the
    common case) the ancestors were skipped, so a destination that does not
    already hold them receives the upper deltas with holes underneath.

    Only ancestors at or below each branch point are included: snapshots taken
    on an ancestor volume AFTER we branched off it are not part of our data.
    """
    if all_snaps is None:
        all_snaps = db_controller.get_snapshots()
    by_lvol: dict[str, list] = {}
    for s in all_snaps:
        by_lvol.setdefault(s.lvol.uuid, []).append(s)

    wanted = {}
    current = lvol
    cutoff = None          # None == no branch point yet: take all of ours
    seen_lvols = set()
    for _ in range(max_depth):
        if current is None or current.uuid in seen_lvols:
            break
        seen_lvols.add(current.uuid)
        for s in by_lvol.get(current.uuid, []):
            if cutoff is None or s.created_at <= cutoff:
                wanted[s.get_id()] = s
        parent_uuid = getattr(current, "cloned_from_snap", "")
        if not parent_uuid:
            break
        try:
            parent = db_controller.get_snapshot_by_id(parent_uuid)
        except KeyError:
            logger.warning("Chain of %s stops at missing snapshot %s",
                           lvol.get_id(), parent_uuid)
            break
        wanted[parent.get_id()] = parent      # the branch point itself
        cutoff = parent.created_at
        current = parent.lvol

    # Oldest first: the destination chains each arrival onto its predecessor.
    return sorted(wanted.values(), key=lambda s: s.created_at)


def list_by_node(node_id=None):
    db_controller = DBController()
    lvols = (db_controller.get_lvols_by_node_id(node_id) if node_id
             else db_controller.get_lvols())
    lvols = sorted(lvols, key=lambda x: x.create_dt)
    data = []
    for lvol in lvols:
        logger.debug(lvol)
        cloned_from_snap = ""
        if lvol.cloned_from_snap:
            snap = db_controller.get_snapshot_by_id(lvol.cloned_from_snap)
            cloned_from_snap = snap.snap_uuid
        data.append({
            "UUID": lvol.uuid,
            "BDdev UUID": lvol.lvol_uuid,
            "BlobID": lvol.blobid,
            "Name": lvol.lvol_name,
            "Size": utils.humanbytes(lvol.size),
            "LVS name": lvol.lvs_name,
            "BDev": lvol.lvol_bdev,
            "Node ID": lvol.node_id,
            "Clone From Snap BDev": cloned_from_snap,
            "Created At": lvol.create_dt,
            "Status": lvol.status,
        })
    return data


def clone_lvol(lvol_id, clone_name, new_size=None, pvc_name=None):
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError:
        logger.exception("Volume lookup failed for clone request: %s", lvol_id)
        return False, "Volume not found"
    if lvol.status != LVol.STATUS_ONLINE:
        logger.error(f"LVol: {lvol_id} is not online")
        return False, "LVol is not online"

    # host_node = db_controller.get_storage_node_by_id(lvol.node_id)
    # # clone_lvol always uses namespaced=True. Only enforce the subsystem limit
    # # if there is no existing subsystem with a free namespace slot.
    # if not get_next_available_subsystem_on_node(lvol.node_id):
    #     subsys_count = len(set(
    #         lv.nqn for lv in db_controller.get_lvols_by_node_id(lvol.node_id)
    #         if lv.status not in [LVol.STATUS_IN_DELETION, LVol.STATUS_DELETED]
    #     ))
    #     if subsys_count >= host_node.max_lvol:
    #         error = f"Too many subsystems on node: {host_node.get_id()}, max subsystems reached: {host_node.max_lvol}"
    #         logger.error(error)
    #         return False, error

    all_lvols = db_controller.get_mini_lvols()
    all_snaps = db_controller.get_mini_snapshots()

    # Resolve the namespace slot early so we can (a) skip the subsystem limit
    # check when the clone fits into an existing subsystem, and (b) reuse the
    # result below instead of calling get_next_available_subsystem_on_node twice.
    _available_subsys = get_next_available_subsystem_on_node(lvol.node_id, all_lvols=all_lvols,
                                                             pool_id=lvol.pool_uuid)

    if not _available_subsys:
        snode = db_controller.get_storage_node_by_id(lvol.node_id)
        subsys_count = count_lvol_subsystems(snode, all_lvols)
        if subsys_count >= max_subsystems_for_node(snode):
            error = (f"Too many subsystems on node: {snode.get_id()}, "
                     f"max subsystems reached: {max_subsystems_for_node(snode)}")
            logger.error(error)
            return False, error

    snapshot_uuid = None
    for snap in all_snaps:
        if snap.snap_name == clone_name and snap.lvol.node_id == lvol.node_id:
            logger.info(f"Snapshot with name {clone_name} already exists for this LVol: {snap.uuid}, using it for cloning")
            snapshot_uuid = snap.uuid
            break

    if not snapshot_uuid:
        snapshot_uuid, err = snapshot_controller.add(lvol_id, clone_name, lock=False, all_snaps=all_snaps, all_lvols=all_lvols)
        if err:
            logger.error(err)
            return False, str(err)
    new_lvol_uuid, err = snapshot_controller.clone(
        snapshot_uuid, clone_name, new_size, pvc_name, delete_snap_on_lvol_delete=True, lock=False, namespaced=True, all_snaps=all_snaps, all_lvols=all_lvols)
    if err:
        logger.error(err)
        if snapshot_uuid:
                snapshot_controller.delete(snapshot_uuid)
        return False, str(err)

    return new_lvol_uuid, False



def replication_stop(lvol_id, delete=False, from_policy=False):
    """Stop replicating a volume.

    Detaching a replication POLICY does this for you, and additionally cleans up
    the internal replication snapshots on both sides. Calling it directly on a
    policy-managed volume is refused: the volume would stop replicating while
    still claiming to follow a policy.
    """
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError as e:
        logger.error(e)
        return False

    if not from_policy:
        reject_async_replication_on_sync(db_controller, lvol, "Replication stop")
    if not from_policy and lvol.replication_policy_id:
        # Truthiness, NOT `is not None`: the field defaults to the empty
        # string, so an `is not None` test treats EVERY volume as
        # policy-managed and refuses all replication starts (commit
        # 95a35804a did exactly that and broke all six lab cases).
        logger.error("LVol %s follows replication policy %s; detach the policy "
                     "instead of stopping replication directly",
                     lvol_id, lvol.replication_policy_id)
        return False

    logger.info("Setting LVol do_replicate: False")
    lvol.do_replicate = False
    lvol.write_to_db()
    # The spare landing volume kept ready on the destination serves no
    # transfer any more. After the write above: a spare create still racing
    # with this stop sees do_replicate False and deletes its own spare.
    _discard_replication_spare(lvol_id)

    snode = db_controller.get_storage_node_by_id(lvol.node_id)
    tasks = db_controller.get_job_tasks(snode.cluster_id)
    _cancel_snapshot_replication_tasks(db_controller, lvol.uuid, tasks)
    _cancel_replication_cutover(lvol_id, tasks)
    return True


def _cancel_snapshot_replication_tasks(db_controller, lvol_uuid, tasks):
    """Cancel every transfer of the volume's snapshots that has not finished."""
    for task in tasks:
        if task.function_name == JobSchedule.FN_SNAPSHOT_REPLICATION and task.status != JobSchedule.STATUS_DONE:
            # A task whose snapshot is gone replicates nothing and belongs to
            # no volume any more; it must not fail the stop, which a fail-over
            # (replicate_lvol_on_target_cluster) runs first.
            try:
                snap = db_controller.get_snapshot_by_id(task.function_params["snapshot_id"])
            except KeyError:
                logger.warning("replication task %s names snapshot %s, which no longer exists; skipped",
                               task.uuid, task.function_params.get("snapshot_id"))
                continue
            if snap.lvol.uuid == lvol_uuid:
                tasks_controller.cancel_task(task.uuid)


def _cancel_replication_cutover(lvol_id, tasks):
    """Cancel the volume's cutover task that has not finished.

    A cutover cannot finish once the volume stops replicating or is deleted,
    yet nothing ended its task: the claim of a volume deleted mid-migration
    left the task suspended for good, holding the volume's turn and naming a
    volume that no longer exists (bf6 2026-10-29, vol-2 and vol-3).

    A cutover that has committed (``end_time`` recorded) is left alone: its
    own wrap-up stops the source's replication and, with --delete-source,
    deletes the source, both of which land here while the task is still
    running. Cancelling it then marked a completed cutover canceled, the
    operator reported the volume's migration failed and never pointed its
    PersistentVolume at the target (bf7 2026-10-30, vol-3/5/6)."""
    for task in tasks:
        if (task.function_name == JobSchedule.FN_REPLICATION_FINAL
                and task.status != JobSchedule.STATUS_DONE and not task.canceled
                and not task.function_params.get("end_time")
                and task.function_params.get("lvol_id") == lvol_id):
            logger.info("Cancelling cutover task %s of volume %s: it no longer replicates",
                        task.uuid, lvol_id)
            tasks_controller.cancel_task(task.uuid)


def _claim_target_nsid(db_controller, new_lvol, target_node):
    """Pick the nsid a fail-over copy takes on the target HA set, or 0.

    The primary used to auto-assign, which is only safe when the primary sees
    the whole shared subsystem. It does not when the group is split across two
    target primaries: each counts only its own subset, hands out an nsid the
    HA PEER already gave to a sibling, and the peer's add_ns is rejected
    ("wanted nsid=1 ... holds=[(1, <other volume>) ... (7, ...)]", soak case 7).
    Splitting is prevented at create time now, but a node that was down when
    the group was placed can still reintroduce it, so do not depend on it:
    claim the nsid from the UNION of what every node of the target HA set
    actually holds, and give the same number to the primary and the replicas.

    The nsid does NOT have to match the source cluster's -- clients resolve
    their paths through connect_lvol -- it only has to be consistent across
    the paths of THIS subsystem.

    Returns 0 when the subsystem exists nowhere yet (nothing to collide with,
    so ordinary auto-assignment is correct).
    """
    node_ids = [target_node.get_id()]
    for peer_id in [target_node.secondary_node_id, target_node.tertiary_node_id]:
        if peer_id and peer_id not in node_ids:
            node_ids.append(peer_id)

    occupied, seen_subsystem, max_ns = set(), False, 0
    for node_id in node_ids:
        try:
            node = db_controller.get_storage_node_by_id(node_id)
        except KeyError:
            continue
        if node.status != StorageNode.STATUS_ONLINE:
            continue
        try:
            subsystem = node.rpc_client().subsystem_get(new_lvol.nqn)
        except Exception as e:
            # Unreadable node: claiming against a partial view is exactly the
            # bug being fixed, so fall back to auto-assignment rather than
            # inventing a number that may already be taken there.
            logger.warning("Cannot read subsystem %s on node %s (%s); leaving "
                           "the nsid to auto-assignment", new_lvol.nqn, node_id, e)
            return 0
        if not subsystem:
            continue
        seen_subsystem = True
        max_ns = max(max_ns, subsystem.get("max_namespaces") or 0)
        for ns in (subsystem.get("namespaces") or []):
            # A namespace belonging to THIS copy is evicted right before the
            # add, so its slot is free to reuse.
            if ns.get("uuid") == new_lvol.uuid:
                continue
            if ns.get("nsid"):
                occupied.add(int(ns["nsid"]))

    if not seen_subsystem:
        return 0

    limit = max_ns or (new_lvol.max_namespace_per_subsys or 0) or (max(occupied) + 1)
    for nsid in range(1, limit + 1):
        if nsid not in occupied:
            logger.info("Claimed nsid %d for fail-over copy %s in subsystem %s "
                        "(occupied on the target HA set: %s)",
                        nsid, new_lvol.get_id(), new_lvol.nqn, sorted(occupied))
            return nsid
    # Full: let the add fail with the node's own diagnostic rather than
    # silently picking a colliding number here.
    logger.error("Subsystem %s is full on the target HA set (%d namespaces); "
                 "no nsid to claim for %s",
                 new_lvol.nqn, len(occupied), new_lvol.get_id())
    return 0


def _superseded_original(db_controller, lvol, dest_cluster_id):
    """The still-live volume a fail-back of *lvol* supersedes on
    *dest_cluster_id* — the original this copy descends from — or None when
    nothing is in the way (first fail-over, original already deleted, or the
    original lives on some other cluster)."""
    original = None
    for rep in db_controller.get_lvol_replication_objects():
        target = getattr(rep, "target_lvol", None)
        if target and target.get_id() == lvol.get_id() and rep.source_lvol:
            original = rep.source_lvol          # keep the LAST match: the
                                                # most recent fail-over wins
    if not original:
        return None
    try:
        current = db_controller.get_lvol_by_id(original.get_id())
    except KeyError:
        return None                              # already gone
    if current.status in (LVol.STATUS_DELETED, LVol.STATUS_IN_DELETION):
        return None
    try:
        node = db_controller.get_storage_node_by_id(current.node_id)
    except KeyError:
        return None
    if node.cluster_id != dest_cluster_id:
        return None                              # not in our way
    return current


def _retire_superseded_original(db_controller, lvol, dest_cluster_id):
    """Delete the volume a fail-back replaces. Returns (ok, error).

    After a fail-over the ORIGINAL volume stays on its cluster, still holding
    its namespace. Failing back builds the returning volume in the SAME
    subsystem, so unless the original goes first there is no slot for it: a
    shared subsystem is sized to its group (max_namespaces=10 for ten
    volumes) and the add fails outright -- "Subsystem ... is full on the
    target HA set", which suspended all 20 cutover tasks in soak case 7 run
    20260826_235940. Dedicated subsystems hid this: sized 1 they were equally
    full, but each fail-back minted a fresh per-volume NQN and so never came
    back to an occupied one.

    The original's SNAPSHOTS are deliberately left alone. The newest one still
    present on that cluster is the common base the fail-back clones and
    transfers a delta against -- that is what makes a fail-back an online
    migration rather than a full copy.

    A no-op unless *lvol* is itself a fail-over copy whose original still
    lives on the destination cluster, so a first fail-over deletes nothing.
    """
    current = _superseded_original(db_controller, lvol, dest_cluster_id)
    if current is None:
        return True, ""

    logger.info(
        "Fail-back: deleting the superseded original %s (nsid %s of subsystem "
        "%s) on node %s so the returning volume has a namespace slot",
        current.get_id(), current.ns_id, current.nqn, current.node_id[:8])
    try:
        delete_lvol(current)
    except Exception as e:
        return False, (
            f"Fail-back cannot free the namespace of the superseded original "
            f"{current.get_id()} in subsystem {current.nqn}: {e}")
    return True, ""


def _subsystem_home_node(db_controller, nqn, cluster_id):
    """Node in *cluster_id* that already hosts copies of subsystem *nqn*, or "".

    Every path of one shared subsystem must advertise the SAME namespaces, so
    all of its volumes have to live on one primary and its HA peers. Whichever
    node got there first owns the subsystem for that cluster.
    """
    # `nqn` carries no index of its own; the cluster scope is what keeps this
    # off a deployment-wide volume scan.
    for lv in db_controller.get_lvols(cluster_id):
        if lv.nqn != nqn or lv.status == LVol.STATUS_IN_DELETION:
            continue
        if getattr(lv, "deleted", False) or not lv.node_id:
            continue
        try:
            node = db_controller.get_storage_node_by_id(lv.node_id)
        except KeyError:
            continue
        if node.cluster_id == cluster_id:
            return lv.node_id
    return ""


def _persist_clone_reclaiming_ghost_unique(db_controller, new_lvol):
    """``write_to_db`` for a fail-over/-back clone, self-healing a stale unique
    index entry.

    A clone RETURNS a volume into the subsystem/name its origin held, so it
    reuses that origin's ``(pool_uuid, lvol_name)``. Under the heavy concurrent
    create/delete of a group fail-over/-back, a unique-index entry can outlive the
    record it named -- an orphan left when the origin was deleted -- and the
    clone's write then raises :class:`UniqueIndexViolation` against a holder that
    no longer exists. That aborts the whole group promote (live 2026-09-29, a
    5-member fail-back: every member 409'd on ``already held by <deleted lvol>``
    and the group never reconstituted).

    ``index_ops.check_indices`` clears ONLY confirmed orphans -- it re-reads each
    holder and leaves a live one's key intact -- so this reclaims a ghost-held
    value and retries once, while a genuine duplicate re-raises on the retry
    rather than being masked.
    """
    try:
        new_lvol.write_to_db(db_controller.kv_store)
    except UniqueIndexViolation:
        logger.warning(
            "Clone %s hit a stale unique index entry; repairing orphaned LVol "
            "index entries and retrying the write once", new_lvol.get_id())
        index_ops.check_indices([LVol], repair=True)
        new_lvol.write_to_db(db_controller.kv_store)


def _create_target_lvol_clone(db_controller, lvol, target_node, pool_uuid, snapshot,
                              for_migration=False):
    """Create a writable clone of *lvol* on *target_node* (primary + online HA
    peers) from *snapshot*, preserving the original NQN.

    Shared by fail-over (replicate_lvol_on_target_cluster) and migration-commit
    (replication_commit). Returns (new_lvol, error). The new lvol is left in
    STATUS_IN_CREATION with lvol_uuid/blobid populated; the caller is
    responsible for setting STATUS_ONLINE and any replication bookkeeping.
    """
    # A fail-back returns into the subsystem the original still occupies, so
    # the original has to go first (its snapshots stay: they are the delta
    # base). A first fail-over has no original here and this does nothing.
    #
    # Gated off while the fork's blob-id-reuse defect is open: this delete
    # frees the original's blob id, the clone reuses it seconds later, and the
    # cutover's delta writes then fail rc -1 (see the constant's comment).
    # The namespace slot the delete used to free is still reclaimed by
    # _evict_stale_namespace below; the DB-level slot claim may report the
    # subsystem full on groups at max_namespaces until the original is
    # removed post-cutover by _swap_failback_lvol_uuid.
    superseded = None
    if constants.REPL_FAILBACK_RETIRE_ORIGINAL_BEFORE_CUTOVER:
        ok, err = _retire_superseded_original(db_controller, lvol,
                                              target_node.cluster_id)
        if not ok:
            return None, err
    else:
        superseded = _superseded_original(db_controller, lvol,
                                          target_node.cluster_id)

    # Last line of defence for the one-subsystem-one-primary invariant. The
    # target node was chosen when the policy was attached, long before this
    # copy is created; if anything put a sibling somewhere else in the
    # meantime, following the stale pick would build a subsystem whose paths
    # expose different namespace sets -- which clients resolve by showing
    # NONE of them. Placement is negotiable, a coherent subsystem is not.
    home = _subsystem_home_node(db_controller, lvol.nqn, target_node.cluster_id)
    if home and home != target_node.get_id():
        try:
            home_node = db_controller.get_storage_node_by_id(home)
        except KeyError:
            home_node = None
        if home_node and home_node.status == StorageNode.STATUS_ONLINE:
            logger.warning(
                "Subsystem %s already lives on node %s in cluster %s; placing "
                "the copy of %s there instead of %s to keep it whole",
                lvol.nqn, home, target_node.cluster_id, lvol.get_id(),
                target_node.get_id())
            target_node = home_node
        else:
            return None, (
                f"Subsystem {lvol.nqn} already has copies on node {home}, "
                f"which is not online; placing this copy on "
                f"{target_node.get_id()} would split the subsystem across "
                f"primaries and hide its namespaces from clients")

    new_lvol = copy.deepcopy(lvol)
    new_lvol.uuid = str(uuid.uuid4())
    if superseded is not None:
        # The superseded original is left alive (see the constant) and still
        # owns this deep-copied bdev name on the target lvstore. Creating the
        # clone under the same name would not fail: the idempotency probe in
        # _create_bdev_stack finds the original's bdev, skips the create, and
        # add_lvol_on_node returns the ORIGINAL's uuid/blobid as the clone's —
        # aiming the cutover delta at the original's stale data. Give the
        # clone its own name; client identity is carried by
        # NQN/nsid/namespace-UUID, never the bdev name.
        new_lvol.vuid = utils.get_random_vuid()
        new_lvol.lvol_bdev = f"LVOL_{new_lvol.vuid}"
    new_lvol.create_dt = str(datetime.now())
    new_lvol.node_id = target_node.get_id()
    # The clone lives on the target node now, not the source: carry the target's
    # hostname so listings and lookups report where the volume actually runs.
    # A deep copy inherits the SOURCE hostname, which is stale on this cluster
    # (mirrors the normal create path, where node_id and hostname are set together).
    new_lvol.hostname = target_node.hostname
    new_lvol.nodes = [target_node.get_id()]
    if target_node.secondary_node_id:
        new_lvol.nodes.append(target_node.secondary_node_id)
    if target_node.tertiary_node_id:
        new_lvol.nodes.append(target_node.tertiary_node_id)
    new_lvol.replication_node_id = ""
    new_lvol.do_replicate = False
    # The policy belongs to the SOURCE cluster; a deep copy would carry its id to
    # the other cluster, where it names nothing and would block fail-back.
    new_lvol.replication_policy_id = ""
    new_lvol.cloned_from_snap = snapshot.get_id()
    # Carries client IO from here on: keep the source volume's service class
    # (never the replication class of the snapshot it is cloned from).
    new_lvol.lvol_priority_class = qos_controller.class_on_cluster(
        target_node.cluster_id, getattr(lvol, "lvol_priority_class", 0))
    _reset_demote_state(new_lvol)
    new_lvol.place_in_pool(db_controller.get_pool_by_id(pool_uuid))
    new_lvol.lvs_name = target_node.lvstore
    new_lvol.top_bdev = f"{new_lvol.lvs_name}/{new_lvol.lvol_bdev}"
    new_lvol.snapshot_name = snapshot.snap_bdev
    new_lvol.status = LVol.STATUS_IN_CREATION
    # The source subsys_port is inherited from the deep copy but the target
    # node may use a different per-lvstore port. Update it now so that
    # suspend_lvol (and any future ANA flip) addresses the right listener.
    new_lvol.subsys_port = target_node.get_lvol_subsys_port(target_node.lvstore)
    # Preserve the ORIGINAL subsystem NQN and namespace id: the client must
    # reconnect to the SAME NQN/NS on the target cluster — only the IP/port
    # differ. new_lvol is a deep copy of lvol, so nqn/ns_id are already
    # identical; do NOT rewrite the NQN with the target cluster's prefix.
    #
    # Determine the namespace pointer for the target clone.
    # _resolve_namespaced_subsystem returns (not lvol.namespace): non-empty
    # → skip subsystem_create (attach to pre-existing subsystem); empty →
    # create subsystem. The deepcopy carries the source cluster's namespace
    # UUID, which means nothing on the target and causes subsystem_create to
    # be skipped even though the shared NQN has never been registered there
    # (nvmf_subsystem_add_ns2 then fails -32602, Case B fires, clone left as
    # unreachable bdev — Health: False).
    #
    # For namespaced volumes (lvol.namespace non-empty on source), mirror
    # what _claim_lvol_ns_slot_tx does on the regular create path: if a
    # sibling clone already owns the shared NQN subsystem on the target,
    # attach to it; otherwise this clone creates the subsystem.
    # For standalone volumes (lvol.namespace empty), just clear it.
    if lvol.namespace:
        new_lvol.namespace = ""  # default: this clone creates the subsystem
        for lv in db_controller.get_lvols(target_node.cluster_id):
            if lv.nqn == new_lvol.nqn and lv.get_id() != new_lvol.get_id():
                new_lvol.namespace = lv.uuid  # sibling exists: attach instead
                break
    else:
        new_lvol.namespace = ""

    new_lvol.bdev_stack = [
        {
            "type": "bdev_lvol_clone",
            "name": new_lvol.top_bdev,
            "params": {
                "snapshot_name": snapshot.snap_bdev,
                "clone_name": new_lvol.lvol_bdev
            }
        }
    ]

    if new_lvol.crypto_bdev:
        new_lvol.bdev_stack.append({"type": "crypto"})

    # Whether the source's nsid carries over depends on what the client is
    # doing, and the two cases are opposites:
    #
    #   MIGRATION -- the client is connected to the source AND the target at
    #     the same time under this one NQN, so the nsid positions must match
    #     or the kernel rejects the target namespaces ("IDs don't match for
    #     shared namespace N"). Keep the source's number (the deep copy
    #     already carries it).
    #   FAIL-OVER -- the client reconnects afterwards and resolves its paths
    #     through connect_lvol, so cross-cluster equality buys nothing, while
    #     insisting on it collides with whichever sibling already holds that
    #     slot on the target. Claim a number across the whole target HA set
    #     instead, so the primary and every replica add at the same one.
    #
    # Either way this must be settled BEFORE the record is written, because
    # add_lvol_on_node reads it back as primary_nsid.
    if not for_migration:
        new_lvol.ns_id = _claim_target_nsid(db_controller, new_lvol, target_node)

    # Which identity the clone's namespace advertises on the wire:
    #
    # Migration and fail-back: preserve the SOURCE's wire identity — what the
    # connected client's multipath head currently holds — so the kernel can
    # merge source and target paths during the preconnect phase (the ANA flip
    # requires matching NSUUIDs on both paths). The source's own wire identity
    # may itself be borrowed (its ns_uuid, e.g. a fail-back clone from an
    # earlier cycle), so propagate the chain, not the record uuid.
    # Failover: the source is gone — use the clone's own UUID so it appears as
    # nvme-uuid.<clone-uuid> in /dev/disk/by-id, consistent with standalone volumes.
    #
    # Do NOT use the superseded original's uuid here. That was tried (run
    # 2026-09-02 17:00) to serve clients whose heads still held the ORIGINAL
    # identity — but such clients only exist because failover leaves the
    # original unfenced and their writes land on superseded data that fail-back
    # discards anyway. For the canonical shape — pods restaged onto the DR side
    # after failover, heads built from the DR identity — restoring the original
    # uuid made the kernel reject every preconnected target path ("IDs don't
    # match for shared namespace N"), and deleteSource then removed the head's
    # only live paths: no available path, XFS shutdown (run 2026-09-02 ~19:00,
    # subsystem 20d8a917 nsid 1).
    if for_migration:
        _src_ns_uuid = getattr(lvol, "ns_uuid", "") or lvol.uuid
    else:
        _src_ns_uuid = new_lvol.uuid
    # Persist the wire identity when it is borrowed, so connect_lvol can tell
    # the CSI which /dev/disk/by-id/nvme-uuid.<id> the device really carries.
    new_lvol.ns_uuid = _src_ns_uuid if _src_ns_uuid != new_lvol.uuid else ""

    _persist_clone_reclaiming_ghost_unique(db_controller, new_lvol)

    _evict_stale_namespace(new_lvol, target_node, superseded=superseded)

    # The target clone shares the source NQN.  During preconnect the host has
    # live paths to the source (cntlids 1, 1000, 2000) AND tries to add paths
    # to the inaccessible target simultaneously.  If target uses the same
    # min_cntlid the kernel rejects it as a duplicate cntlid.  Use windows
    # above 4000 so source (1/1000/2000) and target never collide.
    _tgt_cntlids = [
        random.randint(4001, 4500),  # primary
        random.randint(5001, 5500),  # secondary
        random.randint(6001, 6500),  # tertiary
    ]

    # The target clone shares the source NQN.  During preconnect the host has
    # live paths to the source (cntlids 1, 1000, 2000) AND tries to add paths
    # to the inaccessible target simultaneously.  If target uses the same
    # min_cntlid the kernel rejects it as a duplicate cntlid.  Use windows
    # above 4000 so source (1/1000/2000) and target never collide.
    _tgt_cntlids = [
        random.randint(4001, 4500),  # primary
        random.randint(5001, 5500),  # secondary
        random.randint(6001, 6500),  # tertiary
    ]

    # For migration/failover, preserve the source nsid so the kernel can
    # match target paths to source paths under the same NQN. new_lvol is a
    # deepcopy of the source lvol, so new_lvol.ns_id is already the source
    # nsid. Passing it explicitly prevents auto-assignment from choosing a
    # different position on the target (concurrent migration tasks for
    # sibling namespaces would arrive in arbitrary order, diverging the nsid
    # map from the source and triggering "IDs don't match for shared
    # namespace N" in the client kernel during preconnect).
    lvol_bdev, error = add_lvol_on_node(new_lvol, target_node,
                                         min_cntlid=_tgt_cntlids[0], ns_uuid=_src_ns_uuid,
                                         primary_nsid=new_lvol.ns_id)
    if error:
        logger.error(error)
        rollback_create_record(new_lvol)
        return None, error

    new_lvol.lvol_uuid = lvol_bdev['uuid']
    new_lvol.blobid = lvol_bdev['driver_specific']['lvol']['blobid']

    # Expose the volume on the secondary and tertiary target nodes too (HA),
    # so connect_lvol returns all client paths.
    placed_nodes = [target_node]
    _tgt_cntlid_iter = iter(_tgt_cntlids[1:])
    for peer_id in [target_node.secondary_node_id, target_node.tertiary_node_id]:
        if not peer_id:
            next(_tgt_cntlid_iter, None)
            continue
        try:
            peer_node = db_controller.get_storage_node_by_id(peer_id)
        except KeyError:
            next(_tgt_cntlid_iter, None)
            continue
        if peer_node.status != StorageNode.STATUS_ONLINE:
            next(_tgt_cntlid_iter, None)
            continue
        # The preserved-NQN subsystem exists on EVERY node of the recovered
        # HA set, each still holding the original volume's namespace at the
        # preserved nsid. Evicting only on the primary made its add_ns
        # succeed while the peer's failed with the same -32602, and the
        # peer failure rolled the whole cutover back (run 20260824_113711:
        # primary add_ns result:1, peer -32602, 0/5 cutovers).
        _evict_stale_namespace(new_lvol, peer_node, superseded=superseded)
        _peer_cntlid = next(_tgt_cntlid_iter, None)
        lvol_bdev, error = add_lvol_on_node(new_lvol, peer_node, is_primary=False,
                                             min_cntlid=_peer_cntlid, ns_uuid=_src_ns_uuid)
        if error:
            logger.error(error)
            # Roll back EVERY node that already carries this copy, not just the
            # primary. With three target nodes a failure on the tertiary used
            # to leave the SECONDARY holding the namespace while the primary
            # was cleaned, so the next sibling's primary auto-assigned an nsid
            # the peer had already given to someone else -- and its replica add
            # was rejected with "wanted nsid=2 ... holds=[(2, <other volume>)]"
            # (case 7, run 20260826_223631).
            #
            # The ids also matter: this used to pass the LVol and StorageNode
            # OBJECTS to delete_lvol_from_node(lvol_id, node_id), whose
            # `except KeyError: return True` swallowed the mismatch -- so the
            # rollback reported success while deleting nothing at all.
            for node in placed_nodes:
                try:
                    delete_lvol_from_node(
                        new_lvol.get_id(), node.get_id(),
                        sync=node.get_id() != target_node.get_id())
                except Exception:
                    logger.exception("rollback: removing %s from %s raised",
                                     new_lvol.get_id(), node.get_id()[:8])
            rollback_create_record(new_lvol)
            return None, error
        placed_nodes.append(peer_node)

    return new_lvol, None


def peer_usable_copies(peer, copy_ids):
    """The copies among *copy_ids* that exist on *peer*'s cluster and are not
    in deletion, as {copy_id: detached SnapShot}.

    The copies' records live in the peer's control plane, so one describe call
    asks about all of them. The returned records are never written here.
    """
    if not copy_ids:
        return {}
    answer = peer.describe(DescribeRequest(snapshot_ids=list(copy_ids)))
    usable = {}
    for state in answer.snapshots:
        if not state.exists:
            logger.warning(f"Copy {state.snapshot_id} is gone from peer cluster {peer.cluster_id}")
            continue
        if state.in_deletion:
            logger.warning(f"Copy {state.snapshot_id} on peer cluster {peer.cluster_id} is in deletion")
            continue
        copy_ = SnapShot()
        copy_.uuid = state.snapshot_id
        copy_.cluster_id = peer.cluster_id
        copy_.pool_uuid = state.pool_id
        copy_.size = state.size
        copy_.used_size = state.used_size
        copy_.created_at = state.created_at
        copy_.group_id = state.group_id
        copy_.group_seq = state.group_seq
        copy_.status = SnapShot.STATUS_ONLINE
        if state.lvol_id:
            copy_.lvol = LVol()
            copy_.lvol.uuid = state.lvol_id
        usable[state.snapshot_id] = copy_
    return usable


def _newest_peer_copy(peer, snaps):
    """The first of *snaps* (newest first) whose copy on *peer*'s cluster exists
    and is not in deletion, as a detached SnapShot of that copy; or None."""
    copies = peer_usable_copies(peer, [s.target_replicated_snap_uuid for s in snaps])
    for snap in snaps:
        copy_ = copies.get(snap.target_replicated_snap_uuid)
        if copy_ is not None:
            return copy_
        logger.warning(f"Fail-over candidate {snap.get_id()}: no usable copy on peer cluster "
                       f"{peer.cluster_id}; trying an older snapshot")
    return None


def _policy_peer(db_controller, lvol):
    """The peer client of *lvol*'s policy target when that target is on a peer
    control plane; None otherwise (no policy, or a target in this control plane)."""
    if not getattr(lvol, "replication_policy_id", ""):
        return None
    try:
        policy = db_controller.get_replication_policy_by_id(lvol.replication_policy_id)
        target = db_controller.get_replication_target_by_id(policy.target_id)
    except KeyError:
        return None
    return peer_for_target(target) if target.has_peer() else None


def last_replicated_target_snapshot(db_controller, lvol_id, cluster_id, generation=0,
                                     pin_snapshot_id=None, peer=None):
    """Return the target-cluster copy of the most recent FULLY replicated
    snapshot of *lvol_id*, or None.

    A fail-over point must be a snapshot whose data actually reached the target:

      * the replication task must be STATUS_DONE. A target snapshot record is
        created before/while the data is transferred, so
        ``target_replicated_snap_uuid`` being set proves only that the copy was
        allocated -- not that it holds any data. Selecting such a snapshot yields
        a clone that reads as zeros.
      * the target copy must not be in deletion. Retention deletes replicated
        snapshots, and cloning from one that is going away leaves the failed-over
        volume with an orphaned parent (again: reads as zeros).

    Candidates are walked newest-first so an incomplete or disappearing newest
    snapshot falls back to the last good one rather than failing the fail-over.

    With *peer* (the target is on another control plane), the copies are
    judged by the peer's answer instead of this database, and the result is a
    detached record of the peer's copy: good for reading, not for writing.
    """
    snaps = []
    for task in db_controller.get_job_tasks(cluster_id):
        if task.function_name != JobSchedule.FN_SNAPSHOT_REPLICATION:
            continue
        if task.status != JobSchedule.STATUS_DONE:
            continue
        try:
            snap = db_controller.get_snapshot_by_id(task.function_params["snapshot_id"])
        except KeyError:
            continue
        if snap.lvol.get_id() != lvol_id or not snap.target_replicated_snap_uuid:
            continue
        snaps.append(snap)

    snaps.sort(key=lambda x: x.created_at, reverse=True)
    # A pinned snapshot (consistency-group fail-over) is not a preference but
    # a requirement: the group resolved ONE generation for every member, and
    # falling back to a different snapshot here would silently split the
    # group across two cuts. Filter, never widen.
    if pin_snapshot_id:
        snaps = [s for s in snaps if s.get_id() == pin_snapshot_id]
    # generation 0 = newest replicated point-in-time (the default and the only
    # behaviour before tiered retention existed). A higher generation walks
    # BACK through the retained history, which is what a retention schedule is
    # for: recovering to a point before a logical corruption that a
    # minute-old copy would have replicated faithfully.
    if generation:
        if generation >= len(snaps):
            logger.error(
                f"Fail-over generation {generation} requested for {lvol_id} but only "
                f"{len(snaps)} replicated point(s)-in-time exist")
            return None
        snaps = snaps[generation:]
    if peer is not None:
        return _newest_peer_copy(peer, snaps)
    for snap in snaps:
        try:
            target_snap = db_controller.get_snapshot_by_id(snap.target_replicated_snap_uuid)
        except KeyError:
            logger.warning(
                f"Fail-over candidate {snap.get_id()}: target copy "
                f"{snap.target_replicated_snap_uuid} is gone; trying an older snapshot")
            continue
        if target_snap.status == SnapShot.STATUS_IN_DELETION:
            logger.warning(
                f"Fail-over candidate {snap.get_id()}: target copy "
                f"{target_snap.get_id()} is in deletion; trying an older snapshot")
            continue
        return target_snap
    return None


def latest_replicated_snapshot(lvol_id: str) -> SnapShot | None:
    """The newest fully replicated snapshot of *lvol_id*, on the secondary,
    as a cloneable object.

    Exposes the same selection ``replicate_lvol_on_target_cluster`` applies
    internally, without cloning: a test-failover drill (design §14) has to
    know the safe point BEFORE deciding whether to touch anything, and must
    never trigger a real fail-over just to find out what it is.

    Returns the target-cluster ``SnapShot``, or ``None`` when nothing has
    replicated yet. Raises ``KeyError`` when the volume itself does not
    exist.
    """
    db_controller = DBController()
    # The caller addresses the volume by the id its PV carries, which stays
    # the id the volume was created with across fail-overs while the data
    # lives on in the chain's active volume (the operator's TestFailover,
    # 2026-10-03: asked for 0aea4c3f, reaped the day before, and was told
    # "no replicated snapshot yet"). Follow the relationships to the active
    # volume first; a volume without any relationship is itself.
    from simplyblock_core.controllers import replication_policy_controller
    rel = replication_policy_controller.get_relationship(lvol_id)
    if rel and rel.get("active_lvol_id"):
        lvol_id = rel["active_lvol_id"]
    lvol = db_controller.get_lvol_by_id(lvol_id)
    node = db_controller.get_storage_node_by_id(lvol.node_id)
    # Split control planes: the copies are recorded on the peer's.
    return last_replicated_target_snapshot(db_controller, lvol_id, node.cluster_id,
                                           peer=_policy_peer(db_controller, lvol))


def _evict_stale_namespace(new_lvol, target_node, superseded=None):
    """Make room for the preserved identity on a RECOVERED fail-back target.

    ``superseded`` is the still-live original volume this fail-back replaces
    (from :func:`_superseded_original`, present since the pre-cutover retire
    was disabled). Its namespace carries the ORIGINAL record's uuid — not the
    clone's — so on a SHARED subsystem the own-uuid match below cannot see it
    and the clone's add_ns fails -32602 forever (2026-09-02: shared subsystem
    holding nsids 1-5, clone wanted nsid 1, occupant was the original).
    Matching on the superseded original's identity is safe on shared
    subsystems: it names exactly one namespace, never a sibling's.

    The cutover clone keeps the ORIGINAL volume's NQN and nsid so the client
    reconnects to the same identity. Failing back to a recovered source means
    that subsystem usually still exists there WITH the original volume's
    namespace at exactly that nsid -- and its data is outdated by definition
    (the other cluster served every write since the fail-over). add_ns then
    fails with -32602 for every retry, and the whole cutover dies on max
    retry: 2026-08-24, 5/5 fail-back cutovers, 40x "Failed to add bdev to
    subsystem". Evict a namespace occupying the clone's nsid unless it is
    already the clone's own bdev (idempotent re-run).

    The eviction must cover all HA peer nodes (secondary, tertiary) as well as
    the primary. add_lvol_on_node registers the new namespace on every peer, so
    any peer that still holds the old namespace at nsid also fails with -32602
    and blocks the entire cutover.
    """
    # Evict on the primary node AND every HA peer (secondary, tertiary).
    # add_lvol_on_node registers the new namespace on all peers, so any peer
    # that still holds the old namespace at this nsid also fails with -32602.
    peer_ids = [target_node.secondary_node_id, target_node.tertiary_node_id]
    db = DBController()
    nodes_to_evict = [target_node]
    for pid in peer_ids:
        if not pid:
            continue
        try:
            nodes_to_evict.append(db.get_storage_node_by_id(pid))
        except KeyError:
            # A peer id with no record holds no stale namespace to evict, and
            # this eviction is best-effort — it must not abort the fail-over.
            logger.warning("Stale-namespace eviction: peer node %s of %s not "
                           "found; skipping it", pid, target_node.get_id())
    for node in nodes_to_evict:
        try:
            rpc = node.rpc_client()
            # subsystem_get returns ONE subsystem dict (single_or_none), not a
            # list — indexing with [0] raised KeyError(0), the best-effort
            # except swallowed it, and the eviction silently never ran (run
            # 20260824_104449: same 40x add_ns -32602 with the fix "in place").
            subsystem = rpc.subsystem_get(new_lvol.nqn)
            if not subsystem:
                continue
            # Match on the volume's UUID — that is what identifies THIS volume's
            # own stale namespace. An nsid match is only safe when the subsystem
            # cannot hold anyone else's namespace.
            #
            # nsid is NOT identity on a SHARED (namespaced) subsystem: siblings
            # occupy the other slots, and new_lvol.ns_id here is still the SOURCE
            # cluster's number (the destination primary auto-assigns and only then
            # overwrites the record). Matching on it could evict a sibling's live,
            # already-failed-over namespace — taking a healthy volume's device
            # away from its client. Cross-cluster nsid equality is not required
            # anyway: the client looks its paths up through connect_lvol.
            namespaces = subsystem.get("namespaces") or []
            single_namespace_subsystem = len(namespaces) <= 1
            own_uuid = getattr(new_lvol, "uuid", None)
            own_nsid = getattr(new_lvol, "ns_id", None)
            # The superseded original's namespace is identified by ITS record
            # uuid (the ns uuid it was added with) or its bdev — SPDK reports
            # lvol namespaces' bdev_name as the raw lvol_uuid.
            superseded_ids = set()
            if superseded is not None:
                # ns_uuid first: a multi-cycle superseded original is itself an
                # earlier fail-back clone whose namespace advertises a borrowed
                # wire identity, not its record uuid.
                superseded_ids = {
                    v for v in (getattr(superseded, "ns_uuid", None),
                                getattr(superseded, "uuid", None),
                                getattr(superseded, "lvol_uuid", None),
                                getattr(superseded, "top_bdev", None))
                    if v}
            stale = [ns for ns in namespaces
                     if ((own_uuid is not None and ns.get("uuid") == own_uuid)
                         or ns.get("uuid") in superseded_ids
                         or ns.get("bdev_name") in superseded_ids
                         or (single_namespace_subsystem
                             and own_nsid is not None
                             and ns.get("nsid") == own_nsid))
                     and ns.get("bdev_name") != new_lvol.top_bdev]
            if not stale:
                continue
            for ns in stale:
                logger.info(
                    f"Fail-back cutover: evicting stale namespace nsid={ns.get('nsid')} "
                    f"(bdev {ns.get('bdev_name')}) from {new_lvol.nqn} on "
                    f"{node.get_id()} -- superseded by the failed-over data")
                rpc.nvmf_subsystem_remove_ns(new_lvol.nqn, ns.get("nsid"))
            # remove_ns ACKNOWLEDGES before it completes (the same async
            # false-success that dropped a shared subsystem in the PVC-expand
            # incident; its fix polls for confirmation, eb127eed). Without this
            # poll the follow-up add_ns raced the removal and lost on all 8
            # retries (run 20260824_110959: 40 evictions logged, 40 add_ns
            # -32602 right behind them).
            stale_ids = {ns.get("nsid") for ns in stale}
            deadline = time.time() + 20
            while time.time() < deadline:
                current = rpc.subsystem_get(new_lvol.nqn) or {}
                if not any(ns.get("nsid") in stale_ids
                           for ns in (current.get("namespaces") or [])):
                    break  # eviction confirmed on this node
                time.sleep(1)
            else:
                logger.error(
                    f"Stale namespace(s) {sorted(stale_ids)} on {new_lvol.nqn} did not "
                    f"disappear within 20s of removal on {node.get_id()}; the "
                    f"cutover's add_ns will fail and retry")
        except Exception as e:
            # Best effort: if the subsystem is not there, add_lvol_on_node creates
            # it; if the eviction genuinely failed, add_ns will say so loudly.
            logger.warning(f"Stale-namespace check on {node.get_id()} for "
                           f"{new_lvol.nqn} raised: {e}")


def _clone_from_last_replicated(db_controller, lvol_id, lvol, target_node, pool_uuid,
                                cluster_id, attempts=3, generation=0,
                                for_migration=False, pin_snapshot_id=None):
    """Pick the last fully replicated target snapshot and clone from it ATOMICALLY.

    Selecting and then cloning as two unsynchronised steps loses the data: the
    replication retention pass (_prune_internal_snapshots) deletes every
    replicated internal snapshot older than the newest, and
    snapshot_controller._delete_locked only spares a snapshot that ALREADY has a
    clone. In the window between "pick T_n" and "create the clone on T_n" there
    is no clone yet, so retention hard-deletes T_n and the fail-over volume ends
    up on a parent that no longer exists -- it reads as all zeros, with no
    filesystem, while every status field still says success.

    snapshot_controller.delete() takes object_mutation_lock(snapshot) precisely
    so a "concurrent clone-create of this same snapshot ... holds the same lock
    for its whole sequence"; the normal clone path honours that, this one did
    not. Hold the lock across the clone, re-validate under it, and fall back to
    an older snapshot if the chosen one disappeared before we got the lock.

    Returns (new_lvol, snapshot_used, error).
    """
    for _ in range(attempts):
        snapshot = last_replicated_target_snapshot(db_controller, lvol_id, cluster_id,
                                                    generation=generation,
                                                    pin_snapshot_id=pin_snapshot_id)
        if not snapshot:
            if pin_snapshot_id:
                return None, None, (
                    f"Pinned snapshot {pin_snapshot_id} is no longer a valid "
                    f"fail-over point (pruned or unreplicated)")
            return None, None, (
                f"No replicated snapshot on target for generation {generation}"
                if generation else "No replicated snapshot on target yet")

        with snapshot_controller.object_mutation_lock(snapshot.cluster_id, snapshot.uuid):
            # Re-read INSIDE the lock: retention may have removed or started
            # removing it between the selection above and acquiring the lock.
            try:
                snap = db_controller.get_snapshot_by_id(snapshot.get_id())
            except KeyError:
                logger.warning(
                    f"Replicated snapshot {snapshot.get_id()} vanished before the clone "
                    f"could take its lock; re-selecting")
                continue
            if snap.status == SnapShot.STATUS_IN_DELETION or getattr(snap, "deleted", False):
                logger.warning(
                    f"Replicated snapshot {snap.get_id()} entered deletion before the clone "
                    f"could take its lock; re-selecting")
                continue
            new_lvol, error = _create_target_lvol_clone(
                db_controller, lvol, target_node, pool_uuid, snap,
                for_migration=for_migration)
            return new_lvol, snap, error

    return None, None, "No stable replicated snapshot to clone from"


def resolve_replication_destination(db_controller, lvol, target_node, source_node):
    """Where a fail-over or cutover copy of *lvol* belongs: (cluster, pool uuid).

    The destination CLUSTER is the one hosting the node the volume replicates
    to. Reading it from source_cluster.snapshot_replication_target_cluster
    instead only ever worked in the forward direction: a policy never writes
    that field, and on a fail-back the volume's source cluster is the one that
    was the target, whose field points somewhere else entirely (or nowhere).

    The POOL comes from the replication target the volume's policy names, when
    that target is this destination; otherwise from the source cluster's
    configured pool if that config is about this destination; otherwise the
    destination's own first ACTIVE pool.
    """
    target_cluster = db_controller.get_cluster_by_id(target_node.cluster_id)

    requested = requested_destination_pool(db_controller, lvol, target_node.cluster_id)
    if requested:
        return target_cluster, requested

    policy = db_controller.get_replication_policy_for_lvol(lvol)
    if policy is not None:
        try:
            target = db_controller.get_replication_target_by_id(policy.target_id)
        except KeyError:
            target = None
        if (target is not None and target.target_pool_uuid
                and target.target_cluster_id == target_node.cluster_id):
            return target_cluster, target.target_pool_uuid

    source_cluster = db_controller.get_cluster_by_id(source_node.cluster_id)
    if (source_cluster.snapshot_replication_target_cluster == target_node.cluster_id
            and source_cluster.snapshot_replication_target_pool):
        return target_cluster, source_cluster.snapshot_replication_target_pool

    for pool in db_controller.get_pools(target_node.cluster_id):
        if pool.status == Pool.STATUS_ACTIVE:
            return target_cluster, pool.get_id()
    return target_cluster, ""


def _delete_demoted_predecessor(db_controller, lvol):
    """After a planned fail-back promote, delete the demoted predecessor.

    A fail-back clones the DR copy back onto the recovered cluster and promotes
    it; the volume it cloned FROM -- the previously-failed-over clone -- was
    cleanly DEMOTED first and is now superseded. This backend's secondary side
    keeps no persistent lvol of its own, so that predecessor must be removed,
    the same way replication_commit --delete-source retires a migrated source
    (confirmed live 2026-09-25: without this, cluster B's demoted clone lingered
    online after every M-04 fail-back).

    replication_demote_state is the whole discriminator. A planned hand-off
    (relocate / fail-back) demotes the source to DONE before the peer promotes,
    so the source is quiesced and safe to delete. An UNPLANNED fail-over never
    demotes -- its cluster is presumed down, and its record is still needed to
    address a later fail-back -- so demote_state stays empty and this is a
    no-op. Best-effort: a promote that already succeeded must never be undone by
    a cleanup failure.
    """
    if lvol.replication_demote_state != LVol.REPLICATION_DEMOTE_DONE:
        return
    try:
        delete_lvol(lvol)
        logger.info("Fail-back promote: deleted the demoted predecessor %s",
                    lvol.get_id())
    except Exception as e:
        logger.warning("Could not delete demoted predecessor %s after promote: %s",
                       lvol.get_id(), e)


def _resume_replication_after_failback(db_controller, lvol, new_lvol):
    """After a planned fail-back promote, resume replication from the new primary.

    A fail-back clones the DR copy back onto the recovered cluster and promotes
    it, but the clone is created bare -- do_replicate False, no policy -- so it
    serves IO while replicating nowhere, leaving it unprotected for the next DR
    event (confirmed live 2026-09-25: cluster A's post-fail-back primary had
    empty Policy / Replicated On). Re-attach the new primary's own cluster
    policy so replication resumes toward the peer, exactly as M-01's protect
    first established it.

    Gated on replication_demote_state == DONE, the same discriminator as
    _delete_demoted_predecessor: this fires only for the settling fail-back /
    relocate. An UNPLANNED fail-over's source was never demoted -- its cluster
    is down, there is nothing to replicate to yet, and attaching a policy then
    collided with the subsequent fail-back (reverted 2026-09-24). Best-effort:
    a promote that already succeeded must never be undone by a failure to
    resume replication. Attaches only when the cluster has exactly one active
    policy, rather than guess among several.
    """
    if lvol.replication_demote_state != LVol.REPLICATION_DEMOTE_DONE:
        return
    try:
        from simplyblock_core.controllers import replication_policy_controller
        from simplyblock_core.models.replication import ReplicationPolicy
        node = db_controller.get_storage_node_by_id(new_lvol.node_id)
        active = [p for p in db_controller.get_replication_policies(node.cluster_id)
                  if p.status == ReplicationPolicy.STATUS_ACTIVE]
        if len(active) != 1:
            logger.info("Fail-back promote: %d active policies for cluster %s; leaving "
                        "new primary %s unreplicated rather than guess",
                        len(active), node.cluster_id, new_lvol.get_id())
            return
        replication_policy_controller.attach_policy(new_lvol.get_id(), active[0].get_id())
        logger.info("Fail-back promote: re-attached policy %s to new primary %s; "
                    "replication resumed", active[0].get_id(), new_lvol.get_id())
    except Exception as e:
        logger.warning("Could not resume replication after fail-back for %s: %s",
                       new_lvol.get_id(), e)


def _retire_source_data_path(db_controller, lvol):
    """Fence and unpublish the SOURCE volume's data path after a fail-over.

    The source is only ASSUMED dead. When it is in fact alive (administrative
    or test fail-over), leaving its path published breaks everything
    downstream: the client keeps writing to the superseded original (all of
    it discarded at fail-back), and a namespaced volume's restage re-attaches
    to the ORIGINAL device — the shared subsystem's controllers survive the
    unstage, the stale device matches the same model/nsid glob, and the DR
    clone's namespace is rejected against the original-identity head ("IDs
    don't match for shared namespace N") — so pods never actually reach the
    DR cluster (run 2026-09-03 ~09:00: all three namespaced pods remounted
    on the originals after fail-over; fail-back's eviction then shut down
    all three filesystems mid-IO).

    Best-effort: an unreachable source (a genuine DR event) changes nothing
    here, and a source that recovers later comes back without the namespace
    registered — fenced by absence. The DB record stays (it is the fail-back
    delta base); its from_source=False marks it retired so the lvol monitor
    and the non-leader repair do not register the namespace back.
    """
    try:
        if not suspend_lvol(lvol.get_id()):
            logger.warning("Fail-over: could not fence the source listeners "
                           "of %s", lvol.get_id())
    except Exception as e:                                   # noqa: BLE001
        logger.warning("Fail-over: fencing the source of %s failed: %s",
                       lvol.get_id(), e)

    for node_id in (lvol.nodes or [lvol.node_id]):
        if not node_id:
            continue
        try:
            snode = db_controller.get_storage_node_by_id(node_id)
        except KeyError:
            continue
        if snode.status != StorageNode.STATUS_ONLINE:
            continue
        try:
            if not _remove_lvol_subsys_from_node(
                    lvol, snode.rpc_client(timeout=5, retry=1)):
                logger.warning("Fail-over: source namespace of %s not removed "
                               "on %s", lvol.get_id(), node_id)
        except Exception as e:                               # noqa: BLE001
            logger.warning("Fail-over: removing the source namespace of %s "
                           "on %s failed: %s", lvol.get_id(), node_id, e)


def _connection_strings_after_failover(new_lvol) -> list:
    """The connect entries of the volume a fail-over just created, serialized,
    or an empty list when they cannot be built: the volume exists by now, so
    a failed build is logged and the fail-over still answers. A subsystem
    move holding the subsystem is one such failure; the client connects
    after it."""
    try:
        conn, conn_err = connect_lvol(new_lvol.get_id())
    except SubsystemMoveInProgressError as e:
        conn, conn_err = False, str(e)
    if conn_err:
        logger.warning(f"Fail-over lvol created but connection-string build failed: {conn_err}")
        return []
    return [c.model_dump(by_alias=True) for c in conn]


def _record_origin_hand_off(db_controller, copy, template, clone, cluster_id):
    """On a fail-back home across control planes, record that the volume the
    lineage started from handed off to *clone*.

    A PersistentVolume keeps the handle of its first volume. After a relocate
    to a peer control plane and back, the relationship naming that volume is
    in the peer's records only; this control plane knows the clone came from
    the peer's volume (*template*), not from the volume of the handle, which it
    deleted when the data moved away. The CSI driver's chain walk then asked
    this cluster about the handle's volume and got "not found", so the volume
    was never mapped (realbed 20261203-0603-ebs-splitdr, F3). The copy carries
    the origin (``source_origin``); the relationship origin -> clone makes the
    handle resolve here, in one hop, as one database does after a round trip.

    Written before the clone's own relationship (template -> clone), so that
    one stays the clone's newest: a later fail-back of the clone goes to the
    peer it came from, not to this cluster. Only when the origin was on this
    cluster, the one asked about its handle; idempotent."""
    origin = getattr(copy, "source_origin", None) or {}
    origin_id = origin.get("lvol_id", "")
    if (not origin_id or origin_id == template.get_id()
            or origin.get("cluster_id") != cluster_id):
        return
    for rep in db_controller.get_lvol_replication_objects():
        if (rep.source_lvol is not None and rep.target_lvol is not None
                and rep.source_lvol.get_id() == origin_id
                and rep.target_lvol.get_id() == clone.get_id()):
            return
    record = LVol()
    record.uuid = origin_id
    record.lvol_name = origin.get("lvol_name", "")
    record.pool_uuid = origin.get("pool_id", "")
    record.node_id = origin.get("node_id", "")
    record.group_id = origin.get("group_id", "")
    rep = LVolReplication()
    rep.uuid = str(uuid.uuid4())
    # Older than the clone's own relationship, which is written right after:
    # records are ordered by create_dt, and two reads of the clock can agree.
    rep.create_dt = str(datetime.now() - timedelta(microseconds=1))
    rep.source_lvol = record
    rep.target_lvol = clone
    rep.source_cluster_id = cluster_id
    rep.target_cluster_id = cluster_id
    rep.mode = "failover"
    rep.state = LVolReplication.STATE_FAILED_OVER
    rep.direction = LVolReplication.DIRECTION_TO_TARGET
    rep.target_nqn = clone.nqn
    rep.target_ns_id = clone.ns_id
    rep.write_to_db(db_controller.kv_store)
    logger.info("Fail-back of %s: its origin %s on this cluster now resolves to %s",
                template.get_id(), origin_id, clone.get_id())


def failover_from_replicated_copy(template, copy, source_cluster_id):
    """Fail one consistency-group member over from a replicated copy on the peer,
    when the member's source record is gone.

    A relocate demotes the source and then deletes the demoted source volume (it
    must: a relocate back clones the volume home and would collide with it), so
    a promote on the peer can find no source record to drive
    replicate_lvol_on_target_cluster. What survives is the group's replicated
    generation: the copy on the peer, and -- unless it too was deleted -- the
    source snapshot, whose embedded record of the volume is the *template*: the
    clone keeps the volume's identity (name, size, NQN, namespace UUID) exactly
    as a fail-over from the live source would.

    Records the fail-over relationship (template -> clone), so a PV that still
    names the source handle resolves to the clone, and rejoins the clone to its
    group on the peer, so a relocate back finds the group there.

    Returns the same dict as replicate_lvol_on_target_cluster, or
    ``(False, error)``.
    """
    db_controller = DBController()
    landing = getattr(copy, "lvol", None)
    if landing is None or not landing.node_id:
        return False, f"Replicated copy {copy.get_id()} names no volume on the peer"
    try:
        target_node = db_controller.get_storage_node_by_id(landing.node_id)
    except KeyError:
        return False, f"Node {landing.node_id} of replicated copy {copy.get_id()} not found"
    if target_node.status != StorageNode.STATUS_ONLINE:
        return False, f"Node {target_node.get_id()} holding replicated copy {copy.get_id()} is not online"

    with snapshot_controller.object_mutation_lock(copy.cluster_id, copy.uuid):
        try:
            snap = db_controller.get_snapshot_by_id(copy.get_id())
        except KeyError:
            return False, f"Replicated copy {copy.get_id()} vanished before the clone"
        if snap.status == SnapShot.STATUS_IN_DELETION or getattr(snap, "deleted", False):
            return False, f"Replicated copy {copy.get_id()} is being deleted"
        new_lvol, error = _create_target_lvol_clone(
            db_controller, template, target_node, landing.pool_uuid, snap)
    if error:
        logger.error("Fail-over clone of %s from copy %s failed: %s",
                     template.get_id(), copy.get_id(), error)
        return False, error

    new_lvol.status = LVol.STATUS_ONLINE
    _persist_clone_reclaiming_ghost_unique(db_controller, new_lvol)

    _record_origin_hand_off(db_controller, copy, template, new_lvol, target_node.cluster_id)
    lvol_replication = LVolReplication()
    lvol_replication.uuid = str(uuid.uuid4())
    lvol_replication.create_dt = str(datetime.now())
    lvol_replication.source_lvol = template
    lvol_replication.target_lvol = new_lvol
    lvol_replication.source_cluster_id = source_cluster_id
    lvol_replication.target_cluster_id = target_node.cluster_id
    lvol_replication.mode = getattr(template, "replication_mode", "") or "failover"
    lvol_replication.state = LVolReplication.STATE_FAILED_OVER
    lvol_replication.direction = LVolReplication.DIRECTION_TO_TARGET
    lvol_replication.target_nqn = new_lvol.nqn
    lvol_replication.target_ns_id = new_lvol.ns_id
    lvol_replication.write_to_db(db_controller.kv_store)

    if getattr(template, "group_id", ""):
        try:
            from simplyblock_core.controllers import consistency_group_controller
            consistency_group_controller.reconstitute_group_after_handoff(
                template, new_lvol, target_node.cluster_id,
                group_name=(getattr(copy, "source_group", None) or {}).get("group_name", ""))
        except Exception as e:                               # noqa: BLE001
            logger.warning("Group reconstitution after fail-over of %s failed: %s",
                           template.get_id(), e)

    connection_strings = _connection_strings_after_failover(new_lvol)
    logger.info("Failed %s over from replicated copy %s to %s on cluster %s",
                template.get_id(), copy.get_id(), new_lvol.get_id(), target_node.cluster_id)
    return {
        "lvol_id": new_lvol.uuid,
        "nqn": new_lvol.nqn,
        "ns_id": new_lvol.ns_id,
        "connection_strings": connection_strings,
        "warnings": [],
    }


def replicate_lvol_on_target_cluster(lvol_id, generation=0, pin_snapshot_id=None):
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError as e:
        logger.error(e)
        return False

    if not lvol.replication_node_id:
        logger.error(f"LVol: {lvol_id} replication node id not found")
        return False

    target_node = db_controller.get_storage_node_by_id(lvol.replication_node_id)
    if not target_node:
        logger.error(f"Node not found: {lvol.replication_node_id}")
        return False

    if target_node.status != StorageNode.STATUS_ONLINE:
        logger.error(f"Node is not online!: {target_node}, status: {target_node.status}")
        return False

    source_node = db_controller.get_storage_node_by_id(lvol.node_id)
    target_cluster, target_pool_uuid = resolve_replication_destination(
        db_controller, lvol, target_node, source_node)

    # Match the preserved identity in FULL: nqn AND nsid. A namespaced volume
    # SHARES its subsystem with up to max-namespace-per-subsys siblings, so an
    # nqn-only test made this idempotency guard fire for every namespace after
    # the first: namespace 1's fail-over copy already carried the nqn, so
    # namespaces 2..N returned ITS id and were never failed over at all —
    # silent loss of 9 of 10 volumes in a DR event, reported as success
    # (soak case 7, run 20260824_174611).
    # Which of the target cluster's volumes is THIS volume's copy? Every
    # sibling of a shared subsystem matches on NQN, and the nsid is no longer
    # a reliable discriminator either: a fail-over claims a target-LOCAL nsid
    # (see _claim_target_nsid), so the copy's number need not equal the
    # source's. Ask the replication record, which links source to target
    # explicitly, and fall back to nqn+nsid only when no record exists yet.
    own_copies = {
        rep.target_lvol.get_id()
        for rep in db_controller.get_lvol_replication_objects()
        if rep.source_lvol and getattr(rep, "target_lvol", None)
        and rep.source_lvol.get_id() == lvol.get_id()
    }
    existing_clone = None
    for lv in db_controller.get_lvols(target_cluster.get_id()):
        if lv.nqn != lvol.nqn:
            continue
        if own_copies:
            if lv.get_id() not in own_copies:
                continue                       # a sibling's copy, not ours
        elif lv.ns_id != lvol.ns_id:
            continue                           # no record: nsid is all we have
        existing_clone = lv
        break

    _snapshot = None
    if existing_clone is not None:
        logger.info(f"LVol with same nqn already exists on target cluster: {existing_clone.get_id()}")
        # If the fail-over RELATIONSHIP is already recorded, the fail-over on this
        # clone is complete: the driver's resolveToLocalReplica can walk it and the
        # mount resolves to this copy. Just make sure it is grouped (idempotent)
        # and return.
        already_failed_over = any(
            rep.source_lvol and getattr(rep, "target_lvol", None)
            and rep.source_lvol.get_id() == lvol.get_id()
            and rep.target_lvol.get_id() == existing_clone.get_id()
            and rep.state in (LVolReplication.STATE_FAILED_OVER,
                              LVolReplication.STATE_CUTOVER_DONE)
            for rep in db_controller.get_lvol_replication_objects())
        if already_failed_over:
            if getattr(lvol, "group_id", ""):
                try:
                    from simplyblock_core.controllers import (
                        consistency_group_controller,
                    )
                    consistency_group_controller.reconstitute_group_after_handoff(
                        lvol, existing_clone, target_cluster.get_id())
                except Exception as e:
                    logger.warning("Group reconstitution of existing clone %s failed: %s",
                                   existing_clone.get_id(), e)
            return existing_clone.get_id()
        # The clone exists but NO fail-over relationship is recorded for it -- it
        # is a pre-materialized target copy (a running group's members are cloned
        # to the target before the disaster) or an earlier attempt returned before
        # writing the relationship. Returning it bare leaves nothing for
        # resolveToLocalReplica to walk, so the mount falls back to the (now-down)
        # source and fails with "connection refused" (live 2026-09-27: this is why
        # a group fail-over's clone would not mount while a standalone one did --
        # the standalone path always cloned fresh through the completion below).
        # Complete the fail-over on the existing clone -- write the relationship
        # and connection paths, the same completion the fresh-clone path runs --
        # instead of returning a hollow copy.
        logger.info("Completing the fail-over on the pre-existing clone %s "
                    "(no relationship recorded yet)", existing_clone.get_id())
        new_lvol = existing_clone
    else:
        new_lvol, _snapshot, error = _clone_from_last_replicated(
            db_controller, lvol_id, lvol, target_node,
            target_pool_uuid, source_node.cluster_id, generation=generation,
            pin_snapshot_id=pin_snapshot_id)
        if error:
            # Log only the lvol id (a UUID); the error string is returned to the
            # caller and logged there, so it never has to be clear-text-logged here.
            logger.error("Fail-over clone failed for lvol %s", lvol_id)
            return False, error

    new_lvol.status = LVol.STATUS_ONLINE
    _persist_clone_reclaiming_ghost_unique(db_controller, new_lvol)

    # Stop replicating FROM the source we just failed away from, BEFORE the
    # relationship is recorded.
    #
    # Fail-over left do_replicate=True and the pending FN_SNAPSHOT_REPLICATION
    # tasks queued. The source cluster is only assumed dead: it auto-recovers
    # (SPDK containers restart within minutes), those tasks then finish, and each
    # completion runs snapshot_replication._prune_internal_snapshots for the
    # source volume. Retention keeps only the newest replicated internal snapshot
    # and deletes the TARGET copies of the older ones — including the snapshot
    # this fail-over volume was just cloned from. That delete goes to SPDK as
    # bdev_lvol_delete(sync=False), which frees the blocks immediately, so the
    # failed-over volume starts reading zeros ~90s after a successful fail-over:
    # no filesystem, md5 mismatch, while every status field still says online
    # (labs 2026-08-10 / 2026-08-11, validated in the spdk_proxy RPC logs).
    #
    # A failed-over volume no longer lives on the source, so there is nothing
    # left to replicate from it; any further source delta is by definition past
    # the RPO the fail-over accepted.
    replication_stop(lvol_id, from_policy=True)

    lvol = db_controller.get_lvol_by_id(lvol_id)
    lvol.from_source = False
    lvol.write_to_db()

    lvol_replication = LVolReplication()
    lvol_replication.uuid = str(uuid.uuid4())
    lvol_replication.create_dt = str(datetime.now())
    lvol_replication.source_lvol = lvol
    lvol_replication.target_lvol = new_lvol
    lvol_replication.source_cluster_id = source_node.cluster_id
    lvol_replication.target_cluster_id = target_cluster.get_id()
    lvol_replication.mode = lvol.replication_mode
    lvol_replication.state = LVolReplication.STATE_FAILED_OVER
    lvol_replication.direction = LVolReplication.DIRECTION_TO_TARGET
    lvol_replication.target_nqn = new_lvol.nqn
    lvol_replication.target_ns_id = new_lvol.ns_id
    lvol_replication.write_to_db(db_controller.kv_store)

    lvol_events.lvol_replicated(lvol, new_lvol)

    # Re-form the consistency group on the target so the failed-over members
    # stay a crash-consistent group there (needed for group snapshots on the new
    # primary and an atomic fail-back). The clones are co-located on one target
    # node/LVS (all members share replication_node_id), so the group's single-LVS
    # pin is satisfied. Best-effort: never undo the promote that already
    # succeeded. Keyed by group name, so a later fail-back returns to the same
    # group.
    if getattr(lvol, "group_id", ""):
        try:
            from simplyblock_core.controllers import consistency_group_controller
            consistency_group_controller.reconstitute_group_after_handoff(
                lvol, new_lvol, target_cluster.get_id())
        except Exception as e:
            logger.warning("Group reconstitution after fail-over of %s failed: %s",
                           lvol_id, e)

    # The relationship is durable and the DR copy is online: retire the
    # source's data path NOW (fence + namespace removal, best-effort) so a
    # still-alive source cannot keep serving superseded data. See
    # _retire_source_data_path for the failure chain this closes.
    _retire_source_data_path(db_controller, lvol)

    # Provide the new connection paths (primary/secondary/tertiary) — identical
    # NQN, different IP/port — so the client can fail over to the target cluster.
    connection_strings = _connection_strings_after_failover(new_lvol)

    # Requirement 4 (consistency groups): a generation older than the current
    # membership must SAY so — which current members the chosen point-in-time
    # does not contain (late joiners), and which contained volumes are no
    # longer members. Logged AND returned, so CLI and API callers surface it.
    warnings = []
    if _snapshot is not None:
        try:
            from simplyblock_core.controllers import consistency_group_controller
            # The clone was made from the TARGET copy; group provenance lives
            # on the SOURCE snapshot record it replicated from. Both carry it,
            # so read whichever the selector handed us.
            warnings = consistency_group_controller.warnings_for_snapshot(
                lvol, _snapshot)
        except Exception as e:
            logger.warning("Group-membership warning computation failed: %s", e)
        for w in warnings:
            logger.warning("Fail-over of %s: %s", lvol_id, w)

    # Planned hand-off only (fail-back / relocate): the source we just cloned
    # away from was cleanly demoted and is now superseded, so retire it, then
    # resume replication from the new primary back toward the peer so it is
    # protected again. Both last, after every read of `lvol` above, both
    # best-effort so they can never undo the promote that already succeeded, and
    # both gated on the demote state so an unplanned fail-over's still-down
    # source is neither deleted nor used as a replication target.
    _delete_demoted_predecessor(db_controller, lvol)
    _resume_replication_after_failback(db_controller, lvol, new_lvol)

    return {
        "lvol_id": new_lvol.uuid,
        "nqn": new_lvol.nqn,
        "ns_id": new_lvol.ns_id,
        "connection_strings": connection_strings,
        "warnings": warnings,
    }


def _resolve_target_map_id(target_node, lvol_bdev):
    """Look up the map_id of *lvol_bdev* on *target_node*'s lvstore."""
    composite = f"{target_node.lvstore}/{lvol_bdev}"
    lvols_list = target_node.rpc_client().bdev_lvol_get_lvols(target_node.lvstore) or []
    for entry in lvols_list:
        entry_name = entry.get('name', '') or entry.get('lvol_name', '')
        if entry_name in (lvol_bdev, composite):
            return entry.get('map_id')
    return None


def replication_commit(lvol_id, delete_source=False, plan_id="", require_baseline=False):
    """Planned cutover for migration mode (and the final step of fail-back).

    Enqueues the FN_REPLICATION_FINAL task, which performs an iterative
    delta-shrink before the freeze: snapshot -> wait until replicated+converted
    on the target -> snapshot again (the delta now covers only the wait
    window) -> wait again -> IMMEDIATELY build the target clone on the last
    replicated snapshot and run the final step. Two shrink rounds bound the
    freeze-window residual to seconds of writes, and — unlike the previous
    single fire-and-forget pre-snapshot — guarantee the cutover base actually
    REACHED the target: the old flow selected a base 1-2 intervals old and
    froze without waiting, silently losing the writes in between.

    The first shrink snapshot is taken here so the pipeline starts immediately;
    the runner owns the rest. Returns a dict describing the queued cutover, or
    (False, error).

    ``plan_id`` ties the task to a migration plan; ``require_baseline`` keeps
    the endgame from starting before the volume's initial copy has replicated
    (a plan queues every commit up front -- docs/online-migration.md).
    """
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError as e:
        logger.error(e)
        return False

    reject_async_replication_on_sync(db_controller, lvol, "Replication commit")
    source_node = db_controller.get_storage_node_by_id(lvol.node_id)

    # A caller that cannot tell whether its commit arrived sends it again, and
    # may send it to another API replica. The lookup and the enqueue happen
    # under the volume's lock, so two commits cannot both find nothing and
    # both enqueue; a repeat names the cutover already queued, running, or
    # done rather than queuing a second one, which would build a second clone.
    try:
        with DbLock(f"replication_commit/{lvol_id}", timeout=constants.REPL_COMMIT_LOCK_WAIT_TIMEOUT_SEC):
            return _commit_locked(db_controller, lvol, lvol_id, source_node, delete_source,
                                  plan_id, require_baseline)
    except DbLockBusyError:
        existing = tasks_controller.get_replication_final_task(source_node.cluster_id, lvol_id)
        if existing:
            return {"cutover_task_queued": False, "conflict": True, "task_id": existing}
        return False, "another commit of this volume is being queued"


def _commit_locked(db_controller, lvol, lvol_id, source_node, delete_source,
                   plan_id="", require_baseline=False):
    """replication_commit's lookup and enqueue, under the volume's lock."""
    existing = tasks_controller.get_replication_final_task(source_node.cluster_id, lvol_id)
    if existing:
        return {"cutover_task_queued": False, "conflict": True, "task_id": existing}

    if not lvol.replication_node_id:
        logger.error(f"LVol: {lvol_id} replication node id not found")
        return False

    target_node = db_controller.get_storage_node_by_id(lvol.replication_node_id)
    if target_node.status != StorageNode.STATUS_ONLINE:
        logger.error(f"Target node is not online: {lvol.replication_node_id}")
        return False

    # NO snapshot here. The iterative snapshots ARE the endgame, and the
    # endgame does not start until ordinary replication has the target within
    # REPL_CUTOVER_ENDGAME_LAG_SEC. Taking one at commit time meant every
    # volume held an ageing snapshot while it waited its turn, and the "round"
    # that followed measured that wait rather than the transfer (run
    # 20260828_124859: round 1 growing 341s -> 2584s across five volumes, while
    # the one that never waited finished in 12.4s). The runner takes the first
    # one when it enters the endgame, so its delta covers only the residual.

    task = tasks_controller.add_replication_final_task(
        source_node.cluster_id, source_node.get_id(),
        {
            "lvol_id": lvol_id,
            "src_node_id": source_node.get_id(),
            "tgt_node_id": target_node.get_id(),
            "operation": "replicate",
            "final_state": LVolReplication.STATE_CUTOVER_DONE,
            # The runner takes the first iterative snapshot when it enters the
            # endgame and stamps shrink_started_at then; a round measured
            # without that stamp reads as 0.00s and "converges" instantly,
            # which is how the freeze stayed at 9-55s with the convergence loop
            # deployed (run 20260827_172734).
            "shrink_round": 0,
            "shrink_deadline": int(time.time()) + constants.REPL_CUTOVER_SHRINK_TIMEOUT_SEC,
            # Migration semantics on request: retire the source volume once
            # the cutover state is durable (see _finalize in the final runner).
            "delete_source": bool(delete_source),
            "plan_id": plan_id,
            "require_baseline": bool(require_baseline),
        })
    if not task:
        # The enqueue refuses a cutover already queued, which a writer that
        # took no lock may have queued since the lookup.
        existing = tasks_controller.get_replication_final_task(source_node.cluster_id, lvol_id)
        if existing:
            return {"cutover_task_queued": False, "conflict": True, "task_id": existing}
        logger.error("Failed to enqueue replication-final task")
        return False, "Failed to enqueue cutover task"

    return {"cutover_task_queued": True, "task_id": task}


def replication_failback(lvol_id, source_cluster_id=None, pool_uuid=None):
    """Configure fail-back of a failed-over volume back to a source cluster.

    The actual cutover is then performed with replication_commit — fail-back and
    the migration final step are the same operation. Two cases:

      * Recovered source — ``source_cluster_id`` omitted or equal to the original
        source cluster. Replication is pointed at the ORIGINAL source node so the
        backlog match links the snapshots already present there (by data_uuid):
        only the DELTA by which the target advanced is replicated.

      * Fresh source — a different ``source_cluster_id`` is given. A node is
        selected in that cluster and the full dataset is replicated.
    """
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError as e:
        logger.error(e)
        return False

    # Locate the fail-over relationship for this (target-resident) volume.
    rep = None
    for r in reversed(db_controller.get_lvol_replication_objects()):
        if r.target_lvol and r.target_lvol.get_id() == lvol_id:
            rep = r
            break

    # The caller's "source cluster" is the cluster to fail back TO. The volume's
    # own cluster can never be that: taken at face value it configured
    # replication to itself (#34: the CSI driver's group resync passed the
    # class's sourceClusterID through, and on the resyncing site that names the
    # peer -- the cluster the live clone sits on). Read it for what the volume
    # is: a failed-over clone (the target of a relationship) recovers to that
    # relationship's source; a demoted primary with no such relationship -- a
    # plain relocate's resync, where the data is still here and the peer is
    # about to be promoted -- replicates to its policy's target, as the plain
    # path always has. Refusing the latter stalled every relocate (run
    # 20261019-1541-ebs). Only a volume with neither is refused.
    if source_cluster_id and source_cluster_id == _own_cluster_id(db_controller, lvol):
        if rep is not None:
            logger.warning("Fail-back of %s names its own cluster %s as the cluster to recover "
                           "to; recovering to the relationship's source cluster %s instead",
                           lvol_id, source_cluster_id, rep.source_cluster_id)
            source_cluster_id = None
        else:
            peer_cluster_id = _policy_target_cluster(db_controller, lvol)
            if not peer_cluster_id or peer_cluster_id == source_cluster_id:
                logger.error("Fail-back of %s refused: source_cluster_id %s is the volume's "
                             "own cluster, it has no fail-over relationship to recover to "
                             "and no policy target to replicate to", lvol_id, source_cluster_id)
                return False, "source_cluster_id names the volume's own cluster"
            logger.warning("Fail-back of %s names its own cluster %s as the cluster to recover "
                           "to; it is a demoted primary, replicating to its policy's target "
                           "cluster %s instead", lvol_id, source_cluster_id, peer_cluster_id)
            source_cluster_id = peer_cluster_id

    if rep is not None and (not source_cluster_id or source_cluster_id == rep.source_cluster_id):
        orig_node_id = rep.source_lvol.node_id
        peer = _peer_of_cluster(db_controller, rep.source_cluster_id)
        if peer is not None:
            return _failback_to_peer(db_controller, lvol, rep, peer, orig_node_id)
        try:
            orig_node = db_controller.get_storage_node_by_id(orig_node_id)
        except KeyError:
            orig_node = None
        if orig_node is None or orig_node.status != StorageNode.STATUS_ONLINE:
            logger.error(f"Original source node {orig_node_id} not available for delta fail-back")
            return False, "Original source node not available"
        # Pre-set the replication node to the original source node so the backlog
        # match in replication_start links the pre-existing snapshots (delta only).
        lvol.replication_node_id = orig_node_id
        lvol.write_to_db()
        return replication_start(
            lvol_id, replication_cluster_id=rep.source_cluster_id, mode="migration",
            from_policy=True)

    # Fresh source cluster: full replication to a freshly selected node.
    if not source_cluster_id:
        logger.error("source_cluster_id required for fail-back to a fresh cluster")
        return False, "source_cluster_id required"
    return replication_start(
        lvol_id, replication_cluster_id=source_cluster_id, mode="migration",
        from_policy=True)


def _failback_to_peer(db_controller, lvol, rep, peer, orig_node_id):
    """replication_failback when the original source cluster is on a peer
    control plane. Its node is in the peer's records, not in this control
    plane's: looked up here, it was never found and every fail-back was
    refused (bed run 20261202-1421-ebs-splitdr, step F3: a relocate back
    stuck at WaitOnUserToCleanUp). So the peer places the volume, preferring
    the original node, which it keeps when that node is online.

    Only a node that holds the volume's chain is accepted: the original node,
    or another member with the chain (rule "chain"). A node picked by
    capacity holds nothing to link, so the whole dataset would be shipped and
    the copies collide with the originals there; the in-process path refuses
    that too, with the same message.
    """
    lvol_id = lvol.get_id()
    try:
        answer = _ask_peer_to_place(db_controller, lvol, peer, orig_node_id)
    except PeerUnreachableError as e:
        logger.error("Fail-back of %s: the original source cluster %s does not answer: %s",
                     lvol_id, rep.source_cluster_id, e)
        return False, "Original source cluster does not answer"
    except PeerError as e:
        logger.error("Fail-back of %s: the original source cluster %s cannot place it: %s",
                     lvol_id, rep.source_cluster_id, e)
        return False, "Original source node not available"
    if answer.rule == "capacity":
        logger.error("Fail-back of %s: neither the original source node %s nor another node "
                     "of cluster %s holds its chain", lvol_id, orig_node_id, rep.source_cluster_id)
        return False, "Original source node not available"
    lvol.replication_node_id = answer.node_id
    lvol.write_to_db()
    return replication_start(
        lvol_id, replication_cluster_id=rep.source_cluster_id, mode="migration",
        from_policy=True)


def list_replication_tasks(lvol_id):
    db_controller = DBController()
    lvol = db_controller.get_lvol_by_id(lvol_id)
    node = db_controller.get_storage_node_by_id(lvol.node_id)
    tasks = []
    for task in db_controller.get_job_tasks(node.cluster_id):
        if task.function_name == JobSchedule.FN_SNAPSHOT_REPLICATION:
            try:
                snap = db_controller.get_snapshot_by_id(task.function_params["snapshot_id"])
            except KeyError:
                continue
            if snap.lvol.get_id() != lvol_id:
                continue
            tasks.append(task)

    return tasks


def _set_lvol_paths_ana(lvol, primary_state, peer_state, verb):
    """Set the ANA state of *lvol*'s listeners on EVERY member of its lvstore:
    the primary to *primary_state*, the secondary AND the tertiary to
    *peer_state*. A member that is offline is skipped (its SPDK serves no
    listener); one that may still serve (online, down, suspended) is not.

    Covering only the primary and the secondary left the tertiary's path of an
    FTT2 lvstore usable: on bed bf10 (2026-11-02) every replication cutover
    exposed the target clone, hid two of its three paths, and the host wrote
    through the third -- the tertiary -- while the final delta was still in
    transfer."""
    db_controller = DBController()
    logger.info("%s LVol subsystem: %s", verb, lvol.get_id())
    snode = db_controller.get_storage_node_by_id(lvol.node_id)
    members = [(snode, primary_state)]
    for peer_id in (snode.secondary_node_id, snode.tertiary_node_id):
        if not peer_id:
            continue
        try:
            peer = db_controller.get_storage_node_by_id(peer_id)
        except KeyError:
            continue
        if peer.status in [StorageNode.STATUS_ONLINE, StorageNode.STATUS_DOWN,
                           StorageNode.STATUS_SUSPENDED]:
            members.append((peer, peer_state))
    for node, state in members:
        for iface in node.data_nics:
            if not (iface.ip4_address and lvol.fabric == iface.trtype.lower()):
                continue
            logger.info("%s listener for %s on %s (%s): %s", verb, lvol.nqn,
                        iface.ip4_address, node.get_id(), state)
            if state == "inaccessible":
                ret = node.rpc_client().nvmf_subsystem_listener_set_ana_state(
                    lvol.nqn, iface.listen_address, lvol.subsys_port, ana="inaccessible",
                    anagrpid=lvol.ns_id)
            else:
                ret = node.rpc_client().nvmf_subsystem_listener_set_ana_state(
                    lvol.nqn, iface.listen_address, lvol.subsys_port,
                    is_optimized=(state == "optimized"), anagrpid=lvol.ns_id)
            if not ret:
                logger.error(f"Failed to set subsystem listener state for {lvol.nqn} on {iface.ip4_address}")
                return False
    return True


def suspend_lvol(lvol_id):
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError as e:
        logger.error(e)
        return False
    snode = db_controller.get_storage_node_by_id(lvol.node_id)
    reject_on_sync_replication(db_controller.get_cluster_by_id(snode.cluster_id), "Volume suspend")
    return _set_lvol_paths_ana(lvol, "inaccessible", "inaccessible", "suspending")


def resume_lvol(lvol_id):
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError as e:
        logger.error(e)
        return False
    snode = db_controller.get_storage_node_by_id(lvol.node_id)
    reject_on_sync_replication(db_controller.get_cluster_by_id(snode.cluster_id), "Volume resume")
    return _set_lvol_paths_ana(lvol, "optimized", "non_optimized", "resuming")


def replicate_lvol_on_source_cluster(lvol_id, cluster_id=None, pool_uuid=None):
    db_controller = DBController()
    lvol = None
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError:
        logger.warning(f"LVol not found: {lvol_id}, looking in lvol replications")
        # look for it in lvol replication
        lvol_replications = db_controller.get_lvol_replication_objects()
        lvol_replications.reverse()
        for lvol_replication in lvol_replications:
            if lvol_replication.source_lvol.get_id() == lvol_id:
                lvol = lvol_replication.source_lvol
                break
        if not lvol:
            logger.error(f"LVol not found: {lvol_id}")
            return False

    source_node = None
    new_source_cluster = None
    try:
        source_node = db_controller.get_storage_node_by_id(lvol.node_id)
    except KeyError:
        pass
    if cluster_id and (source_node is None or source_node.cluster_id != cluster_id):
        new_source_cluster = db_controller.get_cluster_by_id(cluster_id)
        if new_source_cluster.status != Cluster.STATUS_ACTIVE:
            logger.error(f"Cluster is not active: {cluster_id}")
            return False
        # get new source node from the new cluster
        nodes = _get_next_3_nodes(new_source_cluster.get_id(), lvol.size)
        if not nodes:
            return False, "No nodes found with enough resources to create the LVol"
        source_node = nodes[0]

    if not source_node:
        logger.error(f"Node not found: {lvol.node_id}")
        return False

    if source_node.status != StorageNode.STATUS_ONLINE:
        logger.error(f"Node is not online!: {source_node.get_id()}, status: {source_node.status}")
        return False


    snaps = []
    snapshot = None
    for task in db_controller.get_job_tasks(source_node.cluster_id):
        if task.function_name == JobSchedule.FN_SNAPSHOT_REPLICATION:
            logger.debug(task)
            try:
                snap = db_controller.get_snapshot_by_id(task.function_params["snapshot_id"])
            except KeyError:
                continue

            if snap.lvol.get_id() != lvol_id:
                continue
            snaps.append(snap)

    if snaps:
        snaps = sorted(snaps, key=lambda x: x.created_at)
        snapshot = snaps[-1]

    if not snapshot:
        target_node = db_controller.get_storage_node_by_id(lvol.replication_node_id)
        logger.info(f"Looking for snapshot in target cluster: {target_node.cluster_id}")
        target_lvol_id = None
        lvol_id_in_nqn = lvol.nqn.split(":")[-1]
        for lv in db_controller.get_lvols(target_node.cluster_id):
            if lv.nqn.split(":")[-1] == lvol_id_in_nqn:
                logger.info(f"LVol with same lvol nqn already exists on target cluster: {lv.get_id()}")
                target_lvol_id = lv.get_id()

        if not target_lvol_id:
            logger.error(f"LVol with same nqn does not exist on target cluster: {target_node.cluster_id}")
            return False

        for task in db_controller.get_job_tasks(target_node.cluster_id):
            if task.function_name == JobSchedule.FN_SNAPSHOT_REPLICATION:
                logger.debug(task)
                try:
                    snap = db_controller.get_snapshot_by_id(task.function_params["snapshot_id"])
                except KeyError:
                    continue

                if snap.lvol.get_id() != target_lvol_id:
                    continue
                snaps.append(snap)

        if snaps:
            snaps = sorted(snaps, key=lambda x: x.created_at)
            snapshot = snaps[-1]
            snapshot = db_controller.get_snapshot_by_id(snapshot.target_replicated_snap_uuid)

    if not snapshot:
        logger.error(f"Snapshot for replication not found for lvol: {lvol_id}")
        return False

    # create lvol on target node
    new_lvol = copy.deepcopy(lvol)
    new_lvol.cloned_from_snap = snapshot.get_id()
    new_lvol.snapshot_name = snapshot.snap_bdev
    new_lvol.from_source = True
    new_lvol.lvol_priority_class = qos_controller.class_on_cluster(
        source_node.cluster_id, getattr(lvol, "lvol_priority_class", 0))
    _reset_demote_state(new_lvol)
    new_lvol.node_id = source_node.get_id()
    new_lvol.nodes = [source_node.get_id(), source_node.secondary_node_id]
    new_lvol.status = LVol.STATUS_IN_CREATION
    new_lvol.vuid = utils.get_random_vuid()
    new_lvol.lvol_bdev = f"LVOL_{new_lvol.vuid}"
    new_lvol.lvs_name = source_node.lvstore
    new_lvol.top_bdev = f"{new_lvol.lvs_name}/{new_lvol.lvol_bdev}"
    if pool_uuid:
        new_lvol.place_in_pool(db_controller.get_pool_by_id(pool_uuid))
    if new_source_cluster:
        new_lvol.nqn = new_source_cluster.nqn + ":lvol:" + new_lvol.uuid
    new_lvol.bdev_stack = [
        {
            "type": "bdev_lvol_clone",
            "name": new_lvol.top_bdev,
            "params": {
                "snapshot_name": snapshot.snap_bdev,
                "clone_name": new_lvol.lvol_bdev
            }
        }
    ]

    if new_lvol.crypto_bdev:
        new_lvol.bdev_stack.append({"type": "crypto"})

    new_lvol.write_to_db(db_controller.kv_store)

    logger.debug(f"new lvol from_source: {new_lvol.from_source}")

    lvol_bdev, error = add_lvol_on_node(new_lvol, source_node)
    if error:
        logger.error(error)
        rollback_create_record(new_lvol)
        return False, error

    new_lvol.lvol_uuid = lvol_bdev['uuid']
    new_lvol.blobid = lvol_bdev['driver_specific']['lvol']['blobid']

    secondary_node = db_controller.get_storage_node_by_id(source_node.secondary_node_id)
    if secondary_node.status == StorageNode.STATUS_ONLINE:
        lvol_bdev, error = add_lvol_on_node(new_lvol, secondary_node, is_primary=False)
        if error:
            logger.error(error)
            # IDs, not objects: delete_lvol_from_node(lvol_id, node_id) hits
            # `except KeyError: return` when handed the records, so this
            # rollback reported success while deleting nothing -- leaving the
            # primary's namespace behind to collide with the next attempt.
            try:
                delete_lvol_from_node(new_lvol.get_id(), source_node.get_id())
            except Exception:
                logger.exception("rollback: could not remove %s from %s",
                                 new_lvol.get_id(), source_node.get_id()[:8])
            rollback_create_record(new_lvol)
            return False, error

    new_lvol.status = LVol.STATUS_ONLINE
    new_lvol.from_source = True
    new_lvol.write_to_db(db_controller.kv_store)
    lvol_events.lvol_replicated(lvol, new_lvol)
    logger.debug(f"new lvol from_source: {new_lvol.from_source}")

    return new_lvol.lvol_uuid


def _build_host_entries(allowed_hosts, sec_options=None):
    """Build the allowed_hosts list with auto-generated keys.

    Args:
        allowed_hosts: list of host NQN strings
        sec_options: dict with optional keys 'dhchap_key', 'dhchap_ctrlr_key', 'psk'
                     indicating which key types to generate

    Returns:
        list of dicts or (False, error_message) tuple on validation error
    """
    if sec_options:
        ok, err = utils.validate_sec_options(sec_options)
        if not ok:
            return False, err

    entries = []
    for host_nqn in allowed_hosts:
        entry = {"nqn": host_nqn}
        if sec_options:
            if "dhchap_key" in sec_options:
                entry["dhchap_key"] = utils.generate_dhchap_key()
            if "dhchap_ctrlr_key" in sec_options:
                entry["dhchap_ctrlr_key"] = utils.generate_dhchap_key()
            if "psk" in sec_options:
                entry["psk"] = utils.generate_psk_key()
        entries.append(entry)
    return entries


def add_host_to_lvol(lvol_id, host_nqn):
    """Add an allowed host to a volume's subsystem.

    For DHCHAP pools the pool's shared key pair is used automatically.
    For non-DHCHAP pools, security options are inherited from pool.sec_options.
    Returns a dict with the host NQN (and any per-host keys for non-DHCHAP pools),
    or (False, error_message) on failure.
    """
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError as e:
        logger.error(e)
        return False, str(e)

    # Check for duplicate
    for h in lvol.allowed_hosts:
        if h["nqn"] == host_nqn:
            return False, f"Host {host_nqn} is already allowed"

    # Resolve pool
    pool = None
    if lvol.pool_uuid:
        try:
            pool = db_controller.get_pool_by_id(lvol.pool_uuid)
        except KeyError:
            pass

    entry = {"nqn": host_nqn}

    if pool and pool.dhchap:
        # Pool-level DHCHAP: use pool's shared key pair, no per-host key generation
        dhchap_group = constants.DHCHAP_DHGROUP
        for node_id in lvol.nodes:
            snode = db_controller.get_storage_node_by_id(node_id)
            if snode.status != StorageNode.STATUS_ONLINE:
                continue
            rpc_client = snode.rpc_client()
            pool_key_names = _register_pool_dhchap_keys_on_node(pool, snode, rpc_client)
            ret = rpc_client.subsystem_add_host(
                lvol.nqn, host_nqn,
                dhchap_key=pool_key_names.get("dhchap_key"),
                dhchap_ctrlr_key=pool_key_names.get("dhchap_ctrlr_key"),
                dhchap_group=dhchap_group,
            )
            if not ret:
                return False, f"Failed to add host {host_nqn} on node {node_id}"
    else:
        # Legacy per-host key generation from pool.sec_options
        sec_options = pool.sec_options if pool else None
        if sec_options:
            ok, err = utils.validate_sec_options(sec_options)
            if not ok:
                return False, err
            if "dhchap_key" in sec_options:
                entry["dhchap_key"] = utils.generate_dhchap_key()
            if "dhchap_ctrlr_key" in sec_options:
                entry["dhchap_ctrlr_key"] = utils.generate_dhchap_key()
            if "psk" in sec_options:
                entry["psk"] = utils.generate_psk_key()

        has_keys = any(entry.get(k) for k in ("dhchap_key", "dhchap_ctrlr_key", "psk"))
        dhchap_group = "null"
        if has_keys and lvol.nodes:
            first_node = db_controller.get_storage_node_by_id(lvol.nodes[0])
            cluster = db_controller.get_cluster_by_id(first_node.cluster_id)
            dhchap_group = _get_dhchap_group(cluster)
        for node_id in lvol.nodes:
            snode = db_controller.get_storage_node_by_id(node_id)
            if snode.status != StorageNode.STATUS_ONLINE:
                continue
            rpc_client = snode.rpc_client()
            if has_keys:
                key_names = _register_dhchap_keys_on_node(snode, host_nqn, entry, rpc_client)
                ret = rpc_client.subsystem_add_host(
                    lvol.nqn, host_nqn,
                    psk=key_names.get("psk"),
                    dhchap_key=key_names.get("dhchap_key"),
                    dhchap_ctrlr_key=key_names.get("dhchap_ctrlr_key"),
                    dhchap_group=dhchap_group,
                )
            else:
                ret = rpc_client.subsystem_add_host(lvol.nqn, host_nqn)
            if not ret:
                return False, f"Failed to add host {host_nqn} on node {node_id}"

    lvol.allowed_hosts.append(entry)
    lvol.write_to_db(db_controller.kv_store)
    logger.info(f"Added host {host_nqn} to lvol {lvol_id}")
    return entry, None


def get_host_secret(lvol_id, host_nqn):
    """Return the security credentials for a specific host on a volume.

    Returns (dict, None) on success or (False, error) on failure.
    """
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError as e:
        logger.error(e)
        return False, str(e)

    for h in (lvol.allowed_hosts or []):
        if h["nqn"] == host_nqn:
            return h, None

    return False, f"Host {host_nqn} is not in the allowed list for volume {lvol_id}"


def remove_host_from_lvol(lvol_id, host_nqn):
    """Remove an allowed host from a volume's subsystem."""
    db_controller = DBController()
    try:
        lvol = db_controller.get_lvol_by_id(lvol_id)
    except KeyError as e:
        logger.error(e)
        return False, str(e)

    found = False
    for h in lvol.allowed_hosts:
        if h["nqn"] == host_nqn:
            found = True
            break

    if not found:
        return False, f"Host {host_nqn} is not in the allowed list"

    # Find host entry to get key info before removal
    host_entry = None
    for h in lvol.allowed_hosts:
        if h["nqn"] == host_nqn:
            host_entry = h
            break

    safe_host = host_nqn.replace(":", "_").replace(".", "_")
    errors = []

    # Remove from all nodes where the subsystem exists
    for node_id in lvol.nodes:
        snode = db_controller.get_storage_node_by_id(node_id)
        if snode.status != StorageNode.STATUS_ONLINE:
            continue
        rpc_client = snode.rpc_client()
        try:
            rpc_client.subsystem_remove_host(lvol.nqn, host_nqn)
        except RPCException as e:
            logger.error("Failed to remove host %s from node %s: %s", host_nqn, node_id, e)
            errors.append(node_id)

        # Clean up keyring keys
        for key_type in ("dhchap_key", "dhchap_ctrlr_key", "psk"):
            if host_entry and host_entry.get(key_type):
                key_name = f"{key_type}_{safe_host}"
                rpc_client.keyring_file_remove_key(key_name)

    lvol.allowed_hosts = [h for h in lvol.allowed_hosts if h["nqn"] != host_nqn]
    lvol.write_to_db(db_controller.kv_store)
    logger.info(f"Removed host {host_nqn} from lvol {lvol_id}")

    if errors:
        return True, f"Warning: SPDK remove_host failed on nodes: {', '.join(errors)}"
    return True, None


def get_namespaces_per_lvol(lvol):
    db_controller = DBController()
    ns_count = 0
    for lv in db_controller.get_lvols_by_node_id(lvol.node_id):
        if lv.nqn == lvol.nqn and lv.status not in [LVol.STATUS_IN_DELETION, LVol.STATUS_DELETED]:
            ns_count += 1
    return ns_count


def get_next_available_subsystem_on_node(node_id, all_lvols=None, exclude_nqns=None,
                                         *, pool_id, prefer_nqn="") -> LVol | None:
    """Pick the shared subsystem on ``node_id`` that a new namespaced lvol of
    pool ``pool_id`` should join, or ``None`` when it has to open a new one.

    Subsystem/pool alignment: a shared subsystem belongs to exactly ONE pool
    -- the pool of the lvols already in it. Only a subsystem whose every
    non-deleted member (in_creation included: that record is a committed
    slot claim) belongs to ``pool_id`` is joinable, so a pool's lvols never
    share an NQN with another pool's. A legacy subsystem that already mixes
    pools (created before alignment was enforced) is frozen: it is never
    offered for a join, by any pool.

    Fill order: the MOST-occupied joinable subsystem of the pool is offered
    first, so the pool fills one subsystem completely before the next one is
    opened -- a new subsystem is created only when none of the pool's
    subsystems on the node has a free namespace slot (``None`` returned).
    Ties break on NQN so a conflict retry of the claim is deterministic.

    ``prefer_nqn`` (a consistency group's subsystem, cg_colocation) outranks
    the fill order when it is joinable and has a free slot: a group's members
    share one subsystem when they can.

    ``exclude_nqns`` skips subsystems the caller knows are unusable even
    though the DB count says they have room (SPDK rejected the add with
    -32602 — SPDK is the authority on its own namespace table)."""
    # `is None`, NOT falsy: an empty list from an in-transaction snapshot read
    # must stay authoritative — re-reading here would escape the caller's
    # transaction (claim_lvol_ns_slot passes the snapshot it counted from).
    if all_lvols is None:
        all_lvols = DBController().get_mini_lvols()

    # One pass: active namespaces per NQN and the set of pools present in
    # each subsystem (was O(N^2) with a DB read per subsystem root).
    ns_counts: dict[str, int] = {}
    nqn_pools: dict[str, set] = {}

    for lv in all_lvols:
        if lv.node_id != node_id:
            continue
        if lv.status not in [LVol.STATUS_IN_DELETION, LVol.STATUS_DELETED]:
            ns_counts[lv.nqn] = ns_counts.get(lv.nqn, 0) + 1
            nqn_pools.setdefault(lv.nqn, set()).add(lv.pool_uuid)

    best: LVol | None = None
    best_key = None
    for lvol in all_lvols:
        if lvol.node_id != node_id:
            continue
        if lvol.status in [LVol.STATUS_IN_DELETION, LVol.STATUS_DELETED, LVol.STATUS_IN_CREATION]:
            continue
        if exclude_nqns and lvol.nqn in exclude_nqns:
            continue
        # Pool exclusivity: every member must be from the joining lvol's pool.
        if nqn_pools.get(lvol.nqn) != {pool_id}:
            continue
        # The subsystem's recorded max is bounded by the hard per-subsystem
        # cap: legacy subsystems created with a larger max stop accepting
        # joins at the cap.
        subsys_max = min(lvol.max_namespace_per_subsys,
                         constants.MAX_NAMESPACES_PER_SUBSYSTEM)
        used = ns_counts.get(lvol.nqn, 0)
        if used >= subsys_max:
            continue
        key = (bool(prefer_nqn) and lvol.nqn != prefer_nqn, -used, lvol.nqn)
        if best_key is None or key < best_key:
            best, best_key = lvol, key

    return best


# --- Functions carried over from main (reconcile-1276): SSE watch + HA role helper ---
def role_secondary_ids(host_node):
    """The host's non-empty secondary/tertiary node ids, in role order.
    Non-HA topologies have none; never emit empty-string ids into
    ``lvol.nodes`` (every ``lvol.nodes[1:]`` consumer would iterate them).

    Sync replication: every other instance of the host's LVS - the remote
    triplet follows, in ref order (primary, secondary, tertiary), so an lvol
    has six paths (five on FTT1) at stable positions: each position is a
    path's cntlid window."""
    from simplyblock_core.storage_node_ops import _sync_site, remote_triplet_refs
    ids = [host_node.secondary_node_id, host_node.tertiary_node_id]
    if _sync_site(host_node):
        ids += remote_triplet_refs(host_node)
    return [i for i in ids if i]


async def watch_volumes(cluster_id, pool_id):
    """Stream volume changes for one pool (same scope as get_lvols_by_pool_id)."""
    db = DBController()
    async for batch in db.watch(
            LVol, scope=(pool_id,),
            select=lambda models: db.get_lvols_by_pool_id(pool_id, source=models),
            ancestors=[(Cluster, (), cluster_id), (Pool, (cluster_id,), pool_id)]):
        yield batch


async def watch_volume(cluster_id, pool_id, volume_id):
    """Stream changes for a single volume."""
    db = DBController()
    async for batch in db.watch(
            LVol, scope=(pool_id,), entity_id=volume_id,
            # Reuse the pool getter so deleted volumes leave the set (soft-delete
            # -> deleted event + close), matching the list endpoint's filter.
            select=lambda models: db.get_lvols_by_pool_id(pool_id, source=models),
            ancestors=[(Cluster, (), cluster_id), (Pool, (cluster_id,), pool_id)]):
        yield batch


def resolve_effective_ha_type(ha_type, host_node):
    """The ha_type an lvol can actually be created with on ``host_node``.

    A host without a secondary (single-node / non-HA cluster) cannot serve an
    HA lvol — every lifecycle op must then run on exactly one node. Downgrade
    instead of failing: cluster ha_type defaults to "ha" even on deployments
    that never assign secondaries."""
    if ha_type == "ha" and not host_node.secondary_node_id:
        return "single"
    return ha_type


def _moving_nqns_on_node(node_id, db_controller=None):
    """Subsystems an active consistency-group subsystem move holds on the
    node (its sources and its target). ``db_controller`` is the caller's,
    when it has one open; a fresh one otherwise."""
    db = db_controller if db_controller is not None else DBController()
    return db.subsystem_move_reservations(node_id)[0]
