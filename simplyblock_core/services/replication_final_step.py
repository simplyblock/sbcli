"""Cross-cluster replication cutover (the "final step").

Used by migration-commit and fail-back. Freezes source I/O, transfers the final
writable-lvol delta to the target via ``bdev_lvol_transfer_final_step`` (operation
``replicate``), links the final lvol to its predecessor snapshot on the target's
secondary/tertiary nodes, then flips ANA states so the NVMe-oF client fails over
to the target paths without an explicit disconnect/reconnect.

This is the cross-cluster analogue of the intra-cluster migration runner's
LVOL_MIGRATE cutover. Because the source and target live on *different* clusters
they never share nodes, so the source/target path sets never overlap — the ANA
choreography is the simple "no-overlap" case (target primary → optimized, other
target paths → non_optimized, all source paths → inaccessible).
"""
import uuid as uuid_lib
from typing import Literal

from simplyblock_core import constants, db_controller, utils, xfer_timing
from simplyblock_core.controllers import replica_chain
from simplyblock_core.models.hublvol import HubLVol
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.peer.protocol import HubAddress, HubPath
from simplyblock_core.rpc_client import RPCException, transfer_base_unreachable

logger = utils.get_logger(__name__)

db = db_controller.DBController()

# Final-step transfers copy only the small dirty delta; a small cluster batch
# keeps the IO-freeze window short.
_FINAL_STEP_BATCH = 2
# A dirty-page delta is sent in small range requests; SPDK sizes the in-flight
# window of a partial transfer itself, cluster_batch only bounds how many
# clusters are scanned ahead.
_FINAL_STEP_DELTA_BATCH = 2


def _get_transfer_nic(node):
    """Return (trtype, ip_address) for the preferred data interface of *node*: the
    address peers connect to."""
    trtype = "RDMA" if node.active_rdma else "TCP"
    for nic in node.data_nics:
        if nic.ip4_address:
            return trtype, nic.ip4_address
    return trtype, node.mgmt_ip


def _get_transfer_listen_ip(node):
    """The address the node's target binds on its preferred data interface, which
    is what a listener RPC names; on the pod network it is not the connect address."""
    for nic in node.data_nics:
        if nic.ip4_address:
            return nic.listen_address
    return node.mgmt_ip


# Statuses in which a member may still be serving the volume and must be
# asked to fence: a suspended or down node's SPDK keeps its listeners.
_FENCEABLE = (StorageNode.STATUS_ONLINE, StorageNode.STATUS_SUSPENDED,
              StorageNode.STATUS_DOWN)


def _lvs_members(primary_node):
    """The members of *primary_node*'s lvstore in role order, any status."""
    members = [primary_node]
    for peer_id in [primary_node.secondary_node_id, primary_node.tertiary_node_id]:
        if not peer_id:
            continue
        try:
            members.append(db.get_storage_node_by_id(peer_id))
        except KeyError:
            continue
    return members


def _path_entry(node, lvstore):
    trtype, ip = _get_transfer_nic(node)
    return {
        'node_id': node.get_id(),
        'rpc': node.rpc_client(),
        'ip': ip,
        'listen_ip': _get_transfer_listen_ip(node),
        'trtype': trtype,
        'port': node.get_lvol_subsys_port(lvstore),
    }


def _node_paths(primary_node, lvstore, lead=None, statuses=(StorageNode.STATUS_ONLINE,)):
    """Build ordered ANA path entries for the members of *primary_node*'s lvstore.

    Each entry: {'node_id', 'rpc', 'ip', 'listen_ip', 'trtype', 'port'}. *lead* -- the
    member serving or receiving the IO, the primary by default -- is first;
    members whose status is not in *statuses* are left out (*lead* only when
    it is not in *statuses* itself).
    """
    lead = lead or primary_node
    members = [m for m in _lvs_members(primary_node) if m.get_id() != lead.get_id()]
    ordered = [lead] + members
    return [_path_entry(m, lvstore) for m in ordered if m.status in statuses]


def _flip(path, state, nqn, label, ns_id=None):
    """Set the ANA state of *nqn*'s listener on a single path (non-fatal).

    ``ns_id`` confines the change to that namespace's ANA group. Without it the
    whole subsystem moves, which is wrong when the subsystem carries other
    namespaces that are not part of this cutover — they share the client's
    controller, so their IO would follow this volume to the other cluster.
    """
    try:
        path['rpc'].nvmf_subsystem_listener_set_ana_state(
            nqn, path['listen_ip'], path['port'], trtype=path['trtype'], ana=state,
            anagrpid=ns_id)
        logger.info(f"ANA {nqn} ns {ns_id} {label} {path['listen_ip']}:{path['port']} → {state}")
    except Exception as e:
        logger.error(f"ANA flip {label} failed (non-fatal): {e}")


def fence_source_paths(src_node, src_lvstore, nqn, ns_id=None, executing=None):
    """Make EVERY source path inaccessible BEFORE the freeze/final transfer.

    Once the final delta is taken, the source must not receive IO by any means:
    a write accepted on a still-optimized source path after the delta of record
    is silently lost, and lighting the target while the source is still
    optimized creates a dual-writable window. Client IO queues on all-dark
    paths (NVMe multipath semantics) and drains to the target when it is
    enabled — the dark window is bounded by freeze + residual delta, which the
    shrink rounds keep to seconds. Peers first, the executing member last.

    Every member that may still serve is fenced, whatever the PRIMARY's state:
    skipping the whole source because the primary was offline left its peers
    optimized while the target lit up. Members that are gone are skipped --
    fail-over after a cluster failure has nothing left to fence.
    """
    if src_node is None:
        return
    paths = _node_paths(src_node, src_lvstore, lead=executing, statuses=_FENCEABLE)
    for src in paths[1:] + paths[:1]:      # peers first, executing member last
        _flip(src, "inaccessible", nqn, f"SRC-{src['node_id'][:8]}", ns_id)


def restore_source_paths(src_node, src_lvstore, nqn, ns_id=None, executing=None):
    """Failure path: re-enable the fenced source (the executing member --
    primary by default -- optimized, other members non_optimized) — the
    cutover did not happen, the source remains the authoritative copy and must
    serve again."""
    if src_node is None:
        return
    paths = _node_paths(src_node, src_lvstore, lead=executing, statuses=_FENCEABLE)
    for i, src in enumerate(paths):
        _flip(src, "optimized" if i == 0 else "non_optimized", nqn,
              f"SRC-{src['node_id'][:8]}(restore)", ns_id)


def enable_target_paths(tgt_node, tgt_lvstore, nqn, ns_id=None, receiving=None):
    """Bring the target paths live AFTER the final transfer: the receiving
    member (primary by default) optimized, other online members
    non_optimized. Queued client IO drains here."""
    tgt_paths = _node_paths(tgt_node, tgt_lvstore, lead=receiving)
    for i, tgt in enumerate(tgt_paths):
        _flip(tgt, "optimized" if i == 0 else "non_optimized", nqn,
              f"TGT-{tgt['node_id'][:8]}", ns_id)


def _transfer_hub_live(tgt_node):
    """True when the target's transfer hublvol exists in SPDK, not just in the DB.

    Both halves matter: the bdev carries the data and the subsystem is what the
    source connects to, and a restart removes both while leaving the DB record
    behind.
    """
    hub = tgt_node.transfer_hublvol
    if hub is None or not hub.bdev_name:
        return False
    try:
        rpc_client = tgt_node.rpc_client()
        if not rpc_client.bdev_get(hub.bdev_name):
            logger.info("Transfer hublvol bdev %s missing on %s (restart wipes SPDK "
                        "state); recreating", hub.bdev_name, tgt_node.get_id())
            return False
        if not rpc_client.subsystem_get(hub.nqn):
            logger.info("Transfer hublvol subsystem %s missing on %s; recreating",
                        hub.nqn, tgt_node.get_id())
            return False
    except Exception as e:
        # Unreachable target: let the caller's attach fail and retry rather than
        # recreating blindly against a node we cannot talk to.
        logger.warning("Could not verify the transfer hublvol on %s: %s",
                       tgt_node.get_id(), e)
        return True
    return True


def _peer_transfer_hub(node, lvs_primary):
    """The transfer hub *node* receives through for *lvs_primary*'s lvstore
    when *node* is a non-primary member of it. Derived, never persisted: the
    hub blob is in-memory in SPDK, so the record could only ever go stale.

    The name carries the node because the SOURCE keys its attached controller
    by it (ensure_hub_attached reuses an attachment by name): a hub named like
    the primary's would be taken for the primary's attachment, and the delta
    would keep going to the old primary.
    """
    lvs = lvs_primary.lvstore
    name = f"transferhub_{node.get_id()[:8]}"
    ident = uuid_lib.uuid5(uuid_lib.NAMESPACE_URL, f"transferhub:{lvs}:{node.get_id()}")
    return HubLVol({
        'nqn': f"{constants.CLUSTER_NQN}:{node.cluster_id}:transferhub:{lvs}:{node.get_id()}",
        'bdev_name': f"{lvs}/{name}",
        # The target lvstore's hub port: a member already listens on it for
        # that lvstore, and failover port blocks cover it with the lvstore.
        'nvmf_port': lvs_primary.hublvol.nvmf_port,
        'model_number': str(ident),
        'nguid': ident.hex,
        'hublvol_name': name,
    })


def receiving_hub(node, lvs_primary=None):
    """The hub *node* receives transfers into *lvs_primary*'s lvstore through:
    its own transfer hub when it is that lvstore's primary (or no lvstore is
    named), else its per-lvstore peer hub."""
    if lvs_primary is None or lvs_primary.get_id() == node.get_id():
        return node.transfer_hublvol
    return _peer_transfer_hub(node, lvs_primary)


def _ensure_peer_transfer_hub(node, lvs_primary):
    """Create and expose *node*'s hub on *lvs_primary*'s lvstore; (hub, error).

    SPDK demuxes hub IO by map id in the hub's OWN lvstore
    (vbdev_hublvol_submit_request), so a member receiving for an lvstore it is
    not primary of needs a hub IN that lvstore -- its regular transfer hub sits
    on the lvstore it is primary of. Idempotent: an existing hub is reused and
    expose_bdev skips what is already there, which also heals a restart.
    """
    hub = _peer_transfer_hub(node, lvs_primary)
    rpc_client = node.rpc_client()
    try:
        existing = rpc_client.bdev_get(hub.bdev_name)
        if existing:
            hub_uuid = existing.get('uuid', '') if isinstance(existing, dict) else ''
        else:
            hub_uuid = rpc_client.bdev_lvol_create_hublvol(
                lvs_primary.lvstore, name=hub.hublvol_name)
            if not hub_uuid:
                return None, (f"Failed to create transfer hub {hub.bdev_name} "
                              f"on {node.get_id()}")
            logger.info("Created transfer hub %s on %s", hub.bdev_name, node.get_id())
        node.expose_bdev(nqn=hub.nqn, bdev_name=hub.bdev_name,
                         model_number=hub.model_number, uuid=hub_uuid,
                         nguid=hub.nguid, port=hub.nvmf_port, ana_state="optimized")
    except Exception as e:                                # noqa: BLE001
        return None, f"Failed to provide transfer hub {hub.bdev_name} on {node.get_id()}: {e}"
    return hub, None


def prepare_receiving_hub(tgt_node, lvs_primary=None):
    """Get the hub *tgt_node* receives through ready on the TARGET; (HubAddress, error).

    The hub lvol is the gateway the source pushes the transfer through. With
    *lvs_primary* naming a target lvstore *tgt_node* is not primary of (an
    acting secondary leader), the hub is *tgt_node*'s per-lvstore peer hub.
    The address is everything the source needs to attach it
    (attach_hub_address), so the two halves can run on different control
    planes.
    """
    if lvs_primary is not None and lvs_primary.get_id() != tgt_node.get_id():
        hub, err = _ensure_peer_transfer_hub(tgt_node, lvs_primary)
        if err:
            return None, err
        return _hub_address(tgt_node, hub), None
    # Trusting the DB record here is what broke every fail-back into a restarted
    # node (215 attach failures, labs 2026-08-17/18): a restart wipes SPDK's
    # bdevs and subsystems while ``transfer_hublvol`` survives in the DB, so this
    # branch was skipped and the source attached to a subsystem that no longer
    # existed -- bdev_nvme_attach_controller returned -5 (EIO) and afterwards
    # "Controller ... does not exist". The HA hublvol is recreated by the restart
    # flow (recreate_hublvol); the transfer hublvol is not recreated anywhere, so
    # verify it on the TARGET and heal it here. create_transfer_hublvol is
    # idempotent: it reuses the record, recreates the bdev only when SPDK lacks
    # it, and re-exposes the subsystem.
    if not _transfer_hub_live(tgt_node):
        try:
            tgt_node.create_transfer_hublvol()
        except Exception as e:
            return None, f"Failed to (re)create the transfer hublvol on {tgt_node.get_id()}: {e}"
        if not _transfer_hub_live(tgt_node):
            return None, f"Transfer hublvol still absent on {tgt_node.get_id()} after recreation"
    return _hub_address(tgt_node, tgt_node.transfer_hublvol), None


def _hub_address(tgt_node, hub):
    """*hub*'s attach address: its names, NQN and port, and the target's data
    NICs of the transport it runs (RDMA when active, else TCP)."""
    trtype: Literal["TCP", "RDMA"] = "RDMA" if tgt_node.active_rdma else "TCP"
    return HubAddress(
        bdev_name=hub.bdev_name, remote_bdev_name=hub.get_remote_bdev_name(),
        nqn=hub.nqn, port=hub.nvmf_port,
        paths=[HubPath(ip=iface.ip4_address, trtype=trtype)
               for iface in tgt_node.data_nics if iface.trtype == trtype])


def attach_hub_address(src_rpc, address):
    """Attach the receiving hub at *address* on the SOURCE; the
    (hub_bdev_name, remote_bdev_name, error) triple of ensure_hub_attached."""
    # Already attached (prior iteration or crash recovery).
    if src_rpc.bdev_get(address.remote_bdev_name):
        return address.bdev_name, address.remote_bdev_name, None

    for path in address.paths:
        ret = src_rpc.bdev_nvme_attach_controller(
            address.bdev_name, address.nqn, path.ip, address.port, path.trtype)
        if not ret:
            # Detach a zombie controller from a crashed attempt and retry once.
            if src_rpc.bdev_nvme_controller_list(address.bdev_name):
                src_rpc.bdev_nvme_detach_controller(address.bdev_name)
                ret = src_rpc.bdev_nvme_attach_controller(
                    address.bdev_name, address.nqn, path.ip, address.port, path.trtype)
            if not ret:
                return None, None, f"Failed to attach transfer hub controller {address.nqn}"
    return address.bdev_name, address.remote_bdev_name, None


def ensure_hub_attached(src_rpc, tgt_node, lvs_primary=None):
    """Ensure the hub *tgt_node* receives through is NVMe-oF attached on the source.

    The target half (prepare_receiving_hub) and the source half
    (attach_hub_address) in one call, for callers that reach both clusters'
    nodes. Returns (hub_bdev_name, remote_bdev_name, error_string|None).
    """
    address, err = prepare_receiving_hub(tgt_node, lvs_primary)
    if err:
        return None, None, err
    return attach_hub_address(src_rpc, address)


class CutoverUnreachable(Exception):
    """The target could not be reached for the cutover: its transfer hub did
    not attach. A target node restarting before the control plane marks it
    down looks like this, and waiting it out is the answer. A cutover that
    reached the target and failed returns (False, error) instead, and fails
    the same way on every attempt."""


def _final_delta_base(lvol, delta_base, src_exec, operation):
    """The partial_base for the final step, or 0 for whole clusters.

    ``delta_base`` is the SOURCE snapshot whose copy the target clone sits on.
    SPDK checks what it can see (the live volume's dirty generation started at
    that snapshot, this leadership epoch, nothing it could not record); this
    checks the rest, the same way a delta snapshot transfer does
    (replication_delta): no member but the freezing one executed a write since
    that snapshot, and none restarted. Called with the source fenced, so the
    window it brackets is closed. Anything unreadable means whole clusters,
    which is always correct -- just slow.
    """
    from simplyblock_core.controllers import replication_delta
    if delta_base is None or operation != "replicate":
        return 0
    if not getattr(delta_base, "blobid", 0):
        logger.info("cutover lvol=%s: final step in whole clusters: base snapshot %s "
                    "has no blob id", lvol.get_id(), delta_base.get_id())
        return 0
    with xfer_timing.phase("final_delta_basis", lvol=lvol.get_id()):
        counts = replication_delta.local_write_counts(
            lvol, timeout=constants.REPL_FINAL_DELTA_COUNTS_TIMEOUT_SEC, retry=0)
    ok, why = replication_delta.live_delta_basis(delta_base, counts, src_exec.get_id())
    if not ok:
        logger.info("cutover lvol=%s: final step in whole clusters: %s", lvol.get_id(), why)
        return 0
    return int(delta_base.blobid)


def run_cutover(src_node, tgt_node, lvol, tgt_lvol_composite, tgt_map_id,
                tgt_snap_composite, operation="replicate", src_exec=None,
                tgt_exec=None, delta_base=None):
    """Perform the cross-cluster cutover for *lvol*.

    Args:
        src_node:            source StorageNode (the current primary)
        tgt_node:            target StorageNode (the new primary)
        lvol:                the LVol being cut over (source record)
        tgt_lvol_composite:  composite name of the writable target lvol
                             (``<tgt_lvstore>/<bdev>``)
        tgt_map_id:          map_id of the target lvol (from bdev_lvol_get_lvols)
        tgt_snap_composite:  composite name on the target of the last replicated
                             snapshot (the final lvol is chained onto it)
        operation:          ``"replicate"`` for cross-cluster (metadata + data)
        src_exec:            the source member that serves the volume's IO and
                             therefore runs the freeze -- the LVS leader;
                             defaults to *src_node*
        tgt_exec:            the target member that receives the final delta
                             -- the settled LVS leader; defaults to *tgt_node*
        delta_base:          the SOURCE snapshot whose copy *tgt_snap_composite*
                             is; when given (and REPL_FINAL_STEP_DELTA is on),
                             the final step asks for the dirty-page delta since
                             it instead of whole clusters (_final_delta_base)

    Returns (ok: bool, error: str|None), and raises CutoverUnreachable when the
    target's transfer hub cannot be attached. The IO-freeze window is bounded
    by the synchronous ``bdev_lvol_transfer_final_step`` call.
    """
    # The freeze must run where the IO is served, and the delta must land where
    # the target lvstore accepts receive IO: the leaders, which are the
    # primaries unless one of them is down (docs/online-migration.md, G2).
    src_exec = src_exec or src_node
    tgt_exec = tgt_exec or tgt_node
    if src_exec.get_id() != src_node.get_id() or tgt_exec.get_id() != tgt_node.get_id():
        logger.info("cutover lvol=%s: freezing on %s, receiving on %s "
                    "(primaries %s / %s)", lvol.get_id(), src_exec.get_id(),
                    tgt_exec.get_id(), src_node.get_id(), tgt_node.get_id())
    src_rpc = src_exec.rpc_client()
    src_lvol_composite = f"{src_node.lvstore}/{lvol.lvol_bdev}"

    # The gateway must be the attached NAMESPACE bdev ("<lvstore>/transferhubn1"),
    # not the controller name ("<lvstore>/transferhub") that
    # bdev_nvme_attach_controller was given -- only the former exists as a bdev.
    # Passing the controller name made every cross-cluster cutover fail with
    # ENODEV (-19) and left the volume stuck in cutover_pending forever, while
    # snapshot replication (which passes the n1 bdev) kept working. This matches
    # tasks_runner_lvol_migration, which uses the second element for the same RPC.
    with xfer_timing.phase("final_hub_attach", lvol=lvol.get_id()):
        # tgt_node is the target lvstore's primary: an acting secondary
        # receives through its own hub ON that lvstore (receiving_hub).
        _ctrl_name, hub_bdev, err = ensure_hub_attached(src_rpc, tgt_exec, tgt_node)
    if err:
        raise CutoverUnreachable(err)

    # Fence the source FIRST: from here on the source cannot take IO by any
    # means; the delta the freeze copies is definitively final.
    #
    # The client-visible freeze begins at this call and ends at
    # enable_target_paths, so freeze_total below is the number that has to fit
    # inside the client's fast_io_fail_tmo (8s in the soak).
    _freeze_started = xfer_timing.now()
    xfer_timing.stamp("freeze_begin", lvol=lvol.get_id(), nqn=lvol.nqn,
                      nsid=lvol.ns_id)
    with xfer_timing.phase("fence_source", lvol=lvol.get_id()):
        fence_source_paths(src_node, src_node.lvstore, lvol.nqn, lvol.ns_id,
                           executing=src_exec)

    # bf14 (2026-11-06): every whole-cluster final step of a randomly written
    # volume hit SPDK's 12 s limit -- a few hundred MB of 4K writes touch
    # nearly every 2 MB cluster. The page delta carries what was written.
    partial_base = (_final_delta_base(lvol, delta_base, src_exec, operation)
                    if constants.REPL_FINAL_STEP_DELTA else 0)
    batch = _FINAL_STEP_DELTA_BATCH if partial_base else _FINAL_STEP_BATCH
    applied: dict = {}
    logger.info(
        f"[IO-FREEZE] bdev_lvol_transfer_final_step starting: lvol={lvol.uuid} "
        f"src={src_lvol_composite} tgt_snap={tgt_snap_composite} "
        f"gateway={hub_bdev} op={operation} partial_base={partial_base:#x}")
    with xfer_timing.phase("final_step_transfer", lvol=lvol.get_id(),
                           batch=batch, delta=1 if partial_base else 0):
        try:
            try:
                ret = src_rpc.bdev_lvol_transfer_final_step(
                    src_lvol_composite, tgt_map_id, tgt_snap_composite,
                    batch, hub_bdev, operation,
                    **({"partial_base": partial_base, "cow_landing": True,
                        "applied": applied} if operation == "replicate" else {}))
            except RPCException as e:
                if not (partial_base and transfer_base_unreachable(e)):
                    raise
                # simplyblock/spdk#108: SPDK cannot reach the clone's base from
                # the live volume through snapshots open there, refused before
                # sending anything and undid its freeze. The source stays fenced
                # (its paths are still inaccessible), so the same step goes
                # again at once in whole clusters, which SPDK does not refuse;
                # a retry of the delta would be refused every time.
                logger.warning(
                    f"cutover lvol={lvol.uuid}: SPDK refused the final step's delta "
                    f"against base {partial_base:#x} (not reachable from the volume "
                    f"through open snapshots: {e}); sending it in whole clusters")
                from simplyblock_core.services import snapshot_replication
                snapshot_replication._full_send_event(lvol, "the cutover final step",
                                                      partial_base, e)
                partial_base, batch = 0, _FINAL_STEP_BATCH
                applied.clear()
                ret = src_rpc.bdev_lvol_transfer_final_step(
                    src_lvol_composite, tgt_map_id, tgt_snap_composite,
                    batch, hub_bdev, operation,
                    partial_base=0, cow_landing=True, applied=applied)
        except RPCException as e:
            # A raise used to skip the restore below and leave the source
            # fenced (the volume dark) through every retry (SFAM-2834). SPDK
            # may still have finished -- e.g. a read timeout on a long
            # freeze -- so ask it; only an explicit Done counts.
            logger.error(f"bdev_lvol_transfer_final_step raised for {src_lvol_composite}: {e}")
            try:
                ret = src_rpc.bdev_lvol_transfer_stat(src_lvol_composite)
            except RPCException as stat_e:
                logger.error(f"bdev_lvol_transfer_stat for {src_lvol_composite} failed: {stat_e}")
                ret = None
    # The RPC can return normally (no exception) while still reporting the
    # transfer failed -- transfer_state is one of "No process" | "In progress" |
    # "Failed" | "Done".  Checking only for None lets a "Failed" response slip
    # through to the ANA flip as if the data had moved (seen 2026-08-31,
    # lvol=1fc7911f: {"transfer_state": "Failed"} logged, then [IO-RESUME]
    # fired unconditionally, leaving the target with missing delta data).
    transfer_state = ret.get("transfer_state") if isinstance(ret, dict) else None
    if transfer_state != "Done":
        # The freeze failed with the source fenced: restore the source paths so
        # the client resumes there (nothing moved; source is still authoritative)
        # rather than leaving the volume dark until a retry succeeds.
        logger.error(
            f"bdev_lvol_transfer_final_step: transfer_state={transfer_state!r} "
            f"(expected 'Done'): {ret!r} lvol={lvol.uuid}")
        with xfer_timing.phase("restore_source_paths", lvol=lvol.get_id()):
            restore_source_paths(src_node, src_node.lvstore, lvol.nqn, lvol.ns_id,
                                 executing=src_exec)
        xfer_timing.gap("freeze_total", _freeze_started, lvol=lvol.get_id(),
                        aborted=1)
        return False, (
            f"bdev_lvol_transfer_final_step: transfer_state={transfer_state!r}"
            f" (expected 'Done'): {ret!r}"
        )
    logger.info(f"[IO-RESUME] final step Done: lvol={lvol.uuid} io now live on target")

    # Link the final lvol to its predecessor snapshot on the target peers.
    # bdev_lvol_transfer_final_step handles the receiving member internally;
    # every other member that can be reached -- whatever its DB status -- needs
    # an explicit add_clone to register the link in its in-memory tree
    # (replica_chain). Non-fatal: IO is about to go live on the target.
    for peer in _lvs_members(tgt_node):
        if peer.get_id() == tgt_exec.get_id() or peer.status == StorageNode.STATUS_REMOVED:
            continue
        with xfer_timing.phase("final_peer_add_clone", lvol=lvol.get_id(),
                               peer=peer.get_id()):
            try:
                # non-fatal and never retried: a failure is recorded as owed
                # like a skip, and replayed (replica_chain.replay_pending)
                outcome, err = replica_chain.add_clone_on(
                    peer, "peer", tgt_lvol_composite, tgt_snap_composite,
                    owner=tgt_node, record_failed=True, db=db)
            except Exception as e:  # noqa: BLE001 -- non-fatal past the cutover
                outcome, err = replica_chain.FAILED, str(e)
        if outcome == replica_chain.FAILED:
            logger.error(f"add_clone of the final lvol failed on peer {peer.get_id()[:8]} "
                         f"(non-fatal): {err}")

    # Light the target: queued client IO drains here.
    with xfer_timing.phase("enable_target_paths", lvol=lvol.get_id()):
        enable_target_paths(tgt_node, tgt_node.lvstore, lvol.nqn, lvol.ns_id,
                            receiving=tgt_exec)
    # The whole client-visible window, fence -> paths live. Compare against the
    # client's fast_io_fail_tmo: anything longer surfaces as IO errors, not
    # just latency.
    xfer_timing.gap("freeze_total", _freeze_started, lvol=lvol.get_id())
    return True, None
