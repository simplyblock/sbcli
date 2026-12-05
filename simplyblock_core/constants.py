import logging
import os

from simplyblock_core._version import __version__

SCRIPT_PATH = os.path.dirname(os.path.realpath(__file__))


def get_config_var(name, default=None):
    """
    OS environment variable is checked first, if not found, check the env_var file.
    """
    if not name:
        return False
    if os.getenv(name):
        return os.getenv(name)
    else:
        with open(f"{SCRIPT_PATH}/env_var", "r", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith(name):
                    return line.split("=", 1)[1].strip()
    return default


KiB=1024
MiB=1024*1024
GiB=1024*1024*1024

KVD_DB_VERSION = 730
KVD_DB_FILE_PATH = os.getenv('FDB_CLUSTER_FILE', '/etc/foundationdb/fdb.cluster')
KVD_DB_TIMEOUT_MS = 10000
KVD_DB_BACKUP_PATH = "file:///etc/foundationdb/backup"
SPK_DIR = '/home/ec2-user/spdk'
LOG_LEVEL = logging.INFO
LOG_WEB_LEVEL = logging.INFO
LOG_WEB_DEBUG = True if LOG_WEB_LEVEL == logging.DEBUG else False

INSTALL_DIR = os.path.dirname(os.path.realpath(__file__))

NODE_MONITOR_INTERVAL_SEC = 3
DEVICE_MONITOR_INTERVAL_SEC = 5
STAT_COLLECTOR_INTERVAL_SEC = 60*5  # 5 minutes
LVOL_STAT_COLLECTOR_INTERVAL_SEC = 30
LVOL_MONITOR_INTERVAL_SEC = 30
# Short cadence used by lvol/snapshot monitors while in-deletion objects
# exist: delete chains advance at most one hop per cycle (clone -> snapshot
# -> parent snapshot), so the idle 30s interval alone added minutes per
# chain (run 20260730).
LVOL_MONITOR_DELETION_INTERVAL_SEC = 2
# How long a monitor waits for an async delete to finish while holding the
# chain lock, so async + the following sync deletes stay one atomic sequence.
SNAP_DELETE_COMPLETION_WAIT_SEC = 15
# Chains deleted concurrently by a monitor. Members of one chain always run on
# one worker (and the chain lock enforces it across processes).
CHAIN_DELETE_WORKERS = 16
# Storage nodes swept concurrently by the lvol monitor.
LVOL_MONITOR_NODE_WORKERS = 16
DEV_MONITOR_INTERVAL_SEC = 10
# Collector cadence (#5, 2026-07-21): the idle-cluster baseline measured
# 4,290 RPCs/min cluster-wide (get_iostat 16k / alceml_get_pages_usage 15k /
# distr events 27k per 28min) — ~9-10 CP threads permanently busy servicing
# monitors, which is the standing GIL convoy that taxed every restart RPC.
# Stats collection is dashboard granularity, not failure detection (that is
# NODE/DEVICE_MONITOR + KA + distr events), so stretch the pure-stats
# cycles; keep the event collector at a failure-latency-compatible cadence.
DEV_STAT_COLLECTOR_INTERVAL_SEC = 15
PROT_STAT_COLLECTOR_INTERVAL_SEC = 10
SPDK_STAT_COLLECTOR_INTERVAL_SEC = 30
DISTR_EVENT_COLLECTOR_INTERVAL_SEC = 5
DISTR_EVENT_COLLECTOR_NUM_OF_EVENTS = 10
#: A distrib ``error_read``/``error_write``/... event names an IO the distrib
#: could not serve from the chunks it can reach -- a stripe that has lost its
#: redundancy. The raw event goes to the cluster log every time; the operator
#: alert naming the owning LVS is raised at most once per (distrib, error)
#: in this many seconds, so a client retrying the same read every 20 s does
#: not turn one defect into hundreds of alerts.
DISTR_ERROR_ALERT_DEBOUNCE_SEC = 600
#: How far back ``sbctl volume check`` / ``sbctl cluster check`` look for
#: those events when reporting an lvstore's distrib read errors.
DISTR_ERROR_LOOKBACK_SEC = 7 * 24 * 3600
#: A distrib error newer than this fails ``volume check`` / ``cluster check``;
#: an older one inside the lookback is reported as a warning only.
DISTR_ERROR_ACTIVE_SEC = 3600
#: Fence-release budget (models/fence_release.py). A client LVS port that
#: SPDK fenced may be reopened by the control plane this many times inside
#: FENCE_RELEASE_WINDOW_SEC; the next refusal leaves it fenced and raises an
#: event. Three is well above anything legitimate -- a leaked fence is lifted
#: once -- and stops the leader/peer ping-pong of an unreadable stripe within
#: a minute instead of letting it run until the missing node returns.
FENCE_RELEASE_BUDGET = 3
FENCE_RELEASE_WINDOW_SEC = 600
#: JM events are polled on their own cadence. Unlike the distrib source there
#: is no discard counterpart -- jm_get_events returns every event it holds on
#: every call -- so the collector filters what it has already logged and the
#: poll can afford to be less frequent than the distrib one.
#: How many of the newest event-log records the alerts endpoint scans.
#: The event-derived alert rules only look back EVENT_WINDOW_SEC, so this
#: only has to exceed the number of events a busy cluster can produce in
#: that window. It exists to bound the cost: an unbounded scan of a
#: months-old event log on every poll of a monitoring endpoint is the one
#: thing this endpoint must not do.
ALERT_EVENT_SCAN_LIMIT = 2000

JM_EVENT_COLLECTOR_INTERVAL_SEC = 10
#: How many recently-logged JM event keys to remember per node for that filter.
JM_EVENT_DEDUPE_MAX = 10000

#: Journal records accumulated for compression above which an lvs is flagged in
#: the cluster event log. A backlog this size means compression is not keeping
#: up with the write rate (or is stuck/suspended), and the journal replay
#: needed by the next restart or failover grows with every record.
JM_COMPRESSION_BACKLOG_ALERT_RECORDS = 500_000_000
#: Re-arm the alert only after the backlog falls below this fraction of the
#: threshold, so a count oscillating around the line does not flap events.
JM_COMPRESSION_BACKLOG_REARM_FRACTION = 0.9
CAP_MONITOR_INTERVAL_SEC = 30
SSD_VENDOR_WHITE_LIST = ["1d0f:cd01", "1d0f:cd00"]
CACHED_LVOL_STAT_COLLECTOR_INTERVAL_SEC = 15

# --- lblk cluster mode (Linux block devices via SPDK AIO bdevs) ---
DEVICE_MODE_NVME = "nvme"
DEVICE_MODE_LBLK = "lblk"
# DPDK PCI allowlist placeholder used when starting SPDK in lblk mode: an
# empty allowlist means "allow all" to DPDK (the k8s launch path passes an
# empty PCI_ALLOWED today), which would let SPDK's nvme driver claim
# kernel-owned NVMe disks. 0000:00:00.0 is the host bridge — syntactically a
# valid BDF, never a storage device, no DPDK driver binds it.
LBLK_PCI_ALLOWED_PLACEHOLDER = "0000:00:00.0"
# Queue-depth sampling period enabled on every AIO base bdev so
# bdev_get_iostat reports queue_depth (feeds the hung-IO watchdog).
AIO_QD_SAMPLING_PERIOD_US = 100000  # 100 ms
# Block size of the AIO base bdev of a NEW lblk device. 512e devices (512
# logical / 4096 physical, e.g. EBS and most array LUNs) would otherwise get
# 512-byte bdevs, which costs read-modify-write cycles in the device. The
# logical block size is used only when 4096 is not possible (see
# utils.choose_aio_block_size). An existing device always keeps the block
# size it was formatted with (NVMeDevice.aio_block_size): alceml's on-disk
# layout depends on it.
AIO_DEFAULT_BLOCK_SIZE = 4096
# I/O engine of an lblk device's base bdev (NVMeDevice.lblk_io_engine).
# SPDK's bdev_aio submits every I/O on a block device with RWF_NOWAIT so
# io_submit never blocks the reactor. device-mapper honours RWF_NOWAIT only
# when every target in the table does; dm-multipath does not, so every AIO
# submit to a multipath map fails with EOPNOTSUPP. Device-mapper devices are
# therefore served by SPDK's io_uring bdev (bdev_uring_create), everything
# else (whole disks, sd/nvme partitions, md arrays) by bdev_aio. The bdev
# NAME (aio_<serial>) and NVMeDevice.bdev_type "aio" are the same for both.
LBLK_IO_ENGINE_AIO = "aio"
LBLK_IO_ENGINE_URING = "uring"
LBLK_IO_ENGINES = (LBLK_IO_ENGINE_AIO, LBLK_IO_ENGINE_URING)
# lsblk TYPE values of device-mapper nodes (multipath map, LVM volume,
# dm-crypt, other dm). A partition mapped from a multipath map (kpartx) has
# TYPE "part" but a dm-* kernel name.
LBLK_DM_TYPES = ("mpath", "lvm", "crypt", "dm")
# Hung-IO watchdog: consecutive device_monitor polls (DEV_MONITOR_INTERVAL_SEC
# apart) with queue_depth > 0 and zero completion progress before the device
# is declared stalled (3 x 10s = 30s — deliberately above kernel SCSI/NVMe
# timeouts, which convert most stalls into EIO for us via the distrib
# error_* events; the watchdog only catches what the kernel never times out).
AIO_HUNG_IO_STALL_POLLS = 3
# Consecutive polls a configured block device may be absent from the host's
# lsblk before it is treated as hot-removed (REMOVAL semantics).
AIO_DEVICE_ABSENT_POLLS = 2
# Kernel block devices never eligible for lblk data placement.
LBLK_EXCLUDED_NAME_PREFIXES = ("ram", "loop", "sr", "fd", "zram", "nbd",
                               "md", "dm-", "drbd")
# Minimum storage units (whole SSDs or partitions) per lblk node: one journal
# home plus at least one data device.
LBLK_MIN_DEVICES_PER_NODE = 2
# Journal sizing when the journal is carved out of a selected unit by
# splitting it in two (partition-backed lblk nodes): jm_percent of the node's
# total selected capacity, floored here, and never more than
# LBLK_JM_SPLIT_MAX_FRACTION of the unit being split.
LBLK_JM_MIN_SIZE = 2 * 1024 * 1024 * 1024
#: lvstore cluster size of a flex-geometry cluster (Cluster.flex_geometry): the
#: same for every erasure-coding scheme, so its volumes and snapshots keep one
#: cluster size whatever geometry they are placed with.
FLEX_GEOMETRY_LVS_CLUSTER_SIZE = 8 * 1024 * 1024
LBLK_JM_SPLIT_MAX_FRACTION = 0.5
#: How long a JM raid rebuild task waits for the cluster's lock around the
#: start of a rebuild (tasks_runner_restart.task_runner_jm_reshape). The lock
#: is held for a few database reads and one write.
JM_RESHAPE_START_LOCK_WAIT_SEC = 5

PMEM_DIR = '/tmp/pmem'

NVME_PROGRAM_FAIL_COUNT = 50
NVME_ERASE_FAIL_COUNT = 50
NVME_CRC_ERROR_COUNT = 50
DEVICE_OVERLOAD_STDEV_VALUE = 50
DEVICE_OVERLOAD_CAPACITY_THRESHOLD = 50

CLUSTER_NQN = "nqn.2023-02.io.simplyblock"

weights = {
    "lvol": 100,
    # "cpu": 10,
    # "r_io": 10,
    # "w_io": 10,
    # "r_b": 10,
    # "w_b": 10
}


HEALTH_CHECK_INTERVAL_SEC = 30
# Faster cadence used by the per-node health-check loop when a node is NOT
# STATUS_ONLINE.  Accelerates observation of recovery transitions without
# adding polling cost to healthy nodes.
HEALTH_CHECK_FAST_INTERVAL_SEC = 5
# Remote-device sweep gate (run 20260725): sync_remote_devices_from_spdk pays
# one SPDK inventory RPC per node per pass; while peer topology is unchanged
# the sweep is skipped, but never longer than this floor, so drift that no
# topology event announces (manual attach, missed event) is still reconciled.
HEALTH_CHECK_REMOTE_SWEEP_FORCE_SEC = 600

GRAYLOG_CHECK_INTERVAL_SEC = 60

# Stats-retention cleanup cycle. Retention granularity is days
# (LOG_DELETION_INTERVAL, default 7d), so hourly sweeps are more than enough;
# the previous 60s cycle re-cleared the same (mostly empty) ranges ~100
# commits/s all day and contributed to FDB overload under mass create
# (run 2026-07-21).
FDB_CLEANUP_INTERVAL_SEC = 60 * 60

# Continuous per-lvol NVMf subsystem verification + auto-repair in the lvol
# monitor. ON by default since 2026-08-10.
#
# It was previously off for two reasons, both now addressed:
#  - cost (2 RPCs per lvol per 30s cycle): the sweep is now rate-limited to
#    LVOL_MONITOR_SUBSYS_CHECK_INTERVAL_SEC instead of running every cycle;
#  - its repair re-added namespaces of in-deletion lvols mid-delete
#    (2026-07-14 / 2026-07-16): both check_node and add_lvol_thread now
#    re-read the record and refuse to register anything not ONLINE/OFFLINE.
#
# Leaving it off costs far more than it saves: this sweep is the ONLY thing
# that detects a replica whose subsystem exists but carries no namespace, and
# such a replica is invisible everywhere else — the client connects fine and
# simply has one path fewer than it believes. In the 2026-08-09 run that state
# persisted for 36 hours across many volumes (78726d0e 608 degraded reports,
# 64467bfa 437, 638be965 308) and cost one volume all of its I/O when an
# outage took the two paths it had left. Set LVOL_MONITOR_SUBSYS_CHECK=0 to
# disable.
LVOL_MONITOR_SUBSYS_CHECK = str(
    os.getenv("LVOL_MONITOR_SUBSYS_CHECK", "1")).lower() in ("1", "true", "yes")

# How often the per-lvol subsystem verification sweep above actually runs.
# The monitor's own cycle stays at LVOL_MONITOR_INTERVAL_SEC (deletions must
# drain promptly); only the verification sweep is throttled to this period.
LVOL_MONITOR_SUBSYS_CHECK_INTERVAL_SEC = int(
    os.getenv("LVOL_MONITOR_SUBSYS_CHECK_INTERVAL_SEC", "300"))

# Orphan reconciliation: report lvstore objects that no FDB record claims.
#
# Nothing compared SPDK's inventory against the database, so every way a
# record could be dropped while its blob survived produced a PERMANENT,
# invisible leak — the bdev is re-registered from lvstore metadata on the next
# node restart and there is nothing left in FDB or the cluster log pointing at
# it. Four such volumes were found by hand in R26.3.
#
# DETECT ONLY. The sweep never deletes: a false positive would destroy live
# data, and the object it cannot correlate is exactly the one whose ownership
# it understands least. It logs and raises a cluster event so the leak is
# visible while it is still cheap to investigate.
#
# Set LVOL_MONITOR_ORPHAN_CHECK=0 to disable.
LVOL_MONITOR_ORPHAN_CHECK = str(
    os.getenv("LVOL_MONITOR_ORPHAN_CHECK", "1")).lower() in ("1", "true", "yes")

# One full lvol+snapshot read per cluster per sweep, once a day.
LVOL_MONITOR_ORPHAN_CHECK_INTERVAL_SEC = int(
    os.getenv("LVOL_MONITOR_ORPHAN_CHECK_INTERVAL_SEC", "86400"))

TASK_EXEC_INTERVAL_SEC = 10

#: Ceiling on how long a node-removal task may sit suspend-and-retrying on one
#: of its waits (device failure-migration today; volume drain once that lands)
#: before the removal gives up and the node goes to STATUS_REMOVED_FAILED.
#: Expressed as wall-clock and converted to a retry count against the runner's
#: tick, because the meaningful budget is "how long may a removal hang", not
#: "how many passes". Deliberately generous: these waits legitimately run for
#: hours on a node holding real data, and a ceiling that fires early would
#: fail removals that were merely slow.
#: NOTE: this is a whole-task backstop, not a per-step bound -- the
#: orchestrator has no persisted step cursor yet, so it cannot attribute
#: elapsed retries to a particular wait. Per-step budgets arrive with it.
NODE_REMOVAL_MAX_WAIT_SEC = 6 * 3600
NODE_REMOVAL_MAX_RETRY = NODE_REMOVAL_MAX_WAIT_SEC // TASK_EXEC_INTERVAL_SEC

#: Node drain: how many times one volume-migration unit is retried against the
#: SAME target before the drain gives up on that target and tries another.
NODE_DRAIN_MAX_RESTARTS_PER_TARGET = 10
#: Pacing between those attempts. The removal runner ticks every few seconds;
#: a migration that has just failed does not succeed by being re-issued
#: immediately, and hammering it would burn the whole per-target budget in
#: under a minute. Matches the standalone retry-on-failure pacing.
NODE_DRAIN_RETRY_WAIT_SEC = 300

#: How long the post-shutdown condition re-check may keep failing before the
#: removal gives up. Its own budget, not the whole-removal one: a drain may
#: legitimately run for hours, but a peer that has not come back within this
#: window is not coming back on the removal timescale, and waiting the full
#: budget out holds a shut-down node hostage to it.
NODE_REMOVAL_CONDITION_WAIT_SEC = 30 * 60
TASK_EXEC_RETRY_COUNT = 8
# Shorter interval + lower ceiling for node/device restart tasks.  Restart
# tasks are time-critical (cluster is degraded until the node is back) and
# each retry does useful work (ping + api check + kill + restart), so we
# don't want an exponential 10→20→40→80 backoff to dominate the recovery
# window.  See incident 2026-04-20: 83 s end-to-end recovery, ~60 s of which
# was TASK_EXEC_INTERVAL doubling between redundant retries.
RESTART_TASK_EXEC_INTERVAL_SEC = 3
# Cap exponential backoff at 1 h. Peer-side recovery (lvstore replay
# across a slow remote-NVMe link, JC reconnect against a peer coming
# back from host_reboot, or simply mutual-exclusion contention while a
# different peer is mid-restart) can legitimately take longer than
# minutes. With max_retry=11 the doubling sequence (3,6,12,24,48,96,
# 192,384,768,1536,3072→capped) reaches the cap on the 10th attempt,
# giving a total budget in the hours range — the right scale for
# transient peer-recovery waits without giving up prematurely.
RESTART_TASK_EXEC_INTERVAL_MAX_SEC = 3600

# A JobSchedule's lease is held by the runner host (by hostname) that last
# touched it. Another host may only take over a task whose lease is older than
# this — i.e. the owning runner is presumed dead. A live owner refreshes the
# lease every TASK_LEASE_HEARTBEAT_SEC from a background thread while driving
# a restart (restart_storage_node wrapper), so the TTL no longer needs to
# exceed the longest blocking RPC — it only needs to be several heartbeats
# wide so a momentarily slow (but alive) owner is never falsely preempted.
# Keeping it short is what makes ownership transfer fast: when the driving
# process dies (pod evicted while its host drains, CLI killed), a live
# tasks-runner claims the stale lease and resumes the restart instead of the
# node staying orphaned in RESTARTING (2026-07-04 MCO rollout deadlock).
# A runner restarting on the SAME host re-claims its own tasks immediately
# regardless of this value (owner id is the hostname).
TASK_LEASE_HEARTBEAT_SEC = 30
TASK_LEASE_TTL_SEC = 180

# Per-node restart claim: cross-ACTOR mutual exclusion for a single node's
# restart. The task lease above serializes runner HOSTS on one task, but a
# manual CLI restart and the restart task runner are DIFFERENT actors sharing
# the same NODE_RESTART task (ensure_node_restart_task dedups to one per
# node) and — on the mgmt host — potentially the same lease owner id
# (hostname), so the lease cannot tell them apart. The claim is an
# (owner-token, timestamp) pair on the StorageNode row, acquired atomically
# inside try_set_node_restarting's FDB tx, heartbeated by the
# restart_storage_node wrapper while the restart runs, and released on exit.
# A claim older than the TTL means its driver died mid-restart and may be
# taken over (this is what keeps the transferable-ownership resume path
# alive). force does NOT bypass a fresh claim: mutual exclusion is not an
# operator-overridable safety check (2026-08-06 soak iter-50: a manual CLI
# restart and the task runner drove the same node concurrently, their
# spdk_process_start calls replacing each other's container mid-restart).
RESTART_CLAIM_HEARTBEAT_SEC = TASK_LEASE_HEARTBEAT_SEC
RESTART_CLAIM_TTL_SEC = TASK_LEASE_TTL_SEC

# Stretched control plane (docs/stretched-control-plane.md): a control plane
# on each of a cluster's two sites over one FoundationDB, one of them leading.
# The leader's lease agent renews the ControlPlaneLease every
# CONTROL_PLANE_LEASE_RENEW_SEC with a TTL of CONTROL_PLANE_LEASE_TTL_SEC; a
# planned move drains the holder for CONTROL_PLANE_DRAIN_SEC (its services
# observe the drain and stop) before the lease is released. Services and the
# API read the lease through a cache of CONTROL_PLANE_MODE_CACHE_SEC, and the
# agent treats CONTROL_PLANE_DISCONNECT_FAILURES consecutive FoundationDB
# failures as "disconnected" (the site lost the database's majority).
CONTROL_PLANE_LEASE_TTL_SEC = 10
CONTROL_PLANE_LEASE_RENEW_SEC = 3
CONTROL_PLANE_DRAIN_SEC = 6
CONTROL_PLANE_MODE_CACHE_SEC = 1.0
CONTROL_PLANE_DISCONNECT_FAILURES = 3
# The environment variable naming the site this control plane runs in; on
# Kubernetes the operator sets it on every control-plane pod. A Docker
# management node falls back to its MgmtNode record (by hostname).
CONTROL_PLANE_SITE_ENV = "SB_CONTROL_PLANE_SITE"
# Docker Swarm: the service template hands every control-plane container
# the hostname of the manager it runs on, which is how a container finds
# its MgmtNode record (and so its site); a container's own hostname is its id.
CONTROL_PLANE_NODE_HOSTNAME_ENV = "NODE_HOSTNAME"
# The readiness gates of a planned leadership move: the target site's
# FoundationDB region may lag the primary by at most this many seconds.
CONTROL_PLANE_MAX_FDB_LAG_SEC = 1.0

# Node-add concurrency: the cross-node mesh section of add_node is serialized
# per cluster behind a DbLock named "cluster_add/<cluster_id>". Cluster
# creation is serialized per name behind "cluster_create/<name>", because
# add_cluster()'s duplicate-name check is a plain read-then-write: concurrent
# retries for one name can all pass it before any of them commits (2026-07-28:
# an operator retry burst produced 6 "simplyblock-cluster" records).
#
# Neither takes a lease constant here — DbLock's LEASE_SEC covers crash
# detection for every lock, and a live holder heartbeats for as long as its
# section runs. Only the wait timeout below is per-call-site.

# How long a queued add_node waits for the lock before failing for retry.
# "Short" is relative: one mesh section takes minutes on a 32-node cluster,
# and parallel deploys queue up to (workers - 1) adds behind the holder, so
# the tail waiter legitimately needs workers x mesh-time (2026-07-16 perf
# deploy: 300s timed out routinely with 8 parallel adds). A timeout here
# costs a full node-local re-setup on retry, so err on the side of waiting.
CLUSTER_ADD_LOCK_WAIT_TIMEOUT_SEC = 1800

# A node-add port reservation older than this is treated as abandoned and
# ignored/reclaimed. Must exceed the worst-case time from port allocation to
# persisting the node record (which spans the SPDK boot), so a live add never
# loses its reserved port.
PORT_RESERVATION_TTL_SEC = 600

# A reservation made for a named slot (the rpc port of one storage node on one
# host) is kept this long instead. It is what hands a retried add the port of
# the attempt before it, so that the retry replaces that attempt's SPDK pod
# rather than starting a second one next to it. It has to outlive the gap
# between two attempts, which on OpenShift spans a whole MachineConfig rollout.
PORT_RESERVATION_SLOT_TTL_SEC = 24 * 3600

# How the node agent's spdk_process_start begins its error when it declined to
# create the pod because a later request for the same pod had arrived. The
# request that gets this answer started nothing, so its caller must not tear
# the pod down on the way out: the pod on that port is the later request's.
SPDK_START_SUPERSEDED = "spdk_process_start superseded"

# add_node_add_task's dedup check (by node_addr) is itself a plain
# read-then-write: two concurrent posts for one host can both pass it before
# either commits, queuing two FN_NODE_ADD tasks for the same host (the
# create-time twin of the cluster_add mesh race above). Serialized per
# (cluster, node_addr) behind "node_add_task/<cluster_id>/<node_addr>". Short,
# unlike CLUSTER_ADD_LOCK_WAIT_TIMEOUT_SEC: the guarded section is a couple of
# FDB round trips, not the mesh section of add_node itself, so a waiter only
# needs to outlast the holder's own read-then-write.
NODE_ADD_TASK_LOCK_WAIT_TIMEOUT_SEC = 10

# A consistency-group subsystem move runs step by step (prepare, move, commit,
# rollback), each a loop of JSON-RPC calls over the group's HA nodes that no
# FDB transaction can cover, and the operator may send the next step, or a
# rollback, to another API replica before the last one answered. Serialized
# per group behind "cg_subsystem_move/<group_id>". A waiter outlasts one
# step's loop over the HA nodes, seconds per node; the move step also checks
# the hosts' suspend deadline once it holds the lock, so waiting cannot make
# it act late.
CG_SUBSYSTEM_MOVE_LOCK_WAIT_TIMEOUT_SEC = 60

# Snapshot create concurrency: the primary-create + replica-register sequence of
# a snapshot is serialized per lvstore behind an LVStoreMutationLock so that
# concurrent snapshot creates of the same lvstore register on the
# secondary/tertiary in creation (blobid) order. Out-of-order registration
# builds the replica blob tree with a child before its parent and corrupts the
# lvstore. The holder refreshes the lock every LVSTORE_MUTATION_LOCK_HEARTBEAT_SEC;
# a lock whose heartbeat is older than LVSTORE_MUTATION_LOCK_TTL_SEC is treated
# as abandoned (holder crashed) and may be reclaimed. A caller waits at most
# LVSTORE_MUTATION_LOCK_WAIT_SEC for the lock before failing (retryable). TTL is
# several heartbeats wide so a live-but-slow holder (a register RPC can take many
# seconds under load) is never falsely preempted.
LVSTORE_MUTATION_LOCK_HEARTBEAT_SEC = 15
LVSTORE_MUTATION_LOCK_TTL_SEC = 60
LVSTORE_MUTATION_LOCK_WAIT_SEC = 120

# A create/snapshot/clone request may block on two sequential waits before doing
# any RPC work: first the node-level sync-delete drain (LVOL_SYNC_DELETE_WAIT_SEC),
# then the per-lvstore mutation lock (LVSTORE_MUTATION_LOCK_WAIT_SEC). These locks
# MUST time out before the front-end API cuts the connection, otherwise a waiting
# request is severed mid-operation and can leave a half-registered object. The
# invariant the deployment must hold (HAProxy timeout server/client in
# scripts/haproxy.cfg is the binding API timeout; uvicorn imposes none; the CLI
# runs controllers in-process):
#
#   API_OPERATION_TIMEOUT  >  LVOL_SYNC_DELETE_WAIT_SEC
#                             + LVSTORE_MUTATION_LOCK_WAIT_SEC
#                             + worst-case create+register RPC work
#
# Current budget: 60 + 120 = 180s max lock wait, leaving 120s of the 300s API
# timeout for RPC work. Keep haproxy.cfg in sync if these change.
LVOL_SYNC_DELETE_WAIT_SEC = 60
API_OPERATION_TIMEOUT_SEC = 300

# An LVol left in STATUS_IN_CREATION longer than this is treated as an orphaned
# create (the creating process died before reaching ONLINE) and is cleaned up
# by lvol_monitor. Must be comfortably longer than the slowest legitimate
# create (HA multi-node registration) so an in-progress create is never killed.
LVOL_IN_CREATION_STALE_SEC = 600

# A demoted LVol pending deletion (source torn down mid fail-over, e.g. by
# Ramen's PVC cascade) keeps its FDB record past the point its physical data
# is gone, since replicate_lvol_on_target_cluster still needs its fields
# (replication_node_id, nqn/ns_id, cluster ids) to complete a pending
# PromoteVolume addressed by this same id. lvol_monitor gives up and reaps
# the record once a demote is older than this with no fail-over completed.
LVOL_DEMOTE_FAILOVER_HOLD_SEC = 3600

SIMPLY_BLOCK_SPDK_CORE_IMAGE = "simplyblock/spdk-core:v24.05-tag-latest"
SIMPLY_BLOCK_DOCKER_IMAGE = get_config_var(
        "SIMPLY_BLOCK_DOCKER_IMAGE","simplyblock/simplyblock:main")
SIMPLY_BLOCK_CLI_NAME = get_config_var(
        "SIMPLY_BLOCK_COMMAND_NAME", "sbcli")
SIMPLY_BLOCK_SPDK_ULTRA_IMAGE = get_config_var(
        "SIMPLY_BLOCK_SPDK_ULTRA_IMAGE", "registry.simplyblock.ai/ultra:main-latest")
# talosctl, run as a Job on a Talos worker to reserve its huge pages through the
# Talos API (the host has no shell and no writable sysfs for us). Pin the tag
# to the cluster's Talos minor; the operator passes TALOSCTL_IMAGE through.
TALOSCTL_IMAGE = get_config_var(
        "TALOSCTL_IMAGE", "quay.io/simplyblock-io/talosctl:v1.14.3")
# The Secret Talos issues for a `talos.dev/v1alpha1 ServiceAccount` of the same
# name in our namespace (`talosctl inject serviceaccount` default naming); it
# holds the client config the Job authenticates to the node's apid with.
TALOS_API_SECRET = get_config_var(
        "TALOS_API_SECRET", "talos-api-access-talos-secrets")
# Whether the node may change a Talos worker's machine config through the Talos
# API ("managed": talosctl Jobs patch machine.sysfs and machine.kubelet.extraConfig,
# which needs the os:admin Secret above in the namespace) or only verifies what
# the machine config already provides ("preprovisioned", the default: no Talos
# API credentials anywhere, and a short pool or an unconfigured kubelet fails the
# add with the patch to apply). The operator passes it through from
# StorageCluster.spec.storageNodes.talosMachineConfig.
TALOS_MACHINE_CONFIG = get_config_var("TALOS_MACHINE_CONFIG", "preprovisioned")
SIMPLY_BLOCK_VERSION = __version__

GELF_PORT = 12202

MIN_HUGE_PAGE_MEMORY_FOR_LVOL = 209715200
MIN_SYS_MEMORY_FOR_LVOL = 524288000
EXTRA_SMALL_POOL_COUNT = 30000
EXTRA_LARGE_POOL_COUNT = 10240
# iobuf pools (calculate_pool_count). Large buffers are not used in the data
# path (NVMe-oF io_unit_size is 8 KiB, no zcopy, bdev callers supply buffers):
# a fixed 100 MiB reserve instead of ~490 MiB. Small buffers get 300 MiB more,
# for replication's transfers and merges (chains of 8 KiB). bed bf18
# 2026-11-09: the hugepage heap ran out (5816 DMA allocation failures).
IOBUF_SMALL_BUFSIZE = 8 * 1024
IOBUF_LARGE_BUFSIZE = 132 * 1024
IOBUF_LARGE_POOL_BYTES = 100 * 1024 * 1024
IOBUF_SMALL_POOL_EXTRA_BYTES = 300 * 1024 * 1024
# Per-thread iobuf caches of modules that do not draw buffers in the data
# path: they only park pool buffers (bdev default 128/16, accel was 512/64).
# The NVMe-oF poll-group cache (buf_cache_size) is kept: it is used.
BDEV_IOBUF_SMALL_CACHE_SIZE = 16
BDEV_IOBUF_LARGE_CACHE_SIZE = 2
ACCEL_SMALL_CACHE_SIZE = 32
ACCEL_LARGE_CACHE_SIZE = 2

# Hugepage budget (calculate_pool_count, calculate_bdev_io_pool_size,
# calculate_minimum_hp_memory). Every pool is sized for the saturation point
# of a 200 Gbit node -- 2M 4K-read / 1M 4K-write IOPS at 7-8 ms latency
# (Little's law: concurrency = IOPS x latency) -- so that no pool and no heap
# allocation limits IOPS below saturation; above it, more IO only adds latency.
# The figure is an explicit sum of the consumers, not pools + a flat reserve:
# the old 4*cpu + 1.1*pools + 22 MiB*max_lvol + 3 GiB had no term for the
# bdev_io pool, the NVMe/TCP qpairs, distrib's parity buffers or the blobstore
# masks, and when max_lvol was 30 instead of 60 the 22 MiB term no longer
# covered them (pnfs_rwx_rapid_nogap_k8s 2026-11-13: lvol registration and
# failover "Cannot update lvolstore ... rc = -12", qpair allocation failures).
#
# Small iobuf pool: data in flight at saturation -- 200 Gbit x 8 ms = 200 MB
# (24.4k buffers) of 128K IO, or 16k 4K reads plus ~13k peer reads -- with
# headroom; plus blobstore merge/CoW pieces, the replication reserve
# (IOBUF_SMALL_POOL_EXTRA_BYTES) and the buffers parked in per-thread caches.
IOBUF_SMALL_DATA_COUNT = 40960          # 320 MiB
IOBUF_SMALL_MERGE_COW_COUNT = 4608      # 36 MiB
NVMF_BUF_CACHE_SIZE = 512               # NVMe-oF transport buf_cache_size, per poll group
# bdev_io pool (bdev_set_options bdev_io_pool_size). At 8 ms a 4K-write
# saturation holds ~16k top-level bdev_ios (lvol + raid0 per IO) plus, while
# distrib processes them, ~5 children per write and ~2 per peer IO arriving
# at alceml: 36k-118k depending on where the queueing happens. The SPDK
# default of 65535 is kept (not cut): a smaller pool would cap write IOPS at
# saturation. bf20 (2026-11-10, heavy IO + migration) peaked at 6861 in use.
# Every SPDK thread takes BDEV_IO_CACHE_SIZE into its cache at start and SPDK
# aborts if the pool runs dry, so the pool also covers the caches.
BDEV_IO_CACHE_SIZE = 64
BDEV_IO_POOL_SIZE = 65535
BDEV_IO_POOL_THREADS_PER_CORE = 4
# Bytes per bdev_io: sizeof(spdk_bdev_io) + the largest module context
# (bdev_get_io_pool_stats bdev_io_size). 1792 B measured on ultra main since
# #241 (7f08f4c2) moved distrib's t_task out of the bdev_io (53280 B before),
# rounded up to 2 KiB. Needs an ultra image with #241; release branches whose
# ultra lacks it keep 53 KiB.
BDEV_IO_SIZE_ESTIMATE = 2 * 1024
# distrib parity/recovery buffers in flight at saturation (node-wide).
HP_DISTRIB_DATA_BUF_BYTES = 512 * 1024 * 1024
# Blobstore md journal: 64 MiB per lvstore, up to 3 lvstores (primary,
# secondary, tertiary) per node.
HP_MD_JOURNAL_BYTES = 3 * 64 * 1024 * 1024
# NVMe/TCP target qpair: max_queue_depth (128) x in_capsule_data_size (8 KiB)
# plus 2 x 128 + 1 PDUs of ~1.1 KiB. Initiator qpair: request buffer + send PDUs.
HP_NVMF_QPAIR_BYTES = 128 * 8192 + 257 * 1152
HP_NVME_INITIATOR_QPAIR_BYTES = 360 * 1024
# qpairs to/from other storage nodes (remote devices, JM, hublvol), per core.
HP_PEER_QPAIRS_PER_CORE = 16
# Blobstore: used-clusters bit array and a load/failover mask of the same size
# per lvstore copy (40 MiB each at 1.25 PiB provisioned, 4 MiB clusters),
# 3 copies, plus the 16 MiB dump page buffer and the md-page arrays.
HP_BLOBSTORE_BYTES = 272 * 1024 * 1024
HP_THREAD_BYTES_BASE = 16 * 1024 * 1024     # SPDK message mempool etc.
HP_THREAD_BYTES_PER_CORE = 4 * 1024 * 1024  # thread rings, per-thread channels
HP_OVERHEAD_FACTOR = 1.15                   # DPDK heap headers and fragmentation
# Unassigned hugepage reserve, added after HP_OVERHEAD_FACTOR. When the bdev_io
# estimate dropped from 53 KiB to 2 KiB (ultra #241), the budget was lowered by
# only 2 GiB, not by the full amount freed: the rest (~1.67 GiB) stays as a reserve.
HP_RESERVE_BYTES = (int(BDEV_IO_POOL_SIZE * (53 * 1024 - BDEV_IO_SIZE_ESTIMATE) * HP_OVERHEAD_FACTOR)
                    - 2 * 1024 ** 3)
# One hugepage figure for all usual node sizes: every node gets at least the
# budget of this reference node (6.5 GiB); only larger nodes get more. Smaller
# nodes would save under 2.3 GiB, which isn't worth a per-size figure.
HP_REFERENCE_CORES = 32
HP_REFERENCE_SUBSYSTEMS = 250
# System (non-hugepage) memory of the SPDK container, also its hard memory
# limit (k8s request = limit, docker mem_limit): a base for the process
# (binary, DPDK, threads, RPC) plus the metadata that grows with capacity --
# distrib placement maps (3 role maps + one JM compression map) and alceml
# (~170 B per 2 MiB page). Measured on ultra with the compact page table
# (ultra #245/#247): a compact page costs 15-30 B, a page with 10 page-copy
# layers 2.8-7.9 KiB. Planned for 80% compact pages and 20% at the page-copy
# chain cap (CoW, outages): 0.60-0.64 GiB per raw TiB, so 0.7 GiB per TiB.
SYS_MEMORY_BASE_BYTES = 2 * 1024 ** 3
SYS_MEMORY_PER_TIB_BYTES = int(0.7 * 1024 ** 3)
EXTRA_SYS_MEMORY = 0.10

INSTANCE_STORAGE_DATA = {
        'i4i.large': {'number_of_devices': 1, 'size_per_device_gb': 468},
        'i4i.xlarge': {'number_of_devices': 1, 'size_per_device_gb': 937},
        'i4i.2xlarge': {'number_of_devices': 1, 'size_per_device_gb': 1875},
        'i4i.4xlarge': {'number_of_devices': 1, 'size_per_device_gb': 3750},
        'i4i.8xlarge': {'number_of_devices': 2, 'size_per_device_gb': 3750},
        'i4i.12xlarge': {'number_of_devices': 3, 'size_per_device_gb': 3750},
        'i4i.16xlarge': {'number_of_devices': 4, 'size_per_device_gb': 3750},
        'i4i.24xlarge': {'number_of_devices': 6, 'size_per_device_gb': 3750},
        'i4i.32xlarge': {'number_of_devices': 8, 'size_per_device_gb': 3750},

        'i4i.metal': {'number_of_devices': 8, 'size_per_device_gb': 3750},
        'i3en.large': {'number_of_devices': 1, 'size_per_device_gb': 1250},
        'i3en.xlarge': {'number_of_devices': 1, 'size_per_device_gb': 2500},
        'i3en.2xlarge': {'number_of_devices': 2, 'size_per_device_gb': 2500},
        'i3en.3xlarge': {'number_of_devices': 1, 'size_per_device_gb': 7500},
        'i3en.6xlarge': {'number_of_devices': 2, 'size_per_device_gb': 7500},
        'i3en.12xlarge': {'number_of_devices': 4, 'size_per_device_gb': 7500},
        'i3en.24xlarge': {'number_of_devices': 8, 'size_per_device_gb': 7500},
        'i3en.metal': {'number_of_devices': 8, 'size_per_device_gb': 7500},

        'm6id.large': {'number_of_devices': 1, 'size_per_device_gb': 116},
        'm6id.xlarge': {'number_of_devices': 1, 'size_per_device_gb': 237},
        'm6id.2xlarge': {'number_of_devices': 1, 'size_per_device_gb': 474},
        'm6id.4xlarge': {'number_of_devices': 1, 'size_per_device_gb': 950},
        'm6id.8xlarge': {'number_of_devices': 1, 'size_per_device_gb': 1900},
    }

# ---------------------------------------------------------------------------
# Hard object limits (enforced on every create / resize path, CLI and API).
#
# These are product limits, not capacity math: they bound the shapes that the
# SPDK blobstore/lvol layer has been validated to serve without degradation.
#
# MAX_LVOL_SIZE            largest provisioned size of one volume (create,
#                          resize, clone --resize, and the thin max_size ceiling).
# MAX_SNAPSHOTS_PER_LVOL   active (non-deleted) snapshots of one volume. A
#                          volume's snapshots form one blob chain; every
#                          snapshot deepens the chain that reads of that volume
#                          and its clones must walk.
# MAX_CLONES_PER_SNAPSHOT  active (non-deleted) clones created from one
#                          snapshot.
#
# Deleted objects never count; objects in deletion still do (they are still in
# the chain until the delete completes). Internal snapshots (replication /
# migration, SnapShot.TYPE_INTERNAL) are exempt from the snapshot cap so a
# volume at the cap can still be replicated and migrated -- they are transient.
# ---------------------------------------------------------------------------
MAX_LVOL_SIZE = 70 * 1024 ** 4          # 70 TiB
MAX_SNAPSHOTS_PER_LVOL = 100
MAX_CLONES_PER_SNAPSHOT = 500

# Backward-compatible alias (previously defined but never enforced).
MAX_SNAP_COUNT = MAX_SNAPSHOTS_PER_LVOL

# Hard per-lvstore object cap: an lvstore serves at most this many objects
# (lvols + clones + snapshots), counted against the lvstore's owning node.
# Enforced on every create path (lvol create, snapshot create, clone). A node
# that temporarily serves a second LVS (takeover / acting leader) gets an
# independent budget per LVS — the limit protects each lvstore's blobstore
# and journal, not the host. Replaces the earlier per-core cap
# (cores x 2000); object-count overload precedent: run 20260712-231123,
# ~68k objects on one 12-core instance drove swap thrash and a JC-quartet
# abort -- which is an order of magnitude above this cap, so the headroom
# below it is real.
#
# Raised 6000 -> 12000 on 2026-08-20, lowered back to 6000 on 2026-08-28.
MAX_OBJECTS_PER_LVSTORE = 6000

# Hard cap on namespaces (lvols) sharing one nvmf subsystem. The DEFAULT for
# namespaced creates stays LVO_MAX_NAMESPACES_PER_SUBSYS; this is the ceiling
# a caller-supplied max_namespace_per_subsys may not exceed, and it also
# bounds joins into legacy subsystems recorded with a larger max.
MAX_NAMESPACES_PER_SUBSYSTEM = 50

# Hard cap on lvol subsystems per node (primary subsystems; namespaced
# volumes share one). Applied as a ceiling over the node's configured
# max_lvol: effective limit = min(max_lvol, this).
#
# It is also the admission ceiling for the user-supplied max_lvol itself
# (`sn configure --max-subsys`, `sn restart --max-subsys`, the k8s
# node-configure entrypoint and persist_node_config). A larger value was
# accepted before and then silently clamped at placement time, so the node
# reserved huge pages for subsystems it could never serve and operators
# believed a limit that did not hold. Ingress now rejects anything above
# this; internal readers of an already-stored config clamp with a warning.
# Raised 75 -> 500 on 2026-10-29.
MAX_SUBSYSTEMS_PER_NODE = 500

# Subsystems per node a host is sized for when nothing asks for more: what
# `sn configure` prices huge pages for, and so what a cluster created without
# --max-subsys (max_subsys = 0, the product default) runs with. Kept apart
# from the ceiling above, which costs ~35 MiB of huge pages per subsystem:
# sizing every host for the ceiling would reserve ~17 GiB on nodes that never
# carry more than this.
DEFAULT_SUBSYSTEMS_PER_NODE = 75

# Hard cap on open-epoch members of one consistency group. The group snapshot
# freezes I/O across every member with one bdev_lvol_snapshot_group call, so a
# larger group widens the frozen window and the all-or-nothing rollback surface;
# 20 keeps the freeze bounded while covering realistic multi-volume applications.
MAX_CONSISTENCY_GROUP_MEMBERS = 20

# Cross-cluster cutover: upper bound for the iterative delta-shrink phase
# (snapshot -> wait replicated -> snapshot -> wait) before the final freeze.
# Two rounds normally complete within 2 replication intervals + transfer time.
REPL_CUTOVER_SHRINK_TIMEOUT_SEC = 900
# Safety timeout for the operator preconnect signal. The task suspends indefinitely
# waiting for POST .../replication/cutover-proceed; this is the fallback deadline
# if the operator is unavailable. Cutover proceeds regardless after this many seconds.
REPL_CUTOVER_PROCEED_TIMEOUT_SEC = 120

# --- cutover delta convergence -------------------------------------------
# The IO freeze copies everything written since the last replicated snapshot,
# so the cutover converges the delta FIRST: take a snapshot, transfer it, and
# immediately take the next, until a round transfers in "low seconds". A fixed
# two rounds (the previous behaviour) does not converge under load -- it just
# stops.
REPL_CUTOVER_CONVERGE_TARGET_SEC = 2.0
# Safety bound: a volume written faster than it replicates never converges, so
# stop and freeze rather than looping forever -- but only when the freeze can
# succeed (REPL_CUTOVER_FREEZE_MAX_ROUND_SEC); otherwise rounds continue until
# shrink_deadline.
REPL_CUTOVER_MAX_SHRINK_ROUNDS = 12
# A volume whose snapshots are not being deleted as fast as replication takes
# them takes no new internal replication snapshot while this many are pending
# deletion (in deletion, or replicated beyond what retention keeps). Sized to
# match the endgame's round bound (2026-11-04).
REPL_MAX_DELETION_BACKLOG = REPL_CUTOVER_MAX_SHRINK_ROUNDS
# Bounded chains in the replication phase (not the final cutover, whose rounds
# have their own bound above). Every transfer adds a layer on the target (its
# landing copy, converted into a snapshot) and retention merges the oldest one
# away by deleting it (swap-merge into its successor). When that merge falls
# behind, each further layer pins every page the client rewrites since: bed
# bf21 2026-11-10 reached blob-chain depth 7 under rewrite load and 93-99 %
# device use (cannot_allocate, client EIO). So a volume's next transfer and its
# next cadence snapshot wait while more than this many of its target layers
# are not merged yet (beyond retention, being deleted, or a landing copy still
# merging with its base) -- replication slows to the speed of the merge.
REPL_MAX_UNMERGED_LANDING_LAYERS = 1
# The same bound on the source side: no cadence snapshot while more than this
# many of the volume's replication snapshots are unreplicated or replicated
# but not pruned yet (beyond retention, or being deleted).
REPL_MAX_PENDING_SOURCE_SNAPSHOTS = 2
# A hold that sees no progress (the backlog does not shrink) for this long is
# released once, loudly: a merge that never completes (a prune deferred for
# good) must not turn into a silent replication stop.
REPL_MERGE_HOLD_MAX_SEC = 1800
# Hard limit SPDK puts on bdev_lvol_transfer_final_step: the final step's
# terminate_timeout is armed when it starts and fails the transfer ("Task
# transfer terminate timeout ...", transfer_state 'Failed') once it passes.
# It is a compile-time constant in the SPDK fork
# (SPDK_LVOL_TRANSFER_TERMINATE_TIMEOUT, lib/lvol/lvol.c), NOT an RPC
# parameter: keep this mirror in sync with it.
REPL_CUTOVER_FINAL_STEP_LIMIT_SEC = 12
# Freeze only when the last convergence round took at most this fraction of the
# final-step limit. The last round's duration is the best available estimate of
# how long the frozen final delta takes to copy, but the final delta also
# carries everything written between that round and the freeze (clone build,
# preconnect gate), and the final step does metadata work of its own. Half the
# limit (6s) leaves that margin and also stays inside the client's 8s
# fast_io_fail_tmo. bf12 2026-11-03: rounds of 16-30s froze "anyway" and every
# final step failed at the 12s limit.
REPL_CUTOVER_FREEZE_SAFE_FRACTION = 0.5
REPL_CUTOVER_FREEZE_MAX_ROUND_SEC = (REPL_CUTOVER_FINAL_STEP_LIMIT_SEC
                                     * REPL_CUTOVER_FREEZE_SAFE_FRACTION)
# A shrink deadline reached without a round short enough to freeze abandons
# the endgame instead of freezing into a certain failure: the lvstore claim is
# released, the volume replicates on its ordinary cadence, and the endgame is
# retried after this long (the abandon burns one attempt of the task's budget).
REPL_CUTOVER_ENDGAME_BACKOFF_SEC = 300
# One lvstore member failing to register volumes the leader created: alert once
# this many DIFFERENT volumes failed on the same (member, lvstore) within the
# window, and again at most every REALERT seconds while it persists. A per-task
# alert never fires for this: replication landing volumes are deleted long
# before their own sync-op task reaches TASK_FAILURE_ALERT_THRESHOLD (bf36,
# 2026-11-25: 411 failures on one tertiary over 10 h, no alert).
LVS_MEMBER_REGISTER_FAIL_ALERT_LVOLS = 5
LVS_MEMBER_REGISTER_FAIL_WINDOW_SEC = 1800
LVS_MEMBER_REGISTER_FAIL_REALERT_SEC = 3600
# On that alert the control plane reloads the member's copy of the lvstore
# (controllers/lvs_member_repair: bdev_lvol_update_lvstore on a non-leader while
# another member leads), at most once per this interval per (member, lvstore).
LVS_MEMBER_REPAIR_INTERVAL_SEC = 1800
LVS_MEMBER_REPAIR_RPC_TIMEOUT_SEC = 60
# When the registrations fail again after a successful reload, the control plane
# restarts the member's node (the reload cannot rebuild a stale data-layer view),
# at most once per this interval per node (persisted on the node). Failures after
# that automatic restart, or within the interval, need manual action.
LVS_MEMBER_AUTO_RESTART_INTERVAL_SEC = 6 * 3600
# Replication into an lvstore with a member that cannot be chained sends full
# copies (a delta needs the landing volume on every member): reported at most
# once per this interval per (lvstore, member), with the count since.
LVS_MEMBER_BLOCKS_DELTA_REPORT_SEC = 3600
# --- a migration must not fill its source cluster (bed bf29, 2026-11-20) ---
# Five endgames of one source cluster at once, under sustained overwrite, took
# a shrink snapshot every 15-30 s each; every one pinned what the client
# overwrote after it, and their deletions fell behind: 41% -> 99% in 16 min.
# See simplyblock_core/migration_space.py. These hold back only the
# migration's own snapshots -- never client IO or client volume creation.
#
# Cutover endgames (shrink-round phase) running at once per SOURCE cluster.
# The others replicate on their ordinary cadence while they wait for a slot.
REPL_CUTOVER_MAX_ENDGAMES_PER_CLUSTER = 1
# A volume refused an endgame slot records when it started waiting; a free slot
# goes to the volume that has waited longest, among those whose wait was renewed
# within this many seconds (a waiting task re-checks every few seconds, so an
# older mark means it stopped waiting: it fell behind, or its task ended).
# bf36 (2026-11-26): one volume that could not converge re-took the slot after
# every 5-minute back-off, five times in R8a, while another waited 1496 passes.
REPL_ENDGAME_QUEUE_FRESH_SEC = 180
# An endgame takes its next round snapshot only once none of the volume's
# snapshots is still in deletion -- for at most this long per wait: a deletion
# that is stuck (no leader, a clone in deletion) must not stall the endgame
# into its shrink deadline on its own. The free-space check still applies.
REPL_ENDGAME_DELETION_WAIT_MAX_SEC = 300
# A migration snapshot needs this many times the bytes written to the volume
# since its last snapshot free on the source (the snapshot pins them, and the
# client overwrites about as much again while the round transfers) ...
REPL_MIGRATION_HEADROOM_FACTOR = 2
# ... and never less than this share of the cluster (other volumes' writes,
# and the capacity record being up to a collector interval old).
REPL_MIGRATION_MIN_FREE_PCT = 5
# A cluster capacity record older than this is no reading (the collector
# writes one every DEV_STAT_COLLECTOR_INTERVAL_SEC).
REPL_MIGRATION_CAPACITY_STALE_SEC = 120
# Without a usable capacity reading a migration snapshot waits this long, then
# goes ahead without the check (logged): a broken stats collector must not
# stop migrations for good.
REPL_MIGRATION_CAPACITY_UNKNOWN_WAIT_SEC = 120
# A cutover endgame whose target node is down before its clone exists cannot
# progress, and holds its volume out of ordinary replication while it waits
# (bed bf29 R3b: RPO 1280 s). After this long it is given up -- no attempt
# burned, no back-off -- and the volume replicates on its cadence until the
# target is back.
REPL_CUTOVER_TARGET_DOWN_GRACE_SEC = 60
# --- cutover source throttle ----------------------------------------------
# A round converges to overhead / (1 - W/T): with the application writing at
# W and the delta transferring at T, no number of rounds gets under the
# per-round fixed cost divided by that factor (bed bf13 2026-11-05: W/T = 0.4,
# ~5 s of fixed cost, rounds settled at 6-13 s against a 2 s target for 34
# rounds). Once the first rounds show the delta is not shrinking, the source
# volume's write bandwidth is capped for the rest of the endgame -- including
# the clone build and the preconnect wait, whose writes the frozen final step
# must copy -- and restored when the endgame ends (cutover done, abandoned or
# failed). A volume whose pool carries QoS of its own is not throttled.
REPL_CUTOVER_THROTTLE_AFTER_ROUND = 2
REPL_CUTOVER_THROTTLE_W_MBPS = 8
# Each failed or abandoned attempt of the same cutover halves the cap (8, 4,
# 2, 1 MB/s), never below this.
REPL_CUTOVER_THROTTLE_MIN_MBPS = 1
# Endgame rounds send each round snapshot's dirty pages straight into the
# cutover clone (cow_landing, like the final step) instead of replicating it
# into a landing volume that the target then merges with its base whole
# cluster by whole cluster (bf18, 2026-11-09: 9.2-9.8 GB, 35-44 s per round of
# a randomly written 10 GiB volume, whatever the source cap). Needs the
# early-prepared clone and an SPDK whose bdev_lvol_transfer takes cow_landing
# (no completion signal into a clone, spdk #89).
REPL_CUTOVER_DIRECT_ROUNDS = True
# Sends of one direct round (a failed or vanished transfer is sent again)
# before the endgame is abandoned.
REPL_CUTOVER_DIRECT_ROUND_SUBMITS = 3
# A replication snapshot that nothing pairs with or builds on any more (an
# orphaned landing copy: its source was retired at a --delete-source cutover,
# it is no live volume's base, its landing volume is gone) is handed to the
# retired-snapshot reaper once it is this old. The age keeps the sweep clear
# of a copy whose replicate-finish is still writing its links.
REPL_ORPHAN_SNAPSHOT_GRACE_SEC = 600
# The orphan sweep reads the full record of every candidate and asks SPDK
# about each one it would mark; run it at most this often per cluster. A
# chain of orphans drains one layer per sweep.
REPL_ORPHAN_SWEEP_INTERVAL_SEC = 120
# --- catch-up throttle ------------------------------------------------------
# A volume whose replication persistently cannot catch up never reaches the
# endgame: the target cannot absorb what the source writes (bf17, 2026-11-08:
# the last volume of eight waited for hours behind seven already migrated
# onto the same saturated target). Whatever the cause, it is detected from
# the volume's own replication alone: the catch-up wait is cut into windows
# of this length, and a window in which neither the lowest lag nor the
# lowest byte backlog improved on the previous window's by
# REPL_CATCHUP_PROGRESS_FRACTION is a window without progress. The first
# window is a baseline.
# 120 s (was 300): the throttle now engages after ~6 min instead of >= 15.
# Bed bf20 (2026-11-10, heavy fio): three volumes that started late shared the
# replication bandwidth and sat 13-23 min at 90-280 s lag before reaching the
# endgame, which then cut each over in ~3 min; round 1 took 36 min instead of
# ~18 (bf21). A delta round under that load takes ~75-150 s, so a window still
# normally sees the lag's low point; a window without one is a single strike.
REPL_CATCHUP_WINDOW_SEC = 120
REPL_CATCHUP_PROGRESS_FRACTION = 0.1
# After this many windows in a row without progress the source volume's
# writes are capped: first at REPL_CATCHUP_THROTTLE_FACTOR of its measured
# write rate (or REPL_CATCHUP_THROTTLE_START_MBPS when there is no measurement),
# then halved after every further run of windows without progress, never below
# REPL_CUTOVER_THROTTLE_MIN_MBPS. The cap stays until the cutover ends (done,
# failed for good or canceled): a failed endgame does not lift it.
REPL_CATCHUP_STRIKES = 2
REPL_CATCHUP_THROTTLE_FACTOR = 0.5
REPL_CATCHUP_THROTTLE_START_MBPS = 64
# How long after its freeze_started_at stamp a cutover counts as freezing (and
# so is spared by a plan cancel or a policy detach). A freeze is bounded by the
# final-step limit plus fence/restore RPCs; a stamp older than this is a pass
# that died mid-freeze.
REPL_CUTOVER_FREEZE_GUARD_SEC = 120
# When to stop converging in the open and take the lvstore for the endgame.
# A round completing within this multiple of the target means the delta is
# nearly converged, so the exclusive window that follows will be short. Claiming
# earlier serialises the bulk catch-up, which is what produced 0/20 cutovers in
# run 20260828_124859 (round 1 growing 340s -> 2584s purely from queueing).
# The endgame starts once ordinary replication has the target within this many
# seconds. Before that the cutover waits and takes NO snapshots of its own --
# the iterative snapshots ARE the endgame.
REPL_CUTOVER_ENDGAME_LAG_SEC = 50
# ... or once it keeps up in bytes: at most one replication snapshot is still
# outstanding and that snapshot plus what the live volume wrote since the
# newest snapshot is at most this much (dirty-page counts of the source
# leader). A volume written gigabytes per cadence interval keeps pace with an
# RPO of minutes and never meets the time gate (bf14, 2026-11-06: 5 of 8
# volumes never entered the endgame in two hours). The shrink deadline and
# the abandon/back-off rules still end an endgame that does not converge.
REPL_CUTOVER_ENDGAME_BACKLOG_BYTES = 8 * 1024 ** 3
# The cutover's final step sends the dirty-page delta written since the
# clone's base snapshot (cow_landing into the clone) instead of every dirty
# cluster whole, when SPDK and the write-count check allow it. Off: whole
# clusters, as before.
REPL_FINAL_STEP_DELTA = True
# Timeout of each member's write-count / dirty-count read made for the
# delta decisions above. The final step's read runs with the source fenced,
# so it must stay short; a member that does not answer means "no delta".
REPL_FINAL_DELTA_COUNTS_TIMEOUT_SEC = 2
# Migration-plan forecast fallbacks, used until the plan's own transfers and
# cutovers have been measured (simplyblock_core/migration_forecast.py).
REPL_FORECAST_DEFAULT_BYTES_PER_SEC = 200 * 1024 * 1024
REPL_FORECAST_DEFAULT_CUTOVER_SEC = 60
# An lvstore whose volumes are written at this fraction of its replication
# throughput or more is reported as not converging: the remaining margin is
# eaten by snapshot and convert overhead, and the lag never closes.
REPL_CONVERGENCE_MARGIN = 0.9
# Cadence a migration plan gives a volume that has none: the initial copy and
# the catch-up ride the cadence snapshots, so without one nothing ever ships.
REPL_MIGRATION_DEFAULT_INTERVAL_MIN = 1
# Rounds must follow each other within MILLISECONDS. Returning to the task
# scheduler between them costs TASK_EXEC_INTERVAL_SEC (10s) of fresh writes
# each time, which puts a floor under the delta no number of rounds can beat.
REPL_CUTOVER_POLL_INTERVAL_SEC = 0.2
# How long a single runner pass may stay inside the convergence loop.
REPL_CUTOVER_CONVERGE_BUDGET_SEC = 60
# ... and however short its rounds, one pass never stays inline longer than
# this: the window above is re-armed per round, and the runner is single
# threaded (other cutovers wait to freeze, their dirty sets growing).
REPL_CUTOVER_PASS_MAX_INLINE_SEC = 120
# Always worth polling inline for at least this long: a round that finishes
# just after the pass is handed back costs a full TASK_EXEC_INTERVAL_SEC of
# writes in the next round.
# The snapshot-replication runner now finishes a transfer in the pass that
# submitted it, so a convergence round completes in about the transfer's own
# duration. Staying inline across that is what makes "next snapshot within a
# second of completion" true; yielding mid-round reintroduces pass latency.
REPL_CUTOVER_MIN_INLINE_SEC = 30

# Whether to block the cutover on the operator's preconnect signal. The wait
# sits BETWEEN the cutover clone's base snapshot and the freeze, so every
# second of it is a second of writes the frozen final step must copy: with no
# operator present the 120s fallback timeout fired 34 times in one soak run and
# fed the 25-72s freezes. Deployments whose operator posts
# .../replication/cutover-proceed set this True and accept that cost until the
# clone's base can be advanced after the signal.
#
# Enabled by PR #1276: the operator's reconcileCutoverPending posts
# cutover-proceed for migration AND failback (annotFailbackTarget routes the
# call to the target cluster on failback). Without the gate the ANA flip races
# the client's preconnect, flipping ANA on listeners no client is connected to
# and then deleting the source subsystem, stranding every live client.
REPL_CUTOVER_PROCEED_REQUIRED = True

# --- noticing a finished transfer ----------------------------------------
# A transfer that has completed must be acted on within a second: the next
# convergence snapshot cannot be taken until the previous one is marked
# replicated, so observation latency lands directly in the IO freeze.
REPL_XFER_POLL_INTERVAL_SEC = 0.1
# Replication node fail-over (docs/replication-node-failover.md).
# Leadership of the TARGET lvstore must be seen on the same single member twice,
# this far apart, before a transfer or convert is sent to it: a leadership move
# in progress reports a leader on the old member, then none, then the new one.
REPL_LEADER_SETTLE_SEC = 2.0
# Source-member and target-leader switches a task may make without spending a
# retry. A switch is not the transfer's fault (an outage moved it), but a node
# that flaps must not keep a task alive for ever: past this, switches count.
REPL_MAX_NODE_SWITCHES = 6
# How long a target leader confirmed settled stays trusted without another
# settle wait, as long as each probe still shows it as the only leader.
REPL_LEADER_SETTLED_FOR_SEC = 30.0
# How long the submitting pass may wait inline for the transfer. The runner is
# single-threaded, so this is a starvation budget, not a timeout: exceeding it
# just falls back to being noticed on a later pass, REPL_ACTIVE_PASS_SEC later.
REPL_XFER_INLINE_WAIT_SEC = 1.0
# A delta's landing volume is merged with its base on the target as a job
# (bdev_lvol_merge_base): how long the finish waits for it inline, and how
# often it polls, before leaving it to the next pass. No inline wait: merges
# take minutes, and every second spent here blocks the single-threaded runner
# for every other task -- with three volumes merging, a pass took ~50 s and a
# finished merge was acted on that much later (bed run 4, 2026-10-24). The
# pass interval (REPL_ACTIVE_PASS_SEC) notices a finished merge instead.
REPL_MERGE_INLINE_WAIT_SEC = 0.0
REPL_MERGE_POLL_SEC = 1.0
# A landing merge that failed (e.g. -ENOMEM: the target could not get its
# DMA buffers) is not relaunched every pass: it waits REPL_MERGE_RETRY_MIN_SEC,
# doubling per consecutive failure up to REPL_MERGE_RETRY_MAX_SEC, and raises
# a REPLICATION_STALLED event from REPL_MERGE_FAIL_ALERT failures on, at most
# every REPL_MERGE_ALERT_EVERY_SEC (bed bf18 2026-11-09: 1883 relaunches in
# 37 min, every one failing with -12 within 5 ms, with no event).
REPL_MERGE_RETRY_MIN_SEC = 5.0
REPL_MERGE_RETRY_MAX_SEC = 120.0
REPL_MERGE_FAIL_ALERT = 3
REPL_MERGE_ALERT_EVERY_SEC = 600.0
# A transfer waiting for its TARGET lvstore to have a leader raises a
# REPLICATION_STALLED event once it has waited this long, then at most every
# REPL_MERGE_ALERT_EVERY_SEC. The node monitor gives a leaderless target a
# leader within about a minute of its primary going down (crashed or shut
# down); a wait beyond this means no member could be proven safe to lead.
REPL_TARGET_LEADERLESS_ALERT_SEC = 180
# A transfer that has waited this long for a target lvstore whose members are
# ALL online asks the control plane's guarded leaderless recovery
# (storage_node_ops.restore_healthy_lvs_leadership) to give it a leader, then
# at most every REPL_TARGET_LEADERLESS_RECOVER_EVERY_SEC. A primary SPDK that
# dropped the leadership itself takes it back only on IO, and a target gets
# none while replication waits (bf32 2026-11-21: LVS_7/LVS_10, 76 min).
REPL_TARGET_LEADERLESS_RECOVER_SEC = 60
REPL_TARGET_LEADERLESS_RECOVER_EVERY_SEC = 120
# Pass interval of the snapshot replication runner while any transfer or
# merge is in flight; TASK_EXEC_INTERVAL_SEC when idle. Not sub-second: each
# pass reads the task table (see test_transfer_completion_latency).
REPL_ACTIVE_PASS_SEC = 1.0
# Worker pool of the snapshot replication runner: how many replication tasks
# run at the same time. One runner used to execute every task of every volume
# of every cluster one after the other, and a task holds it for its whole
# transfer (a cutover round waits inline up to REPL_XFER_INLINE_WAIT_CUTOVER_SEC)
# and for every slow metadata RPC on the target (bed bf13 2026-11-05: landing
# creates of 20-47 s, converts of 32 s, so four replicating volumes got 1.7-way
# concurrency and a converging cutover waited 22-34 s for its round to start).
# 0 runs the tasks inline on the pass loop (tests, single-volume debugging).
REPL_RUNNER_WORKERS = int(os.getenv("REPL_RUNNER_WORKERS", "8"))
# Pause before a task that returned a failure is dispatched again.
REPL_RUNNER_RETRY_PAUSE_SEC = 3.0
# An in_creation landing volume (REP_*) whose create is not running in this
# runner and that no other live task of its snapshot may be creating is taken
# for a dead attempt's leftover and deleted only after this long. Landing
# creates take up to ~50 s on a loaded target (bed bf13); bed bf32 (2026-11-21)
# deleted one 2 s into its create, which left a stale registration on the
# secondaries.
REPL_LANDING_ABANDON_SEC = int(os.getenv("REPL_LANDING_ABANDON_SEC", "600"))
# Requests a replication transfer keeps in flight. A full transfer sends one
# whole cluster per request (16 x 2 MiB = 32 MiB in flight); a delta
# (allow_partial) sends at most 64 KiB per request, so it needs a deeper window
# for the same in-flight bytes (256 x 64 KiB = 16 MiB). Powers of two (SPDK
# rings).
REPL_XFER_BATCH = 16
REPL_XFER_PARTIAL_BATCH = 256
# The next snapshot of a volume may transfer while the target still merges the
# previous copy: the cycle then takes the longer of transfer and merge, not
# their sum. Its landing volume is chained onto that copy once the copy exists
# (snapshot_replication._finishing_predecessor).
REPL_OVERLAP_MERGE = True
# A volume in its final cutover already owns its lvstore and every other
# transfer on it is held, so there is nothing to starve -- wait as long as the
# transfer needs, because this is exactly the window the client freeze pays for.
REPL_XFER_INLINE_WAIT_CUTOVER_SEC = 300.0
# Delay before retrying a snapshot transfer whose transfer or finish failed:
# base * 2^retry, capped. An immediate retry repeats whatever the target did
# with the previous attempt.
REPL_RETRY_BACKOFF_BASE_SEC = 15
REPL_RETRY_BACKOFF_MAX_SEC = 600
# Pass interval for the cutover runner while any cutover is mid-round. The
# freeze pays for every millisecond between a transfer completing and the next
# snapshot starting, so this must stay well under a second.
# Pass interval while a cutover is mid-round. NOT sub-second: this loop reads
# the task table per pass, and polling a database at 5Hz to detect an event is
# the wrong shape. Sub-second reaction lives in the RPC-based inline wait.
REPL_CUTOVER_ACTIVE_POLL_SEC = 1.0
# How often the snapshot replication runner looks for a converging cutover's
# next shrink snapshot (snapshot_replication._EndgameWake). A point read of
# each converging cutover's own task row -- never the task table -- and only
# while one converges. Without it the snapshot waited for the runner's next
# pass: TASK_EXEC_INTERVAL_SEC, ~12 s of every ~21 s round on bed bf12
# (2026-11-03).
REPL_ENDGAME_WAKE_POLL_SEC = 0.2
# Build the cutover clone (and the replication record the operator's preconnect
# keys on) when the endgame STARTS instead of after the last round, so the
# operator's preconnect runs in parallel with the convergence rounds and the
# freeze follows the last round immediately. The clone is then based on an
# older copy than the last round's; the final step re-chains it onto the
# newest copy (bdev_lvol_transfer_final_step's snapshot_name ->
# spdk_lvol_chain on the receiver, bdev_lvol_add_clone on the peers), and the
# record follows. Off by default until verified on a bed: the re-chain of a
# clone onto a newer snapshot leaves the open reference spdk_bs_chain_snapshot
# _clone never drops on the old parent, which the post-cutover prune then
# deletes (see the special_delete open_ref history).
REPL_CUTOVER_EARLY_PREPARE = False

SPDK_PROXY_MULTI_THREADING_ENABLED=True
SPDK_PROXY_TIMEOUT=60*5
# How long a restart waits, after starting SPDK, for its RPC endpoint to answer.
# On Kubernetes under TLS the endpoint is <worker>.<spdk-proxy service>, a name
# the operator publishes only once the new SPDK pod serves an address (and DNS
# may cache the miss for up to 30 s): a fixed 5 s pause was not enough, and the
# failed lookup aborted the restart and deleted the pod again (bf36 R3b,
# 2026-11-26: 10 attempts in 75 min, the node never came back).
SPDK_RPC_READY_WAIT_SEC = 180
LVOL_NVME_CONNECT_RECONNECT_DELAY=2
LVOL_NVME_CONNECT_CTRL_LOSS_TMO=60*60
LVOL_NVME_CONNECT_FAST_IO_FAIL_TO=8
LVOL_NVME_CONNECT_NR_IO_QUEUES=3
# Client keep-alive. A blocked nvmf port stops answering keep-alives, and a
# block is only bounded by SPDK's own reject conversion at ack_timeout * 4 --
# with nvmf_create_transport ack_timeout=2000 that is 8s (rpc_client.py:391).
# At 4s the client gave up mid-fence: on 2026-09-01 a restart fence on a
# healthy peer held port 4440 for the full 8s, the request sat 7999742us in
# TCP_REQUEST_STATE_READY_TO_COMPLETE, and the qpairs were quiesced. The
# client keep-alive must outlast the worst-case fence, not expire inside it.
LVOL_NVME_KEEP_ALIVE_TO=8
LVOL_NVME_KEEP_ALIVE_TO_TCP=8
QPAIR_COUNT=64
CLIENT_QPAIR_COUNT=3
# 8 s, not 4 s. 4 s false-positives during a peer-reset reactor stall:
# when a peer dies, bdev_nvme's per-controller reset state machines run on
# the same SPDK reactor thread that polls JM/heartbeat qpairs to other
# peers, and the reactor can spend ~4 s in that bookkeeping. With a 4 s
# timeout, in-flight heartbeats to *healthy* peers age past the threshold
# during that stall, timeout_cb fires on every controller in lock-step,
# and the JC marks N JM slots blocked simultaneously — dropping
# n_safe_jms below the FT threshold and triggering a JCERR / DISTRIBD
# write fail (observed 2026-04-30 14:14:22 on a dual-outage soak step,
# stall measured at 4.144 s). 8 s absorbs the worst observed stall and
# still fast-fails wedged targets ~10× faster than the previous abort-
# hang path (multi-minute, the 2026-04-27 incident that motivated the
# action_on_timeout=reset switch — that switch stays; only the threshold
# reverts).
NVME_TIMEOUT_US=8000000
PCIE_TIMEOUT_US=2000000

# Max concurrent per-node workers during cluster_activate passes (recreate of
# primary/non-leader LVS, hublvol wiring, ANA flips). Sequential activation is
# O(nodes) at ~40 s/node — 22 min on a 32-node cluster (2026-07-08) — which
# starved the activation watchdog and every observer. Bounded so the mgmt node
# and the FDB layer are not overwhelmed by 32 parallel RPC fan-outs.
# Raised 8 -> 16 (2026-07-13): at 8 the passes ran 4 serial waves on a
# 32-node cluster (~13 min of lvstore passes in the validation run) while
# per-worker time is dominated by waiting on the target node's own SPDK
# (examine), not by mgmt/FDB load.
CLUSTER_ACTIVATION_MAX_PARALLEL_NODES=16

# Number of node-add tasks the runner processes concurrently. Single source of
# truth for "parallel add": also used as the initial storage-MCP maxUnavailable
# during bring-up, so up to this many nodes can reboot for CPU-topology at once
# (matching how many are being added in parallel) instead of a one-at-a-time
# queue. cluster_activate later narrows the pool to the cluster's fault tolerance.
NODE_ADD_MAX_PARALLEL=8

# Max concurrent node-restart tasks while the cluster is SUSPENDED (recovery
# after full-cluster outage/shutdown: every node offline, no client IO — so
# parallel restarts cannot violate FTT). One node restart is ~70 s; strictly
# sequential recovery of a 32-node cluster took ~38 min (2026-07-08). Online
# clusters keep one-restart-at-a-time semantics regardless of this value.
# 32: all nodes of a suspended cluster may restart together — the critical
# bi-directional interconnection phase is serialized by
# storage_node_ops._remote_connect_gate regardless of this fan-out, and
# per-node exclusivity is enforced by the dispatch _node_inflight map.
NODE_RESTART_MAX_PARALLEL_SUSPENDED=32

# Global cap on concurrently-RUNNING connect/reconnect worker threads across
# ALL parallel node restarts. A whole-failure-domain reboot dispatches up to
# NODE_RESTART_MAX_PARALLEL_SUSPENDED restarts, each fanning out per-peer /
# per-remote-device connect threads — 100+ concurrent threads were observed
# (2026-07-20 FD-0 reboot), saturating the single Python GIL and starving the
# (serialized) recreate's between-RPC work so the client-port-block window
# ballooned from ~2s to ~20s. Bounding the concurrent worker threads keeps GIL
# headroom for recreate while preserving enough I/O overlap. Tune via e2e.
RESTART_WORKER_MAX_CONCURRENCY=24

# Cap for the COORDINATOR tier: bounded workers that themselves spawn and
# join LEAF workers (peer-reconnect _one_peer -> per-device connect threads).
# Must be a semaphore distinct from RESTART_WORKER_MAX_CONCURRENCY: sharing
# one pool let 24 coordinators hold every slot while joining leaves that
# waited on the same semaphore — permanent deadlock, all nodes stuck
# in_restart (2026-07-21 FD reboot; py-spy: 24 holders / 469 waiters).
#
# 64, not 16: coordinators are I/O-bound (RPC + FDB waits release the GIL;
# their CPU share collapsed with the BaseModel reflection cache), and 16
# queued a 16-node FD recovery's peer sweeps into 30+ serial waves
# (py-spy 2026-07-21: exactly 16 running / 160 queued while every restart
# thread sat in the sweep join). 64 still bounds thread count but clears a
# full-cluster sweep in ~4 waves.
RESTART_COORDINATOR_MAX_CONCURRENCY=64

# Quiesce after blocking the CONFIGURED PRIMARY's client port in
# recreate_lvstore_on_non_leader, before the peer's examine. A fixed wait,
# NOT a drain: on this node class the only inflight counter
# (bdev_distrib_check_inflight_io) includes data-migration mover IO that a
# port block cannot stop, so poll-to-zero never settles on a migrating
# primary (the 10s regression fixed by 5cf279db). Client IO admitted before
# the block settles in single-digit ms; 200ms keeps ~2 orders of magnitude
# margin (was 500ms — 40% of the whole post-fix window, 2026-07-22).
# Durable replacement: nvmf-layer drain of the blocked port's own
# outstanding commands (nvmf_port_block wait_for_drain, SPDK fork change) —
# migration-immune and exact, on every node class.
NON_LEADER_BLOCK_QUIESCE_SEC = 0.2

# Budgets for RPCs issued while a peer's client port is fenced.
#
# The default RPCClient (timeout=180, retry=3, ~726s worst case) is unusable
# there. A blocked nvmf port auto-converts to REJECT at ack_timeout * 4 --
# nvmf_create_transport sets ack_timeout=2000, so 8s -- and once it does SPDK
# marks every qpair on that port rejected and drives it to QUIESCING, i.e. the
# client loses the path outright rather than merely waiting.
#
# 2026-09-01: a restart fence on a healthy peer ran the full 8s; one request
# sat 7,999,742us in TCP_REQUEST_STATE_READY_TO_COMPLETE and was released by
# the reject timer, not by the fence lifting. That surfaced as an IO timeout,
# the JC demoted the leader, and IO arriving afterwards was failed with a
# generic INTERNAL DEVICE ERROR, which Linux nvme-multipath does not retry on
# another path -- client EIO.
#
# Anything that overruns its budget must release the fence and abort the
# restart; the task runner re-queues it. A retried restart is cheap, a
# quiesced client path is not.
#: Backoff between self-repair attempts on an `unavailable` device, indexed by
#: the number of attempts already made. Five entries: immediate, then 10s, 60s,
#: 3m, 10m. After the last one the device sets retries_exhausted and stays
#: unavailable until it is failed or repaired by hand.
#:
#: Spaced rather than immediate-repeat because the cause is often not local at
#: all: a device is marked unavailable by CONSENSUS -- more than half the nodes
#: failing to reach it over NVMe-oF -- so a network problem produces the same
#: verdict as a broken bdev stack. The later attempts exist to catch a cause
#: that clears on its own.
DEVICE_REPAIR_BACKOFF_SEC = [0, 10, 60, 180, 600]

FENCE_RPC_TIMEOUT_SEC = 0.5
#: Per-peer budget for the data-plane quorum vote, and the ceiling on waiting
#: for the vote threads.
#:
#: This vote is a liveness question -- "does this peer still see the node's
#: remote_jm controller?" -- so a slow answer IS the answer. It used to run
#: rpc_client(timeout=8, retry=1) and then join() the vote threads with no
#: timeout at all, which put an unbounded wait inside the restart's port
#: fence.
#:
#: 2026-09-01, LVS_10: three peers voted in 3ms (16:28:29.006-29.009); a
#: fourth was dialling the node the soak had host-rebooted at 16:28:23 and
#: burned one full 8s timeout. The unbounded join held the fence until
#: 16:28:36.961 -- 7.95s, 65% of a 12.2s fence, waiting on a node already
#: known to be rebooting.
DP_VOTE_RPC_TIMEOUT_SEC = 0.5
DP_VOTE_RPC_RETRY = 1
#: Ceiling on the whole vote round. A thread still running when this expires
#: abstains -- which the quorum logic already handles -- rather than holding
#: its caller.
DP_VOTE_JOIN_TIMEOUT_SEC = 1.5
# One retry. Two attempts of 0.5s still fit comfortably under the deadline, and
# the deadline clamp below is what actually bounds the total -- a single
# transient refusal should not abort a restart on its own.
FENCE_RPC_RETRY = 1
# Hard ceiling on how long any peer's client port may stay fenced, measured
# from the first block. Sits just under the reject threshold (ack_timeout * 4 =
# 8s) so the fence is always released by us, never converted to reject by SPDK
# -- the conversion is what quiesces the client's qpairs and costs it the path.
# Checked before every in-fence RPC and on every iteration of the two in-window
# wait loops, and each RPC's timeout is clamped to the time remaining, so a
# call can never run past the deadline.
FENCE_DEADLINE_SEC = 7.5
# bdev_examine only SCHEDULES the examine and returns, so it lives inside the
# 0.5s budget like everything else. bdev_wait_for_examine is the one call that
# genuinely blocks -- it waits for the examine to finish -- and gets the longer
# budget. 6s is above the 0.5s norm but still inside the 8s reject threshold,
# and overrunning it releases the fence rather than stretching the block.
FENCE_WAIT_EXAMINE_TIMEOUT_SEC = 6
# bdev_lvol_set_leader on the recovering node is the other in-fence call that
# does real work: it replays the journal and re-levels the blobstore before it
# returns, so its latency scales with how much the lvstore has outstanding
# rather than with a healthy node's RPC round trip. 2026-10-14 run 63: a
# survivor holding a departing node's orphaned replica took 669ms against the
# 0.5s norm (the other survivors: 74ms and 153ms) and the restart aborted on
# every cycle, each one draining the cluster back to all-offline. 2s absorbs
# that with margin; two attempts (FENCE_RPC_RETRY) still fit the 7.5s deadline
# next to the rest of the window, and the clamp in _fenced() bounds the call to
# the time actually left on the fence.
FENCE_SET_LEADER_TIMEOUT_SEC = 2

NVMF_MAX_SUBSYSTEMS=50000
KATO=5000
# transport_ack_timeout exponent: server tears down a client qpair if it
# stays silent for ~2^ACK_TO ms. ACK_TO=11 (~2 s) is shorter than the LVS
# tertiary rejoin freeze window (≈ 4 s today) — the server kills healthy
# qpairs on the alive primary mid-freeze and clients see a multi-second
# stall on reissue. Bumped to 12 (~4 s) so the freeze fits inside the
# budget. Long-term, the freeze itself is being shortened (single-path
# hublvol attach + deferred failover); this stays as belt-and-braces so
# a stragglier rejoin doesn't immediately re-trip the bug.
ACK_TO=11
# bdev_retry_count must be non-zero for SPDK bdev_nvme to retry an aborted
# IO on the alternate path of an NVMe-oF multipath bdev (per the SPDK
# multipath docs). Multipath is in play whenever a node consumes a hublvol
# bdev that has both a primary-target and a secondary-target listener
# (i.e. any FTT≥1 cluster), independent of how many local NICs the node has.
# So we set the retries unconditionally rather than gating on data_nics.
# Worst-case retry budget: (1+BDEV_RETRY) * (1+TRANSPORT_RETRY) = 3*2 = 6
# transport submissions per failing IO before EIO bubbles to the caller.
BDEV_RETRY=2
TRANSPORT_RETRY=1
CTRL_LOSS_TO=1
FAST_FAIL_TO=0
RECONNECT_DELAY_CLUSTER=1

# Fixed size (in bytes) each distrib bdev reports up to the raid0/lvstore
# layer, independent of cluster raw capacity or number_of_distribs. 250 TiB.
#
# BIRTH-TIME ONLY: this is the size used when an lvstore is first created
# (create_lvstore). It must NEVER be read on the recreate/restart path --
# recreate_lvstore replays the persisted lvstore_stack verbatim, preserving
# each distrib's original num_blocks. Resizing a distrib under a live
# raid0/lvstore would corrupt the geometry, so existing lvstores must keep
# their persisted size across upgrades even if this constant changes.
DISTRIB_SIZE_BYTES = 274877906944000


SENTRY_SDK_DNS = "https://745047b017ac424b4173550e19910fb7@o4508953941311488.ingest.de.sentry.io/4508996361584720"
ONE_KB = 1024
TEMP_CORES_FILE = "/etc/simplyblock/tmp_cores_config"
PROMETHEUS_MULTIPROC_DIR = "/etc/simplyblock/metrics"

LINUX_DRV_MASS_STORAGE_ID = 1
LINUX_DRV_MASS_STORAGE_NVME_TYPE_ID = 8



NODES_CONFIG_FILE = "/etc/simplyblock/sn_config_file"
SYSTEM_INFO_FILE = "/etc/simplyblock/system_info"

LVO_MAX_NAMESPACES_PER_SUBSYS=32

CR_GROUP = "storage.simplyblock.io"
CR_VERSION  = "v1alpha2"

# Grafana alert rules read from the cluster event log rather than from Thanos,
# provisioned by `sbctl cluster event-alerts`. The plugin id is both the folder
# Grafana installs the plugin into and the data source `type` the rules use.
# 2.12.2 is the last Infinity release compatible with Grafana 10.0.12.
GRAFANA_EVENT_ALERTS_PLUGIN_ID = "yesoreyeram-infinity-datasource"
GRAFANA_EVENT_ALERTS_PLUGIN_URL = (
    "https://grafana.com/api/plugins/yesoreyeram-infinity-datasource/versions/2.12.2/download")

# The control plane as reached from the monitoring stack. HAProxy's default
# backend is the web API, so /api/v2 needs no route of its own; the same host
# prometheus.yml.j2 scrapes /cluster/metrics from.
MONITORING_CONTROL_PLANE_ADDR = "http://HAProxy"
MONITORING_GRAFANA_SERVICE = "monitoring_grafana"
MONITORING_PROMETHEUS_SERVICE = "monitoring_prometheus"

GRAFANA_K8S_ENDPOINT = "http://simplyblock-grafana:3000"
GRAYLOG_K8S_ENDPOINT = "http://simplyblock-graylog:9000"
OS_K8S_ENDPOINT = "http://opensearch-cluster-master:9200"

WEBAPI_K8S_ENDPOINT = "http://simplyblock-webappapi:5000/api/v2"

K8S_NAMESPACE = os.getenv('K8S_NAMESPACE', 'simplyblock')
# The names a cluster's workload is reached by when its record names none: a
# cluster created before the record existed, and the first cluster in a
# namespace. A storage node's hostname is <node>.<service>.<namespace>.svc, so
# these are part of every such node's identity.
K8S_SNODE_API_SERVICE = "simplyblock-storage-node-api"
K8S_SPDK_PROXY_SERVICE = "simplyblock-spdk-proxy"
K8S_SPDK_PROXY_TLS_SECRET = "simplyblock-spdk-proxy-tls"
OS_STATEFULSET_NAME = "simplyblock-opensearch"
MONGODB_STATEFULSET_NAME = "simplyblock-mongo"
GRAYLOG_STATEFULSET_NAME = "simplyblock-graylog"
PROMETHEUS_STATEFULSET_NAME = os.getenv('PROMETHEUS_URL', "simplyblock-prometheus")
PROMETHEUS_STATEFULSET_PORT = os.getenv('PROMETHEUS_PORT', "9090")
FDB_SERVICE_NAME = "simplyblock-fdb-cluster"
FDB_CONFIG_NAME = "simplyblock-fdb-cluster-config"
ADMIN_DEPLOY_NAME = "simplyblock-admin-control"

os_env_patch = [
    {"name": "OPENSEARCH_JAVA_OPTS", "value": "-Xms1g -Xmx1g"},
    {"name": "bootstrap.memory_lock", "value": "false"},
    {"name": "action.auto_create_index", "value": "false"},
    {"name": "plugins.security.ssl.http.enabled", "value": "false"},
    {"name": "plugins.security.disabled", "value": "true"},
    {"name": "discovery.type", "value": ""},
    {"name": "discovery.seed_hosts", "value": ",".join([
        "simplyblock-opensearch-0.opensearch-cluster-master-headless",
        "simplyblock-opensearch-1.opensearch-cluster-master-headless",
        "simplyblock-opensearch-2.opensearch-cluster-master-headless"
    ])},
    {"name": "cluster.initial_master_nodes", "value": ",".join([
        "simplyblock-opensearch-0",
        "simplyblock-opensearch-1",
        "simplyblock-opensearch-2"
    ])}
]

os_patch = {
    "spec": {
        "replicas": 3,
        "template": {
            "spec": {
                "containers": [
                    {
                        "name": "opensearch",
                        "env": os_env_patch
                    }
                ]
            }
        }
    }
}

mongodb_patch = {
    "spec": {
        "members": 3,
    }
}

prometheus_patch = {
    "spec": {
        "replicas": 3,
    }
}

qos_class_meta_and_migration_weight_percent = 25

# Service (QoS) classes travel in the top NBITS_PRIORITY_CLASS=3 bits of every
# lvol IO's LBA, so distrib schedules 8 wire classes: 0 = Default, 1 = internal
# metadata/migration, 2..7 = lvol_priority_class 1..6 (wire = class id + 1).
# Class id 6 (wire 7) is reserved for cross-cluster snapshot replication
# traffic, which leaves users Default plus class ids 1..QOS_MAX_USER_CLASS_ID.
QOS_MAX_USER_CLASS_ID = 5
QOS_REPLICATION_CLASS_ID = 6
QOS_REPLICATION_WIRE_CLASS = QOS_REPLICATION_CLASS_ID + 1
qos_class_replication_weight_percent = 10

MIG_PARALLEL_JOBS = 64
# Send the placement anti-affinity floor to the data plane (affinity_floor on
# distr_migration_*_start, allow_device_colocation on bdev_distrib_create).
# Flip to True once the ultra feat/affinity-floor data plane is deployed;
# older data planes reject unknown RPC parameters.
DISTR_AFFINITY_FLOOR_RPC = False

# Multi-attach array LUN mode (cluster.multi_attach). None of these apply to
# a regular cluster.
# Peers' controllers to a multi-attach device hold I/O this long while no
# path is available (per-controller ctrlr_loss_timeout_sec), so a takeover
# that adds the LUN's new export as a path within the window resumes I/O
# instead of failing it. The cluster-wide bdev_nvme defaults (1 s) stay.
# It must cover the slowest takeover: the regular monitor's detection of the
# node (~20 s) when the fast probe (MULTI_ATTACH_PROBE_*) did not trigger, and
# the takeover up to its MULTI_ATTACH_TAKEOVER_DEADLINE_SEC. The I/O stall of a
# takeover started by the fast probe is a few seconds.
MULTI_ATTACH_HOLD_SEC = 150
MULTI_ATTACH_RECONNECT_DELAY_SEC = 2
MULTI_ATTACH_FAST_IO_FAIL_SEC = MULTI_ATTACH_HOLD_SEC
# The alceml of a multi-attach device fails its pending I/O and unregisters
# after this long without completion (bdev_alceml_create stuck_io_timeout_ms;
# the data-plane default is 4000 ms). It must exceed the multipath path
# failover below the LUN and stay below MULTI_ATTACH_HOLD_SEC, so a stuck
# owner instance is gone before the peers stop waiting.
MULTI_ATTACH_ALCEML_STUCK_IO_MS = 60000
# Controller-ID ranges of multi-attach device subsystems: a node with
# cntlid_block i exports with cntlids [i*64+1, i*64+64]. SPDK multipath needs
# distinct cntlids across the paths of one controller, and a LUN may be
# exported by any node. Valid NVMe cntlids end at 0xFFEF.
MULTI_ATTACH_CNTLID_BLOCK_SIZE = 64
MULTI_ATTACH_MAX_CNTLID = 0xFFEF
MULTI_ATTACH_MAX_NODES = 1022
# A LUN takeover (controllers/lun_takeover) must finish well inside the
# peers' hold, or their I/O fails before the new path exists; it gives up at
# this deadline (seconds from its start) and the device goes unavailable.
MULTI_ATTACH_TAKEOVER_DEADLINE_SEC = 90
# Fence a lost node's LUN with an NVMe/SCSI persistent reservation instead of
# waiting for the array to detach it: every multi-attach alceml registers a
# key (multi_attach.reservation_key), the owner holds the reservation, and a
# takeover's alceml preempts it at open (ultra #236), in milliseconds. The
# array fence (EBS force-detach: 0.5-4 s, longer with several LUNs of one
# node) then follows off the I/O path. Needs an array plugin that reports
# supports_reservations and an ultra data plane with LUN failover.
MULTI_ATTACH_RESERVATIONS = True
# A takeover waits this long for its alceml to report the reservation taken.
MULTI_ATTACH_ACTIVATION_WAIT_SEC = 5
# Warm standby (Cluster.multi_attach_warm_standby): ms between two refreshes
# of a standby alceml's page map from the LUN's region counters (ultra #236,
# refresh_interval_ms; the data plane's default is the same).
MULTI_ATTACH_WARM_REFRESH_MS = 2000
# Warm standby diagnostics: at a warm activation the data plane reads every
# page header once more, compares it with the warm map, logs each difference
# and falls back to the full reload (ultra warm_verify). Costs a cold
# activation's header scan, so it is off unless the control plane runs with
# SIMPLYBLOCK_WARM_VERIFY=1 (verified clean on the 2026-11-23 FTT2 beds:
# 70+ warm activations, no difference).
MULTI_ATTACH_WARM_VERIFY = os.environ.get("SIMPLYBLOCK_WARM_VERIFY") == "1"
# How often the storage-node monitor reconciles a node's warm standbys
# (lun_takeover.ensure_warm_standbys), per node.
MULTI_ATTACH_WARM_STANDBY_INTERVAL_SEC = 30
# Client keep-alive on multi-attach clusters: a node lost without closing its
# connections (hard reset, network cut) leaves its own volumes' paths dead
# until the host's keep-alive notices, 1-2 intervals: 8 s took 10-14 s on the
# bed. 3 s bounds that to 3-6 s.
MULTI_ATTACH_CLIENT_KEEP_ALIVE_TO = 3
# A multi-attach device's I/O error event raised this long after a takeover
# of its LUN is taken as the old path's failure, not the device's
# (main_distr_event_collector): the takeover switches every node's path.
MULTI_ATTACH_TAKEOVER_PATH_ERROR_GRACE_MS = 15000
# Fast loss detection of a node serving LUNs (services/lun_watchdog). With
# 1+0 every volume waits on a lost node's LUN until its takeover, so the
# takeover starts from this probe, not from the node's status: the OFFLINE
# verdict took minutes on the multi-attach bed. The node's SPDK RPC is probed
# every PROBE_INTERVAL with PROBE_TIMEOUT, together with its node agent. A
# node is lost when its agent reports SPDK not running (at once), or when
# neither SPDK nor the agent has answered for LOST_AFTER. The fence comes
# first, so a takeover of a node that is alive behind a management network
# fault is safe; it costs a short I/O pause on its LUNs.
MULTI_ATTACH_PROBE_INTERVAL_SEC = 0.5
MULTI_ATTACH_PROBE_TIMEOUT_SEC = 0.8
MULTI_ATTACH_LOST_AFTER_SEC = 2.0
# The array connection a fence uses is kept this long (a new one validates
# the credentials first: about a second on EBS).
ARRAY_PLUGIN_CACHE_SEC = 600
# Lease of a running takeover (one per LUN, in FDB): a holder older than this
# is presumed dead.
MULTI_ATTACH_TAKEOVER_LOCK_TTL_SEC = 2 * MULTI_ATTACH_TAKEOVER_DEADLINE_SEC
MIG_JOB_SIZE = 64

# Sync-replication resync (tasks_runner_sync_resync): the shared task driver
# re-runs a failed catch-up after BASE * 2^(runs-1) seconds, capped at MAX (its
# backoff, held in memory: a restarted runner re-runs at once once the lagging
# zone is up), and one alert is raised once ALERT_RUNS runs have not converged.
# A catch-up held back by an open device migration on the leader for HELD_ALERT_SEC raises that alert once.
SYNC_RESYNC_RETRY_BASE_SEC = 30
SYNC_RESYNC_RETRY_MAX_SEC = 600
SYNC_RESYNC_ALERT_RUNS = 5
SYNC_RESYNC_HELD_ALERT_SEC = 1800

# Sync-replication promote (tasks_runner_sync_promote): a failed or canceled
# pass ends its task; a pass interrupted by an unexpected error is a retry of the
# shared task driver, which enforces this as the task's max_retry - at the
# ceiling the task ends failed (its leadership moves settled).
SYNC_PROMOTE_MAX_UNEXPECTED_ERRORS = 5

# Sync-replication status (sync_replication_controller): the status endpoints
# may serve an answer this many seconds old (the gates never do); one status
# query per storage node is bounded by the RPC timeout.
SYNC_STATUS_CACHE_SEC = 5
SYNC_STATUS_RPC_TIMEOUT_SEC = 5

#: Fewest ONLINE nodes of a site a site activation needs: a site-aware journal needs this many local JMs
#: (ultra alg_journal.hpp:108 c_jc_ha_min_required_jms; jc_open refuses fewer, the JC aborts the node).
SYNC_JC_MIN_LOCAL_JMS = 2

#: ``StorageNode.lvs_active_site`` of an LVS whose leadership is being moved to
#: the site after the prefix (sync replication promote): ``moving:<site>``.
LVS_MOVING_PREFIX = "moving:"

# Live volume migration constants
LVOL_MIG_MAX_RETRIES = 5          # max retries before entering cleanup_target
LVOL_MIG_DEADLINE_SEC = 3600  # 1-hour deadline (0 = no deadline)
LVOL_MIG_MAX_INTERMEDIATE_SNAPS = 3        # max recursive "shrink" snapshot rounds
LVOL_MIG_INTERMEDIATE_SNAP_THRESHOLD_BYTES = 500 * 1024 * 1024  # 500 MiB — skip if delta is smaller
LVOL_MIG_BDEV_SUFFIX = 'm'  # appended to every migration bdev on the target to avoid collision with real bdevs
LVOL_MIG_TRANSFER_BATCH_SIZE = 256

#: `sbctl volume migrate-continue --retry-on-failure`: once a migration (or
#: batch group) reaches a terminal FAILED status (not cancelled) with
#: retry_on_failure set, wait this long before attempting a brand-new
#: migration (full precreate + start) for the same lvol/target, so a
#: transient condition -- a bouncing target node, an in-flight rebalance --
#: has time to clear before the precondition checks are retried.
LVOL_MIG_RETRY_ON_FAILURE_WAIT_SEC = 300

#: How long a deferred lvol register task tolerates a missing lvol record
#: before treating it as obsolete. add_lvol_ha queues the task in its
#: pre-check but writes the lvol record only at the end of the create, so
#: a task picked up inside that window must wait for the record rather
#: than conclude the volume was deleted and drop the registration.
LVOL_SYNC_OP_RECORD_GRACE_SEC = 600

#: How long a force/recovery delete waits for the chain and lvstore locks
#: before proceeding without them. It used to skip them outright, so a
#: forced delete could interleave with any create/delete/resize on the same
#: chain; it must still not block forever behind a holder that died on a
#: node that is now gone.
FORCE_DELETE_LOCK_WAIT_SEC = 30

#: Consecutive genuine failures of a single deferred lvol sync-delete or
#: registration before it is escalated to the cluster event log. Repeated
#: failure of one object on one node is not a transient condition -- these
#: tasks retry forever by design, so without an alert a permanently stuck
#: leg is invisible except as a volume that never leaves in_deletion, or a
#: replica that is silently missing. Deferrals for a node that is simply
#: not ONLINE yet, or an LVS owned by a restart, are NOT failures and do
#: not count.
TASK_FAILURE_ALERT_THRESHOLD = 3

#: How long an operation holding the chain lock waits for a peer to leave
#: its restart phase before giving up and deferring the leg durably.
#: A restart is a bounded, self-clearing condition, so waiting keeps the
#: whole [create + registers] / [async delete + sync deletes] sequence
#: under one lock instead of fragmenting it across processes. The cap
#: matters: RESTART_TASK_EXEC_INTERVAL_MAX_SEC is 3600 and a wedged
#: restart really can sit for an hour (2026-08-27, a node stuck offline
#: while three restart tasks reported success), and holding a chain lock
#: that long would stall every create and delete on that chain.
DEFERRED_LEG_RESTART_WAIT_SEC = 120

# NVMe-oF TLS / DH-HMAC-CHAP security
VALID_DHCHAP_DIGESTS = ["sha256", "sha384", "sha512"]
VALID_DHCHAP_DHGROUPS = ["null", "ffdhe2048", "ffdhe3072", "ffdhe4096", "ffdhe6144", "ffdhe8192"]

# Fixed pool-level DHCHAP settings: all main digests and weakest DH group only
DHCHAP_DIGESTS = ["sha256", "sha384", "sha512"]
DHCHAP_DHGROUP = "ffdhe2048"

# Default port ranges (configurable per-cluster via Cluster model fields)
NVMF_BASE_PORT = 4420         # Base port for ALL NVMe-oF listeners (lvol, hublvol, device)
RPC_BASE_PORT = 8080          # Base port for SPDK JSON-RPC
SNODE_API_PORT = 50001        # SNodeAPI/firewall port base — allocated per SPDK node, not per host

# Legacy constants kept for backward compatibility with env override
LVOL_NVMF_PORT_ENV = os.getenv("LVOL_NVMF_PORT_START", "")
if LVOL_NVMF_PORT_ENV:
    NVMF_BASE_PORT = int(LVOL_NVMF_PORT_ENV)

# Backward compatibility aliases
RPC_PORT_RANGE_START = RPC_BASE_PORT
LVOL_NVMF_PORT_START = NVMF_BASE_PORT
NODE_NVMF_PORT_START = NVMF_BASE_PORT
NODE_HUBLVOL_PORT_START = NVMF_BASE_PORT

# S3 Backup constants
BACKUP_POLL_INTERVAL_SEC = 5
#: max_retry for restore and merge tasks. A plain backup upload uses its own,
#: lower BACKUP_TASK_MAX_RETRIES instead -- see that constant for why.
BACKUP_MAX_RETRIES = 10
BACKUP_MERGE_SERVICE_INTERVAL_SEC = 60

#: max_retry for the backup-upload task (FN_BACKUP) specifically. Lower than
#: BACKUP_MAX_RETRIES because a failing upload is not the only path back to a
#: completed backup of the same snapshot: once this ceiling gives up, the next
#: scheduled or manual backup notices the snapshot is still unbacked and
#: starts a fresh attempt (backup.controller.ensure_snapshot_chain_backed_up).
#: Restore and merge have no such fallback -- a restore that gives up leaves
#: a volume stuck, and a merge mid-delete cannot be retried at all (see
#: tasks_runner_backup._run_merge_fold) -- so they keep the longer ceiling
#: (BACKUP_MAX_RETRIES), which add_backup_delete_task also uses for the same
#: reason now that one task type (FN_BACKUP_DELETE) covers both the merge
#: fold-in and the direct delete.
BACKUP_TASK_MAX_RETRIES = 5

#: Longest backup chain the control plane will accept.
#:
#: Bounded by the data plane, not policy: bdev_lvol_s3_backup and
#: bdev_lvol_s3_recovery refuse a longer chain (RPC_MAX_S3_IDS in
#: vbdev_lvol_rpc.c). Raising this alone turns every backup and restore of a
#: longer chain into an RPC error.
#:
#: 40 is also where the policy argument lands: a restore reads the whole chain in
#: one operation, so its length multiplies restore time and objects fetched.
BACKUP_MAX_CHAIN_LENGTH = 40

#: Upper bound on a backup's s3_id. The data plane packs it into bits 33..62 of
#: the synthetic bdev offset (S3_ID_BITS in spdk_internal/lvolstore.h) and masks
#: rather than validates, so a larger value silently aliases onto another
#: backup's object keys.
BACKUP_MAX_S3_ID = (1 << 30) - 1

TASKS_RETENTION_PERIOD_SEC = 60*60*24*30 # 30 days
# --- Failback-cutover constants from PR #1276 (reconcile-1276) ---
# Cooldown between cutover attempts while the target is unreachable: down or
# recovering, before the DB reflects the down state.
REPL_CUTOVER_HUB_RETRY_COOLDOWN_SEC = 30
# How long, from the first unreachable attempt, an unreachable target is
# waited out without burning a task.retry. One window per task: a burned retry
# does not open another, so the window and max_retry do not multiply.
REPL_CUTOVER_TRANSIENT_WINDOW_SEC = 600
# How long a commit waits for another commit of the same volume to finish
# queuing its cutover: a couple of database round trips.
REPL_COMMIT_LOCK_WAIT_TIMEOUT_SEC = 10
# Delete the superseded original volume BEFORE building the fail-back clone
# (_retire_superseded_original). Disabled 2026-09-01: that delete frees the
# original's blob id while its parent snapshot's clone registry is already
# inconsistent ("Clone entry not found for blob ... under snapshot ..."), the
# clone created seconds later reuses the freed id, and every final-step delta
# write to it fails rc -1 (-EPERM) -> transfer_state Failed on all fail-back
# cutovers. The SPDK-side namespace slot is still freed by
# _evict_stale_namespace, and the original's DB record is removed after a
# successful cutover by _swap_failback_lvol_uuid. Re-enable once the fork's
# clone-entry/blob-id-reuse defect is fixed.
REPL_FAILBACK_RETIRE_ORIGINAL_BEFORE_CUTOVER = False

# ---- Two-node arbitration (docs/design/two-node-arbitration.md, section 10) ----
# Hold deadline on the node; must stay below the hosts' KATO.
TWO_NODE_HOLD_MS = 2500
TWO_NODE_LEASE_TTL_MS = 1500
TWO_NODE_LEASE_RENEW_MS = 250
TWO_NODE_LEASE_MARGIN_MS = 500
TWO_NODE_STABLE_FOR_S = 30
TWO_NODE_WAIT_TIMEOUT_MS = 20000
#: jc_wait_events max events per answer (contract section 3.7).
TWO_NODE_COLLECTOR_MAX_EVENTS = 256
#: How often the collector re-reads cluster/node topology to start or stop
#: per-node collector threads.
TWO_NODE_COLLECTOR_RECONCILE_S = 5
TWO_NODE_VERDICT_HISTORY = 50
#: Arbiter decision loop period (events are folded and decided every tick).
TWO_NODE_DECISION_TICK_MS = 100
#: With no cluster that has ``two_node_arbitration`` on, the arbiter (and the
#: event collector) re-scan the cluster list only this often instead of every
#: tick, so deployments without two-node clusters carry almost no FDB load.
TWO_NODE_IDLE_RESCAN_S = 30
#: How often the arbiter re-reads each node's ``jc_ha_status`` and replaces its
#: per-node, per-LVS view (holding/solo/fenced) with it. Also done at once after
#: a reconnect and on an instance change or a sequence gap.
TWO_NODE_RECONCILE_MS = 1000
#: Consecutive HTTP 500 answers from a node's SPDK proxy that count as positive
#: evidence that its SPDK is gone (the proxy runs, SPDK behind it does not).
#: Two, not one: a single 500 can be a transient SPDK timeout.
TWO_NODE_SPDK_DOWN_HTTP500_STREAK = 2
#: Seconds between two leadership reconciliation passes, and how long an LVS
#: must stay leaderless (two passes) before leadership is restored.
TWO_NODE_LEADERSHIP_RECONCILE_S = 10
#: Client keep-alive for clusters with two-node arbitration. A frozen storage
#: node keeps its TCP connections open, so a host notices the dead path only
#: through the NVMe keep-alive, 1-2 KATO intervals after the last answered
#: keep-alive (campaign c8, F20: 7.1 s with KATO 4). KATO 2 bounds that to
#: 2-4 s, inside the client-path stall limit of KATO + 1 s = 3 s.
TWO_NODE_CLIENT_KEEP_ALIVE_TO = 2
#: The node RPCs a storage node must expose before the arbiter drives it.
TWO_NODE_ARBITRATION_RPCS = (
    "jc_wait_events", "jc_ha_status", "jc_lease_renew",
    "jc_grant_solo", "jc_fence", "jc_unfence",
)
#: Taint the edge operator applies to the Kubernetes node of a fenced storage node.
TWO_NODE_FENCED_TAINT = "storage.simplyblock.io/fenced"
#: ``jc_set_dual_node`` field: a remote JM that has not acknowledged for this
#: long counts as unavailable and the node starts holding (campaign c2, F5: a
#: frozen peer keeps its TCP connections, so connection loss alone is too late).
TWO_NODE_REMOTE_JM_TIMEOUT_MS = 1000
#: Minimum interval between two unfence attempts of a self-fenced node (F4).
TWO_NODE_SELF_FENCE_READMIT_MS = 2000
#: A planned loss (CP-initiated restart/shutdown, F3) ends when the node comes
#: back with a new SPDK instance, at the latest after this many seconds.
TWO_NODE_PLANNED_LOSS_MAX_S = 900
#: Partitioned pair (F6): with the node-to-node link answering again, the
#: arbiter reconnects the remote JMs every this many seconds ...
TWO_NODE_JM_RECONNECT_S = 30
#: ... and after this long with the link up but remote JMs still unavailable,
#: hands one node to the restart flow (the manual c1/c2 remedy).
TWO_NODE_PARTITION_RESTART_AFTER_S = 120
#: How often the link between the two nodes is probed while partitioned.
TWO_NODE_LINK_PROBE_S = 10
#: Campaign c3 (02a): lease renewals and jc_ha_status polls run on a bounded
#: pool, one call per node in flight, so a frozen node (each call blocks for
#: its full timeout) never delays the renewal of, or a decision about, its
#: peer. The decision itself stays on the decision loop.
TWO_NODE_RPC_WORKERS = 4
#: How long a tick waits for the status polls it started before it decides on
#: what has arrived; a poll still running is applied on a later tick.
TWO_NODE_POLL_WAIT_MS = 150
#: Campaign c7 (F16): the decision thread never makes a blocking RPC to a
#: node. Node work that is not a renewal or status poll (jc_set_dual_node,
#: device check + jc_unfence, the leadership reconciliation probe) runs on a
#: second bounded pool, one call per node (or cluster) in flight, so it can
#: neither delay a verdict nor starve the renewals of a healthy peer.
TWO_NODE_WORK_WORKERS = 4
#: Timeout of the leadership reconciliation's ``get_lvstore`` probe (B6),
#: no retry: a frozen node is "unknown", never waited for (c7, F16).
TWO_NODE_LEADER_PROBE_TIMEOUT_S = 1
#: Timeout of a best-effort fence (planned loss, operator override): the
#: grant to the peer does not depend on it (c7, F16).
TWO_NODE_BEST_EFFORT_FENCE_TIMEOUT_S = 1
#: Campaign c3 (F10): after a node is re-admitted (it was fenced while its
#: peer may have written alone), the arbiter schedules the data rebuild and
#: checks every this many seconds whether it has finished ...
TWO_NODE_REBUILD_CHECK_S = 5
#: ... and schedules it again this often while nothing was queued (e.g. the
#: node was not ONLINE yet).
TWO_NODE_REBUILD_SCHEDULE_RETRY_S = 30
#: Campaign c4, F12: a rebuild whose migration tasks keep failing because a
#: source or destination device is not available for this long is stuck; the
#: arbiter flags it and hands the node to the restart flow.
TWO_NODE_REBUILD_STUCK_S = 120
#: Campaign c4, F12: at most one device recovery (restart) per node in this window.
TWO_NODE_DEVICE_RECOVERY_RETRY_S = 300
#: How long the arbiter's leadership restoration (after an unfence) waits for
#: the leadership to be confirmed after bdev_lvol_set_leader.
TWO_NODE_PROMOTE_VERIFY_S = 3
#: Campaign c5, 07/08: after a heal or a re-admission unfences, the arbiter
#: puts each LVS's leadership back on its primary; a failed attempt is
#: retried after this long.
TWO_NODE_LEADERSHIP_RETRY_MS = 3000
#: Campaign c5: a port-allow task open longer than this no longer holds back
#: the arbiter's leadership restoration (it targets the same primary).
TWO_NODE_LEADERSHIP_TASK_STALE_S = 120
#: Who decides which node of a two-node cluster continues alone
#: (docs/design/two-node-kubernetes-fencing.md): the arbiter on the control
#: plane, or Pacemaker on the nodes (the arbiter then stays out entirely).
TWO_NODE_AUTHORITY_WITNESS = "witness"
TWO_NODE_AUTHORITY_PACEMAKER = "pacemaker"
TWO_NODE_AUTHORITIES = (TWO_NODE_AUTHORITY_WITNESS, TWO_NODE_AUTHORITY_PACEMAKER)
#: Host fencing (kubernetes-fencing contract, section 3.2): a revocation is
#: applied again this often, covering subsystems recreated with allow_any_host.
TWO_NODE_HOST_FENCE_REASSERT_S = 10
#: Timeout of each subsystem RPC of a host-fence revocation or release.
TWO_NODE_HOST_FENCE_RPC_TIMEOUT_S = 5
#: Node condition the operator sets on a host-fenced node's Kubernetes Node.
TWO_NODE_STORAGE_FENCED_CONDITION = "StorageFenced"
#: Restart flow (F1): how long the jc_compression precheck on the LVS leader is
#: retried while it fails (a journal re-level in progress) before the restart aborts.
RESTART_JC_COMPRESSION_RETRY_S = 60

# Before the control plane makes any node leader of an lvstore, every other
# member must be proven non-leader (its RPC) or dead (its node agent) -- twice,
# this far apart -- so a slow or recovering old leader cannot become a second
# writer (storage_node_ops._leadership_proven_free).
LEADERSHIP_SAFETY_WINDOW_SEC = 10

# A snapshot record still in_creation after this long belongs to a create
# whose process died: snapshot_controller.reap_snapshot_intents rolls it back.
# Far above any create (lock waits included).
SNAPSHOT_INTENT_REAP_SEC = 600

# How long the post-cutover --delete-source waits for every host connected to
# the source to show a controller on the target (ns_host_guard); the CSI
# reconnect loop connects new paths within seconds.
REPL_NS_HOST_RECONNECT_WAIT_SEC = 120
