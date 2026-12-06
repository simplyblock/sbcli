"""
K8s-native continuous failover stress test.

All data-plane operations (lvol create, snapshot, clone, resize, delete) happen
through native Kubernetes APIs (PVC, VolumeSnapshot, kubectl apply/delete)
instead of sbcli CLI.  FIO runs as K8s Jobs rather than SSH-based processes.

Only sbcli (via kubectl exec) is used for:
  - Verification (list lvols, check node status, IO stats)
  - Outage operations (shutdown/restart storage nodes)
  - Diagnostics (cluster details, core dump checks)

Outage types:
  container_stop                    → kubectl delete pod snode-spdk-pod-<x> (auto-restarts)
  graceful_shutdown                 → sbcli sn shutdown via kubectl exec
  interface_full_network_interrupt  → self-restoring iptables via kubectl exec into SPDK pod
                                      (privileged + hostNetwork:true — no SSH needed)
  operator_shutdown                 → StorageNodeOps CR with action=shutdown (operator-driven)

Loop structure mirrors RandomMultiClientMultiFailoverTest.run():
  1. Create StorageClass + VolumeSnapshotClass + Pool
  2. Create initial PVCs with FIO Jobs
  3. Loop:
     a. Perform N+K outages
     b. Delete some PVCs, create new ones, create snapshots & clones, resize
     c. Recover nodes
     d. Validate (FIO, IO stats, migration, core dump)
"""

from __future__ import annotations

import json
import os
import random
import shutil
import string
import subprocess
import threading
import time
import traceback
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime, timedelta

from e2e_tests.cluster_test_base import TestClusterBase
from exceptions.custom_exception import LvolNotConnectException
from logger_config import setup_logger
from stress_test.rapid_fio_lifecycle import RapidFioLifecycle
from utils.common_utils import sleep_n_sec
from utils.fio_defaults import FIO_MAX_LATENCY
from utils.k8s_utils import K8sUtils
from utils.run_budget import budget_note, stop_reason
from utils.ssh_utils import RunnerK8sLog


def _rand_seq(length: int) -> str:
    """Generate a random alphanumeric string starting with a letter."""
    first = random.choice(string.ascii_lowercase)
    rest = "".join(random.choices(string.ascii_lowercase + string.digits, k=length - 1))
    return first + rest


class K8sNativeFailoverTest(TestClusterBase):
    """
    Continuous N+K failover stress test using K8s-native storage operations.

    PVCs → lvols, VolumeSnapshots → snapshots, clone PVCs → clones.
    FIO runs as K8s Jobs with ConfigMaps.
    """

    # Collect diagnostics before every outage. Subclasses that pace outages
    # deliberately (see K8sNativeRapidFailoverNoGapTest) set this False.
    COLLECT_PRE_OUTAGE_DIAGNOSTICS = True

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.logger = setup_logger(__name__)
        self.test_name = "k8s_native_failover_ha"
        self.k8s_utils: K8sUtils | None = None

        # K8s resource naming
        self.STORAGE_CLASS_NAME = "simplyblock-csi-sc"
        self.XFS_STORAGE_CLASS_NAME = "simplyblock-csi-sc-xfs"
        self.CRYPTO_STORAGE_CLASS_NAME = "simplyblock-csi-sc-crypto"
        self.CRYPTO_POOL_NAME = "encryption-pool"
        self.SNAPSHOT_CLASS_NAME = "simplyblock-csi-snapshotclass"
        self.FIO_IMAGE = "dockerpinata/fio:2.1"
        self.tls_enabled = str(kwargs.get("tls_enabled", os.environ.get("TLS_ENABLED", "false"))).lower() == "true"

        # Sizing — fio_size is computed dynamically by _compute_fio_size()
        # before each FIO start/restart so total disk usage stays bounded.
        # pvc_size=100Gi → 60% cap = 60G per PVC (numjobs=1).
        # At start (8 PVCs / 4 nodes): fio_size=50G, ~100G/node.
        # At peak (36 total / 4 nodes): fio_size=16G, ~150G/node.
        # Thin-provisioned: only written data consumes backend storage.
        # Note: cap must stay well below 80% because FIO verify + COW from
        # clones/snapshots causes additional block allocations over time.
        self.TARGET_DATA_PER_NODE_GB = 150
        self.pvc_size = "100Gi"
        self.int_pvc_size = 100
        self.fio_size = "40G"  # default; overridden by _compute_fio_size()
        self.FIO_RUNTIME = 4000  # overridden dynamically by _compute_fio_size()

        # Counts — total_pvcs is set dynamically to len(sn_nodes) in run()
        self.total_pvcs = 6
        self.fio_num_jobs = 1
        self.MAX_TOTAL_LVOLS = int(os.environ.get("MAX_TOTAL_LVOLS", "60"))

        # Outage config
        self.npcs = kwargs.get("npcs", 1)
        # self.outage_types = ["graceful_shutdown", "interface_full_network_interrupt"]
        # self.outage_types2 = ["container_stop", "graceful_shutdown", "interface_full_network_interrupt"]

        # graceful_shutdown alone left most of the outage surface untested.
        # interface_full_network_interrupt was commented out rather than
        # deleted; it is a blanket DROP restored by a host-level process, and
        # it already picks its duration from 30/300/600 -- which is both the
        # brief blip and the two durations long enough for the kubelet to miss
        # its heartbeats and the scheduler to evict. storage_node_reboot is
        # new: there was no node reboot on k8s at all.
        self.outage_types = [
            "graceful_shutdown",
            "storage_node_reboot",
            "interface_full_network_interrupt",
        ]
        self.outage_types2 = ["container_stop", "graceful_shutdown",
                              "operator_shutdown", "storage_node_reboot",
                              "interface_full_network_interrupt"]

        #: A network outage at or beyond this many seconds should push the
        #: node past the 300s unreachable toleration and get its pods moved,
        #: so the eviction and Multi-Attach checks are worth running. Below
        #: it, nothing is expected to move and the checks would be vacuous.
        self.EVICTION_THRESHOLD_SEC = 300

        #: Outages that sever the WORKER, not just the storage node on it.
        #:
        #: interface_full_network_interrupt is iptables in the host's
        #: netfilter tables with no port match, so it also cuts the kernel
        #: nvme-tcp initiator on that worker: every FIO pod scheduled there
        #: loses every path to every volume, whoever owns it. Those pods are
        #: stopped before the cut and started again after, because holding
        #: them to FIO_MAX_LATENCY through it measures where the scheduler
        #: put them rather than anything about the product.
        #:
        #: storage_node_reboot is deliberately NOT here. It evicts, so k8s
        #: reschedules the client onto a surviving worker, and that
        #: reschedule is itself worth testing.
        self.CLIENT_SEVERING_OUTAGES = ("interface_full_network_interrupt",)

        #: How long one client gets to put fio down before we cut its
        #: network, and how long all of them get together. The total matters
        #: because this runs inside the outage thread, which the caller joins
        #: with a 600s timeout: four clients each taking the full per-job
        #: wait would spend most of that before the outage even started.
        self.FIO_QUIESCE_WAIT_SEC = 90
        self.FIO_QUIESCE_TOTAL_SEC = 240

        #: {"pending": [...], "findings": [...], "seq": n}, lazily built.
        self._quiesce_store = None


        # ── Tracking dicts ──
        # pvc_name → {job_name, configmap_name, snapshots: [snap_name, ...], node_id}
        self.pvc_details: dict[str, dict] = {}
        # snap_name → {pvc_name}
        self.snapshot_details: dict[str, dict] = {}
        # clone_pvc_name → {snap_name, job_name, configmap_name}
        self.clone_details: dict[str, dict] = {}

        # Node tracking
        self.sn_nodes: list[str] = []
        self.sn_nodes_with_sec: list[str] = []
        self.sn_primary_secondary_map: dict[str, str] = {}
        self.node_vs_pvc: dict[str, list[str]] = {}

        # Outage tracking
        self.current_outage_node: str | None = None
        self.current_outage_nodes: list[str] = []
        self.outage_start_time: int | None = None
        self.outage_end_time: int | None = None
        self.snapshot_names: list[str] = []
        self.max_fault_tolerance: int = 1  # updated in run()

        # Deferred operation tracking
        self.pending_deletions: dict[str, dict] = {
            "clones": {},      # clone_name -> clone_info dict
            "snapshots": {},   # snap_name -> snap_info dict
            "pvcs": {},        # pvc_name -> pvc_info dict
        }
        self.failed_nvme_connects: dict[str, dict] = {}  # resource_name -> connect_info
        # Per-resource list of connect commands that failed (partial multipath)
        self.failed_secondary_connects: dict[str, list[str]] = {}  # resource_name -> [cmd, ...]

        # Client-based FIO mode (when CLIENT_IP env is set)
        self.use_client_fio = False  # set in setup()
        self.fio_threads = []
        self.mount_path = "/mnt/test_location"
        # lvol_mount_details: lvol_name → {ID, Command, Mount, Device, FS, Log, Client, snapshots}
        self.lvol_mount_details: dict[str, dict] = {}
        # clone_mount_details: clone_lvol_name → {ID, snapshot, Mount, Device, FS, Log, Client}
        self.clone_mount_details: dict[str, dict] = {}

        # Outage log
        self.outage_log_file = os.path.join(
            "logs", f"outage_log_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
        )


    # ── Setup / Teardown ─────────────────────────────────────────────────────

    def setup(self):
        """K8s-native setup: no SSH connections (Talos-compatible).

        Replaces the parent setup() entirely — FIO runs as K8s Jobs so
        no client machines, NFS mounts, or SSH connections are needed.
        """
        self.logger.info("Inside K8sNativeFailoverTest.setup()")

        # 1. Set up log directories with NFS retry + fallback FIRST so that
        #    RUN_DIR_FILE is written even if later steps (API retries) fail.
        #    This ensures the workflow graylog-collect step can always find
        #    the test run folder instead of creating an orphaned directory.
        timestamp = datetime.now().strftime("%Y%m%d-%H%M%S")
        log_base = self._prepare_log_base(self.nfs_log_base, retries=3)
        self.nfs_log_base = log_base
        self.docker_logs_path = os.path.join(log_base, f"{self.test_name}-{timestamp}")
        self.log_path = os.path.join(self.docker_logs_path, "ClientLogs")
        os.makedirs(self.log_path, exist_ok=True)
        os.makedirs(self.docker_logs_path, exist_ok=True)

        run_file = os.getenv("RUN_DIR_FILE", None)
        if run_file:
            with open(run_file, "w") as f:
                f.write(self.docker_logs_path)

        # 2. Retry sbcli API calls (routed through kubectl exec via K8sSbcliUtils)
        retry = 30
        while retry > 0:
            try:
                self.logger.info("Getting all storage nodes")
                self.mgmt_nodes, self.storage_nodes = self.sbcli_utils.get_all_nodes_ip()
                self.sbcli_utils.list_lvols()
                self.sbcli_utils.list_storage_pools()
                break
            except Exception as e:
                self.logger.debug(f"API call failed with error: {e}")
                retry -= 1
                if retry == 0:
                    self.logger.info(f"Retry attempt exhausted. API failed with: {e}. Exiting")
                    raise e
                self.logger.info(f"Retrying Base APIs before starting tests. Attempt: {30 - retry + 1}")
                sleep_n_sec(10)

        self._validate_storage_node_health()

        # 3. No client machines needed — FIO runs as K8s Jobs
        self.client_machines = []
        self.fio_node = []

        # 4. Start K8s log monitor (local kubectl, no SSH)
        self.runner_k8s_log = RunnerK8sLog(
            log_dir=self.docker_logs_path,
            test_name=self.test_name,
        )
        self.runner_k8s_log.start_logging()
        self.runner_k8s_log.monitor_pod_logs()
        self.runner_k8s_log.start_resource_monitor()

        # 5. Clean up old lvols/pools via sbcli (through kubectl exec)
        #    Order: clones → snapshots → lvols → pools
        #    (SPDK refuses to delete a snapshot that still has clones)
        # Skipped on a resumed run: these objects are the run's own, and
        # adopting them is the entire point of --resume.
        if not self._should_wipe_existing_objects():
            self.logger.info(
                "[K8s setup] resume active: keeping existing clones, "
                "snapshots, lvols and pools for adoption"
            )
        else:
            try:
                self.sbcli_utils.delete_all_clones()
                sleep_n_sec(2)
                self.sbcli_utils.delete_all_snapshots()
                sleep_n_sec(2)
                self.sbcli_utils.delete_all_lvols()
                sleep_n_sec(2)
                self.sbcli_utils.delete_all_storage_pools()
            except Exception as e:
                self.logger.warning(f"Cleanup of old resources failed: {e}")

        # 6. Initialize K8sUtils
        # In local kubectl mode (K8S_LOCAL_KUBECTL=1), mgmt_nodes may be empty
        # because MNODES env var is not set — K8sUtils doesn't need a real IP
        # since it runs kubectl locally via subprocess.
        mgmt_node = self.mgmt_nodes[0] if self.mgmt_nodes else ""
        self.k8s_utils = K8sUtils(
            ssh_obj=self.ssh_obj,
            mgmt_node=mgmt_node,
        )
        self.logger.info(f"[K8s] K8sUtils initialized for mgmt_node={mgmt_node!r}")

        # 6b. Kill orphaned K8s Jobs/resources from any previous run
        # A resumed run's Jobs are not orphans: killing them would tear
        # down the FIO the run is about to re-adopt.
        if self._should_wipe_existing_objects():
            self._kill_orphaned_k8s_resources()
        else:
            self.logger.info(
                "[K8s setup] resume active: leaving existing K8s "
                "resources in place"
            )

        # 7. Client-based FIO mode: set up SSH connections to external clients
        client_ip_raw = os.environ.get("CLIENT_IP", "").strip()
        if client_ip_raw:
            self.use_client_fio = True
            self.client_machines = client_ip_raw.split()
            self.fio_node = list(self.client_machines)
            self.logger.info(
                f"[K8s] Client FIO mode enabled — clients: {self.fio_node}"
            )

            for client in self.client_machines:
                self.logger.info(f"[K8s] Connecting SSH to client {client}")
                self.ssh_obj.connect(
                    address=client,
                    bastion_server_address=self.bastion_server,
                )
                sleep_n_sec(2)
                self.ssh_obj.set_aio_max_nr(client)

            # Mount NFS on clients for shared log access (skip for cloud clusters)
            if os.environ.get("SKIP_NFS", "").strip() not in ("1", "true"):
                nfs_server = "10.10.10.140"
                nfs_path = "/srv/nfs_share"
                nfs_mount_point = "/mnt/nfs_share"
                for client in self.client_machines:
                    self.ssh_obj.ensure_nfs_mounted(
                        client, nfs_server, nfs_path, nfs_mount_point
                    )
                self.ssh_obj.ensure_nfs_mounted(
                    "localhost", nfs_server, nfs_path, nfs_mount_point, is_local=True
                )
            else:
                self.logger.info("[K8s] SKIP_NFS set — skipping NFS mount on clients")

            # Create log directories on clients
            for client in self.fio_node:
                self.ssh_obj.make_directory(node=client, dir_name=self.log_path)

            # Pre-clean on clients: unmount test dirs first, then NVMe disconnect
            for client in self.fio_node:
                # Unmount all subdirs under mount_path BEFORE NVMe disconnect
                # (NVMe disconnect fails silently if device is still mounted)
                try:
                    self.ssh_obj.exec_command(
                        node=client,
                        command=(
                            f"for mp in {self.mount_path}/*; do "
                            f"  if mountpoint -q \"$mp\" 2>/dev/null; then "
                            f"    timeout 10 umount -f \"$mp\" 2>/dev/null || umount -l \"$mp\" 2>/dev/null || true; "
                            f"  fi; "
                            f"done; "
                            f"rm -rf {self.mount_path}/* 2>/dev/null || true"
                        ),
                    )
                except Exception as exc:
                    self.logger.warning(f"[setup] Unmount test dirs on {client}: {exc}")
                sleep_n_sec(2)
                try:
                    self.ssh_obj.disconnect_nvme(node=client, nqn_grep="lvol")
                except Exception as exc:
                    self.logger.warning(f"[setup] NVMe disconnect on {client}: {exc}")
                sleep_n_sec(2)

        # Start dmesg/journalctl collectors on all K8s nodes.
        # These privileged pods stream host dmesg via nsenter, so we get
        # full kernel-level NVMe path events throughout the test.
        try:
            self._start_dmesg_collectors()
        except Exception as exc:
            self.logger.warning(f"[setup] dmesg collectors failed to start: {exc}")

        self.logger.info(
            f"K8sNativeFailoverTest.setup() complete "
            f"(client_fio={'enabled' if self.use_client_fio else 'disabled'})"
        )

    def _ensure_k8s_utils(self):
        if not self.k8s_utils:
            raise RuntimeError(
                "[K8s] k8s_utils not initialised — was setup() called with k8s_run=True?"
            )

    # ── Helpers ───────────────────────────────────────────────────────────────

    def _prepare_log_base(self, nfs_path: str, retries: int = 3) -> str:
        """Try to make *nfs_path* writable, retrying with a remount on failure.

        On each retry:
          1. Create a small temp dir under *nfs_path* to test write access.
          2. If it fails (PermissionError / OSError), attempt to remount.
          3. After all retries are exhausted, fall back to ``~/e2e-logs``.

        Returns the usable log base path.
        """
        for attempt in range(1, retries + 1):
            probe = os.path.join(nfs_path, ".probe_write_test")
            try:
                os.makedirs(probe, exist_ok=True)
                shutil.rmtree(probe, ignore_errors=True)
                self.logger.info(f"[NFS] Log base {nfs_path} is writable (attempt {attempt})")
                return nfs_path
            except OSError as exc:
                self.logger.warning(
                    f"[NFS] {nfs_path} not writable (attempt {attempt}/{retries}): {exc}"
                )
                # Try to remount — stale mounts need umount + mount
                self._try_remount_nfs(nfs_path)
                sleep_n_sec(5)

        # All retries failed — fall back to local directory
        fallback = os.path.join(os.path.expanduser("~"), "e2e-logs")
        self.logger.warning(
            f"[NFS] All {retries} attempts failed for {nfs_path} "
            f"— falling back to {fallback}"
        )
        os.makedirs(fallback, exist_ok=True)
        return fallback

    def _try_remount_nfs(self, mount_point: str):
        """Best-effort remount of an NFS mount point.

        Handles stale NFS mounts by force-unmounting first, then mounting
        using the NFS server/path from environment or known defaults.
        """
        nfs_server = os.environ.get("NFS_SERVER", "10.10.10.140")
        nfs_export = os.environ.get("NFS_EXPORT", "/srv/nfs_share")

        try:
            # Check if already mounted (possibly stale)
            result = subprocess.run(
                ["mountpoint", "-q", mount_point],
                capture_output=True, timeout=10,
            )
            if result.returncode == 0:
                self.logger.info(f"[NFS] {mount_point} is mounted — force unmounting stale mount")
                subprocess.run(
                    ["sudo", "umount", "-f", "-l", mount_point],
                    capture_output=True, timeout=30,
                )
                sleep_n_sec(2)

            # Ensure mount point directory exists
            subprocess.run(
                ["sudo", "mkdir", "-p", mount_point],
                capture_output=True, timeout=10,
            )

            # Mount
            self.logger.info(f"[NFS] Mounting {nfs_server}:{nfs_export} → {mount_point}")
            result = subprocess.run(
                ["sudo", "mount", "-t", "nfs", f"{nfs_server}:{nfs_export}", mount_point],
                capture_output=True, timeout=30,
            )
            if result.returncode == 0:
                self.logger.info(f"[NFS] Successfully remounted {mount_point}")
            else:
                stderr = result.stderr.decode(errors="replace").strip()
                self.logger.warning(f"[NFS] mount failed (rc={result.returncode}): {stderr}")
        except Exception as exc:
            self.logger.warning(f"[NFS] Remount attempt failed: {exc}")

    def _kill_orphaned_k8s_resources(self):
        """Kill orphaned FIO Jobs and other stale K8s resources from previous
        test runs that could interfere with the current run."""
        self.logger.info("[cleanup] Killing orphaned K8s resources from previous runs...")
        self.k8s_utils.cleanup_stale_fio_resources()
        sleep_n_sec(5)
        # Force-delete any pods stuck in Terminating for FIO jobs
        try:
            self.k8s_utils._exec_kubectl(
                f"kubectl delete pods -n {self.k8s_utils.namespace} "
                f"--field-selector=status.phase=Failed -l app=fio-benchmark "
                f"--ignore-not-found"
            )
        except Exception as exc:
            self.logger.warning(f"[cleanup] Failed pod cleanup: {exc}")
        try:
            self.k8s_utils._exec_kubectl(
                f"kubectl delete pods -n {self.k8s_utils.namespace} "
                f"--field-selector=status.phase=Succeeded -l app=fio-benchmark "
                f"--ignore-not-found"
            )
        except Exception as exc:
            self.logger.warning(f"[cleanup] Succeeded pod cleanup: {exc}")
        self.logger.info("[cleanup] Orphaned K8s resource cleanup done.")

    def teardown(self, delete_lvols=True, close_ssh=True, skip_k8s_cleanup=False):
        """K8s-native teardown, with optional client cleanup."""
        self.logger.info("Inside K8sNativeFailoverTest.teardown()")
        self.stop_root_monitor()

        # Collect final dmesg/journalctl and clean up collector pods
        try:
            self._stop_dmesg_collectors()
        except Exception as exc:
            self.logger.warning(f"[teardown] dmesg collector cleanup: {exc}")

        # Kill fio on client hosts BEFORE deleting PVCs to avoid IO errors
        # from volumes being deleted while fio is still running
        if self.use_client_fio and self.ssh_obj:
            self.logger.info("[teardown] Killing fio processes on client hosts...")
            for client in self.fio_node:
                try:
                    self.ssh_obj.exec_command(
                        node=client,
                        command="sudo pkill -9 fio 2>/dev/null; "
                                "sudo tmux kill-server 2>/dev/null || true"
                    )
                except Exception as exc:
                    self.logger.warning(
                        f"[teardown] Failed to kill fio on {client}: {exc}"
                    )
            sleep_n_sec(5)

        # Kill orphaned K8s FIO Jobs so they don't interfere with next run
        if skip_k8s_cleanup:
            self.logger.info("[teardown] Skipping K8s resource cleanup (preserve_resources_on_failure)")
        elif self.k8s_utils:
            try:
                self._kill_orphaned_k8s_resources()
            except Exception as exc:
                self.logger.warning(f"[teardown] Orphaned job cleanup failed: {exc}")

        # Disconnect NVMe on clients if in client FIO mode
        if self.use_client_fio:
            for client in self.fio_node:
                try:
                    self.ssh_obj.disconnect_nvme(node=client, nqn_grep="lvol")
                except Exception as exc:
                    self.logger.warning(f"[teardown] NVMe disconnect on {client}: {exc}")

        if delete_lvols:
            try:
                self.sbcli_utils.delete_all_clones()
                sleep_n_sec(2)
                self.sbcli_utils.delete_all_snapshots()
                sleep_n_sec(2)
                self.sbcli_utils.delete_all_lvols()
                sleep_n_sec(2)
                self.sbcli_utils.delete_all_storage_pools()
            except Exception as e:
                self.logger.info(f"Teardown cleanup error: {e}")
                self.logger.info(traceback.format_exc())

    def collect_outage_diagnostics(self, label, force_node_dumps=False, serial=False):
        """Override base to also collect dmesg/journalctl snapshots."""
        super().collect_outage_diagnostics(
            label, force_node_dumps=force_node_dumps, serial=serial
        )
        try:
            self._collect_dmesg_snapshots(label)
        except Exception as exc:
            self.logger.warning(f"[diagnostics] dmesg snapshot failed: {exc}")

    def cleanup_logs(self):
        """No-op: K8s-native test has no SSH-based logs to clean."""
        self.logger.info("cleanup_logs: skipped (K8s-native, no SSH)")

    # ── Node-level dmesg / journalctl collection ────────────────────────
    #
    # Primary : Privileged pods with ``nsenter`` streaming host dmesg
    #           on every node.  Works on Talos, vanilla K8s, and OpenShift.
    # Fallback: ``oc debug node/<n> -- chroot /host dmesg`` when on
    #           OpenShift and the collector pod is unreachable (e.g. the
    #           node was under outage and the pod hasn't restarted yet).
    #
    # Collection points (same as other metrics):
    #   - pre_outage   : before any node is taken down
    #   - post_recovery: after all nodes are back online
    #   - end_iteration: after FIO validation completes
    #   - final        : at teardown

    def _get_all_k8s_node_names(self) -> list[str]:
        """Return a list of ALL K8s node hostnames."""
        return self.k8s_utils.get_all_k8s_node_names()

    def _detect_openshift(self) -> bool:
        """Return True if the cluster is OpenShift (``oc`` available)."""
        if hasattr(self, '_is_openshift'):
            return self._is_openshift
        self._is_openshift = self.k8s_utils.detect_openshift()
        self.logger.info(f"[dmesg] Platform detection: openshift={self._is_openshift}")
        return self._is_openshift

    def _start_dmesg_collectors(self):
        """Deploy a privileged pod on each K8s node that streams host dmesg.

        The **dmesg** container uses ``nsenter`` to run the host's dmesg.
        Since the pod is ``privileged: true``, the kernel ring buffer is
        accessible without ``nsenter`` — it is global to the host kernel.

        The **journalctl** container tries ``nsenter`` into the host PID
        namespace to run ``journalctl -kf``.  On Talos Linux (and other
        minimal distros where ``/bin/sh`` is absent from the host rootfs)
        this gracefully falls back to ``dmesg`` streaming.

        Deployed on ALL platforms (Talos, K8s, OpenShift).  On OpenShift
        ``oc debug node/`` is available as a fallback if the pod is down.
        """
        self._ensure_k8s_utils()
        self._detect_openshift()

        ns = self.k8s_utils.namespace
        nodes = self._get_all_k8s_node_names()
        if not nodes:
            self.logger.warning("[dmesg] No K8s nodes found — skipping collectors")
            return

        self._dmesg_collector_nodes = nodes
        self.logger.info(f"[dmesg] Starting dmesg/journalctl collectors on {len(nodes)} nodes")

        for node in nodes:
            pod_name = f"dmesg-collector-{node}"
            yaml_spec = (
                f"apiVersion: v1\n"
                f"kind: Pod\n"
                f"metadata:\n"
                f"  name: {pod_name}\n"
                f"  namespace: {ns}\n"
                f"  labels:\n"
                f"    app: dmesg-collector\n"
                f"spec:\n"
                f"  nodeName: {node}\n"
                f"  hostPID: true\n"
                f"  tolerations:\n"
                f"  - operator: Exists\n"
                f"  containers:\n"
                f"  - name: dmesg\n"
                f"    image: busybox:1.37\n"
                f"    imagePullPolicy: IfNotPresent\n"
                f"    command: ['sh', '-c',\n"
                f"              'nsenter -t 1 -m -u -i -n -- dmesg -T 2>/dev/null || dmesg; echo === FOLLOW ===; nsenter -t 1 -m -u -i -n -- dmesg -Tw 2>/dev/null || while true; do sleep 30; nsenter -t 1 -m -u -i -n -- dmesg -T 2>/dev/null || dmesg; done']\n"
                f"    securityContext:\n"
                f"      privileged: true\n"
                f"  - name: journalctl\n"
                f"    image: busybox:1.37\n"
                f"    imagePullPolicy: IfNotPresent\n"
                f"    command: ['sh', '-c',\n"
                f"              'nsenter -t 1 -m -u -i -n -- sh -c \"journalctl -kb --no-pager 2>/dev/null; echo === FOLLOW ===; journalctl -kf --no-pager\" 2>/dev/null || echo \"=== journalctl unavailable (Talos?), falling back to dmesg ===\"; nsenter -t 1 -m -u -i -n -- dmesg -T 2>/dev/null || dmesg; echo === FOLLOW ===; nsenter -t 1 -m -u -i -n -- dmesg -Tw 2>/dev/null || while true; do sleep 30; nsenter -t 1 -m -u -i -n -- dmesg -T 2>/dev/null || dmesg; done']\n"
                f"    securityContext:\n"
                f"      privileged: true\n"
                f"  restartPolicy: Always\n"
            )
            try:
                # Delete any leftover from previous run
                self.k8s_utils._exec_kubectl(
                    f"kubectl delete pod {pod_name} -n {ns} "
                    f"--force --grace-period=0 2>/dev/null || true",
                    supress_logs=True,
                )
                self.k8s_utils._exec_kubectl(
                    f"cat <<'DMESG_EOF' | kubectl apply -f -\n{yaml_spec}DMESG_EOF",
                )
                self.logger.info(f"[dmesg] Started collector pod {pod_name} on {node}")
            except Exception as exc:
                self.logger.warning(f"[dmesg] Failed to start collector on {node}: {exc}")

        # Wait for all collector pods to be running
        try:
            self.k8s_utils._exec_kubectl(
                f"kubectl wait pods -l app=dmesg-collector -n {ns} "
                f"--for=condition=Ready --timeout=120s 2>/dev/null || true",
            )
        except Exception:
            pass

    def _collect_dmesg_from_pod(self, node: str, snap_dir: str,
                                 label: str) -> bool:
        """Try to collect dmesg/journalctl from the collector pod on *node*.

        Returns True if at least one log was saved, False otherwise.
        """
        ns = self.k8s_utils.namespace
        pod_name = f"dmesg-collector-{node}"
        saved = False
        for container, prefix in [("dmesg", "dmesg"), ("journalctl", "journalctl")]:
            try:
                out, _ = self.k8s_utils._exec_kubectl(
                    f"kubectl logs {pod_name} -c {container} -n {ns} "
                    f"2>/dev/null || true",
                    supress_logs=True,
                )
                if out and out.strip():
                    fname = f"{prefix}_{node}_{label}.log"
                    fpath = os.path.join(snap_dir, fname)
                    with open(fpath, "w") as f:
                        f.write(out)
                    self.logger.info(
                        f"[dmesg] Saved {prefix} for {node} "
                        f"({len(out)} bytes) → {fname}"
                    )
                    saved = True
            except Exception:
                pass
        return saved

    def _collect_dmesg_via_oc_debug(self, node: str, snap_dir: str,
                                     label: str):
        """Fallback: collect dmesg/journalctl via ``oc debug node/``."""
        for cmd_name, host_cmd in [
            ("dmesg", "dmesg -T 2>/dev/null || dmesg"),
            ("journalctl", "journalctl -b --no-pager"),
        ]:
            fname = f"{cmd_name}_{node}_{label}.log"
            fpath = os.path.join(snap_dir, fname)
            # Skip if already collected from the pod
            if os.path.exists(fpath):
                continue
            try:
                out, _ = self.k8s_utils._exec_kubectl(
                    f"oc debug node/{node} "
                    f"-- chroot /host {host_cmd} 2>/dev/null || true",
                    supress_logs=True,
                )
                if out and out.strip():
                    with open(fpath, "w") as f:
                        f.write(out)
                    self.logger.info(
                        f"[dmesg] oc debug fallback: saved {cmd_name} for "
                        f"{node} ({len(out)} bytes) → {fname}"
                    )
            except Exception as exc:
                self.logger.warning(
                    f"[dmesg] oc debug {cmd_name} on {node} failed: {exc}"
                )

    def _collect_dmesg_snapshots(self, label: str):
        """Save a dmesg + journalctl snapshot from each node.

        Primary: reads from the persistent collector pods via kubectl logs.
        Fallback (OpenShift): if the pod is unreachable (node under outage),
        tries ``oc debug node/`` to get a host-level snapshot.
        """
        if not hasattr(self, '_dmesg_collector_nodes') or not self._dmesg_collector_nodes:
            return

        snap_dir = os.path.join(self.docker_logs_path, "node_kernel_logs")
        os.makedirs(snap_dir, exist_ok=True)

        for node in self._dmesg_collector_nodes:
            # Primary: collector pod
            got_logs = self._collect_dmesg_from_pod(node, snap_dir, label)

            # Fallback: oc debug (OpenShift only, when pod didn't yield logs)
            if not got_logs and getattr(self, '_is_openshift', False):
                self._collect_dmesg_via_oc_debug(node, snap_dir, label)

    def _stop_dmesg_collectors(self):
        """Collect final snapshots and delete all dmesg collector pods."""
        if not hasattr(self, '_dmesg_collector_nodes') or not self._dmesg_collector_nodes:
            return

        self.logger.info("[dmesg] Collecting final dmesg/journalctl snapshots")
        self._collect_dmesg_snapshots("final")

        ns = self.k8s_utils.namespace
        try:
            self.k8s_utils._exec_kubectl(
                f"kubectl delete pods -l app=dmesg-collector -n {ns} "
                f"--force --grace-period=0 2>/dev/null || true",
                supress_logs=True,
            )
            self.logger.info("[dmesg] Cleaned up all dmesg collector pods")
        except Exception as exc:
            self.logger.warning(f"[dmesg] Cleanup failed: {exc}")

    def configure_sysctl_settings(self):
        """No-op: K8s-native test has no SSH access for sysctl."""
        self.logger.info("configure_sysctl_settings: skipped (K8s-native, no SSH)")

    def unmount_all(self, base_path=None):
        """No-op unless client FIO mode (PVCs have no host mount points)."""
        if self.use_client_fio:
            path = base_path or self.mount_path
            for client in self.fio_node:
                try:
                    self.ssh_obj.unmount_path(node=client, device=path)
                except Exception:
                    pass

    def disconnect_lvols(self):
        """No-op unless client FIO mode (PVCs have no NVMe connections)."""
        if self.use_client_fio:
            for client in self.fio_node:
                try:
                    self.ssh_obj.disconnect_nvme(node=client, nqn_grep="lvol")
                except Exception:
                    pass

    def validate_migration_for_node(self, timestamp, timeout, node_id=None,
                                    check_interval=60, no_task_ok=False):
        """K8s-native migration validation — uses kubectl exec instead of SSH.

        Replaces the parent method which does ssh_obj.exec_command() to
        mgmt_nodes[0]. This version uses K8sSbcliUtils (kubectl exec).
        """
        start_time = datetime.now(UTC)
        end_time = start_time + timedelta(seconds=timeout)

        # Initial task list via kubectl exec (replaces SSH call)
        output = None
        while output is None:
            try:
                k8s = self.sbcli_utils.k8s
                output, _ = k8s.exec_sbcli(
                    f"{self.base_cmd} cluster list-tasks {self.cluster_id} --limit 0"
                )
            except Exception as e:
                self.logger.warning(f"Failed to get task list via kubectl exec: {e}")
                output = ""
            self.logger.info(f"Data migration output: {output}")
            if no_task_ok:
                return

        migration_tasks_found = False

        while datetime.now(UTC) < end_time:
            tasks = self.sbcli_utils.get_cluster_tasks(self.cluster_id)
            filtered_tasks = self.filter_migration_tasks(
                tasks, node_id, timestamp, window_minutes=10
            )

            if filtered_tasks:
                migration_tasks_found = True
                self.logger.info(f"Checking migration tasks: {filtered_tasks}")

                all_done = True
                completed_count = 0

                for task in filtered_tasks:
                    try:
                        updated_at = datetime.fromisoformat(
                            task['updated_at']
                        ).astimezone(UTC)
                    except ValueError as e:
                        self.logger.error(
                            f"Error parsing timestamp for task {task['id']}: {e}"
                        )
                        continue

                    if (datetime.now(UTC) - updated_at > timedelta(minutes=65)
                            and task["status"] != "done"):
                        raise RuntimeError(
                            f"Migration task {task['id']} is stuck "
                            f"(last updated at {updated_at.isoformat()})."
                        )

                    if task['status'] == 'done':
                        completed_count += 1
                    else:
                        all_done = False

                    # Log subtask status breakdown for each non-done master task
                    if task['status'] != 'done':
                        try:
                            subtasks = self.sbcli_utils.get_task_subtasks(task['id'])
                            if subtasks:
                                sub_status = {}
                                for st in subtasks:
                                    s = st.get("status", "unknown")
                                    sub_status[s] = sub_status.get(s, 0) + 1
                                self.logger.info(
                                    f"  Task {task['id'][:8]}… subtask_status_map: {sub_status} "
                                    f"(total={len(subtasks)})"
                                )
                                # Log suspended/running subtasks individually
                                for st in subtasks:
                                    if st.get("status") not in ("done", None):
                                        self.logger.info(
                                            f"    subtask {st['id'][:8]}… "
                                            f"distrib={st.get('distrib', '?')} "
                                            f"status={st.get('status', '?')} "
                                            f"retry={st.get('retry', '?')} "
                                            f"node={st.get('node_id', '?')[:8]}…"
                                        )
                        except Exception as e:
                            self.logger.warning(
                                f"  Failed to get subtasks for {task['id']}: {e}"
                            )

                total_tasks = len(filtered_tasks)
                remaining_tasks = total_tasks - completed_count
                self.logger.info(
                    f"Total migration tasks: {total_tasks}, "
                    f"Completed: {completed_count}, Remaining: {remaining_tasks}"
                )

                if all_done:
                    self.logger.info(
                        f"All migration tasks for "
                        f"{'node ' + node_id if node_id else 'the cluster'} "
                        f"completed successfully without any stuck tasks."
                    )
                    return
            else:
                self.logger.info(
                    f"No migration tasks found yet, retrying after {check_interval}s..."
                )

            sleep_n_sec(check_interval)

        if not migration_tasks_found and not no_task_ok:
            raise RuntimeError(
                f"No migration tasks found for "
                f"{'node ' + node_id if node_id else 'the cluster'} "
                f"after the specified timestamp {timestamp} "
                f"and function containing device migration!"
            )

        raise RuntimeError(
            f"Timeout reached: Not all migration tasks completed within "
            f"the specified timeout of {timeout} seconds."
        )

    def _initialize_outage_log(self):
        os.makedirs(os.path.dirname(self.outage_log_file), exist_ok=True)
        with open(self.outage_log_file, "w") as log:
            log.write("Timestamp,Node,Outage_Type,Event\n")

    def log_outage_event(self, node, outage_type, event, outage_time=0):
        if outage_time and isinstance(self.outage_start_time, (int, float)) and self.outage_start_time > 0:
            ts_dt = datetime.fromtimestamp(int(self.outage_start_time) + int(outage_time) * 60)
        else:
            ts_dt = datetime.now()
        timestamp = ts_dt.strftime("%Y-%m-%d %H:%M:%S")
        with open(self.outage_log_file, "a") as log:
            log.write(f"{timestamp},{node},{outage_type},{event}\n")

    # ── FIO config builder ───────────────────────────────────────────────────

    def _build_fio_config(self, name: str,
                          runtime: int | None = None) -> tuple[str, str]:
        """Build FIO main and warmup configs for a benchmark run.

        Returns:
            (main_config, warmup_config) — the warmup config does a sequential
            write pass of zeros to the same files, wiping any stale
            FIO_HDR_MAGIC left on thin-provisioned blocks by previously deleted
            lvols.  The main config uses ``verify_backlog`` so that FIO bypasses
            the rand_seed PRNG check (broken in rw modes) while still
            performing full MD5 data-integrity verification.
        """
        bs = f"{2 ** random.randint(2, 7)}k"
        run_id = _rand_seq(6)
        randseed = random.randint(1, 2**63)

        main_config = (
            f"[global]\n"
            f"name={name}-fio\n"
            f"filename_format=/spdkvol/fio-{run_id}.$jobnum\n"
            f"rw=randrw\n"
            f"rwmixread=50\n"
            f"bs={bs}\n"
            f"iodepth=1\n"
            f"direct=1\n"
            f"ioengine=libaio\n"
            f"size={self.fio_size}\n"
            f"numjobs={self.fio_num_jobs}\n"
            f"time_based\n"
            f"runtime={runtime or self.FIO_RUNTIME}\n"
            f"group_reporting\n"
            f"verify=md5\n"
            f"verify_dump=1\n"
            f"verify_fatal=1\n"
            f"verify_backlog=4096\n"
            f"verify_backlog_batch=32\n"
            f"randseed={randseed}\n"
            f"max_latency={FIO_MAX_LATENCY}\n"
            f"write_iolog=/spdkvol/{name}-iolog.log\n"
            f"log_avg_msec=1000\n"
            f"write_bw_log=/spdkvol/{name}-fio\n"
            f"write_lat_log=/spdkvol/{name}-fio\n"
            f"write_iops_log=/spdkvol/{name}-fio\n"
            f"\n"
            f"[job1]\n"
        )

        # Warmup: sequential write of zeros to the SAME files, wiping any
        # stale FIO_HDR_MAGIC left on thin-provisioned blocks so that stale
        # but self-consistent headers from prior lvols don't mask corruption.
        warmup_config = (
            f"[global]\n"
            f"name={name}-warmup\n"
            f"filename_format=/spdkvol/fio-{run_id}.$jobnum\n"
            f"rw=write\n"
            f"bs=1m\n"
            f"iodepth=32\n"
            f"direct=1\n"
            f"ioengine=libaio\n"
            f"size={self.fio_size}\n"
            f"numjobs={self.fio_num_jobs}\n"
            f"group_reporting\n"
            f"zero_buffers\n"
            f"\n"
            f"[job1]\n"
        )

        return main_config, warmup_config

    # ── Dynamic FIO sizing ────────────────────────────────────────────────

    def _compute_fio_size(self, extra_jobs: int = 0) -> str:
        """Compute fio_size dynamically to target ~TARGET_DATA_PER_NODE_GB per node.

        As PVC + clone count grows across iterations, fio_size shrinks
        proportionally so that total actual disk usage per node stays
        approximately constant — preventing cluster-full scenarios.

        Args:
            extra_jobs: Number of FIO jobs about to be created (not yet tracked).

        Returns:
            The computed fio_size string (e.g. ``"40G"``).  Also updates
            ``self.fio_size`` in place.
        """
        num_nodes = len(self.sn_nodes) or 4
        current_jobs = len(self.pvc_details) + len(self.clone_details)
        total_jobs = current_jobs + extra_jobs
        if total_jobs < 1:
            total_jobs = self.total_pvcs  # estimate before first batch

        jobs_per_node = total_jobs / num_nodes
        fio_size_gb = int(self.TARGET_DATA_PER_NODE_GB / max(1, jobs_per_node))

        # Cap at ~60% of PVC capacity to account for filesystem formatting
        # overhead (ext4/xfs journal, inode tables, superblock = ~5-15%)
        # and COW block growth from clones/snapshots over long test runs.
        # fio_size is per-numjob: total written = fio_size × fio_num_jobs.
        num_jobs = getattr(self, "fio_num_jobs", 1) or 1
        max_fio_gb = int(self.int_pvc_size * 0.60 / num_jobs)
        fio_size_gb = min(fio_size_gb, max_fio_gb)
        # Reduce by 20% so filesystem metadata (superblock, journal, inodes)
        # and mount overhead don't cause ENOSPC during the FIO run.
        fio_size_gb = int(fio_size_gb * 0.80)
        fio_size_gb = max(fio_size_gb, 1)  # at least 1G

        self.fio_size = f"{fio_size_gb}G"

        # Compute FIO_RUNTIME proportional to fio_size.
        # Worst case: 4k bs at ~20MB/s → fio_size_gb * 50s per GB.
        # Use 60s/GB for safety margin (covers verify overhead, random IO).
        computed_runtime = fio_size_gb * 60
        self.FIO_RUNTIME = computed_runtime if computed_runtime >= 1000 else 2000

        self.logger.info(
            f"[fio_size] Computed fio_size={self.fio_size}, "
            f"FIO_RUNTIME={self.FIO_RUNTIME}s "
            f"(target={self.TARGET_DATA_PER_NODE_GB}G/node, "
            f"total_jobs={total_jobs}, nodes={num_nodes}, "
            f"jobs/node={jobs_per_node:.1f})"
        )
        return self.fio_size

    #: Filesystems whose volumes the CSI driver refuses to clone from a data
    #: source. Mirrors the refusal in csi-driver's CreateVolume; the two have
    #: to move together, and the day pNFS grows a clone path this set shrinks.
    NO_DATASOURCE_CLONE_FS = ("pnfs",)

    def _clone_unsupported(self, fs_type, pvc_name, tag):
        """True when cloning *pvc_name* is a documented product refusal.

        pNFS has no clone-from-datasource path, and the driver says so plainly
        rather than failing obscurely::

            rpc error: code = Unimplemented desc = a pNFS volume cannot be
            created from a data source yet: the clone would carry the source's
            filesystem, and what an export made that way should contain is not
            settled

        The refusal arrives at *provisioning*, so the PVC is simply never
        bound and the ``wait_pvc_bound`` that follows burns its whole 300s
        timeout before the caller gives up and deletes it. Run 43965211786
        spent 10 of its 58 minutes on two of these, in a lane whose whole
        point is to keep outages close together.

        Asking for it is not coverage: the answer is a constant. The pNFS
        clone path has its own case in ``e2e_tests/pnfs`` -- B-10, which
        asserts the refusal deliberately and once -- so a churn loop asking
        again every checkpoint is only buying timeouts.
        """
        if (fs_type or "").lower() not in self.NO_DATASOURCE_CLONE_FS:
            return False
        self.logger.info(
            "[%s] %s is fs_type=%s; skipping the clone. The CSI driver "
            "refuses a volume from a data source on this filesystem "
            "(Unimplemented), so asking costs a 300s bind timeout and proves "
            "nothing. Snapshots are still taken -- it is only the clone that "
            "is refused.", tag, pvc_name, fs_type)
        return True

    # ── PVC → lvol mapping helpers ─────────────────────────────────────────

    def _snapshot_lvol_ids(self) -> set[str]:
        """Return the set of all current lvol IDs (used for before/after diff)."""
        return set(self.sbcli_utils.list_lvols().values())

    def _find_new_lvol(self, old_ids: set[str]) -> tuple[str, str] | None:
        """Return ``(lvol_name, lvol_id)`` for the lvol created since *old_ids*.

        Returns ``None`` if no new lvol is found after a short retry window.
        """
        for _ in range(10):
            current = self.sbcli_utils.list_lvols()  # {name: id}
            for name, lid in current.items():
                if lid not in old_ids:
                    return name, lid
            sleep_n_sec(3)
        return None

    def _get_pvc_node_id(self, pvc_name: str) -> str | None:
        """Map a bound PVC to its storage node UUID via volumeHandle → lvol details."""
        try:
            vol_handle = self.k8s_utils.get_pvc_volume_handle(pvc_name)
            if not vol_handle:
                return None
            # volumeHandle format: clusterid:pool:lvolid
            lvol_id = vol_handle.split(":")[-1] if ":" in vol_handle else vol_handle
            details = self.sbcli_utils.get_lvol_details(lvol_id)
            if details:
                return details[0].get("node_id")
        except Exception as exc:
            self.logger.warning(f"[_get_pvc_node_id] Failed to map PVC {pvc_name}: {exc}")
        return None

    def _get_k8s_node_for_storage_node(self, storage_node_id: str) -> str | None:
        """Resolve a storage node UUID to its K8s node hostname."""
        try:
            details = self.sbcli_utils.get_storage_node_details(storage_node_id)
            if details:
                node_ip = details[0]["mgmt_ip"]
                return self.k8s_utils._get_k8s_node_name(node_ip)
        except Exception as exc:
            self.logger.warning(
                f"[_get_k8s_node] Failed to resolve k8s node for {storage_node_id}: {exc}"
            )
        return None

    # ── Client FIO helpers ────────────────────────────────────────────────

    def _connect_lvol_on_client(self, lvol_name: str, client: str):
        """NVMe-connect *lvol_name* on *client*, return (device_path, failed_cmds).

        Attempts every connect string for the lvol.  If some fail but at
        least one succeeds (device appears), returns the device path together
        with the list of failed connect commands so the caller can defer
        them for retry after recovery.  Raises LvolNotConnectException only
        when *no* path connects at all.
        """
        connect_ls = self.sbcli_utils.get_lvol_connect_str(lvol_name=lvol_name)
        if not connect_ls:
            raise RuntimeError(f"No connect strings for lvol {lvol_name}")

        failed_cmds: list[str] = []
        initial_devices = self.ssh_obj.get_devices(node=client)
        for connect_str in connect_ls:
            _, error = self.ssh_obj.exec_command(node=client, command=connect_str)
            if error:
                self.logger.warning(
                    f"[client_fio] NVMe connect error on {client}: {error}"
                )
                failed_cmds.append(connect_str)

        sleep_n_sec(3)
        final_devices = self.ssh_obj.get_devices(node=client)
        for device in final_devices:
            if device not in initial_devices:
                if failed_cmds:
                    self.logger.warning(
                        f"[client_fio] {lvol_name}: {len(failed_cmds)}/{len(connect_ls)} "
                        f"connect paths failed — only partial multipath on {client}"
                    )
                return f"/dev/{device.strip()}", failed_cmds

        raise LvolNotConnectException(
            f"LVOL {lvol_name} did not appear as device on {client}"
        )

    def _run_fio_warmup_ssh(self, name: str, client: str, mount_point: str,
                            bs: str):
        """Run a blocking FIO write-only warmup on *client* via SSH.

        Overwrites every block in the files the main FIO run will use with
        zeros, wiping any stale FIO_HDR_MAGIC left on thin-provisioned
        storage blocks by previously deleted lvols.  Without this, the main
        FIO may read stale verify headers that look valid (correct magic +
        self-consistent MD5) and miss real corruption.

        The main FIO uses ``--verify_backlog`` to bypass FIO's broken
        rand_seed PRNG check in rw modes while keeping MD5 integrity
        verification active.
        """
        warmup_cmd = (
            f"fio --name={name}_fio --directory={mount_point} "
            f"--ioengine=libaio --direct=1 --iodepth=32 "
            f"--rw=write --bs={bs} --size={self.fio_size} "
            f"--zero_buffers "
            f"--numjobs={self.fio_num_jobs} --nrfiles=6"
        )
        self.logger.info(f"[warmup] Running FIO warmup on {client}: {name}")
        self.ssh_obj.exec_command(node=client, command=warmup_cmd, timeout=300)
        self.logger.info(f"[warmup] FIO warmup complete on {client}: {name}")

    def _start_client_fio(self, name: str, client: str, mount_point: str,
                          log_file: str, bs: str | None = None, randseed: int | None = None,
                          runtime: int | None = None):
        """Launch FIO in a background thread on *client* via SSH/tmux.

        *runtime* defaults to FIO_RUNTIME, which is what every existing caller
        gets. The rapid lineage passes its own jittered value so relaunched
        jobs do not all end at the same moment.
        """
        if bs is None:
            bs = f"{2 ** random.randint(2, 7)}K"
        if randseed is None:
            randseed = random.randint(1, 2**63)

        # iolog and fio bw/lat/iops logs sit next to the fio output log
        iolog_file = log_file.replace(".log", "_iolog.log") if log_file else None
        fio_log_file = log_file.replace(".log", "_fio") if log_file else None

        fio_thread = threading.Thread(
            target=self.ssh_obj.run_fio_test,
            args=(client, None, mount_point, log_file),
            kwargs={
                "size": self.fio_size,
                "name": f"{name}_fio",
                "rw": "randrw",
                "bs": bs,
                "nrfiles": 6,
                "iodepth": 1,
                "numjobs": self.fio_num_jobs,
                "time_based": True,
                "runtime": runtime or self.FIO_RUNTIME,
                "randseed": randseed,
                "iolog_file": iolog_file,
                "fio_log_file": fio_log_file,
            },
        )
        fio_thread.start()
        self.fio_threads.append(fio_thread)

    def _kill_fio_on_client(self, name: str, client: str):
        """Kill the FIO process for *name* on *client*."""
        self.ssh_obj.find_process_name(client, f"{name}_fio", return_pid=False)
        fio_pids = self.ssh_obj.find_process_name(
            client, f"{name}_fio", return_pid=True
        )
        for pid in fio_pids:
            self.ssh_obj.kill_processes(client, pid=pid)
        # Wait for fio to actually stop
        for attempt in range(30):
            fio_pids = self.ssh_obj.find_process_name(
                client, f"{name}_fio", return_pid=True
            )
            if len(fio_pids) <= 2:
                break
            for pid in fio_pids:
                self.ssh_obj.kill_processes(client, pid=pid)
            sleep_n_sec(10)

    def _disconnect_lvol_on_client(self, lvol_name: str, client: str):
        """NVMe-disconnect *lvol_name* on *client*.

        Skips disconnect if other namespaces share the subsystem.
        """
        try:
            lvol_id = self.sbcli_utils.get_lvol_id(lvol_name)
            if lvol_id:
                details = self.sbcli_utils.get_lvol_details(lvol_id)
                if details:
                    nqn = details[0].get("nqn", "")
                    if nqn:
                        self.ssh_obj.safe_disconnect_nvme(node=client, nqn=nqn)
                        return
        except Exception as exc:
            self.logger.warning(
                f"[client_fio] Failed to disconnect {lvol_name} on {client}: {exc}"
            )

    # ── Deferred operation recording ─────────────────────────────────────────

    def record_pending_clone_delete(self, clone_name: str, clone_info: dict):
        """Record a clone PVC deletion that failed (expected during outage)."""
        self.logger.warning(f"[DEFERRED] Adding clone to pending delete: {clone_name}")
        self.pending_deletions["clones"][clone_name] = clone_info.copy()

    def record_pending_snapshot_delete(self, snap_name: str, snap_info: dict):
        """Record a VolumeSnapshot deletion that failed (expected during outage)."""
        self.logger.warning(f"[DEFERRED] Adding snapshot to pending delete: {snap_name}")
        self.pending_deletions["snapshots"][snap_name] = snap_info.copy()

    def record_pending_pvc_delete(self, pvc_name: str, pvc_info: dict):
        """Record a PVC deletion that failed (expected during outage)."""
        self.logger.warning(f"[DEFERRED] Adding PVC to pending delete: {pvc_name}")
        self.pending_deletions["pvcs"][pvc_name] = pvc_info.copy()

    def record_failed_nvme_connect(self, name: str, connect_info: dict):
        """Record a failed NVMe connect (client mode, expected during outage)."""
        self.logger.warning(
            f"[DEFERRED] NVMe connect failed for {name} "
            f"on client {connect_info.get('client')} — will retry after recovery"
        )
        self.failed_nvme_connects[name] = connect_info

    def record_failed_secondary_connects(self, name: str, client: str,
                                         failed_cmds: list[str]):
        """Record partial-multipath connect failures for later retry."""
        self.logger.warning(
            f"[DEFERRED] {len(failed_cmds)} secondary connect(s) failed for "
            f"{name} on {client} — will retry after recovery"
        )
        self.failed_secondary_connects[name] = {
            "client": client,
            "cmds": list(failed_cmds),
        }

    def retry_failed_secondary_connects(self, timeout=120, interval=10):
        """Retry deferred secondary NVMe connects (missing multipath paths).

        Unlike retry_failed_nvme_connects (which retries full connects for
        volumes that never appeared), this retries individual connect
        commands that failed while the primary path succeeded — restoring
        full multipath.
        """
        if not self.failed_secondary_connects:
            self.logger.info("[retry_secondary] No deferred secondary connects pending")
            return

        self.logger.info(
            f"[retry_secondary] Retrying secondary connects for "
            f"{len(self.failed_secondary_connects)} volume(s)"
        )
        start = time.time()

        while time.time() - start < timeout:
            for name in list(self.failed_secondary_connects):
                info = self.failed_secondary_connects[name]
                client = info["client"]
                still_failed = []
                for cmd in info["cmds"]:
                    _, error = self.ssh_obj.exec_command(node=client, command=cmd)
                    if error:
                        still_failed.append(cmd)
                    else:
                        self.logger.info(
                            f"[retry_secondary] Reconnected secondary path "
                            f"for {name} on {client}"
                        )
                if still_failed:
                    self.failed_secondary_connects[name]["cmds"] = still_failed
                else:
                    del self.failed_secondary_connects[name]

            if not self.failed_secondary_connects:
                self.logger.info(
                    "[retry_secondary] All secondary paths reconnected"
                )
                return

            sleep_n_sec(interval)

        remaining = {
            n: len(i["cmds"])
            for n, i in self.failed_secondary_connects.items()
        }
        self.logger.warning(
            f"[retry_secondary] Could not restore all secondary paths within "
            f"{timeout}s. Remaining: {remaining}"
        )
        self.failed_secondary_connects.clear()

    # ── PVC + FIO creation ───────────────────────────────────────────────────

    # ── volume-shape hooks ───────────────────────────────────────────────
    #
    # create_pvcs_with_fio() decides the StorageClass and access mode inline.
    # These two let a subclass change that decision without copying the
    # hundred-odd lines around it. Both return what the base already chose,
    # so overriding nothing changes nothing.

    def _pvc_class_for(self, index, existing_count, sc_name, fs_type):
        """(storage_class, fs_type) for PVC *index*. Default: unchanged."""
        return sc_name, fs_type

    def _pvc_access_modes(self):
        """Access modes for the PVCs this soak creates.

        None means "leave it to create_pvc", which is ReadWriteOnce. The
        pNFS soaks return ("ReadWriteMany",); nothing else should.
        """
        return

    def create_pvcs_with_fio(self, count: int, node_ids: list[str] | None = None,
                             storage_class: str | None = None):
        """Create *count* PVCs via K8s and start FIO on each.

        When ``self.use_client_fio`` is True, the underlying lvol is
        NVMe-connected to an external client and FIO runs via SSH.
        Otherwise FIO runs as a K8s Job (existing behaviour).

        Args:
            node_ids: If provided, pin PVC *i* to ``node_ids[i]`` using the
                      ``simplybk/host-id`` annotation.  Length must equal *count*.
            storage_class: Explicit SC name. When None, alternates between
                           regular and crypto (if TLS enabled) for 50/50 split.
        """
        self._ensure_k8s_utils()
        # Track how many PVCs already exist (for alternation index)
        existing_count = len(self.pvc_details)
        for i in range(count):
            pvc_name = f"pvc-{_rand_seq(12)}"
            target_node = node_ids[i] if node_ids and i < len(node_ids) else None

            # Determine StorageClass: explicit > TLS alternation > random ext4/xfs
            if storage_class:
                sc_name = storage_class
            elif self.tls_enabled and (existing_count + i) % 2 == 1:
                sc_name = self.CRYPTO_STORAGE_CLASS_NAME
            else:
                sc_name = random.choice([self.STORAGE_CLASS_NAME, self.XFS_STORAGE_CLASS_NAME])
            fs_type = "xfs" if sc_name == self.XFS_STORAGE_CLASS_NAME else "ext4"
            # Two hooks so a subclass can change what kind of volume this loop
            # soaks without reimplementing the loop. Both default to exactly
            # what the line above decided, so every existing caller is
            # unaffected. The pNFS soaks override them to get one shared
            # ReadWriteMany claim instead of N private ReadWriteOnce ones.
            sc_name, fs_type = self._pvc_class_for(i, existing_count,
                                                   sc_name, fs_type)
            access_modes = self._pvc_access_modes()

            self.logger.info(
                f"[create_pvc] Creating PVC {pvc_name} ({i+1}/{count}) SC={sc_name} fs={fs_type}"
                + (f" pinned to node {target_node}" if target_node else "")
            )

            # Snapshot lvol IDs before PVC creation (for client mode mapping)
            old_lvol_ids = self._snapshot_lvol_ids() if self.use_client_fio else set()

            try:
                self.k8s_utils.create_pvc(
                    pvc_name, self.pvc_size, sc_name,
                    node_id=target_node,
                    **({"access_modes": access_modes} if access_modes else {}),
                )
                self.k8s_utils.wait_pvc_bound(pvc_name, timeout=300)
            except Exception as exc:
                self.logger.warning(f"[create_pvc] PVC creation failed for {pvc_name}: {exc}")
                # Clean up the orphaned PVC so it doesn't linger and create
                # an lvol with no FIO running on it.
                try:
                    self.k8s_utils.delete_pvc(pvc_name)
                    self.logger.info(f"[create_pvc] Cleaned up orphaned PVC {pvc_name}")
                except Exception:
                    self.logger.warning(f"[create_pvc] Could not clean up PVC {pvc_name}")
                continue

            sleep_n_sec(5)

            if self.use_client_fio:
                # ── Client FIO path ──
                lvol_info = self._find_new_lvol(old_lvol_ids)
                if not lvol_info:
                    self.logger.warning(
                        f"[create_pvc] Could not map PVC {pvc_name} to lvol — skipping"
                    )
                    continue
                lvol_name, lvol_id = lvol_info

                node_id = None
                try:
                    details = self.sbcli_utils.get_lvol_details(lvol_id)
                    if details:
                        node_id = details[0].get("node_id")
                except Exception:
                    pass

                client = self.fio_node[i % len(self.fio_node)]
                fs_type = random.choice(["ext4", "xfs"])

                try:
                    device, failed_cmds = self._connect_lvol_on_client(lvol_name, client)
                    if failed_cmds:
                        self.record_failed_secondary_connects(pvc_name, client, failed_cmds)
                except Exception as exc:
                    self.logger.warning(
                        f"[create_pvc] NVMe connect failed for {pvc_name}/{lvol_name}: {exc}"
                    )
                    self.record_failed_nvme_connect(pvc_name, {
                        "lvol_name": lvol_name,
                        "lvol_id": lvol_id,
                        "snap_name": None,
                        "client": client,
                        "fs_type": fs_type,
                    })
                    # Track PVC with placeholder fields — retry will fill them
                    self.pvc_details[pvc_name] = {
                        "job_name": None,
                        "configmap_name": None,
                        "snapshots": [],
                        "node_id": node_id,
                        "lvol_name": lvol_name,
                        "lvol_id": lvol_id,
                        "device": None,
                        "mount_path": None,
                        "client": client,
                        "log_file": None,
                        "fs_type": fs_type,
                        "storage_class": sc_name,
                    }
                    if node_id:
                        self.node_vs_pvc.setdefault(node_id, []).append(pvc_name)
                    continue

                self.ssh_obj.format_disk(node=client, device=device, fs_type=fs_type)
                mount_point = f"{self.mount_path}/{pvc_name}"
                self.ssh_obj.mount_path(node=client, device=device, mount_path=mount_point)
                sleep_n_sec(5)

                log_file = f"{self.log_path}/{pvc_name}.log"
                self.ssh_obj.delete_files(client, [f"{mount_point}/*fio*"])

                # FIO warmup: write zeros to all blocks, wiping stale
                # FIO_HDR_MAGIC from thin-provisioned storage blocks.
                bs = f"{2 ** random.randint(2, 7)}K"
                try:
                    self._run_fio_warmup_ssh(pvc_name, client, mount_point, bs)
                except Exception as exc:
                    self.logger.warning(f"[create_pvc] FIO warmup failed for {pvc_name}: {exc}")

                self._start_client_fio(pvc_name, client, mount_point, log_file,
                                       bs=bs)

                self.pvc_details[pvc_name] = {
                    "job_name": None,
                    "configmap_name": None,
                    "snapshots": [],
                    "node_id": node_id,
                    "lvol_name": lvol_name,
                    "lvol_id": lvol_id,
                    "device": device,
                    "mount_path": mount_point,
                    "client": client,
                    "log_file": log_file,
                    "fs_type": fs_type,
                    "storage_class": sc_name,
                }
                # Also track in lvol_mount_details for compatibility
                self.lvol_mount_details[lvol_name] = {
                    "ID": lvol_id,
                    "Mount": mount_point,
                    "Device": device,
                    "FS": fs_type,
                    "Log": log_file,
                    "Client": client,
                    "pvc_name": pvc_name,
                    "snapshots": [],
                }

                self.logger.info(
                    f"[create_pvc] PVC {pvc_name} → lvol {lvol_name} "
                    f"connected on {client} at {device}, FIO started"
                )
            else:
                # ── K8s Job FIO path (existing behaviour) ──
                job_name = f"fio-{pvc_name}"
                cm_name = f"fiocfg-{pvc_name}"

                node_id = self._get_pvc_node_id(pvc_name)
                avoid = self._get_k8s_node_for_storage_node(node_id) if node_id else None

                fio_config, warmup_config = self._build_fio_config(pvc_name)
                try:
                    self.k8s_utils.create_fio_job(
                        job_name, pvc_name, cm_name, fio_config,
                        image=self.FIO_IMAGE,
                        avoid_node=avoid,
                        warmup_config=warmup_config,
                    )
                except Exception as exc:
                    self.logger.warning(
                        f"[create_pvc] FIO Job creation failed for {pvc_name}: {exc}"
                    )

                self.pvc_details[pvc_name] = {
                    "job_name": job_name,
                    "configmap_name": cm_name,
                    "snapshots": [],
                    "node_id": node_id,
                    "storage_class": sc_name,
                    "fs_type": fs_type,
                }

                self.logger.info(
                    f"[create_pvc] PVC {pvc_name} on node {node_id} with FIO Job {job_name} SC={sc_name} fs={fs_type}"
                )

            if node_id:
                self.node_vs_pvc.setdefault(node_id, []).append(pvc_name)
            sleep_n_sec(5)

        self.k8s_utils.log_fio_pvc_mapping(self.pvc_details, self.clone_details, snapshot_details=self.snapshot_details)

    def _ensure_per_node_coverage(self):
        """Verify every storage node has at least 1 PVC.  Create extras if needed."""
        # Refresh node_id mapping for any PVCs that don't have one yet
        for pvc_name, pvc_info in list(self.pvc_details.items()):
            if not pvc_info.get("node_id"):
                nid = self._get_pvc_node_id(pvc_name)
                if nid:
                    pvc_info["node_id"] = nid
                    self.node_vs_pvc.setdefault(nid, []).append(pvc_name)

        covered = set(self.node_vs_pvc.keys())
        missing = set(self.sn_nodes) - covered
        if missing:
            self.logger.info(
                f"[coverage] Nodes without PVC: {missing}. Creating {len(missing)} extra PVCs."
            )
            self.create_pvcs_with_fio(len(missing))
        else:
            self.logger.info("[coverage] All storage nodes have at least 1 PVC.")

        self.k8s_utils.log_fio_pvc_mapping(self.pvc_details, self.clone_details, snapshot_details=self.snapshot_details)

    # ── Snapshot & Clone creation ────────────────────────────────────────────

    def create_snapshots_and_clones(self):
        """Create 1 snapshot + clone + FIO, then resize source & clone."""
        self._ensure_k8s_utils()
        self.int_pvc_size += 1
        available_pvcs = list(self.pvc_details.keys())
        if not available_pvcs:
            self.logger.warning("[snap_clone] No PVCs available for snapshots")
            return

        for idx in range(1):
            random.shuffle(available_pvcs)
            pvc_name = available_pvcs[0]
            snap_name = f"snap-{_rand_seq(12)}"
            clone_name = f"clone-{_rand_seq(12)}"

            # Create snapshot (k8s-native in both modes)
            try:
                self.k8s_utils.create_volume_snapshot(
                    snap_name, pvc_name, self.SNAPSHOT_CLASS_NAME
                )
                self.k8s_utils.wait_volume_snapshot_ready(snap_name, timeout=300)
            except Exception as exc:
                self.logger.warning(f"[snap_clone] Snapshot creation failed for {snap_name}: {exc}")
                try:
                    self.k8s_utils.delete_volume_snapshot(snap_name)
                    self.logger.info(f"[snap_clone] Cleaned up orphaned snapshot {snap_name}")
                except Exception:
                    self.logger.warning(f"[snap_clone] Could not clean up snapshot {snap_name}")
                continue

            self.snapshot_details[snap_name] = {"pvc_name": pvc_name}
            self.snapshot_names.append(snap_name)
            self.pvc_details[pvc_name]["snapshots"].append(snap_name)

            # Snapshot lvol IDs before clone PVC (for client mode mapping)
            old_lvol_ids = self._snapshot_lvol_ids() if self.use_client_fio else set()

            # Create clone PVC — use same StorageClass/fs_type as source PVC
            clone_sc = self.pvc_details.get(pvc_name, {}).get("storage_class", self.STORAGE_CLASS_NAME)
            clone_fs_type = self.pvc_details.get(pvc_name, {}).get("fs_type", "ext4")
            if self._clone_unsupported(clone_fs_type, pvc_name, "snap_clone"):
                continue
            sleep_n_sec(10)
            try:
                self.k8s_utils.create_clone_pvc(
                    clone_name, self.pvc_size, clone_sc, snap_name
                )
                self.k8s_utils.wait_pvc_bound(clone_name, timeout=300)
            except Exception as exc:
                self.logger.warning(f"[snap_clone] Clone PVC creation failed for {clone_name}: {exc}")
                try:
                    self.k8s_utils.delete_pvc(clone_name)
                    self.logger.info(f"[snap_clone] Cleaned up orphaned clone PVC {clone_name}")
                except Exception:
                    self.logger.warning(f"[snap_clone] Could not clean up clone PVC {clone_name}")
                continue

            if self.use_client_fio:
                # ── Client FIO path for clone ──
                sleep_n_sec(5)
                lvol_info = self._find_new_lvol(old_lvol_ids)
                if not lvol_info:
                    self.logger.warning(
                        f"[snap_clone] Could not map clone {clone_name} to lvol — skipping"
                    )
                    continue
                clone_lvol_name, clone_lvol_id = lvol_info

                client = self.fio_node[idx % len(self.fio_node)]

                try:
                    device, failed_cmds = self._connect_lvol_on_client(clone_lvol_name, client)
                    if failed_cmds:
                        self.record_failed_secondary_connects(clone_name, client, failed_cmds)
                except Exception as exc:
                    self.logger.warning(
                        f"[snap_clone] NVMe connect failed for clone {clone_name}: {exc}"
                    )
                    self.record_failed_nvme_connect(clone_name, {
                        "lvol_name": clone_lvol_name,
                        "lvol_id": clone_lvol_id,
                        "snap_name": snap_name,
                        "client": client,
                    })
                    # Track clone with placeholder fields — retry will fill them
                    self.clone_details[clone_name] = {
                        "snap_name": snap_name,
                        "job_name": None,
                        "configmap_name": None,
                        "lvol_name": clone_lvol_name,
                        "lvol_id": clone_lvol_id,
                        "device": None,
                        "mount_path": None,
                        "client": client,
                        "log_file": None,
                        "storage_class": clone_sc,
                        "fs_type": clone_fs_type,
                    }
                    continue

                # Clone volumes from snapshots already have data; regenerate UUID
                # before mounting to avoid collisions with the source.
                self.ssh_obj.clone_mount_gen_uuid(client, device)
                mount_point = f"{self.mount_path}/{clone_name}"
                self.ssh_obj.mount_path(node=client, device=device, mount_path=mount_point)
                sleep_n_sec(5)

                log_file = f"{self.log_path}/{clone_name}.log"
                self.ssh_obj.delete_files(client, [f"{mount_point}/*fio*"])
                self._start_client_fio(clone_name, client, mount_point, log_file)

                self.clone_details[clone_name] = {
                    "snap_name": snap_name,
                    "job_name": None,
                    "configmap_name": None,
                    "lvol_name": clone_lvol_name,
                    "lvol_id": clone_lvol_id,
                    "device": device,
                    "mount_path": mount_point,
                    "client": client,
                    "log_file": log_file,
                    "storage_class": clone_sc,
                    "fs_type": clone_fs_type,
                }
                self.clone_mount_details[clone_lvol_name] = {
                    "ID": clone_lvol_id,
                    "snapshot": snap_name,
                    "Mount": mount_point,
                    "Device": device,
                    "Log": log_file,
                    "Client": client,
                    "clone_pvc": clone_name,
                }

                self.logger.info(
                    f"[snap_clone] Clone {clone_name} → lvol {clone_lvol_name} "
                    f"connected on {client}, FIO started"
                )
            else:
                # ── K8s Job FIO path — cleanup old FIO files from source ──
                clone_job = f"fio-{clone_name}"
                clone_cm = f"fiocfg-{clone_name}"
                clone_node_id = self._get_pvc_node_id(clone_name)
                avoid = self._get_k8s_node_for_storage_node(clone_node_id) if clone_node_id else None

                fio_config, warmup_config = self._build_fio_config(clone_name)
                try:
                    self.k8s_utils.create_fio_job(
                        clone_job, clone_name, clone_cm, fio_config,
                        image=self.FIO_IMAGE,
                        cleanup_before_fio=True,
                        avoid_node=avoid,
                        warmup_config=warmup_config,
                    )
                except Exception as exc:
                    self.logger.warning(f"[snap_clone] Clone FIO Job failed for {clone_name}: {exc}")

                self.clone_details[clone_name] = {
                    "snap_name": snap_name,
                    "job_name": clone_job,
                    "configmap_name": clone_cm,
                    "storage_class": clone_sc,
                    "fs_type": clone_fs_type,
                }

            # Resize source PVC and clone PVC
            try:
                self.k8s_utils.resize_pvc(pvc_name, f"{self.int_pvc_size}Gi")
                sleep_n_sec(5)
                self.k8s_utils.resize_pvc(clone_name, f"{self.int_pvc_size}Gi")
            except Exception as exc:
                self.logger.warning(f"[snap_clone] Resize failed: {exc}")

            self.logger.info(
                f"[snap_clone] Created snapshot {snap_name}, clone {clone_name}, "
                f"resized to {self.int_pvc_size}Gi"
            )
            sleep_n_sec(10)

        self.k8s_utils.log_fio_pvc_mapping(self.pvc_details, self.clone_details, snapshot_details=self.snapshot_details)

    # ── Lvol cap enforcement ─────────────────────────────────────────────────

    def _count_total_resources(self) -> int:
        """Count total PVCs + clones (each backed by an lvol)."""
        return len(self.pvc_details) + len(self.clone_details)

    def _enforce_lvol_cap(self):
        """Delete dynamic resources randomly if total exceeds MAX_TOTAL_LVOLS.

        Randomly picks between clones and PVCs for deletion.  When a
        clone is picked the chain is cleaned up: clone → snapshot →
        source PVC (if safe).  When a PVC is picked its dependent
        clones/snapshots are removed first.  Never removes the last PVC
        on a storage node.
        """
        total = self._count_total_resources()
        if total <= self.MAX_TOTAL_LVOLS:
            self.logger.info(
                f"[cap] Total resources: {total} <= "
                f"{self.MAX_TOTAL_LVOLS} (within cap)"
            )
            return

        excess = total - self.MAX_TOTAL_LVOLS
        self.logger.info(
            f"[cap] Total resources: {total} exceeds cap "
            f"{self.MAX_TOTAL_LVOLS} by {excess} — pruning"
        )

        def _node_pvc_counts():
            counts = {}
            for pinfo in self.pvc_details.values():
                nid = pinfo.get("node_id", "unknown")
                counts.setdefault(nid, 0)
                counts[nid] += 1
            return counts

        def _stop_clone_fio(cn):
            ci = self.clone_details[cn]
            if not self.use_client_fio:
                try:
                    self.k8s_utils.delete_job(ci["job_name"])
                    self.k8s_utils.delete_configmap(ci["configmap_name"])
                except Exception:
                    pass
            else:
                client = ci.get("client")
                if client:
                    self._kill_fio_on_client(cn, client)
                    sleep_n_sec(2)
                    try:
                        self.ssh_obj.unmount_path(client, ci["mount_path"])
                    except Exception:
                        pass

        def _stop_pvc_fio(pn):
            pi = self.pvc_details[pn]
            if not self.use_client_fio:
                try:
                    self.k8s_utils.delete_job(pi["job_name"])
                    self.k8s_utils.delete_configmap(pi["configmap_name"])
                except Exception:
                    pass
            else:
                client = pi.get("client")
                if client:
                    self._kill_fio_on_client(pn, client)
                    sleep_n_sec(2)
                    try:
                        self.ssh_obj.unmount_path(client, pi["mount_path"])
                    except Exception:
                        pass

        def _delete_clone_chain(clone_name):
            """Delete clone → snapshot → source PVC. Returns count removed."""
            removed = 0
            ci = self.clone_details.get(clone_name)
            if not ci:
                return 0
            snap_name = ci.get("snap_name", "")

            _stop_clone_fio(clone_name)
            try:
                self.k8s_utils.delete_pvc(clone_name)
            except Exception:
                pass
            del self.clone_details[clone_name]
            removed += 1
            self.logger.info(f"[cap] Deleted clone {clone_name}")

            if snap_name and snap_name in self.snapshot_details:
                other = [
                    c for c in self.clone_details.values()
                    if c.get("snap_name") == snap_name
                ]
                if not other:
                    parent_pvc = self.snapshot_details.get(
                        snap_name, {}
                    ).get("pvc_name")
                    try:
                        self.k8s_utils.delete_volume_snapshot(snap_name)
                    except Exception:
                        pass
                    if (parent_pvc and parent_pvc in self.pvc_details
                            and snap_name
                            in self.pvc_details[parent_pvc].get(
                                "snapshots", [])):
                        self.pvc_details[parent_pvc][
                            "snapshots"
                        ].remove(snap_name)
                    self.snapshot_details.pop(snap_name, None)
                    if snap_name in self.snapshot_names:
                        self.snapshot_names.remove(snap_name)
                    self.logger.info(
                        f"[cap] Deleted snapshot {snap_name} "
                        f"(chain from clone {clone_name})"
                    )

                    # Delete source PVC if safe
                    if parent_pvc and parent_pvc in self.pvc_details:
                        remaining_snaps = [
                            s for s
                            in self.pvc_details[parent_pvc].get(
                                "snapshots", [])
                            if s in self.snapshot_details
                        ]
                        nid = self.pvc_details[parent_pvc].get("node_id")
                        nc = _node_pvc_counts()
                        safe = nc.get(nid, 0) > 1
                        if not remaining_snaps and safe:
                            _stop_pvc_fio(parent_pvc)
                            try:
                                self.k8s_utils.delete_pvc(parent_pvc)
                            except Exception:
                                pass
                            del self.pvc_details[parent_pvc]
                            removed += 1
                            self.logger.info(
                                f"[cap] Deleted source PVC "
                                f"{parent_pvc} (chain from "
                                f"clone {clone_name})"
                            )
            return removed

        def _delete_pvc_with_deps(pvc_name):
            """Delete PVC and its dependents. Returns count removed."""
            removed = 0
            pi = self.pvc_details[pvc_name]
            for snap_name in list(pi.get("snapshots", [])):
                clones = [
                    cn for cn, cd in self.clone_details.items()
                    if cd.get("snap_name") == snap_name
                ]
                for cn in clones:
                    _stop_clone_fio(cn)
                    try:
                        self.k8s_utils.delete_pvc(cn)
                    except Exception:
                        pass
                    del self.clone_details[cn]
                    removed += 1
                try:
                    self.k8s_utils.delete_volume_snapshot(snap_name)
                except Exception:
                    pass
                self.snapshot_details.pop(snap_name, None)
                if snap_name in self.snapshot_names:
                    self.snapshot_names.remove(snap_name)

            _stop_pvc_fio(pvc_name)
            try:
                self.k8s_utils.delete_pvc(pvc_name)
            except Exception:
                pass
            del self.pvc_details[pvc_name]
            removed += 1
            self.logger.info(f"[cap] Deleted PVC {pvc_name}")
            return removed

        while excess > 0:
            clone_candidates = list(self.clone_details.keys())
            nc = _node_pvc_counts()
            pvc_candidates = [
                p for p in self.pvc_details
                if nc.get(
                    self.pvc_details[p].get("node_id", "unknown"), 0
                ) > 1
            ]
            candidates = (
                [("clone", cn) for cn in clone_candidates]
                + [("pvc", pn) for pn in pvc_candidates]
            )
            if not candidates:
                self.logger.warning(
                    f"[cap] No more deletable resources — excess={excess}"
                )
                break

            kind, name = random.choice(candidates)
            if kind == "clone":
                removed = _delete_clone_chain(name)
            else:
                removed = _delete_pvc_with_deps(name)
            excess -= removed

        final = self._count_total_resources()
        self.logger.info(
            f"[cap] After pruning: {final} "
            f"total resources (cap={self.MAX_TOTAL_LVOLS})"
        )

    # ── Delete PVCs ──────────────────────────────────────────────────────────

    def delete_random_pvcs(self, count: int):
        """Delete *count* random PVCs and their snapshots/clones, then recreate
        the same number so every node keeps at least 1 PVC."""
        self._ensure_k8s_utils()
        available = list(self.pvc_details.keys())
        if len(available) < count:
            self.logger.warning(
                f"[delete_pvcs] Only {len(available)} PVCs available, requested {count}"
            )
            count = len(available)
        if count == 0:
            return

        # Only delete PVCs from nodes that have more than 1, so no node goes to zero
        safe_to_delete = []
        for pvc_name in available:
            nid = self.pvc_details[pvc_name].get("node_id")
            if nid and len(self.node_vs_pvc.get(nid, [])) > 1:
                safe_to_delete.append(pvc_name)
        if not safe_to_delete:
            # Fallback: allow deletion but we will recreate afterwards
            safe_to_delete = available
        targets = random.sample(safe_to_delete, min(count, len(safe_to_delete)))
        deleted_node_ids = []

        for pvc_name in targets:
            self.logger.info(f"[delete_pvcs] Deleting PVC tree: {pvc_name}")
            pvc_info = self.pvc_details[pvc_name]

            # Delete clones for each snapshot of this PVC
            for snap_name in list(pvc_info["snapshots"]):
                clones_to_delete = [
                    cn for cn, cd in self.clone_details.items()
                    if cd["snap_name"] == snap_name
                ]
                for clone_name in clones_to_delete:
                    clone_info = self.clone_details[clone_name]

                    if self.use_client_fio:
                        # Stop FIO, unmount, disconnect NVMe on client
                        client = clone_info["client"]
                        self._kill_fio_on_client(clone_name, client)
                        sleep_n_sec(5)
                        try:
                            self.ssh_obj.unmount_path(client, clone_info["mount_path"])
                            self.ssh_obj.remove_dir(client, dir_path=clone_info["mount_path"])
                        except Exception as exc:
                            self.logger.warning(f"[delete_pvcs] Clone unmount failed: {exc}")
                        self._disconnect_lvol_on_client(clone_info["lvol_name"], client)
                        # Clean lvol_mount_details
                        self.clone_mount_details.pop(clone_info.get("lvol_name"), None)
                    else:
                        try:
                            self.k8s_utils.delete_job(clone_info["job_name"])
                            self.k8s_utils.delete_configmap(clone_info["configmap_name"])
                        except Exception as exc:
                            self.logger.warning(f"[delete_pvcs] Clone Job cleanup failed: {exc}")

                    try:
                        self.k8s_utils.delete_pvc(clone_name)
                    except Exception as exc:
                        self.logger.warning(f"[delete_pvcs] Clone PVC delete failed: {exc}")
                        self.record_pending_clone_delete(clone_name, clone_info)
                    del self.clone_details[clone_name]

                # Delete the snapshot
                try:
                    self.k8s_utils.delete_volume_snapshot(snap_name)
                except Exception as exc:
                    self.logger.warning(f"[delete_pvcs] Snapshot delete failed: {exc}")
                    self.record_pending_snapshot_delete(
                        snap_name, self.snapshot_details.get(snap_name, {})
                    )
                self.snapshot_details.pop(snap_name, None)
                if snap_name in self.snapshot_names:
                    self.snapshot_names.remove(snap_name)

            # Stop FIO for the PVC itself
            if self.use_client_fio:
                client = pvc_info["client"]
                self._kill_fio_on_client(pvc_name, client)
                sleep_n_sec(5)
                try:
                    self.ssh_obj.unmount_path(client, pvc_info["mount_path"])
                    self.ssh_obj.remove_dir(client, dir_path=pvc_info["mount_path"])
                except Exception as exc:
                    self.logger.warning(f"[delete_pvcs] PVC unmount failed: {exc}")
                self._disconnect_lvol_on_client(pvc_info["lvol_name"], client)
                self.lvol_mount_details.pop(pvc_info.get("lvol_name"), None)
            else:
                try:
                    self.k8s_utils.delete_job(pvc_info["job_name"])
                    self.k8s_utils.delete_configmap(pvc_info["configmap_name"])
                except Exception as exc:
                    self.logger.warning(f"[delete_pvcs] PVC Job cleanup failed: {exc}")

            # Delete the PVC (k8s-native — CSI will remove underlying lvol)
            try:
                self.k8s_utils.delete_pvc(pvc_name)
            except Exception as exc:
                self.logger.warning(f"[delete_pvcs] PVC delete failed: {exc}")
                self.record_pending_pvc_delete(pvc_name, pvc_info)

            # Clean up tracking
            node_id = pvc_info.get("node_id")
            if node_id and node_id in self.node_vs_pvc:
                if pvc_name in self.node_vs_pvc[node_id]:
                    self.node_vs_pvc[node_id].remove(pvc_name)
            del self.pvc_details[pvc_name]
            if node_id:
                deleted_node_ids.append(node_id)

        sleep_n_sec(30)

        # Recreate PVCs — only pin to nodes that are currently online
        # (during an outage some of the deleted_node_ids may be offline,
        #  causing PVC creation to time out).
        if deleted_node_ids:
            online_ids = []
            unpinned_count = 0
            for nid in deleted_node_ids:
                try:
                    details = self.sbcli_utils.get_storage_node_details(nid)
                    if details and details[0].get("status") == "online":
                        online_ids.append(nid)
                    else:
                        unpinned_count += 1
                        self.logger.warning(
                            f"[delete_pvcs] Node {nid} not online — "
                            f"will create replacement PVC without pinning"
                        )
                except Exception:
                    unpinned_count += 1

            if online_ids:
                self.logger.info(
                    f"[delete_pvcs] Recreating {len(online_ids)} PVCs "
                    f"pinned to online nodes: {online_ids}"
                )
                self.create_pvcs_with_fio(len(online_ids), node_ids=online_ids)
            if unpinned_count:
                self.logger.info(
                    f"[delete_pvcs] Recreating {unpinned_count} PVCs "
                    f"without node pinning (original nodes offline)"
                )
                self.create_pvcs_with_fio(unpinned_count)
        self._ensure_per_node_coverage()

    # ── Restart FIO ──────────────────────────────────────────────────────────

    def restart_fio(self, iteration: int):
        """Restart FIO on all PVCs and clones.

        Client mode: kill fio process, start new fio via SSH.
        K8s mode: delete old Job, create new Job.
        """
        self._ensure_k8s_utils()
        self.logger.info(f"[restart_fio] Restarting FIO for iteration {iteration}")

        if self.use_client_fio:
            # ── Client FIO restart ──
            skipped = 0
            for pvc_name, pvc_info in self.pvc_details.items():
                client = pvc_info.get("client")
                mount_point = pvc_info.get("mount_path")
                if not mount_point or not client:
                    self.logger.warning(
                        f"[restart_fio] Skipping {pvc_name}: "
                        f"mount_path={mount_point}, client={client} (incomplete setup)"
                    )
                    skipped += 1
                    continue
                log_file = f"{self.log_path}/{pvc_name}-{iteration}.log"

                self._kill_fio_on_client(pvc_name, client)
                self.ssh_obj.delete_files(client, [f"{mount_point}/*fio*"])
                self.ssh_obj.delete_files(client, [f"{self.log_path}/local-{pvc_name}*"])
                sleep_n_sec(5)

                # Warmup: write zeros to wipe stale FIO_HDR_MAGIC before
                # new FIO starts — mirrors the create_pvcs_with_fio flow.
                bs = f"{2 ** random.randint(2, 7)}K"
                try:
                    self._run_fio_warmup_ssh(pvc_name, client, mount_point, bs)
                except Exception as exc:
                    self.logger.warning(f"[restart_fio] FIO warmup failed for {pvc_name}: {exc}")

                pvc_info["log_file"] = log_file
                self._start_client_fio(pvc_name, client, mount_point, log_file,
                                       bs=bs)
                sleep_n_sec(10)

            for clone_name, clone_info in self.clone_details.items():
                client = clone_info.get("client")
                mount_point = clone_info.get("mount_path")
                if not mount_point or not client:
                    self.logger.warning(
                        f"[restart_fio] Skipping clone {clone_name}: "
                        f"mount_path={mount_point}, client={client} (incomplete setup)"
                    )
                    skipped += 1
                    continue
                log_file = f"{self.log_path}/{clone_name}-{iteration}.log"

                self._kill_fio_on_client(clone_name, client)
                self.ssh_obj.delete_files(client, [f"{mount_point}/*fio*"])
                self.ssh_obj.delete_files(client, [f"{self.log_path}/local-{clone_name}*"])
                sleep_n_sec(5)

                bs = f"{2 ** random.randint(2, 7)}K"
                try:
                    self._run_fio_warmup_ssh(clone_name, client, mount_point, bs)
                except Exception as exc:
                    self.logger.warning(f"[restart_fio] FIO warmup failed for {clone_name}: {exc}")

                clone_info["log_file"] = log_file
                self._start_client_fio(clone_name, client, mount_point, log_file,
                                       bs=bs)
                sleep_n_sec(10)
        else:
            # ── K8s Job FIO restart (existing behaviour) ──
            for pvc_name, pvc_info in self.pvc_details.items():
                old_job = pvc_info["job_name"]
                old_cm = pvc_info["configmap_name"]
                new_job = f"fio-{pvc_name}-{iteration}"
                new_cm = f"fiocfg-{pvc_name}-{iteration}"

                try:
                    self.k8s_utils.delete_job(old_job)
                    self.k8s_utils.delete_configmap(old_cm)
                except Exception:
                    pass

                # The Job is gone, the volume is not. Creating the
                # replacement now races the detach, and the scheduler is
                # free to put it on another node.
                self._wait_volume_released(pvc_name)

                fio_config, warmup_config = self._build_fio_config(pvc_name)
                nid = pvc_info.get("node_id")
                avoid = self._get_k8s_node_for_storage_node(nid) if nid else None
                try:
                    self.k8s_utils.create_fio_job(
                        new_job, pvc_name, new_cm, fio_config,
                        image=self.FIO_IMAGE,
                        cleanup_before_fio=True,
                        avoid_node=avoid,
                        warmup_config=warmup_config,
                    )
                except Exception as exc:
                    self.logger.warning(f"[restart_fio] Failed to restart FIO for {pvc_name}: {exc}")
                    continue

                pvc_info["job_name"] = new_job
                pvc_info["configmap_name"] = new_cm
                # A new job needs a new clock, or rapid_overdue judges it
                # against the one the lifecycle was armed with.
                self.rapid_note_launched(pvc_name)
                sleep_n_sec(5)

            for clone_name, clone_info in self.clone_details.items():
                old_job = clone_info["job_name"]
                old_cm = clone_info["configmap_name"]
                new_job = f"fio-{clone_name}-{iteration}"
                new_cm = f"fiocfg-{clone_name}-{iteration}"

                try:
                    self.k8s_utils.delete_job(old_job)
                    self.k8s_utils.delete_configmap(old_cm)
                except Exception:
                    pass

                # The Job is gone, the volume is not. Creating the
                # replacement now races the detach, and the scheduler is
                # free to put it on another node.
                self._wait_volume_released(clone_name)

                fio_config, warmup_config = self._build_fio_config(clone_name)
                clone_nid = self._get_pvc_node_id(clone_name)
                avoid = self._get_k8s_node_for_storage_node(clone_nid) if clone_nid else None
                try:
                    self.k8s_utils.create_fio_job(
                        new_job, clone_name, new_cm, fio_config,
                        image=self.FIO_IMAGE,
                        cleanup_before_fio=True,
                        avoid_node=avoid,
                        warmup_config=warmup_config,
                    )
                except Exception as exc:
                    self.logger.warning(f"[restart_fio] Failed to restart FIO for clone {clone_name}: {exc}")
                    continue

                clone_info["job_name"] = new_job
                clone_info["configmap_name"] = new_cm
                self.rapid_note_launched(clone_name)
                sleep_n_sec(5)

    # ── Outage methods ───────────────────────────────────────────────────────

    # ── Quiescing clients that an outage would cut off ───────────────────

    def _quiesce_state(self):
        """Lazily built so subclasses need not remember to initialise it."""
        if getattr(self, "_quiesce_store", None) is None:
            self._quiesce_store = {"pending": [], "findings": [], "seq": 0}
        return self._quiesce_store

    def _fio_jobs_on_worker(self, k8s_node):
        """Every live FIO job whose pod currently sits on *k8s_node*."""
        found = []
        for label, details in (("pvc", self.pvc_details),
                               ("clone", self.clone_details)):
            for name, info in list(details.items()):
                job = info.get("job_name")
                if not job:
                    continue
                try:
                    pod = self.k8s_utils.get_job_pod_name(job)
                    if pod and self.k8s_utils.get_pod_node_name(
                            pod) == k8s_node:
                        found.append((label, name, info))
                except Exception as exc:                  # noqa: BLE001
                    self.logger.warning(
                        f"[quiesce] could not locate the pod for job {job}: "
                        f"{str(exc)[:140]}")
        return found

    def _quiesce_fio_on_worker(self, node_ip, outage_type):
        """Stop FIO on the worker about to be isolated. True if safe to cut.

        False means at least one client on that worker is still writing. The
        caller must then run a different outage -- cutting anyway reproduces
        the false failure this exists to prevent.
        """
        self._ensure_k8s_utils()
        state = self._quiesce_state()
        k8s_node = self.k8s_utils._get_k8s_node_name(node_ip)
        if not k8s_node:
            self.logger.warning(
                f"[quiesce] cannot resolve a k8s node for {node_ip}; "
                f"refusing to run {outage_type} blind")
            return False

        jobs = self._fio_jobs_on_worker(k8s_node)
        if not jobs:
            self.logger.info(
                f"[quiesce] no FIO pods on {k8s_node}; {outage_type} can "
                f"proceed untouched")
            return True

        self.logger.info(
            f"[quiesce] {len(jobs)} FIO job(s) on {k8s_node}; stopping them "
            f"before {outage_type}")
        budget_end = time.time() + self.FIO_QUIESCE_TOTAL_SEC
        stopped, stuck = [], []
        for label, name, info in jobs:
            job = info["job_name"]
            left = budget_end - time.time()
            if left <= 0:
                # Counted as stuck, not skipped. Running out of budget means
                # we do not know this client is down, and the whole point of
                # the check is to refuse the cut when we do not know.
                stuck.append(
                    f"{name}: quiesce budget "
                    f"({self.FIO_QUIESCE_TOTAL_SEC}s) spent on earlier "
                    f"clients")
                continue
            res = self.k8s_utils.stop_fio_in_job(
                job, wait=int(min(self.FIO_QUIESCE_WAIT_SEC, max(10, left))))

            # Judged now, because nothing will judge it later: the Job is
            # replaced on resume, and a terminated Job never reaches
            # "succeeded" so validate_fio_job skips it. err=110 counts here
            # -- the cluster is still whole at this point.
            if not (res.get("logs") or "").strip():
                # Warned, not recorded as a finding: an unreadable log is the
                # harness failing to look, and failing the run for it would
                # turn a flaky `kubectl logs` into a red cluster. It still has
                # to be said out loud, because the alternative reading of a
                # silent pass here is that the client was clean.
                self.logger.warning(
                    f"[quiesce] {name}: stopped for the outage but its log "
                    f"could not be read, so nothing vouches for the IO it "
                    f"had already done ({res.get('reason') or 'no reason'})")
            hits = self.k8s_utils.fio_io_errors_in(
                res.get("logs"), source=f"{label} {name} (job {job})")
            if hits:
                state["findings"].extend(hits)
                self.logger.error(
                    f"[quiesce] {name}: {len(hits)} IO error(s) in the log "
                    f"BEFORE the outage -- recorded, not discarded")
            try:
                self._save_fio_pod_logs(job, f"{name}-quiesced",
                                        pvc_name=name)
            except Exception:                             # noqa: BLE001
                pass

            if res.get("stopped"):
                stopped.append({"label": label, "name": name, "info": info,
                                "node": k8s_node})
            else:
                stuck.append(f"{name}: {res.get('reason') or 'unknown'}")

        state["pending"].extend(stopped)
        if stuck:
            self.logger.warning(
                f"[quiesce] could not stop {len(stuck)} client(s) on "
                f"{k8s_node}: {'; '.join(stuck[:3])}. Not cutting this "
                f"node's network.")
            # Whatever did stop goes straight back: the outage is not
            # happening, so leaving those volumes idle would be a silent gap
            # in the iteration rather than a deliberate one.
            self._resume_quiesced_fio()
            return False

        self.logger.info(
            f"[quiesce] {len(stopped)} client(s) on {k8s_node} are down; "
            f"{outage_type} may proceed")
        return True

    def _resume_quiesced_fio(self):
        """Start FIO again on every client we stopped. Idempotent, cheap.

        Called from the top of perform_n_plus_k_outages and of
        validate_fio_jobs rather than wired into one recovery path: those
        two are the places that need IO to be running, they are on every
        route through the loop, and a client nobody restarted is a volume
        the rest of the run quietly stops testing.
        """
        state = self._quiesce_state()
        if not state["pending"]:
            return
        self._ensure_k8s_utils()
        pending, state["pending"] = state["pending"], []
        state["seq"] += 1
        tag = f"q{state['seq']}"
        self.logger.info(
            f"[quiesce] restarting {len(pending)} client(s) stopped for an "
            f"outage")

        for item in pending:
            label, name, info = item["label"], item["name"], item["info"]
            old_job, old_cm = info.get("job_name"), info.get("configmap_name")
            new_job, new_cm = f"fio-{name}-{tag}", f"fiocfg-{name}-{tag}"
            try:
                if old_job:
                    self.k8s_utils.delete_job(old_job)
                if old_cm:
                    self.k8s_utils.delete_configmap(old_cm)
            except Exception:                             # noqa: BLE001
                pass
            # Same race as the checkpoint relaunch: the Pod goes, the
            # VolumeAttachment stays, and the replacement may be scheduled
            # somewhere else.
            self._wait_volume_released(name)
            try:
                fio_config, warmup_config = self._build_fio_config(name)
                nid = (info.get("node_id") if label == "pvc"
                       else self._get_pvc_node_id(name))
                avoid = (self._get_k8s_node_for_storage_node(nid)
                         if nid else None)
                self.k8s_utils.create_fio_job(
                    new_job, name, new_cm, fio_config,
                    image=self.FIO_IMAGE,
                    # Same as the checkpoint relaunch. Reusing the files a
                    # killed job left behind is what produced the verify
                    # failure in run 20261019-211527: a new seed over an old
                    # file reads as corruption.
                    cleanup_before_fio=True,
                    avoid_node=avoid,
                    warmup_config=warmup_config,
                )
            except Exception as exc:                      # noqa: BLE001
                # Not swallowed. A client that never came back is a hole in
                # the rest of the run, and the next checkpoint should say so
                # rather than cover less ground without mentioning it.
                state["findings"].append(
                    f"{label} {name}: FIO was stopped for an outage and "
                    f"could not be restarted: {str(exc)[:160]}")
                self.logger.error(
                    f"[quiesce] could not restart FIO for {name}: {exc}")
                continue
            info["job_name"] = new_job
            info["configmap_name"] = new_cm
            # Same reason as the checkpoint relaunch: this is a fresh job.
            self.rapid_note_launched(name)
            self.logger.info(f"[quiesce] {name}: FIO restarted as {new_job}")

    def _wait_volume_released(self, pvc_name, timeout=240):
        """Block until *pvc_name*'s PV has no VolumeAttachment left.

        Call between deleting a FIO Job and creating its replacement. The
        Pod disappears immediately; the VolumeAttachment does not, and a
        replacement scheduled onto a different node in that window gets
        "Multi-Attach error ... already exclusively attached to one node".

        A timeout is reported, not raised. The caller goes on to create the
        Job anyway: a volume left with no IO for the rest of the window is a
        silent loss of coverage, where a Multi-Attach is at least loud, and
        assert_no_volume_attach_errors will now name a cause the log explains.
        """
        try:
            pv = self.k8s_utils.get_pvc_volume_handle(pvc_name)
        except Exception as exc:                          # noqa: BLE001
            self.logger.warning(
                f"[detach] could not resolve the PV for {pvc_name}: "
                f"{str(exc)[:140]}")
            return
        if not pv:
            # Silent before, which made "the wait ran and the volume was
            # free" indistinguishable from "the wait never looked" -- and
            # the whole method only logs on failure, so the absence of
            # [detach] lines proved nothing either way.
            self.logger.warning(
                f"[detach] {pvc_name} has no bound PV to wait on; skipping "
                f"the detach wait. If its replacement reports Multi-Attach, "
                f"this is why nothing was waited for.")
            return
        if not self.k8s_utils.wait_volume_detached(pv, timeout=timeout):
            held = self.k8s_utils.get_volume_attachments(pv)
            self.logger.warning(
                f"[detach] {pvc_name} ({pv}) is still attached after "
                f"{timeout}s: {held}. Recreating its FIO Job anyway -- if the "
                f"replacement lands on another node it will report "
                f"Multi-Attach, and this line is the reason.")

    def _build_reverse_secondary_map(self):
        rev = defaultdict(set)
        for p, s in self.sn_primary_secondary_map.items():
            if s:
                rev[s].add(p)
        return rev

    def _pick_outage_nodes(self, primary_candidates, k):
        rev = self._build_reverse_secondary_map()
        order = primary_candidates[:]
        random.shuffle(order)

        chosen, blocked = [], set()
        for node in order:
            if node in blocked:
                continue
            chosen.append(node)
            blocked.add(node)
            sec = self.sn_primary_secondary_map.get(node)
            if sec:
                blocked.add(sec)
            blocked.update(rev.get(node, ()))
            if len(chosen) == k:
                break

        if len(chosen) < k:
            raise Exception(
                f"Cannot pick {k} nodes without primary/secondary conflicts; "
                f"only {len(chosen)} possible."
            )
        return chosen

    def _k8s_stop_spdk_pod(self, node_ip: str, node_id: str):
        self._ensure_k8s_utils()
        pod_name = self.k8s_utils.stop_spdk_pod(node_ip)
        self.logger.info(
            f"[K8s] container_stop: deleted SPDK pod {pod_name!r} for node {node_ip}"
        )

    def _control_plane_downtime(self) -> float:
        """Seconds the control plane has been unreachable, 0 off the k8s path."""
        fn = getattr(getattr(self, "k8s_utils", None),
                     "control_plane_downtime", None)
        return fn() if callable(fn) else 0.0

    # Hard ceiling on a graceful shutdown, including time the control
    # plane spent correctly refusing. Twenty minutes is longer than any
    # recovery observed on these labs (the slowest was 12m34s, outage 17
    # of run 46070614145) and short enough that a cluster which never
    # recovers still ends the run.
    SHUTDOWN_HARD_CEILING = 20 * 60

    # Refusals that mean the control plane is working, not failing.
    #
    # Both of these are the product protecting the cluster: the first
    # because taking another node down would breach n+2k, the second
    # because a device migration is still rebuilding. Neither is a reason
    # to fail the test at the five-minute mark, and both must reach the
    # failure message if we do give up -- run 45994302851 printed both and
    # reported "node did not go offline".
    _REFUSAL_PATTERNS = (
        "resource floor",
        "< floor",
        "n+2k",
        "migration task found",
        "can not shutdown storage node",
    )

    @classmethod
    def _shutdown_refusal(cls, out, err) -> str:
        """Return the control plane's refusal text, or "" if it accepted.

        ``sn shutdown`` reports a refusal on stdout or stderr and exits
        zero, so there is nothing to catch -- it has to be read.
        """
        blob = " ".join(str(x) for x in (out, err) if x).strip()
        if not blob:
            return ""
        low = blob.lower()
        if not any(pat in low for pat in cls._REFUSAL_PATTERNS):
            if "error" not in low:
                return ""
        # Collapse to the first line that carries the reason, so the
        # failure message stays readable in Slack.
        for line in blob.splitlines():
            if any(pat in line.lower() for pat in cls._REFUSAL_PATTERNS):
                return " ".join(line.split())[:300]
        for line in blob.splitlines():
            if "error" in line.lower():
                return " ".join(line.split())[:300]
        return " ".join(blob.split())[:300]

    def _drop_outage_types_needing_force(self) -> None:
        """Remove operator_shutdown when it cannot work on this cluster.

        SFAM-2871: StorageNodeOps accepts spec.force and the Shutdown action
        ignores it, so the operator always asks the control plane for an
        unforced shutdown. On a cluster sitting on its n+2k node floor that
        is refused -- correctly -- and because the refusal comes back as a CR
        status rather than a return value the operation spends its whole step
        deadline in subPhase=Requesting before failing. There is nothing the
        harness can pass to avoid it.

        The sbctl path is unaffected: `sn shutdown --force` honours the flag,
        so graceful_shutdown stays in the mix and the coordinated shutdown
        path is still covered at 2+2 -- just through one caller instead of
        two. Drop this filter when SFAM-2871 ships.
        """
        if not self._shutdown_needs_force():
            return
        for attr in ("outage_types", "outage_types2"):
            types = getattr(self, attr, None)
            if not types or "operator_shutdown" not in types:
                continue
            setattr(self, attr, [t for t in types if t != "operator_shutdown"])
            self.logger.warning(
                f"[SFAM-2871] dropped operator_shutdown from {attr}: this "
                f"cluster needs a forced shutdown and the operator does not "
                f"forward spec.force. Remaining: {getattr(self, attr)}")

    def _shutdown_needs_force(self) -> bool:
        """True when a non-forced ``sn shutdown`` cannot succeed here.

        The control plane refuses to shut a node down if the cluster would
        drop below the n+2k node floor (simplyblock_core/floors.py, product
        rules of 2026-11-09). On a cluster with exactly ndcs+npcs+2 nodes --
        the minimum this suite will build -- an n+k scheme of 2+2 leaves no
        spare, so every graceful_shutdown is refused and the iteration dies
        waiting for an offline that never comes.

        Forcing is not the same fault as container_stop. Both end in the
        same ``spdk_process_kill``, but force still runs through the
        control plane: it cancels the node's migration tasks, broadcasts
        device-unavailable to the peers straight after the kill, flips the
        node OFFLINE and triggers ANA failover. container_stop does none of
        that -- the pod simply dies and comes back on its own. Dropping the
        shutdown outage types instead would leave the coordinated path
        untested at 2+2 altogether.

        What force costs is real and worth stating in any report from such a
        run: the FTT precondition check is bypassed (so SFAM-2870 does not
        reproduce), and the pre-kill peer detach (Loop 2) does not run, so
        peers learn the devices are gone after the kill rather than before.

        1+1 keeps the unforced path, which is the one under test when the
        cluster has the headroom to honour it.
        """
        n_k = self.ndcs + self.npcs
        try:
            nodes = self.sbcli_utils.get_storage_nodes()["results"]
        except Exception as e:
            self.logger.warning(
                f"[force-gate] could not read the node count ({e}); "
                f"keeping the unforced shutdown")
            return False
        total = len(nodes)
        # The floor is on the cluster AFTER this node goes: it must still
        # hold n+2k nodes, so a non-forced shutdown needs total > n+2k.
        floor = n_k + self.npcs
        if total > floor:
            return False
        self.logger.warning(
            f"[force-gate] {total} nodes against an n+2k floor of {floor} "
            f"for {self.ndcs}+{self.npcs}: a non-forced shutdown would be "
            f"refused, using --force. The FTT precondition is bypassed and "
            f"peers are told after the kill, not before.")
        return True

    def _graceful_shutdown_node(self, node: str):
        """Ask the control plane to shut *node* down, and wait until it is.

        Two things here are deliberate, and run 41058481784 is why.

        ``node_detail`` is checked before it is indexed. An empty list from
        `get_storage_node_details` means "could not read it", which is one
        more not-yet-offline pass, not a result -- the bare ``[0]`` turned a
        transient read into `IndexError: list index out of range` and took
        down 9h22m of otherwise-passing failover.

        And the budget does not run while the control plane is unreachable.
        Five minutes of dead API server is not five minutes of a node
        refusing to shut down. Without the discount, that same run would
        still have failed: the deadline fell 45 seconds before the API
        server came back.
        """
        self.logger.info(f"Issuing graceful shutdown for node {node}.")
        budget = 300
        deadline = time.time() + budget
        hard_deadline = time.time() + self.SHUTDOWN_HARD_CEILING
        cp_seen = self._control_plane_downtime()
        last_refusal = ""
        refusal_secs = 0.0
        # Decided once, before the loop. Inside it the count would be
        # re-read every 20s against a cluster this shutdown is itself
        # shrinking, so a retry could flip the decision mid-shutdown.
        use_force = self._shutdown_needs_force()
        while True:
            refused = ""
            try:
                out, err = self.sbcli_utils.shutdown_node(
                    node_uuid=node, force=use_force)
                refused = self._shutdown_refusal(out, err)
            except Exception as e:
                self.logger.warning(f"shutdown_node raised: {e}")
            if refused:
                last_refusal = refused
                self.logger.warning(
                    f"Control plane REFUSED shutdown of {node}: {refused}")
            sleep_n_sec(20)
            node_detail = self.sbcli_utils.get_storage_node_details(node)
            if node_detail and node_detail[0].get("status") == "offline":
                self.logger.info(f"Node {node} is offline.")
                return
            if not node_detail:
                self.logger.warning(
                    f"No details returned for {node}; treating as "
                    f"not-yet-offline and retrying.")

            cp_now = self._control_plane_downtime()
            deadline += cp_now - cp_seen
            cp_seen = cp_now

            # A correct refusal is not the node failing to shut down.
            #
            # "nodes online 2 < floor 3 (n+2k)" means another node is still
            # out; "Migration task found" means one is rebuilding. In both
            # cases the control plane is protecting the cluster and the
            # answer is to wait, exactly as we already wait out an
            # unreachable control plane above. Counting that time against a
            # five-minute budget is what made run 45994302851 report a
            # healthy cluster as a dead node.
            #
            # Bounded by SHUTDOWN_HARD_CEILING so a cluster that never
            # recovers still ends the test instead of hanging.
            if refused:
                refusal_secs += 20
                deadline += 20

            # Built outside the f-strings: a replacement field cannot
            # span lines before Python 3.12, and this tree targets 3.11.
            why = last_refusal or (
                "none -- it accepted the shutdown and the node stayed up")
            refused_for = (
                f" and {refusal_secs:.0f}s of correct refusals"
                if refusal_secs else "")

            if time.time() >= hard_deadline:
                raise RuntimeError(
                    f"Node {node} did not go offline within "
                    f"{self.SHUTDOWN_HARD_CEILING // 60} minutes (hard "
                    f"ceiling). Last refusal from the control plane: {why}"
                )
            if time.time() >= deadline:
                raise RuntimeError(
                    f"Node {node} did not go offline within "
                    f"{budget // 60} minutes "
                    f"(excluding {cp_now:.0f}s of control-plane downtime"
                    f"{refused_for}). "
                    f"Last refusal from the control plane: {why}"
                )
            self.logger.info(f"Node {node} not yet offline; retrying shutdown...")

    def _k8s_disconnect_data_nic(self, node_ip: str, iface: str,
                                 duration: int = 30) -> int:
        """Drop traffic on ONE data NIC, self-restoring after *duration*.

        The multipath equivalent of _k8s_network_outage, modelled on it
        directly: same kubectl exec into the privileged hostNetwork SPDK
        pod, same host-level nsenter scheduling so the restore survives
        SPDK's 60-second abort timer killing the container.

        Scoped with -i/-o <iface> rather than a blanket DROP, because the
        point of the multipath axis is losing one path while the other
        carries the IO. A blanket rule would be a node outage wearing a
        different name.

        The restore is an iptables -D of the two specific rules, not -F: a
        flush would also clear rules a concurrent full-network outage had
        scheduled, and the two axes are deliberately combinable.

        Returns the duration, matching _k8s_network_outage's contract.
        """
        self._ensure_k8s_utils()
        flush_delay = duration + 5
        rule_in = f"INPUT -i {iface} -j DROP"
        rule_out = f"OUTPUT -o {iface} -j DROP"

        # Step 1: schedule the targeted restore ON THE HOST.
        #
        # This used to go through `nsenter --target 1` from inside the SPDK
        # pod, which does not reach the host: the pod is hostNetwork but not
        # hostPID, so PID 1 in that namespace is the container's own and the
        # timer died with the container -- precisely the case the comment
        # claimed it survived. run_on_node goes in via `oc debug node/`,
        # which chroots /host and gets real systemd.
        restore_inner = (
            f"iptables -D {rule_in} 2>/dev/null; "
            f"iptables -D {rule_out} 2>/dev/null; true"
        )
        armed = self.k8s_utils.arm_host_undo_script(
            node_ip, restore_inner, flush_delay, tag="nic")
        if not armed:
            # No host shell (Talos). Keep the in-pod timer so the NIC still
            # comes back in the common case, and say what we are exposed to.
            self.k8s_utils.exec_in_spdk_container(node_ip, (
                f"sudo nohup bash -c 'sleep {flush_delay}; {restore_inner}' "
                f"> /dev/null 2>&1 &"))
            self.logger.warning(
                f"[K8s] restore of {iface} on {node_ip} is armed in the SPDK "
                f"pod, not on the host. If this outage takes the node down "
                f"the pod goes with it and the NIC stays dropped.")
        self.logger.info(
            f"[K8s] Scheduled restore of {iface} in {flush_delay}s "
            f"on {node_ip} ({'host' if armed else 'pod fallback'})"
        )

        # Step 2: apply the DROP rules after a short delay, so kubectl
        # exec returns before the path goes away.
        drop_cmd = (
            "sudo nohup bash -c '"
            f"sleep 5 && iptables -A {rule_in} && "
            f"iptables -A {rule_out}"
            "' > /tmp/k8s_nic_outage.log 2>&1 &"
        )
        self.k8s_utils.exec_in_spdk_container(node_ip, drop_cmd)
        self.logger.info(
            f"[K8s] Data NIC {iface} disconnected on {node_ip} "
            f"(self-restoring after {duration}s)"
        )
        return duration

    def _k8s_network_outage(self, node_ip: str, duration: int) -> int:
        """Cut a K8s storage node off its peers' storage network.

        Delegates to K8sUtils.cut_storage_network, which every k8s outage
        test now shares. Two things changed when it moved there, both of
        them bugs this copy had:

        It used to blanket-DROP everything on the node. That severed the
        node's spdk-proxy from its peers -- and `simplyblock-monitoring` is
        scheduled onto a storage node, so when it landed on the node under
        test it reported three healthy peers as failed and the cluster went
        degraded, then suspended. It also severed OVN geneve and
        FoundationDB, which shows up as `FDBError: transaction timed out`
        and is a broken test environment rather than a storage outage. The
        cut is now the peers' DATA addresses only (NVMe-oF), leaving
        management -- and the monitor -- working.

        The undo used to be scheduled with `nsenter --target 1` from inside
        the SPDK pod, under a comment saying it survived the container being
        killed. It did not: the pod is hostNetwork but NOT hostPID, so PID 1
        there is the container's own and the timer died with it. It is now a
        transient systemd unit armed through `oc debug node/`, and the undo
        deletes the rules it added instead of running `iptables -F`.

        Returns the chosen duration.
        """
        self._ensure_k8s_utils()
        nodes = self.sbcli_utils.get_storage_nodes()["results"]
        peers = self.k8s_utils.peer_data_ips(nodes, node_ip)
        return self.k8s_utils.cut_storage_network(node_ip, peers, duration)

    def _k8s_reboot_node(self, node_ip: str, node: str):
        """Really reboot the worker, or say plainly that we could not.

        `oc debug node/<n> -- chroot /host` on OpenShift, `kubectl debug` on
        vanilla, `talosctl` on Talos. Where none of those work the caller gets
        a pod restart instead AND a warning, because a reboot that silently
        became a pod restart is worse than no reboot at all: the result looks
        like coverage.
        """
        self._ensure_k8s_utils()
        if self.k8s_utils.reboot_node(node_ip):
            if self.k8s_utils.wait_node_condition(node_ip, ready=False,
                                                  timeout=300):
                # Clock starts at the moment it is confirmed gone, not at the
                # moment we asked it to go: the gap between the two is the
                # reboot command propagating, during which nothing is evicted.
                self._node_down_since = getattr(self, "_node_down_since", {})
                self._node_down_since[node_ip] = time.time()
            return
        self.logger.warning(
            "[K8s] no real reboot available for %s; stopping the SPDK pod "
            "instead. This iteration does NOT cover kubelet restart, volume "
            "re-attach or CSI re-registration.", node_ip)
        self._k8s_stop_spdk_pod(node_ip, node)

    def _note_eviction_expected(self, node_ip: str, duration: int):
        """Arm the volume-attach check for this node. Always.

        Not gated on whether the outage was long enough to evict. Multi-Attach
        does not require a full eviction -- any detach/attach cycle can strand
        a VolumeAttachment, and the pod that wants that volume then waits
        forever in ContainerCreating. "No volume failed to attach" holds after
        a 30s blip as much as after a 10-minute isolation, so it is asserted
        after both.

        *duration* is kept for the log and to widen the event window: a longer
        outage means a longer stretch of events belongs to it.
        """
        self._eviction_expected = getattr(self, "_eviction_expected", set())
        self._eviction_expected.add(node_ip)
        self._attach_window_sec = max(
            getattr(self, "_attach_window_sec", 0), int(duration))
        past = duration >= self.EVICTION_THRESHOLD_SEC
        self.logger.info(
            "[K8s] %s was unreachable for %ds (%s the %ds toleration) -- "
            "checking its volumes re-attached either way",
            node_ip, duration,
            "past" if past else "inside", self.EVICTION_THRESHOLD_SEC)

    def assert_no_volume_attach_errors(self, label: str = ""):
        """Fail if a rescheduled pod could not take its volume with it.

        The failure this is hunting: an RWO volume whose old attachment is not
        released leaves the new pod in ContainerCreating behind "Multi-Attach
        error for volume", indefinitely and silently. Called after recovery,
        and only worth calling when something was actually expected to move.
        """
        expected = getattr(self, "_eviction_expected", set())
        if not expected:
            return
        self._ensure_k8s_utils()
        # Window scoped to this outage plus its recovery, so a real failure in
        # an earlier iteration cannot re-fail every iteration after it.
        window = getattr(self, "_attach_window_sec", 0) + 600
        # Pods still stuck, not raw events: a Multi-Attach that the attach
        # controller retried and cleared is routine pod churn on an RWO
        # volume, and our own utility pods produce it. Only something still
        # not Running is a failure.
        bad = self.k8s_utils.pods_stuck_on_volumes(within_sec=window)
        self._eviction_expected = set()
        self._attach_window_sec = 0
        if bad:
            raise RuntimeError(
                f"[K8s] volume attach errors after the outage on "
                f"{sorted(expected)}{(' (' + label + ')') if label else ''} -- "
                f"a volume did not re-attach, so whatever wants it is stuck:"
                f"\n    " + "\n    ".join(bad[:6]))
        self.logger.info(
            "[K8s] volumes on %s all re-attached after the outage, no "
            "Multi-Attach errors", sorted(expected))

    def _operator_shutdown_node(self, node: str):
        """Shut down a storage node via a StorageNodeOps CR.

        Creates a ``StorageNodeOps`` with ``action: shutdown`` targeting
        the StorageNode CR that corresponds to *node* (UUID).  The
        operator handles the shutdown; no direct pod kill or sbcli call.

        If the StorageNodeOps phase doesn't reach ``Succeeded`` (e.g.
        ``Completed`` or an unexpected value) but the node is actually
        offline, a warning is logged and execution continues.
        """
        self._ensure_k8s_utils()
        cr_name = self.k8s_utils.resolve_storage_node_cr_name(node)
        ops_name = f"shutdown-{_rand_seq(8)}"
        # Same gate as the sbctl path: the operator's StorageNodeOps carries
        # spec.force, and without it a shutdown on a cluster sitting on its
        # n+2k floor is refused -- the CR then sits in subPhase=Requesting
        # until its step deadline instead of reporting the refusal.
        self.k8s_utils.create_storage_node_ops(
            name=ops_name,
            storage_node_ref=cr_name,
            action="shutdown",
            force=self._shutdown_needs_force(),
        )
        self.logger.info(
            f"[K8s] operator_shutdown: created StorageNodeOps "
            f"'{ops_name}' for node {node} (CR={cr_name})"
        )
        try:
            self.k8s_utils.wait_storage_node_ops_done(ops_name, timeout=600)
        except (TimeoutError, AssertionError) as exc:
            # Phase may not be "Succeeded" — check actual node status
            self.logger.warning(
                f"[K8s] operator_shutdown: StorageNodeOps '{ops_name}' "
                f"did not reach Succeeded: {exc}"
            )
            try:
                nd = self.sbcli_utils.get_storage_node_details(node)
                status = nd[0].get("status") if nd else None
            except Exception:
                status = None
            if status == "offline":
                self.logger.warning(
                    f"[K8s] operator_shutdown: node {node} is offline "
                    f"despite unexpected ops phase — continuing"
                )
            else:
                raise
        self.logger.info(f"[K8s] operator_shutdown: node {node} is now offline")

    def _operator_restart_node(self, node: str):
        """Restart a storage node via a StorageNodeOps CR.

        Creates a ``StorageNodeOps`` with ``action: restart`` targeting
        the StorageNode CR that corresponds to *node* (UUID).

        If the StorageNodeOps phase doesn't reach ``Succeeded`` but the
        node is actually online, a warning is logged and execution
        continues.
        """
        self._ensure_k8s_utils()
        cr_name = self.k8s_utils.resolve_storage_node_cr_name(node)
        ops_name = f"restart-{_rand_seq(8)}"
        self.k8s_utils.create_storage_node_ops(
            name=ops_name,
            storage_node_ref=cr_name,
            action="restart",
        )
        self.logger.info(
            f"[K8s] operator_restart: created StorageNodeOps "
            f"'{ops_name}' for node {node} (CR={cr_name})"
        )
        try:
            self.k8s_utils.wait_storage_node_ops_done(ops_name, timeout=600)
        except (TimeoutError, AssertionError) as exc:
            self.logger.warning(
                f"[K8s] operator_restart: StorageNodeOps '{ops_name}' "
                f"did not reach Succeeded: {exc}"
            )
            try:
                nd = self.sbcli_utils.get_storage_node_details(node)
                status = nd[0].get("status") if nd else None
            except Exception:
                status = None
            if status == "online":
                self.logger.warning(
                    f"[K8s] operator_restart: node {node} is online "
                    f"despite unexpected ops phase — continuing"
                )
            else:
                raise
        self.logger.info(f"[K8s] operator_restart: node {node} is back online")

    def perform_n_plus_k_outages(self):
        """Select K nodes and trigger outages simultaneously.

        When max_fault_tolerance >= 2 the cluster can survive losing any two
        nodes including a primary+secondary pair, so outage candidates include
        ALL nodes (primary and secondary alike) and no primary/secondary
        exclusion is applied.  For FTT=1, the original logic blocks the
        secondary partner of each chosen node to avoid losing both copies of
        the same replica group.
        """
        if self.max_fault_tolerance >= 2:
            # FTT>=2: pick from ALL nodes, no exclusion needed
            all_nodes = list(self.sn_nodes_with_sec)
            candidates = all_nodes
        else:
            # FTT=1: pick from primaries only (secondary blocked)
            candidates = list(self.sn_primary_secondary_map.keys())

        # Anything stopped for the previous outage starts again here, before
        # the next one is chosen. A client left down is a volume the rest of
        # the run silently stops testing.
        self._resume_quiesced_fio()

        self.current_outage_nodes = []

        if len(candidates) < self.npcs:
            raise Exception(
                f"Need {self.npcs} outage nodes, but only "
                f"{len(candidates)} candidate nodes exist."
            )

        if self.max_fault_tolerance >= 2:
            outage_nodes = random.sample(candidates, self.npcs)
        else:
            outage_nodes = self._pick_outage_nodes(candidates, self.npcs)
        self.logger.info(f"Selected outage nodes: {outage_nodes} (FTT={self.max_fault_tolerance})")
        # Subclasses that keep a tight outage cadence turn this off: on k8s a
        # collection is ~60-80s of kubectl exec per iteration, and it sits
        # directly between recovery and the next outage.
        if self.COLLECT_PRE_OUTAGE_DIAGNOSTICS:
            self.collect_outage_diagnostics(f"pre_outage_nodes_{'_'.join(outage_nodes[:3])}")

        node_plans = []
        for i, node in enumerate(outage_nodes):
            if i == 0:
                # First outage is always graceful_shutdown
                outage_type = "graceful_shutdown"
            else:
                outage_type = random.choice(self.outage_types2)

            node_details = self.sbcli_utils.get_storage_node_details(node)
            node_ip = node_details[0]["mgmt_ip"]
            node_rpc_port = node_details[0]["rpc_port"]
            node_plans.append((node, outage_type, node_ip, node_rpc_port))

        # Trigger outages in parallel threads with a 10s delay between launches
        outage_combinations = []
        outage_errors = {}

        def _run_outage(node, outage_type, node_ip):
            node_outage_dur = 0
            try:
                self.logger.info(f"Performing {outage_type} on node {node}")
                # About to make this node unreachable on purpose: reset its SSH
                # unreachable clock so a planned outage cannot trip the 2h rule.
                self.ssh_obj.notify_outage_started([node_ip])
                # Every outage arms the attach check, including the ones
                # that never evict: a pod recreated in place still detaches
                # and re-attaches its volume, and that is enough to strand a
                # VolumeAttachment.
                self._note_eviction_expected(node_ip, 0)
                if outage_type == "container_stop":
                    self._k8s_stop_spdk_pod(node_ip, node)
                elif outage_type == "graceful_shutdown":
                    self._graceful_shutdown_node(node)
                elif outage_type in self.CLIENT_SEVERING_OUTAGES:
                    # Take the clients on this worker down first. If any of
                    # them will not stop, we do not cut: running it anyway
                    # reproduces the false failure this exists to prevent,
                    # with the difference that we would have known. The
                    # iteration still gets an outage, just a pod-level one
                    # that leaves the worker's networking alone.
                    if self._quiesce_fio_on_worker(node_ip, outage_type):
                        duration = random.choice([30, 300, 600])
                        node_outage_dur = self._k8s_network_outage(
                            node_ip, duration)
                        self._note_eviction_expected(node_ip, duration)
                    else:
                        self.logger.warning(
                            f"[quiesce] {outage_type} on {node} downgraded "
                            f"to container_stop: a client on that worker "
                            f"could not be quiesced")
                        outage_type = "container_stop"
                        self._k8s_stop_spdk_pod(node_ip, node)
                elif outage_type == "storage_node_reboot":
                    self._k8s_reboot_node(node_ip, node)
                elif outage_type == "operator_shutdown":
                    self._operator_shutdown_node(node)
                self.log_outage_event(node, outage_type, "Outage started")
            except Exception as e:
                self.logger.error(f"Outage {outage_type} on node {node} failed: {e}")
                outage_errors[node] = e
            outage_results[node] = (outage_type, node_outage_dur)

        outage_results = {}
        threads = []
        for idx, (node, outage_type, node_ip, _rpc_port) in enumerate(node_plans):
            if idx > 0:
                self.logger.info("Waiting 10s before launching next outage thread...")
                sleep_n_sec(10)
            t = threading.Thread(target=_run_outage, args=(node, outage_type, node_ip))
            t.start()
            threads.append(t)
            self.current_outage_nodes.append(node)

        for t in threads:
            t.join(timeout=600)

        if outage_errors:
            failed = ", ".join(f"{n}: {e}" for n, e in outage_errors.items())
            raise RuntimeError(f"Outage(s) failed: {failed}")

        outage_combinations = []
        for node, outage_type, node_ip, _rpc_port in node_plans:
            # outage_results carries the type that actually RAN, which is not
            # always the one planned -- a network cut is downgraded when its
            # worker's clients cannot be quiesced. Reporting the planned name
            # would put an outage in the summary that never happened.
            ran_type, node_outage_dur = outage_results.get(
                node, (outage_type, 0))
            outage_combinations.append((node, ran_type, node_outage_dur))

        self.outage_start_time = int(datetime.now().timestamp())
        return outage_combinations

    # ── Recovery ─────────────────────────────────────────────────────────────

    def restart_nodes_after_failover(self, outage_type, restart=False):
        """Restart the current_outage_node and wait for it to come back online."""
        node = self.current_outage_node
        self.logger.info(f"Waiting for {outage_type} recovery on node {node}")

        if outage_type == "graceful_shutdown":
            # NOTE: Online-before-restart check temporarily disabled for debugging.
            # # Check if node is already online before we restart — if it is,
            # # auto-restart was triggered which is unexpected for graceful_shutdown
            # try:
            #     node_details = self.sbcli_utils.get_storage_node_details(node)
            #     current_status = node_details[0].get("status") if node_details else None
            #     if current_status == "online":
            #         raise AssertionError(
            #             f"Node {node} is already online after graceful_shutdown — "
            #             f"auto-restart was triggered, which is NOT expected behavior. "
            #             f"Node should remain offline until explicitly restarted."
            #         )
            #     self.logger.info(
            #         f"Node {node} status before restart: {current_status} (expected)"
            #     )
            # except AssertionError:
            #     raise
            # except Exception as exc:
            #     self.logger.warning(
            #         f"Could not check node status before restart: {exc}"
            #     )

            max_retries = 4
            for attempt in range(max_retries):
                try:
                    # Check current status — skip restart if already in_restart
                    try:
                        nd = self.sbcli_utils.get_storage_node_details(node)
                        cur_status = nd[0].get("status") if nd else None
                    except Exception:
                        cur_status = None

                    if cur_status != "in_restart":
                        force = attempt == max_retries - 1
                        self.sbcli_utils.restart_node(node_uuid=node, force=force)
                    else:
                        self.logger.info(
                            f"Node {node} already in_restart — "
                            f"skipping restart command, waiting for recovery"
                        )

                    # Wait 2 min for SPDK pod to initialize and DNS to register
                    self.logger.info(
                        f"Restart attempt {attempt+1}: waiting 120s for "
                        f"SPDK to initialize on {node}..."
                    )
                    sleep_n_sec(120)

                    self.sbcli_utils.wait_for_storage_node_status(
                        node, "online", timeout=300
                    )
                    break
                except Exception:
                    if attempt < max_retries - 1:
                        self.logger.info(
                            f"Restart attempt {attempt+1} failed; "
                            f"retrying in 30s..."
                        )
                        sleep_n_sec(30)
                    else:
                        raise
            self.log_outage_event(node, outage_type, "Node restarted")

        elif outage_type == "container_stop":
            if restart:
                try:
                    self.sbcli_utils.wait_for_storage_node_status(node, "online", timeout=60)
                    self.log_outage_event(node, outage_type, "Node restarted", outage_time=2)
                except Exception:
                    # Node didn't come back automatically — force restart
                    max_retries = 4
                    for attempt in range(max_retries):
                        try:
                            try:
                                nd = self.sbcli_utils.get_storage_node_details(node)
                                cur_status = nd[0].get("status") if nd else None
                            except Exception:
                                cur_status = None

                            if cur_status != "in_restart":
                                force = attempt == max_retries - 1
                                self.sbcli_utils.restart_node(
                                    node_uuid=node, force=force
                                )
                            else:
                                self.logger.info(
                                    f"Node {node} already in_restart — "
                                    f"skipping restart command, waiting "
                                    f"for recovery"
                                )

                            self.logger.info(
                                f"Restart attempt {attempt+1}: waiting "
                                f"120s for SPDK to initialize on {node}..."
                            )
                            sleep_n_sec(120)

                            self.sbcli_utils.wait_for_storage_node_status(
                                node, "online", timeout=300
                            )
                            break
                        except Exception:
                            if attempt < max_retries - 1:
                                self.logger.info(
                                    f"Restart attempt {attempt+1} failed; "
                                    f"retrying in 30s..."
                                )
                                sleep_n_sec(30)
                            else:
                                raise
                    self.log_outage_event(node, outage_type, "Node restarted")
            else:
                self.sbcli_utils.wait_for_storage_node_status(node, "online", timeout=300)
                self.log_outage_event(node, outage_type, "Node restarted", outage_time=2)

        elif "interface_full_network_interrupt" in outage_type:
            # Self-restoring: iptables auto-flushes after the chosen duration.
            # Just wait for the node to come back online.
            self.logger.info(
                f"Network outage on {node} is self-restoring — "
                f"waiting for node to come online..."
            )
            self.sbcli_utils.wait_for_storage_node_status(node, "online", timeout=900)
            self.log_outage_event(
                node, outage_type, "Node recovered (network restored)"
            )

        elif outage_type == "operator_shutdown":
            # Recovery via StorageNodeOps restart CR
            self._operator_restart_node(node)
            self.sbcli_utils.wait_for_storage_node_status(node, "online", timeout=300)
            self.log_outage_event(node, outage_type, "Node restarted (operator)")

        elif outage_type == "storage_node_reboot":
            # Nothing to issue: the machine is coming back on its own. What
            # has to be waited out is the whole stack behind it -- kubelet,
            # then the CSI plugin re-registering, then SPDK -- which is the
            # part a pod restart never exercised.
            self._ensure_k8s_utils()
            # Only the node UUID is in scope here; resolve its IP the same way
            # the outage path did.
            _nd = self.sbcli_utils.get_storage_node_details(node)
            _ip = (_nd[0].get("mgmt_ip") if _nd else None)
            if _ip:
                try:
                    self.k8s_utils.wait_node_condition(_ip, ready=True,
                                                       timeout=900)
                    # How long it was actually gone decides whether the
                    # scheduler had time to move anything, and so whether the
                    # Multi-Attach check has something to look for.
                    _down_at = getattr(self, "_node_down_since", {}).pop(
                        _ip, None)
                    if _down_at is not None:
                        _down = time.time() - _down_at
                        self.logger.info(
                            "[K8s] %s was NotReady for %.0fs across the reboot",
                            _ip, _down)
                        self._note_eviction_expected(_ip, int(_down))
                finally:
                    # reboot_node cordoned this node before draining it, and a
                    # cordon left behind is silent and cumulative: the node
                    # accepts no new pods for the rest of the run, so later
                    # iterations schedule onto a shrinking cluster and fail for
                    # reasons unrelated to any outage. Always, even if the wait
                    # above failed.
                    self.k8s_utils.cordon_node(_ip, cordon=False)
            self.sbcli_utils.wait_for_storage_node_status(
                node, "online", timeout=600)
            self.log_outage_event(node, outage_type, "Node back after reboot")

        # If this outage was long enough to evict, the pods have had the whole
        # recovery to be rescheduled by now -- so this is the point to ask
        # whether they took their volumes with them. No-ops unless something
        # was actually expected to move.
        self.assert_no_volume_attach_errors(label=outage_type)

        # Health check deferred to after all outage nodes are online
        self.outage_end_time = int(datetime.now().timestamp())

    # ── IO Stats Validation ──────────────────────────────────────────────────

    def validate_iostats_continuously(self):
        """Background thread: validate IO stats every 300s."""
        while True:
            try:
                start_ts = datetime.now().timestamp()
                end_ts = start_ts + 300
                self.common_utils.validate_io_stats(
                    cluster_id=self.cluster_id,
                    start_timestamp=start_ts,
                    end_timestamp=end_ts,
                    time_duration=None,
                    warn_only=True,
                )
                sleep_n_sec(300)
            except Exception as e:
                self.logger.error(f"IO stats validation error: {e}")
                break

    # ── Deferred operation retry ─────────────────────────────────────────────

    def validate_pending_deletions(self, timeout=600, interval=30):
        """Retry deferred deletions after recovery, respecting dependency order.

        Order: clones → snapshots → PVCs.
        Clones must be deleted before their parent snapshots, and snapshots
        before their parent PVCs.
        """
        self._ensure_k8s_utils()
        pending = self.pending_deletions
        if not any(pending[k] for k in pending):
            self.logger.info("[deferred] No pending deletions")
            return

        self.logger.info(
            f"[deferred] Retrying deletions: "
            f"{len(pending['clones'])} clones, "
            f"{len(pending['snapshots'])} snapshots, "
            f"{len(pending['pvcs'])} PVCs"
        )
        start = time.time()

        while time.time() - start < timeout:
            # Phase 1: clones first
            for clone_name in list(pending["clones"]):
                try:
                    resource = self.k8s_utils.get_resource_json("pvc", clone_name)
                    if not resource:
                        self.logger.info(f"[deferred] Clone {clone_name} already gone")
                        del pending["clones"][clone_name]
                        continue
                    self.k8s_utils.delete_pvc(clone_name)
                    self.logger.info(f"[deferred] Re-issued delete for clone {clone_name}")
                    del pending["clones"][clone_name]
                except Exception as exc:
                    self.logger.warning(
                        f"[deferred] Clone delete retry failed for {clone_name}: {exc}"
                    )

            # Phase 2: snapshots (only after all clones gone)
            if not pending["clones"]:
                for snap_name in list(pending["snapshots"]):
                    try:
                        resource = self.k8s_utils.get_resource_json(
                            "volumesnapshot", snap_name
                        )
                        if not resource:
                            self.logger.info(
                                f"[deferred] Snapshot {snap_name} already gone"
                            )
                            del pending["snapshots"][snap_name]
                            continue
                        self.k8s_utils.delete_volume_snapshot(snap_name)
                        self.logger.info(
                            f"[deferred] Re-issued delete for snapshot {snap_name}"
                        )
                        del pending["snapshots"][snap_name]
                    except Exception as exc:
                        self.logger.warning(
                            f"[deferred] Snapshot delete retry failed for {snap_name}: {exc}"
                        )
            else:
                self.logger.info(
                    f"[deferred] Skipping snapshot retry — "
                    f"{len(pending['clones'])} clone(s) still pending"
                )

            # Phase 3: PVCs (only after snapshots gone)
            if not pending["clones"] and not pending["snapshots"]:
                for pvc_name in list(pending["pvcs"]):
                    try:
                        resource = self.k8s_utils.get_resource_json("pvc", pvc_name)
                        if not resource:
                            self.logger.info(
                                f"[deferred] PVC {pvc_name} already gone"
                            )
                            del pending["pvcs"][pvc_name]
                            continue
                        self.k8s_utils.delete_pvc(pvc_name)
                        self.logger.info(
                            f"[deferred] Re-issued delete for PVC {pvc_name}"
                        )
                        del pending["pvcs"][pvc_name]
                    except Exception as exc:
                        self.logger.warning(
                            f"[deferred] PVC delete retry failed for {pvc_name}: {exc}"
                        )

            if not any(pending[k] for k in pending):
                self.logger.info("[deferred] All pending deletions completed")
                return

            sleep_n_sec(interval)

        remaining = {k: list(v.keys()) for k, v in pending.items() if v}
        self.logger.warning(
            f"[deferred] Deletions did not fully converge within {timeout}s. "
            f"Remaining: {remaining}"
        )

    def retry_failed_nvme_connects(self, timeout=600, interval=30):
        """Retry deferred NVMe connects after recovery (client mode only).

        For each deferred resource, retries the connect and completes the
        mount + FIO setup that was skipped during the outage.
        """
        if not self.failed_nvme_connects:
            self.logger.info("[retry_nvme] No deferred NVMe connects pending")
            return
        if not self.use_client_fio:
            self.logger.warning(
                "[retry_nvme] Not in client FIO mode — clearing deferred connects"
            )
            self.failed_nvme_connects.clear()
            return

        self.logger.info(
            f"[retry_nvme] Retrying {len(self.failed_nvme_connects)} "
            f"deferred NVMe connects"
        )
        start = time.time()

        while time.time() - start < timeout:
            for name in list(self.failed_nvme_connects):
                info = self.failed_nvme_connects[name]
                lvol_name = info["lvol_name"]
                client = info["client"]

                try:
                    device, failed_cmds = self._connect_lvol_on_client(lvol_name, client)
                    if failed_cmds:
                        self.record_failed_secondary_connects(name, client, failed_cmds)
                except Exception as exc:
                    self.logger.warning(
                        f"[retry_nvme] Connect still failing for {name}: {exc}"
                    )
                    continue

                # Connect succeeded — complete the setup
                try:
                    snap_name = info.get("snap_name")
                    lvol_id = info.get("lvol_id")

                    if snap_name:
                        # Clone: regenerate UUID before mounting
                        self.ssh_obj.clone_mount_gen_uuid(client, device)
                    else:
                        # Direct PVC: format the disk
                        fs_type = info.get("fs_type", "ext4")
                        self.ssh_obj.format_disk(
                            node=client, device=device, fs_type=fs_type
                        )

                    mount_point = f"{self.mount_path}/{name}"
                    self.ssh_obj.mount_path(
                        node=client, device=device, mount_path=mount_point
                    )
                    sleep_n_sec(5)

                    log_file = f"{self.log_path}/{name}.log"
                    self.ssh_obj.delete_files(client, [f"{mount_point}/*fio*"])

                    # Warmup for direct PVCs
                    bs = f"{2 ** random.randint(2, 7)}K"
                    if not snap_name:
                        try:
                            self._run_fio_warmup_ssh(name, client, mount_point, bs)
                        except Exception as exc:
                            self.logger.warning(
                                f"[retry_nvme] FIO warmup failed for {name}: {exc}"
                            )

                    self._start_client_fio(name, client, mount_point, log_file,
                                           bs=bs)

                    # Update tracking dicts
                    if snap_name:
                        self.clone_details[name].update({
                            "device": device,
                            "mount_path": mount_point,
                            "log_file": log_file,
                        })
                        self.clone_mount_details[lvol_name] = {
                            "ID": lvol_id,
                            "snapshot": snap_name,
                            "Mount": mount_point,
                            "Device": device,
                            "Log": log_file,
                            "Client": client,
                            "clone_pvc": name,
                        }
                    else:
                        self.pvc_details[name].update({
                            "device": device,
                            "mount_path": mount_point,
                            "log_file": log_file,
                        })
                        self.lvol_mount_details[lvol_name] = {
                            "ID": lvol_id,
                            "Command": None,
                            "Mount": mount_point,
                            "Device": device,
                            "FS": info.get("fs_type", "ext4"),
                            "Log": log_file,
                            "Client": client,
                        }

                    self.logger.info(
                        f"[retry_nvme] {name} connected on {client} at {device}"
                    )
                except Exception as exc:
                    self.logger.warning(
                        f"[retry_nvme] Post-connect setup failed for {name}: {exc}"
                    )
                    continue

                del self.failed_nvme_connects[name]

            if not self.failed_nvme_connects:
                self.logger.info("[retry_nvme] All deferred NVMe connects completed")
                return

            sleep_n_sec(interval)

        remaining = list(self.failed_nvme_connects.keys())
        self.logger.error(
            f"[retry_nvme] Deferred NVMe connects did not converge within "
            f"{timeout}s. Remaining: {remaining}"
        )
        self.failed_nvme_connects.clear()
        raise AssertionError(
            f"NVMe connects did not recover after {timeout}s: {remaining}"
        )

    # ── Wait for FIO completion ─────────────────────────────────────────────

    def wait_for_fio_complete(self, timeout: int | None = None) -> set[str]:
        """Wait for all active FIO workloads to finish naturally.

        Client mode: poll fio processes on client hosts until none remain.
        K8s mode: wait for all FIO K8s Jobs to reach completion.

        Args:
            timeout: Max seconds to wait. Defaults to FIO_RUNTIME + 300.

        Returns:
            Set of job names that failed or were stuck (empty on full success).
        """
        if timeout is None:
            timeout = self.FIO_RUNTIME + 4000

        if self.use_client_fio:
            self.logger.info(
                f"[wait_fio] Waiting for FIO to complete on client hosts "
                f"(timeout={timeout}s) ..."
            )
            # Join FIO launch threads first
            for t in self.fio_threads:
                t.join(timeout=10)
            self.fio_threads = []

            self.common_utils.manage_fio_threads(
                self.fio_node, [], timeout=timeout
            )
            self.logger.info("[wait_fio] All client FIO processes finished.")
            return set()
        else:
            self._ensure_k8s_utils()
            # Collect all job names to wait for
            all_jobs = []
            for pvc_info in self.pvc_details.values():
                job_name = pvc_info.get("job_name")
                if job_name:
                    all_jobs.append(job_name)
            for clone_info in self.clone_details.values():
                job_name = clone_info.get("job_name")
                if job_name:
                    all_jobs.append(job_name)

            self.logger.info(
                f"[wait_fio] Waiting for {len(all_jobs)} FIO K8s Jobs to "
                f"complete (shared deadline={timeout}s) ..."
            )

            # Use a single shared deadline so stuck jobs don't multiply the wait
            deadline = time.time() + timeout
            still_running = set(all_jobs)
            # Track how long each job's pod has been stuck in init
            # (key=job_name, value=first_seen_timestamp)
            stuck_init_since: dict[str, float] = {}
            # Max time a pod can stay in PodInitializing before we
            # give up on it (volume mount failure, image pull, etc.)
            POD_INIT_TIMEOUT = 600  # 10 minutes
            failed_jobs: set[str] = set()

            while still_running and time.time() < deadline:
                for job_name in list(still_running):
                    try:
                        status = self.k8s_utils.wait_job_complete(
                            job_name, timeout=15
                        )
                        if status in ("succeeded", "failed"):
                            self.logger.info(
                                f"[wait_fio] Job {job_name}: {status}"
                            )
                            still_running.discard(job_name)
                            stuck_init_since.pop(job_name, None)
                            if status == "failed":
                                failed_jobs.add(job_name)
                            continue
                    except Exception:
                        pass

                    # Job still pending — check if pod is stuck in init
                    try:
                        pod_name = self.k8s_utils.get_job_pod_name(job_name)
                        if not pod_name:
                            continue
                        pod_detail = self.k8s_utils.get_pod_status_detail(
                            pod_name
                        )
                        reason = pod_detail.get("reason", "")
                        phase = pod_detail.get("phase", "")
                        if reason in (
                            "PodInitializing",
                            "ContainerCreating",
                            "ErrImagePull",
                            "ImagePullBackOff",
                            "CrashLoopBackOff",
                        ) or phase == "Pending":
                            now = time.time()
                            if job_name not in stuck_init_since:
                                stuck_init_since[job_name] = now
                                self.logger.warning(
                                    f"[wait_fio] Job {job_name} pod "
                                    f"{pod_name} stuck: "
                                    f"phase={phase} reason={reason} "
                                    f"msg={pod_detail.get('message', '')}"
                                )
                            elapsed = now - stuck_init_since[job_name]
                            if elapsed > POD_INIT_TIMEOUT:
                                self.logger.error(
                                    f"[wait_fio] Job {job_name} pod "
                                    f"{pod_name} stuck in {reason or phase}"
                                    f" for {int(elapsed)}s — marking "
                                    f"as failed (likely volume mount "
                                    f"or image pull failure)"
                                )
                                # Capture kubectl describe pod for
                                # debugging why the pod is stuck
                                try:
                                    ns = self.namespace
                                    desc_out, _ = self.k8s_utils._exec_kubectl(
                                        f"kubectl describe pod {pod_name}"
                                        f" -n {ns}",
                                        timeout=30,
                                    )
                                    if desc_out:
                                        desc_dir = os.path.join(
                                            self.docker_logs_path,
                                            "stuck_pod_describes",
                                        )
                                        os.makedirs(desc_dir, exist_ok=True)
                                        desc_file = os.path.join(
                                            desc_dir,
                                            f"{pod_name}_describe.txt",
                                        )
                                        with open(desc_file, "w") as f:
                                            f.write(desc_out)
                                        self.logger.info(
                                            f"[wait_fio] Saved describe"
                                            f" for stuck pod {pod_name}"
                                            f" → {desc_file}"
                                        )
                                except Exception as e:
                                    self.logger.warning(
                                        f"[wait_fio] Failed to describe"
                                        f" stuck pod {pod_name}: {e}"
                                    )
                                still_running.discard(job_name)
                                stuck_init_since.pop(job_name, None)
                                failed_jobs.add(job_name)
                        else:
                            # Pod is running or in a transient state —
                            # clear any stale init tracking
                            stuck_init_since.pop(job_name, None)
                    except Exception:
                        pass
                if still_running:
                    remaining = int(deadline - time.time())
                    self.logger.info(
                        f"[wait_fio] {len(still_running)} jobs still running, "
                        f"{remaining}s remaining: "
                        f"{sorted(still_running)}"
                    )

            if still_running:
                self.logger.warning(
                    f"[wait_fio] {len(still_running)} jobs did not complete "
                    f"within {timeout}s: {sorted(still_running)}"
                )
                # Capture kubectl describe for timed-out pods
                for job_name in still_running:
                    try:
                        pod_name = self.k8s_utils.get_job_pod_name(job_name)
                        if not pod_name:
                            continue
                        ns = self.namespace
                        desc_out, _ = self.k8s_utils._exec_kubectl(
                            f"kubectl describe pod {pod_name} -n {ns}",
                            timeout=30,
                        )
                        if desc_out:
                            desc_dir = os.path.join(
                                self.docker_logs_path,
                                "stuck_pod_describes",
                            )
                            os.makedirs(desc_dir, exist_ok=True)
                            desc_file = os.path.join(
                                desc_dir,
                                f"{pod_name}_describe.txt",
                            )
                            with open(desc_file, "w") as f:
                                f.write(desc_out)
                            self.logger.info(
                                f"[wait_fio] Saved describe for "
                                f"timed-out pod {pod_name} → {desc_file}"
                            )
                    except Exception as e:
                        self.logger.warning(
                            f"[wait_fio] Failed to describe "
                            f"timed-out pod for {job_name}: {e}"
                        )
                failed_jobs.update(still_running)
            if failed_jobs:
                self.logger.error(
                    f"[wait_fio] {len(failed_jobs)} jobs failed or stuck: "
                    f"{sorted(failed_jobs)}"
                )
            self.logger.info("[wait_fio] All K8s FIO Jobs finished.")
            return failed_jobs

    # ── FIO Validation ───────────────────────────────────────────────────────

    def _save_fio_pod_logs(self, job_name: str, resource_name: str,
                           pvc_name: str | None = None):
        """Save FIO pod logs and performance data to local log directory."""
        try:
            pod_name = self.k8s_utils.get_job_pod_name(job_name)
            if not pod_name:
                return
            # Save kubectl logs (stdout/stderr)
            logs = self.k8s_utils.get_pod_logs(pod_name, tail=2000)
            if logs:
                log_file = os.path.join(self.log_path, f"{resource_name}_fio.log")
                with open(log_file, "w") as f:
                    f.write(logs)
                self.logger.info(f"Saved FIO logs for {resource_name} to {log_file}")

            # Copy FIO performance logs from /spdkvol/ inside the pod
            self._copy_fio_perf_logs(pod_name, resource_name, pvc_name=pvc_name)
        except Exception as exc:
            self.logger.warning(f"Could not save FIO logs for {resource_name}: {exc}")

    # ── FIO perf-log helpers ──────────────────────────────────────────────

    def _list_fio_perf_files(self, pod_name: str, ns: str,
                              container: str | None = None) -> list[str]:
        """List FIO-generated perf files in /spdkvol/ of a *running* pod.

        Returns a list of absolute paths inside the container, or ``[]`` if
        the pod is not running or the command fails.
        """
        container_flag = f"-c {container} " if container else ""
        try:
            file_list, _ = self.k8s_utils._exec_kubectl(
                f"kubectl exec {container_flag}{pod_name} -n {ns} -- "
                f"find /spdkvol/ -maxdepth 1 "
                f"\\( -name '*fio*.log' -o -name '*-iolog.log' -o -name '*_lat.*' "
                f"-o -name '*_bw.*' -o -name '*_iops.*' -o -name '*_clat.*' "
                f"-o -name '*_slat.*' \\) "
                f"2>/dev/null || true",
                supress_logs=True,
            )
            return [f.strip() for f in file_list.strip().splitlines() if f.strip()]
        except Exception:
            return []

    def _create_copier_pod(self, copier_name: str, pvc_name: str,
                            node_name: str, ns: str):
        """Create a lightweight busybox pod on *node_name* mounting *pvc_name*.

        Used as a fallback to copy FIO perf files from the PVC volume after
        the original FIO pod has completed (``kubectl exec`` no longer works).
        """
        yaml_spec = (
            f"apiVersion: v1\n"
            f"kind: Pod\n"
            f"metadata:\n"
            f"  name: {copier_name}\n"
            f"  namespace: {ns}\n"
            f"  labels:\n"
            f"    app: fio-copier\n"
            f"spec:\n"
            f"  nodeName: {node_name}\n"
            f"  tolerations:\n"
            f"  - operator: Exists\n"
            f"  containers:\n"
            f"  - name: copier\n"
            f"    image: busybox:1.37\n"
            f"    imagePullPolicy: IfNotPresent\n"
            f"    command: ['sleep', '300']\n"
            f"    volumeMounts:\n"
            f"    - mountPath: /spdkvol\n"
            f"      name: vol\n"
            f"  volumes:\n"
            f"  - name: vol\n"
            f"    persistentVolumeClaim:\n"
            f"      claimName: {pvc_name}\n"
            f"  restartPolicy: Never\n"
        )
        self.k8s_utils._exec_kubectl(
            f"cat <<'COPIER_EOF' | kubectl apply -f -\n{yaml_spec}COPIER_EOF",
        )
        self.k8s_utils._exec_kubectl(
            f"kubectl wait pod/{copier_name} -n {ns} "
            f"--for=condition=Ready --timeout=120s",
        )

    def _copy_fio_perf_logs(self, pod_name: str, resource_name: str,
                             pvc_name: str | None = None):
        """Copy FIO perf log files (lat, bw, iops, iolog) from /spdkvol/ in
        the pod to the local ClientLogs directory.

        FIO writes files like ``{name}-fio_bw.1.log``, ``{name}-iolog.log``
        inside the PVC mount.  This method first tries ``kubectl exec`` on the
        original FIO pod.  If that fails (pod Completed), it creates a
        temporary copier pod that mounts the same PVC and copies from there.
        """
        ns = self.k8s_utils.namespace
        perf_dir = os.path.join(self.log_path, f"{resource_name}_perf")
        copier_name = None
        copy_from_pod = pod_name
        container = None

        try:
            # 1. Try direct exec on the FIO pod (works if still running)
            files = self._list_fio_perf_files(pod_name, ns)

            # 2. Fallback: create a copier pod mounting the same PVC
            if not files and pvc_name:
                node_name = self.k8s_utils.get_pod_node_name(pod_name)
                if node_name:
                    copier_name = f"fio-cp-{_rand_seq(8)}"
                    self.logger.info(
                        f"[perf_copy] FIO pod {pod_name} not running; "
                        f"creating copier pod {copier_name} on {node_name} "
                        f"for PVC {pvc_name}"
                    )
                    try:
                        self._create_copier_pod(copier_name, pvc_name,
                                                node_name, ns)
                        files = self._list_fio_perf_files(
                            copier_name, ns, container="copier"
                        )
                        copy_from_pod = copier_name
                        container = "copier"
                    except Exception as exc:
                        self.logger.warning(
                            f"[perf_copy] Copier pod failed for "
                            f"{resource_name}: {exc}"
                        )
                        files = []

            if not files:
                self.logger.info(
                    f"No FIO perf logs found for {resource_name} "
                    f"(pod={pod_name})"
                )
                return

            os.makedirs(perf_dir, exist_ok=True)
            container_flag = f" -c {container}" if container else ""
            for src_path in files:
                fname = os.path.basename(src_path)
                dest = os.path.join(perf_dir, fname)
                self.k8s_utils._exec_kubectl(
                    f"kubectl cp "
                    f"{ns}/{copy_from_pod}:{src_path} {dest}"
                    f"{container_flag} "
                    f"2>/dev/null || true",
                    supress_logs=True,
                )
            self.logger.info(
                f"Copied {len(files)} FIO perf log(s) for {resource_name} "
                f"to {perf_dir}"
            )
        except Exception as exc:
            self.logger.warning(
                f"Could not copy FIO perf logs for {resource_name} "
                f"from pod {pod_name}: {exc}"
            )
        finally:
            # Clean up copier pod if we created one
            if copier_name:
                try:
                    self.k8s_utils._exec_kubectl(
                        f"kubectl delete pod {copier_name} -n {ns} "
                        f"--force --grace-period=0 2>/dev/null || true",
                        supress_logs=True,
                    )
                except Exception:
                    pass

    def _save_all_fio_logs(self):
        """Save FIO pod logs and perf files for ALL PVCs and clones,
        regardless of success or failure."""
        self._ensure_k8s_utils()
        if self.use_client_fio:
            return
        for pvc_name, pvc_info in self.pvc_details.items():
            job_name = pvc_info.get("job_name")
            if job_name:
                self._save_fio_pod_logs(job_name, pvc_name, pvc_name=pvc_name)
        for clone_name, clone_info in self.clone_details.items():
            job_name = clone_info.get("job_name")
            if job_name:
                # Clones are PVCs themselves — pass clone_name as pvc_name
                self._save_fio_pod_logs(job_name, clone_name, pvc_name=clone_name)
        self.logger.info(
            f"[save_fio] Saved FIO logs for {len(self.pvc_details)} PVCs "
            f"and {len(self.clone_details)} clones"
        )
        # Bulk cleanup any leftover copier pods (belt-and-suspenders)
        try:
            self.k8s_utils._exec_kubectl(
                f"kubectl delete pods -l app=fio-copier "
                f"-n {self.k8s_utils.namespace} "
                f"--force --grace-period=0 2>/dev/null || true",
                supress_logs=True,
            )
        except Exception:
            pass

    def _save_fio_mapping_summary(self):
        """Save a JSON summary file mapping every PVC/clone to its lvol,
        storage worker, FIO job, FIO K8s node, snapshot lineage, etc."""
        self._ensure_k8s_utils()

        entries = self.k8s_utils.log_fio_pvc_mapping(
            self.pvc_details, self.clone_details,
            snapshot_details=self.snapshot_details,
        )
        if not entries:
            return

        summary_path = os.path.join(self.docker_logs_path, "fio_mapping_summary.json")
        try:
            with open(summary_path, "w") as f:
                json.dump(entries, f, indent=2, default=str)
            self.logger.info(f"[save_fio] Wrote FIO mapping summary to {summary_path}")
        except Exception as exc:
            self.logger.warning(f"[save_fio] Could not write mapping summary: {exc}")

    def validate_fio_jobs(self):
        """Validate all active FIO workloads.

        Client mode: validate fio logs on clients via SSH.
        K8s mode: validate K8s Job status + pod logs.

        Always saves ALL FIO logs (pod stdout, perf files) for every
        PVC/clone first, then validates.
        """
        self._ensure_k8s_utils()

        # A checkpoint must never validate a job we stopped ourselves: it
        # would read our own SIGTERM as a failure. Resume first, then judge.
        self._resume_quiesced_fio()

        # Save all FIO logs and mapping summary before validation
        self._save_all_fio_logs()
        self._save_fio_mapping_summary()

        if self.use_client_fio:
            for pvc_info in self.pvc_details.values():
                self.common_utils.validate_fio_test(
                    pvc_info["client"], log_file=pvc_info["log_file"]
                )
            for clone_info in self.clone_details.values():
                self.common_utils.validate_fio_test(
                    clone_info["client"], log_file=clone_info["log_file"]
                )
        else:
            fio_timeout = self.FIO_RUNTIME + 300  # extra buffer over FIO runtime

            # Validate EVERY volume before failing, and report them all.
            # Previously the first RuntimeError aborted the loop, so a run
            # was blamed on a single job while the rest went unchecked. In
            # run k8s_native_failover_ha-20260904-151143 that hid the real
            # shape of the failure: 22 of ~28 FIO pods had I/O errors (689
            # write, 2 read), all inside one outage window, but only the
            # first was reported -- which made a cluster-wide data-path
            # problem look like one bad volume.
            failures = []
            for label, details in (("pvc", self.pvc_details),
                                   ("clone", self.clone_details)):
                for name, info in details.items():
                    job = info.get("job_name")
                    if not job:
                        continue
                    try:
                        self.k8s_utils.validate_fio_job(job, timeout=fio_timeout)
                    except Exception as exc:
                        failures.append((label, name, job, exc))
                        self.logger.error(
                            f"[validate_fio] {label} {name!r} (job {job}): {exc}")

            # Errors found in a log we terminated ourselves are reported
            # here and nowhere else. The Job they came from was replaced on
            # resume, so validate_fio_job can no longer see it -- dropping
            # them would mean a volume that failed before an outage passed
            # the run because we happened to stop its client first.
            quiesce_hits = list(self._quiesce_state()["findings"])
            self._quiesce_state()["findings"] = []

            if failures or quiesce_hits:
                total = len(self.pvc_details) + len(self.clone_details)
                lines = [
                    f"  {label} {name} (job {job}): {exc}"
                    for label, name, job, exc in failures
                ]
                lines += [f"  [quiesced client] {h}" for h in quiesce_hits]
                raise AssertionError(
                    f"FIO validation failed on {len(failures)} of {total} "
                    f"volume(s)"
                    + (f", plus {len(quiesce_hits)} error(s) in client(s) "
                       f"stopped for an outage" if quiesce_hits else "")
                    + ":" + chr(10) + chr(10).join(lines))
            self.logger.info(
                f"[validate_fio] all "
                f"{len(self.pvc_details) + len(self.clone_details)} "
                f"volume(s) validated clean")

    # ── Cleanup ──────────────────────────────────────────────────────────────

    def _cleanup_all_k8s_resources(self):
        """Best-effort cleanup of all test K8s resources."""
        if not self.k8s_utils:
            return

        self.logger.info("[cleanup] Deleting all test K8s resources...")

        # Before anything else, and whatever else fails below: a cordon left
        # behind makes the NEXT run's bring-up fail, with a message about
        # stripe width rather than about a cordon.
        try:
            self.k8s_utils.uncordon_all_workers()
        except Exception as exc:                          # noqa: BLE001
            self.logger.warning(
                f"[cleanup] could not uncordon: {str(exc)[:140]}")

        if self.use_client_fio:
            # ── Client cleanup: stop fio, unmount, disconnect NVMe ──
            for clone_name, clone_info in list(self.clone_details.items()):
                try:
                    client = clone_info["client"]
                    self._kill_fio_on_client(clone_name, client)
                    self.ssh_obj.unmount_path(client, clone_info["mount_path"])
                    self.ssh_obj.remove_dir(client, dir_path=clone_info["mount_path"])
                    self._disconnect_lvol_on_client(clone_info["lvol_name"], client)
                except Exception:
                    pass

            for pvc_name, pvc_info in list(self.pvc_details.items()):
                try:
                    client = pvc_info["client"]
                    self._kill_fio_on_client(pvc_name, client)
                    self.ssh_obj.unmount_path(client, pvc_info["mount_path"])
                    self.ssh_obj.remove_dir(client, dir_path=pvc_info["mount_path"])
                    self._disconnect_lvol_on_client(pvc_info["lvol_name"], client)
                except Exception:
                    pass
        else:
            # ── K8s Job cleanup ──
            for clone_name, clone_info in list(self.clone_details.items()):
                try:
                    self.k8s_utils.delete_job(clone_info["job_name"])
                    self.k8s_utils.delete_configmap(clone_info["configmap_name"])
                except Exception:
                    pass

            for pvc_name, pvc_info in list(self.pvc_details.items()):
                try:
                    self.k8s_utils.delete_job(pvc_info["job_name"])
                    self.k8s_utils.delete_configmap(pvc_info["configmap_name"])
                except Exception:
                    pass

        # Delete clone PVCs
        for clone_name in list(self.clone_details.keys()):
            try:
                self.k8s_utils.delete_pvc(clone_name)
            except Exception:
                pass

        # Delete VolumeSnapshots
        for snap_name in list(self.snapshot_details.keys()):
            try:
                self.k8s_utils.delete_volume_snapshot(snap_name)
            except Exception:
                pass

        # Delete PVCs
        for pvc_name in list(self.pvc_details.keys()):
            try:
                self.k8s_utils.delete_pvc(pvc_name)
            except Exception:
                pass

        # Delete StorageClass and VolumeSnapshotClass
        try:
            self.k8s_utils.delete_storage_class(self.STORAGE_CLASS_NAME)
        except Exception:
            pass
        try:
            self.k8s_utils.delete_volume_snapshot_class(self.SNAPSHOT_CLASS_NAME)
        except Exception:
            pass

        self.logger.info("[cleanup] Done.")

    # ── Main run loop ────────────────────────────────────────────────────────

    def run(self):
        self._ensure_k8s_utils()
        self._initialize_outage_log()
        self.start_nvme_iostat_monitor()
        self.logger.info("=== Starting K8sNativeFailoverTest ===")

        # Read cluster config
        cluster_details = self.sbcli_utils.get_cluster_details()
        self.max_fault_tolerance = cluster_details.get("max_fault_tolerance", 1)
        self.logger.info(f"Cluster max_fault_tolerance: {self.max_fault_tolerance}")
        if self.npcs == 1:
            self.npcs = self.max_fault_tolerance
        if self.npcs > self.max_fault_tolerance:
            self.logger.warning(
                f"npcs={self.npcs} exceeds max_fault_tolerance="
                f"{self.max_fault_tolerance} — cluster may not survive "
                f"all simultaneous outages!"
            )
        if self.max_fault_tolerance >= 2:
            self.logger.info(
                f"FTT={self.max_fault_tolerance} — outage candidates include "
                f"ALL nodes (primary+secondary pairs allowed)"
            )
        self.logger.info(f"Running with npcs={self.npcs} simultaneous outages")
        self._drop_outage_types_needing_force()

        # Clean slate: delete stale resources from previous runs, then
        # recreate so parameters are always up-to-date.
        # Order matters: clones → snapshots → lvols → pool
        # (SPDK refuses to delete a snapshot that still has clones,
        #  and pool can't be deleted while lvols reference it).
        try:
            self.sbcli_utils.delete_all_clones()
        except Exception:
            pass
        try:
            self.sbcli_utils.delete_all_snapshots()
        except Exception:
            pass
        try:
            self.sbcli_utils.delete_all_lvols()
        except Exception:
            pass
        try:
            self.sbcli_utils.delete_storage_pool(self.pool_name)
        except Exception:
            pass
        pool_test = self.sbcli_utils.add_storage_pool(pool_name=self.pool_name)
        self.pool_name = self.pool_name if pool_test == self.pool_name else pool_test

        cluster_id = self.cluster_id or ""
        self.k8s_utils.create_storage_class(
            name=self.STORAGE_CLASS_NAME,
            cluster_id=cluster_id,
            pool_name=self.pool_name,
            ndcs=self.ndcs,
            npcs=self.npcs,
        )
        self.k8s_utils.create_storage_class(
            name=self.XFS_STORAGE_CLASS_NAME,
            cluster_id=cluster_id,
            pool_name=self.pool_name,
            ndcs=self.ndcs,
            npcs=self.npcs,
            fs_type="xfs",
        )
        if self.tls_enabled:
            self.logger.info("TLS enabled — ensuring encryption pool exists")
            self.sbcli_utils.ensure_pool_exists(
                self.CRYPTO_POOL_NAME,
                cluster_id=self.cluster_id,
                encryption=True,
            )
            self.logger.info("TLS enabled — creating crypto StorageClass with encryption=True")
            self.k8s_utils.create_storage_class(
                name=self.CRYPTO_STORAGE_CLASS_NAME,
                cluster_id=cluster_id,
                pool_name=self.CRYPTO_POOL_NAME,
                ndcs=self.ndcs,
                npcs=self.npcs,
                encryption=True,
            )
        self.k8s_utils.delete_volume_snapshot_class(self.SNAPSHOT_CLASS_NAME)
        self.k8s_utils.create_volume_snapshot_class(self.SNAPSHOT_CLASS_NAME)
        sleep_n_sec(5)

        # Populate storage node maps
        storage_nodes = self.sbcli_utils.get_storage_nodes()
        for result in storage_nodes["results"]:
            self.sn_nodes.append(result["uuid"])
            self.sn_nodes_with_sec.append(result["uuid"])
            self.sn_primary_secondary_map[result["uuid"]] = result["secondary_node_id"]
        self.logger.info(f"Storage nodes: {len(self.sn_nodes)}, secondary map: {self.sn_primary_secondary_map}")

        # Create initial PVCs: first 1 per storage node (pinned), then extras unpinned
        initial_pvcs = max(self.total_pvcs, len(self.sn_nodes))
        self._compute_fio_size(extra_jobs=initial_pvcs)
        self.logger.info(f"Creating {initial_pvcs} initial PVCs ({len(self.sn_nodes)} pinned + {initial_pvcs - len(self.sn_nodes)} extra)")
        self.create_pvcs_with_fio(len(self.sn_nodes), node_ids=list(self.sn_nodes))
        if initial_pvcs > len(self.sn_nodes):
            self.create_pvcs_with_fio(initial_pvcs - len(self.sn_nodes))
        sleep_n_sec(30)
        self._ensure_per_node_coverage()

        iteration = 1
        test_failed = False
        try:
            while True:
                self.logger.info(f"=== Iteration {iteration} ===")

                # Start background IO stats validation
                validation_thread = threading.Thread(
                    target=self.validate_iostats_continuously, daemon=True
                )
                validation_thread.start()

                if iteration > 1:
                    self._compute_fio_size()
                    self.restart_fio(iteration)

                # ── Outage phase ──
                outage_events = self.perform_n_plus_k_outages()

                # ── Operations during outage ──
                # Enforce lvol cap before creating more resources
                self._enforce_lvol_cap()

                # Scale deletes: 1 in iter 1, 2 in iter 2, 3 in iter 3, ...
                delete_count = min(iteration, len(self.pvc_details) - len(self.sn_nodes))
                delete_count = max(delete_count, 1)
                self.logger.info(f"[scale] Deleting {delete_count} PVCs (iteration {iteration})")
                self.delete_random_pvcs(delete_count)
                self.create_snapshots_and_clones()

                # Scale up: add 2 more PVCs each iteration (net growth = 2)
                # If at cap, delete extra PVCs to make room first
                create_count = delete_count + 2
                current_total = self._count_total_resources()
                headroom = max(0, self.MAX_TOTAL_LVOLS - current_total)
                if create_count > headroom:
                    extra_needed = create_count - headroom
                    self.logger.info(
                        f"[cap] At {current_total}/{self.MAX_TOTAL_LVOLS} — "
                        f"deleting {extra_needed} more PVCs to make room for {create_count}"
                    )
                    self.delete_random_pvcs(extra_needed)
                self._compute_fio_size(extra_jobs=create_count)
                current_total = self._count_total_resources()
                self.logger.info(f"[scale] Creating {create_count} PVCs (total will be ~{current_total + create_count})")
                self.create_pvcs_with_fio(create_count)
                sleep_n_sec(280)

                # ── Recovery phase: bring all nodes online ──
                for node, outage_type, node_outage_dur in outage_events:
                    self.current_outage_node = node
                    if outage_type == "container_stop" and self.npcs > 1:
                        self.restart_nodes_after_failover(outage_type, restart=True)
                    else:
                        self.restart_nodes_after_failover(outage_type)
                    self.logger.info("Waiting for fallback recovery.")
                    sleep_n_sec(100)

                # ── Health check after all nodes are online ──
                for node, outage_type, node_outage_dur in outage_events:
                    try:
                        self.sbcli_utils.wait_for_health_status(node, True, timeout=300)
                    except Exception as exc:
                        self.logger.warning(f"Health check did not pass for {node}: {exc}")

                self.collect_outage_diagnostics("post_recovery")

                # ── Process deferred operations ──
                if self.use_client_fio:
                    try:
                        self.retry_failed_nvme_connects()
                    except AssertionError as exc:
                        self.logger.error(f"[iteration {iteration}] {exc}")
                        test_failed = True
                    self.retry_failed_secondary_connects()
                self.validate_pending_deletions()

                # ── Validation phase ──
                sleep_n_sec(120)
                self.check_core_dump()

                time_duration = self.common_utils.calculate_time_duration(
                    start_timestamp=self.outage_start_time,
                    end_timestamp=self.outage_end_time,
                )
                try:
                    self.common_utils.validate_io_stats(
                        cluster_id=self.cluster_id,
                        start_timestamp=self.outage_start_time,
                        end_timestamp=self.outage_end_time,
                        time_duration=time_duration,
                        warn_only=True,
                    )
                except AssertionError as exc:
                    self.logger.error(
                        f"[iteration {iteration}] IO validation failed — "
                        f"zero IO detected: {exc}"
                    )
                    test_failed = True
                self.validate_migration_for_node(self.outage_start_time, 2000, None, 60)
                self.wait_for_fio_complete()
                self.validate_fio_jobs()

                self.logger.info(f"=== Iteration {iteration} complete ===")
                self.collect_outage_diagnostics(f"end_iteration_{iteration}")

                if test_failed:
                    self.logger.error(
                        f"[iteration {iteration}] Test marked as FAILED — "
                        f"stopping stress loop"
                    )
                    break

                iteration += 1

        except Exception:
            test_failed = True
            raise
        finally:
            if test_failed:
                self.logger.info("[cleanup] Test failed — skipping resource cleanup to preserve state for debugging")
                raise AssertionError("Stress test failed — see errors above")
            else:
                self._cleanup_all_k8s_resources()


class K8sNativeBasicFailoverTest(K8sNativeFailoverTest):
    """Simpler K8s-native functional failover test.

    Unlike K8sNativeFailoverTest (stress test with continuous create/delete),
    this test:
      1. Creates PVCs with FIO (1 per storage node) — once
      2. Creates snapshots + clones with FIO — once
      3. Loops: outage → recovery → validation (no creates/deletes)

    Focuses on verifying failover functionality, not stress.
    """

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.test_name = "k8s_native_basic_failover"
        self.num_clones = 3

    def create_snapshots_and_clones_with_cleanup(self, count: int | None = None):
        """Create snapshots + clones, cleaning old FIO files from clones.

        For K8s Job mode, uses an init container to rm old fio files.
        For client FIO mode, the parent already calls delete_files().
        """
        self._ensure_k8s_utils()
        num = count or self.num_clones
        self.int_pvc_size += 1
        available_pvcs = list(self.pvc_details.keys())
        if not available_pvcs:
            self.logger.warning("[snap_clone] No PVCs available for snapshots")
            return

        for idx in range(num):
            random.shuffle(available_pvcs)
            pvc_name = available_pvcs[idx % len(available_pvcs)]
            snap_name = f"snap-{_rand_seq(12)}"
            clone_name = f"clone-{_rand_seq(12)}"

            # Create snapshot
            try:
                self.k8s_utils.create_volume_snapshot(
                    snap_name, pvc_name, self.SNAPSHOT_CLASS_NAME
                )
                self.k8s_utils.wait_volume_snapshot_ready(snap_name, timeout=300)
            except Exception as exc:
                self.logger.warning(f"[snap_clone] Snapshot creation failed for {snap_name}: {exc}")
                try:
                    self.k8s_utils.delete_volume_snapshot(snap_name)
                    self.logger.info(f"[snap_clone] Cleaned up orphaned snapshot {snap_name}")
                except Exception:
                    self.logger.warning(f"[snap_clone] Could not clean up snapshot {snap_name}")
                continue

            self.snapshot_details[snap_name] = {"pvc_name": pvc_name}
            self.snapshot_names.append(snap_name)
            self.pvc_details[pvc_name]["snapshots"].append(snap_name)

            # Snapshot lvol IDs before clone PVC (for client mode mapping)
            old_lvol_ids = self._snapshot_lvol_ids() if self.use_client_fio else set()

            # Create clone PVC — use same StorageClass/fs_type as source PVC
            clone_sc = self.pvc_details.get(pvc_name, {}).get("storage_class", self.STORAGE_CLASS_NAME)
            clone_fs_type = self.pvc_details.get(pvc_name, {}).get("fs_type", "ext4")
            if self._clone_unsupported(clone_fs_type, pvc_name, "snap_clone"):
                continue
            sleep_n_sec(10)
            try:
                self.k8s_utils.create_clone_pvc(
                    clone_name, self.pvc_size, clone_sc, snap_name
                )
                self.k8s_utils.wait_pvc_bound(clone_name, timeout=300)
            except Exception as exc:
                self.logger.warning(f"[snap_clone] Clone PVC creation failed for {clone_name}: {exc}")
                try:
                    self.k8s_utils.delete_pvc(clone_name)
                    self.logger.info(f"[snap_clone] Cleaned up orphaned clone PVC {clone_name}")
                except Exception:
                    self.logger.warning(f"[snap_clone] Could not clean up clone PVC {clone_name}")
                continue

            if self.use_client_fio:
                # Client FIO path for clone (parent logic handles file cleanup)
                sleep_n_sec(5)
                lvol_info = self._find_new_lvol(old_lvol_ids)
                if not lvol_info:
                    self.logger.warning(
                        f"[snap_clone] Could not map clone {clone_name} to lvol — skipping"
                    )
                    continue
                clone_lvol_name, clone_lvol_id = lvol_info

                client = self.fio_node[idx % len(self.fio_node)]

                try:
                    device, failed_cmds = self._connect_lvol_on_client(clone_lvol_name, client)
                    if failed_cmds:
                        self.record_failed_secondary_connects(clone_name, client, failed_cmds)
                except Exception as exc:
                    self.logger.warning(
                        f"[snap_clone] NVMe connect failed for clone {clone_name}: {exc}"
                    )
                    continue

                self.ssh_obj.clone_mount_gen_uuid(client, device)
                mount_point = f"{self.mount_path}/{clone_name}"
                self.ssh_obj.mount_path(node=client, device=device, mount_path=mount_point)
                sleep_n_sec(5)

                log_file = f"{self.log_path}/{clone_name}.log"
                # Delete old FIO files inherited from source PVC
                self.ssh_obj.delete_files(client, [f"{mount_point}/*fio*"])
                self._start_client_fio(clone_name, client, mount_point, log_file)

                self.clone_details[clone_name] = {
                    "snap_name": snap_name,
                    "job_name": None,
                    "configmap_name": None,
                    "lvol_name": clone_lvol_name,
                    "lvol_id": clone_lvol_id,
                    "device": device,
                    "mount_path": mount_point,
                    "client": client,
                    "log_file": log_file,
                    "storage_class": clone_sc,
                }
                self.clone_mount_details[clone_lvol_name] = {
                    "ID": clone_lvol_id,
                    "snapshot": snap_name,
                    "Mount": mount_point,
                    "Device": device,
                    "Log": log_file,
                    "Client": client,
                    "clone_pvc": clone_name,
                }

                self.logger.info(
                    f"[snap_clone] Clone {clone_name} → lvol {clone_lvol_name} "
                    f"connected on {client}, FIO started (files cleaned)"
                )
            else:
                # K8s Job FIO path — with init container cleanup
                clone_job = f"fio-{clone_name}"
                clone_cm = f"fiocfg-{clone_name}"
                clone_node_id = self._get_pvc_node_id(clone_name)
                avoid = self._get_k8s_node_for_storage_node(clone_node_id) if clone_node_id else None

                fio_config, warmup_config = self._build_fio_config(clone_name)
                try:
                    self.k8s_utils.create_fio_job(
                        clone_job, clone_name, clone_cm, fio_config,
                        image=self.FIO_IMAGE,
                        cleanup_before_fio=True,
                        avoid_node=avoid,
                        warmup_config=warmup_config,
                    )
                except Exception as exc:
                    self.logger.warning(f"[snap_clone] Clone FIO Job failed for {clone_name}: {exc}")

                self.clone_details[clone_name] = {
                    "snap_name": snap_name,
                    "job_name": clone_job,
                    "configmap_name": clone_cm,
                    "storage_class": clone_sc,
                    "fs_type": clone_fs_type,
                }

            # Resize source PVC and clone PVC
            try:
                self.k8s_utils.resize_pvc(pvc_name, f"{self.int_pvc_size}Gi")
                sleep_n_sec(5)
                self.k8s_utils.resize_pvc(clone_name, f"{self.int_pvc_size}Gi")
            except Exception as exc:
                self.logger.warning(f"[snap_clone] Resize failed: {exc}")

            self.logger.info(
                f"[snap_clone] Created snapshot {snap_name}, clone {clone_name}, "
                f"resized to {self.int_pvc_size}Gi"
            )
            sleep_n_sec(10)

        self.k8s_utils.log_fio_pvc_mapping(self.pvc_details, self.clone_details, snapshot_details=self.snapshot_details)

    def run(self):
        """Simplified run loop: create once, then loop outages only."""
        self._ensure_k8s_utils()
        self._initialize_outage_log()
        self.start_nvme_iostat_monitor()
        self.logger.info("=== Starting K8sNativeBasicFailoverTest ===")

        # Read cluster config
        cluster_details = self.sbcli_utils.get_cluster_details()
        self.max_fault_tolerance = cluster_details.get("max_fault_tolerance", 1)
        self.logger.info(f"Cluster max_fault_tolerance: {self.max_fault_tolerance}")
        if self.npcs == 1:
            self.npcs = self.max_fault_tolerance
        if self.npcs > self.max_fault_tolerance:
            self.logger.warning(
                f"npcs={self.npcs} exceeds max_fault_tolerance="
                f"{self.max_fault_tolerance} — cluster may not survive "
                f"all simultaneous outages!"
            )
        if self.max_fault_tolerance >= 2:
            self.logger.info(
                f"FTT={self.max_fault_tolerance} — outage candidates include "
                f"ALL nodes (primary+secondary pairs allowed)"
            )
        self.logger.info(f"Running with npcs={self.npcs} simultaneous outages")
        self._drop_outage_types_needing_force()

        # Clean slate: delete stale resources from previous runs, then
        # recreate so parameters are always up-to-date.
        # Order matters: clones → snapshots → lvols → pool
        # (SPDK refuses to delete a snapshot that still has clones,
        #  and pool can't be deleted while lvols reference it).
        try:
            self.sbcli_utils.delete_all_clones()
        except Exception:
            pass
        try:
            self.sbcli_utils.delete_all_snapshots()
        except Exception:
            pass
        try:
            self.sbcli_utils.delete_all_lvols()
        except Exception:
            pass
        try:
            self.sbcli_utils.delete_storage_pool(self.pool_name)
        except Exception:
            pass
        actual_pool = self.sbcli_utils.add_storage_pool(pool_name=self.pool_name)
        if actual_pool and actual_pool != self.pool_name:
            self.logger.info(f"Pool name resolved: {self.pool_name!r} -> {actual_pool!r}")
            self.pool_name = actual_pool

        cluster_id = self.cluster_id or ""
        self.k8s_utils.create_storage_class(
            name=self.STORAGE_CLASS_NAME,
            cluster_id=cluster_id,
            pool_name=self.pool_name,
            ndcs=self.ndcs,
            npcs=self.npcs,
        )
        self.k8s_utils.create_storage_class(
            name=self.XFS_STORAGE_CLASS_NAME,
            cluster_id=cluster_id,
            pool_name=self.pool_name,
            ndcs=self.ndcs,
            npcs=self.npcs,
            fs_type="xfs",
        )
        self.k8s_utils.delete_volume_snapshot_class(self.SNAPSHOT_CLASS_NAME)
        self.k8s_utils.create_volume_snapshot_class(self.SNAPSHOT_CLASS_NAME)
        sleep_n_sec(5)

        # Populate storage node maps
        storage_nodes = self.sbcli_utils.get_storage_nodes()
        for result in storage_nodes["results"]:
            self.sn_nodes.append(result["uuid"])
            self.sn_nodes_with_sec.append(result["uuid"])
            self.sn_primary_secondary_map[result["uuid"]] = result["secondary_node_id"]
        self.logger.info(
            f"Storage nodes: {len(self.sn_nodes)}, "
            f"secondary map: {self.sn_primary_secondary_map}"
        )

        # ── One-time setup: Create PVCs (1 per node, pinned) ──
        self.total_pvcs = len(self.sn_nodes)
        self._compute_fio_size(extra_jobs=self.total_pvcs)
        self.logger.info(f"Creating {self.total_pvcs} PVCs (1 per node, pinned)")
        self.create_pvcs_with_fio(self.total_pvcs, node_ids=list(self.sn_nodes))
        sleep_n_sec(30)
        self._ensure_per_node_coverage()

        # ── One-time setup: Create snapshots + clones ──
        self.logger.info(f"Creating {self.num_clones} snapshots + clones (with FIO file cleanup)")
        self.create_snapshots_and_clones_with_cleanup(self.num_clones)
        sleep_n_sec(30)

        # ── Outage loop ──
        iteration = 1
        test_failed = False
        try:
            while True:
                self.logger.info(f"=== Iteration {iteration} ===")

                # Start background IO stats validation
                validation_thread = threading.Thread(
                    target=self.validate_iostats_continuously, daemon=True
                )
                validation_thread.start()

                if iteration > 1:
                    self._compute_fio_size()
                    self.restart_fio(iteration)

                # Outage phase
                outage_events = self.perform_n_plus_k_outages()
                sleep_n_sec(280)

                # Recovery phase: bring all nodes online
                for node, outage_type, node_outage_dur in outage_events:
                    self.current_outage_node = node
                    if outage_type == "container_stop" and self.npcs > 1:
                        self.restart_nodes_after_failover(outage_type, restart=True)
                    else:
                        self.restart_nodes_after_failover(outage_type)
                    self.logger.info("Waiting for fallback recovery.")
                    sleep_n_sec(100)

                # Health check after all nodes are online
                for node, outage_type, node_outage_dur in outage_events:
                    try:
                        self.sbcli_utils.wait_for_health_status(node, True, timeout=300)
                    except Exception as exc:
                        self.logger.warning(f"Health check did not pass for {node}: {exc}")

                self.collect_outage_diagnostics("post_recovery")

                # Process deferred operations
                if self.use_client_fio:
                    try:
                        self.retry_failed_nvme_connects()
                    except AssertionError as exc:
                        self.logger.error(f"[iteration {iteration}] {exc}")
                        test_failed = True
                    self.retry_failed_secondary_connects()
                self.validate_pending_deletions()

                # Validation phase
                sleep_n_sec(120)
                self.check_core_dump()

                time_duration = self.common_utils.calculate_time_duration(
                    start_timestamp=self.outage_start_time,
                    end_timestamp=self.outage_end_time,
                )
                try:
                    self.common_utils.validate_io_stats(
                        cluster_id=self.cluster_id,
                        start_timestamp=self.outage_start_time,
                        end_timestamp=self.outage_end_time,
                        time_duration=time_duration,
                        warn_only=True,
                    )
                except AssertionError as exc:
                    self.logger.error(
                        f"[iteration {iteration}] IO validation failed — "
                        f"zero IO detected: {exc}"
                    )
                    test_failed = True
                self.validate_migration_for_node(self.outage_start_time, 2000, None, 60)
                self.wait_for_fio_complete()
                self.validate_fio_jobs()

                self.logger.info(f"=== Iteration {iteration} complete ===")
                self.collect_outage_diagnostics(f"end_iteration_{iteration}")

                if test_failed:
                    self.logger.error(
                        f"[iteration {iteration}] Test marked as FAILED — "
                        f"stopping stress loop"
                    )
                    break

                iteration += 1

        except Exception:
            test_failed = True
            raise
        finally:
            if test_failed:
                self.logger.info("[cleanup] Test failed — skipping resource cleanup to preserve state for debugging")
                raise AssertionError("Stress test failed — see errors above")
            else:
                self._cleanup_all_k8s_resources()


class K8sNativeResilientFailoverTest(K8sNativeFailoverTest):
    """Resilient K8s-native failover stress test.

    Works around the PVC provisioning limitation where
    ``ndcs + npcs > len(online_nodes)`` blocks ALL volume creation during
    a degraded cluster (e.g. 2+2 geometry on 4 nodes, 2 down = 0 PVCs
    can be created).

    Strategy:
      - Create *permanent* PVCs (2 per node), snapshots (1 per node),
        and clones (1 per node) at startup.  These are NEVER deleted.
      - FIO always runs on permanent resources, so IO never drops to zero.
      - Dynamic PVCs / snapshots / clones are created and deleted only
        after recovery when the cluster is fully online.
      - Total lvol count is capped at MAX_TOTAL_LVOLS (default 60).
    """

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.test_name = "k8s_native_resilient_failover"

        # Permanent resources per node
        # Namespaced (shared-subsystem) volumes. Under CSI, namespacing is a
        # StorageClass property rather than a per-PVC one, and a subsystem is
        # per storage node -- so a group of PVCs only shares one subsystem when
        # the whole group is pinned to the same node.
        self.NAMESPACE_SC_NAME = "simplyblock-csi-sc-ns"
        self.max_namespace_per_subsys = 10
        self._namespace_sc_ready = False
        self.NAMESPACED_NODE_COUNT = 2      # how many nodes get a namespaced group
        self.NAMESPACED_PVCS_PER_NODE = 2   # PVCs per group, sharing one subsystem
        self.PERMANENT_PVCS_PER_NODE = 2

        # Cap on total lvols (PVCs + clones) to avoid resource exhaustion
        # (inherits default 60 from parent; override via env var if needed)

        # Sets tracking permanent resource names (never deleted)
        self.permanent_pvcs: set[str] = set()
        self.permanent_snapshots: set[str] = set()
        self.permanent_clones: set[str] = set()

        # PVCs created during outage (not yet bound, no FIO running)
        # Maps pvc_name → storage_class used at creation time.
        self.deferred_pvcs: dict[str, str] = {}

    # ── Helpers ───────────────────────────────────────────────────────────

    def _is_cluster_fully_online(self) -> bool:
        """Return True only if every storage node is online."""
        for node_id in self.sn_nodes:
            try:
                details = self.sbcli_utils.get_storage_node_details(node_id)
                if not details or details[0].get("status") != "online":
                    return False
            except Exception:
                return False
        return True

    def _count_total_resources(self) -> int:
        """Count total PVCs + clones (each backed by an lvol)."""
        return len(self.pvc_details) + len(self.clone_details)

    def _create_pvcs_deferred(self, count: int):
        """Create PVCs without waiting for Bound or starting FIO.

        Used during outage — the PVCs will stay Pending until the cluster
        recovers and the geometry check passes.  After recovery, call
        ``_bind_deferred_pvcs_and_start_fio()`` to wait for bind + start FIO.
        """
        self._ensure_k8s_utils()
        for i in range(count):
            pvc_name = f"pvc-{_rand_seq(12)}"
            sc_name = random.choice([self.STORAGE_CLASS_NAME, self.XFS_STORAGE_CLASS_NAME])
            self.logger.info(
                f"[deferred_create] Creating PVC {pvc_name} "
                f"({i+1}/{count}) SC={sc_name} — will bind after recovery"
            )
            try:
                self.k8s_utils.create_pvc(
                    pvc_name, self.pvc_size, sc_name,
                )
            except Exception as exc:
                self.logger.warning(
                    f"[deferred_create] PVC creation failed for "
                    f"{pvc_name}: {exc}"
                )
                continue
            self.deferred_pvcs[pvc_name] = sc_name

    def _bind_deferred_pvcs_and_start_fio(self):
        """Wait for deferred PVCs to bind, then start FIO on each.

        Called after recovery when the cluster is fully online.
        PVCs that fail to bind within timeout are cleaned up.
        """
        if not self.deferred_pvcs:
            return

        self._ensure_k8s_utils()
        self.logger.info(
            f"[deferred_bind] Waiting for {len(self.deferred_pvcs)} "
            f"deferred PVCs to bind"
        )

        for pvc_name, sc_name in list(self.deferred_pvcs.items()):
            try:
                self.k8s_utils.wait_pvc_bound(pvc_name, timeout=300)
            except Exception as exc:
                self.logger.warning(
                    f"[deferred_bind] PVC {pvc_name} did not bind: "
                    f"{exc} — cleaning up"
                )
                try:
                    self.k8s_utils.delete_pvc(pvc_name)
                except Exception:
                    pass
                self.deferred_pvcs.pop(pvc_name, None)
                continue

            sleep_n_sec(5)
            fs_type = "xfs" if sc_name == self.XFS_STORAGE_CLASS_NAME else "ext4"

            if self.use_client_fio:
                # Client FIO path
                old_lvol_ids = self._snapshot_lvol_ids()
                lvol_info = self._find_new_lvol(old_lvol_ids)
                if not lvol_info:
                    self.logger.warning(
                        f"[deferred_bind] Could not map PVC "
                        f"{pvc_name} to lvol — skipping FIO"
                    )
                    # Still track as a regular PVC
                    self.pvc_details[pvc_name] = {
                        "job_name": None,
                        "configmap_name": None,
                        "snapshots": [],
                        "node_id": None,
                        "storage_class": sc_name,
                        "fs_type": fs_type,
                    }
                    self.deferred_pvcs.pop(pvc_name, None)
                    continue

                lvol_name, lvol_id = lvol_info
                node_id = None
                try:
                    details = self.sbcli_utils.get_lvol_details(lvol_id)
                    if details:
                        node_id = details[0].get("node_id")
                except Exception:
                    pass

                client = self.fio_node[
                    len(self.pvc_details) % len(self.fio_node)
                ]

                try:
                    device, failed_cmds = self._connect_lvol_on_client(
                        lvol_name, client
                    )
                    if failed_cmds:
                        self.record_failed_secondary_connects(
                            pvc_name, client, failed_cmds
                        )
                except Exception as exc:
                    self.logger.warning(
                        f"[deferred_bind] NVMe connect failed for "
                        f"{pvc_name}: {exc}"
                    )
                    self.record_failed_nvme_connect(pvc_name, {
                        "lvol_name": lvol_name,
                        "lvol_id": lvol_id,
                        "client": client,
                    })
                    self.pvc_details[pvc_name] = {
                        "job_name": None,
                        "configmap_name": None,
                        "snapshots": [],
                        "node_id": node_id,
                        "lvol_name": lvol_name,
                        "lvol_id": lvol_id,
                        "device": None,
                        "mount_path": None,
                        "client": client,
                        "log_file": None,
                        "storage_class": sc_name,
                        "fs_type": fs_type,
                    }
                    self.deferred_pvcs.pop(pvc_name, None)
                    continue

                mount_point = f"{self.mount_path}/{pvc_name}"
                self.ssh_obj.make_filesystem(
                    node=client, device=device, fs_type=fs_type
                )
                self.ssh_obj.mount_path(
                    node=client, device=device,
                    mount_path=mount_point,
                )
                sleep_n_sec(5)

                log_file = f"{self.log_path}/{pvc_name}.log"
                bs = f"{2 ** random.randint(2, 7)}K"
                self._run_fio_warmup_ssh(
                    pvc_name, client, mount_point, bs
                )
                self._start_client_fio(
                    pvc_name, client, mount_point, log_file,
                    bs=bs,
                )

                self.pvc_details[pvc_name] = {
                    "job_name": None,
                    "configmap_name": None,
                    "snapshots": [],
                    "node_id": node_id,
                    "lvol_name": lvol_name,
                    "lvol_id": lvol_id,
                    "device": device,
                    "mount_path": mount_point,
                    "client": client,
                    "log_file": log_file,
                    "storage_class": sc_name,
                    "fs_type": fs_type,
                }
                self.lvol_mount_details[lvol_name] = {
                    "ID": lvol_id,
                    "Command": None,
                    "Mount": mount_point,
                    "Device": device,
                    "FS": fs_type,
                    "Log": log_file,
                    "Client": client,
                    "snapshots": [],
                }
            else:
                # K8s Job FIO path
                job_name = f"fio-{pvc_name}"
                cm_name = f"fiocfg-{pvc_name}"
                node_id = self._get_pvc_node_id(pvc_name)
                avoid = (
                    self._get_k8s_node_for_storage_node(node_id)
                    if node_id else None
                )

                fio_config, warmup_config = self._build_fio_config(
                    pvc_name
                )
                try:
                    self.k8s_utils.create_fio_job(
                        job_name, pvc_name, cm_name, fio_config,
                        image=self.FIO_IMAGE,
                        cleanup_before_fio=True,
                        avoid_node=avoid,
                        warmup_config=warmup_config,
                    )
                except Exception as exc:
                    self.logger.warning(
                        f"[deferred_bind] FIO Job failed for "
                        f"{pvc_name}: {exc}"
                    )

                self.pvc_details[pvc_name] = {
                    "job_name": job_name,
                    "configmap_name": cm_name,
                    "snapshots": [],
                    "node_id": node_id,
                    "storage_class": sc_name,
                    "fs_type": fs_type,
                }

            if node_id:
                self.node_vs_pvc.setdefault(
                    node_id, []
                ).append(pvc_name)
            self.deferred_pvcs.pop(pvc_name, None)
            self.logger.info(
                f"[deferred_bind] PVC {pvc_name} bound, "
                f"FIO started (node={node_id} SC={sc_name})"
            )
            sleep_n_sec(5)

        self.k8s_utils.log_fio_pvc_mapping(
            self.pvc_details, self.clone_details,
            snapshot_details=self.snapshot_details,
        )

    def _ensure_namespace_storage_class(self):
        """Make sure the namespaced StorageClass exists.

        run() creates it alongside every other StorageClass, so this is only a
        safety net for a caller that reaches churn without that having happened.
        It deliberately does NOT swallow a failure: falling back to the default
        class would put each PVC in its own subsystem and only surface later as
        a confusing "nothing shared" assertion.
        """
        if self._namespace_sc_ready:
            return
        self.k8s_utils.create_storage_class(
            name=self.NAMESPACE_SC_NAME,
            cluster_id=self.cluster_id or "",
            pool_name=self.pool_name,
            ndcs=self.ndcs,
            npcs=self.npcs,
            max_namespace_per_subsys=self.max_namespace_per_subsys,
        )
        self._namespace_sc_ready = True
        self.logger.info(
            f"[namespace] StorageClass {self.NAMESPACE_SC_NAME} created late "
            f"(max_namespace_per_subsys={self.max_namespace_per_subsys})"
        )

    def _create_namespaced_permanent_pvcs(self):
        """Create a pinned group of namespaced PVCs on each of a few nodes.

        Under CSI, namespacing is a StorageClass property, and PVCs only share
        an NVMe subsystem when they land on the same storage node -- so a group
        has to be pinned to one node, which is what k8s_native_namespace_failover
        does. These join permanent_pvcs so they are never pruned and age across
        the whole run.
        """
        self._ensure_namespace_storage_class()
        group = min(self.NAMESPACED_PVCS_PER_NODE, self.max_namespace_per_subsys)
        before = set(self.pvc_details)
        for node_id in self.sn_nodes[:self.NAMESPACED_NODE_COUNT]:
            self.logger.info(
                f"[namespace] creating {group} namespaced PVC(s) pinned to node {node_id}"
            )
            try:
                self.create_pvcs_with_fio(
                    group, node_ids=[node_id] * group,
                    storage_class=self.NAMESPACE_SC_NAME,
                )
            except Exception as exc:
                self.logger.warning(
                    f"[namespace] namespaced PVC creation failed on {node_id}: {exc}"
                )
        added = set(self.pvc_details) - before
        self.permanent_pvcs |= added
        self.logger.info(
            f"[namespace] {len(added)} namespaced PVC(s) added to the permanent set, "
            f"in groups of {group}: {sorted(added)}"
        )

    def _pvc_nqn(self, pvc_name):
        """The NQN of the subsystem a PVC's lvol lives in, or None."""
        try:
            handle = self.k8s_utils.get_pvc_volume_handle(pvc_name)
            if not handle:
                return None
            lvol_id = handle.split(":")[-1] if ":" in handle else handle
            details = self.sbcli_utils.get_lvol_details(lvol_id)
            return details[0].get("nqn") if details else None
        except Exception as exc:
            self.logger.warning(f"[namespace] could not read NQN for PVC {pvc_name}: {exc}")
            return None

    def _assert_subsystem_sharing(self):
        """Fail if no two volumes ended up sharing an NVMe subsystem.

        Without this the test passes identically whether namespacing worked or
        every PVC quietly got its own subsystem -- which is what happens if the
        namespaced StorageClass is missing or the group was not pinned to one
        node. Nothing else in the suite checks this today.
        """
        groups = {}
        for pvc in self.pvc_details:
            nqn = self._pvc_nqn(pvc)
            if nqn:
                groups.setdefault(nqn, []).append(pvc)
        for nqn, pvcs in groups.items():
            self.logger.info(f"[namespace] {nqn[-28:]} -> {sorted(pvcs)}")
        shared = {n: p for n, p in groups.items() if len(p) > 1}
        if not shared:
            raise AssertionError(
                f"No subsystem is shared by more than one volume: "
                f"{len(groups)} distinct NQNs across {sum(len(p) for p in groups.values())} "
                f"PVCs. Namespaced volumes were requested but every PVC got its own "
                f"subsystem -- check that StorageClass {self.NAMESPACE_SC_NAME} exists with "
                f"max_namespace_per_subsys>1 and that the group was pinned to one node."
            )
        self.logger.info(
            f"[namespace] subsystem sharing confirmed: {len(shared)} shared subsystem(s), "
            f"largest holds {max(len(p) for p in shared.values())} volumes"
        )

    def _create_permanent_snapshots_and_clones(self):
        """Create 1 snapshot per node from permanent PVCs.

        Picks one permanent PVC per node and creates a snapshot.
        Clone creation is currently disabled.
        The results are marked as permanent (never deleted).
        """
        self._ensure_k8s_utils()
        # Build per-node PVC map from permanent PVCs
        node_pvc_map: dict[str, str] = {}
        for pvc_name in self.permanent_pvcs:
            nid = self.pvc_details.get(pvc_name, {}).get("node_id")
            if nid and nid not in node_pvc_map:
                node_pvc_map[nid] = pvc_name

        self.logger.info(
            f"[permanent] Creating snapshots for "
            f"{len(node_pvc_map)} nodes (clones skipped)"
        )

        for node_id, pvc_name in node_pvc_map.items():
            snap_name = f"snap-{_rand_seq(12)}"

            # Create snapshot
            try:
                self.k8s_utils.create_volume_snapshot(
                    snap_name, pvc_name, self.SNAPSHOT_CLASS_NAME
                )
                self.k8s_utils.wait_volume_snapshot_ready(
                    snap_name, timeout=300
                )
            except Exception as exc:
                self.logger.warning(
                    f"[permanent] Snapshot creation failed for "
                    f"{snap_name}: {exc}"
                )
                try:
                    self.k8s_utils.delete_volume_snapshot(snap_name)
                except Exception:
                    pass
                continue

            self.snapshot_details[snap_name] = {"pvc_name": pvc_name}
            self.snapshot_names.append(snap_name)
            self.pvc_details[pvc_name]["snapshots"].append(snap_name)
            self.permanent_snapshots.add(snap_name)

            # Permanent clones age alongside their snapshots for the whole run,
            # which is the point: we want to see how a long-lived clone with
            # accumulated history recovers, not just a freshly made one.
            clone_name = f"clone-{_rand_seq(12)}"
            old_lvol_ids = (
                self._snapshot_lvol_ids() if self.use_client_fio else set()
            )
            clone_sc = self.pvc_details.get(pvc_name, {}).get(
                "storage_class", self.STORAGE_CLASS_NAME
            )
            clone_fs_type = self.pvc_details.get(pvc_name, {}).get("fs_type", "ext4")
            if self._clone_unsupported(clone_fs_type, pvc_name, "permanent"):
                continue
            sleep_n_sec(10)
            try:
                self.k8s_utils.create_clone_pvc(
                    clone_name, self.pvc_size, clone_sc, snap_name,
                )
                self.k8s_utils.wait_pvc_bound(clone_name, timeout=300)
            except Exception as exc:
                self.logger.warning(
                    f"[permanent] Clone PVC creation failed for "
                    f"{clone_name}: {exc}"
                )
                try:
                    self.k8s_utils.delete_pvc(clone_name)
                except Exception:
                    pass
                continue

            self.permanent_clones.add(clone_name)

            if self.use_client_fio:
                sleep_n_sec(5)
                lvol_info = self._find_new_lvol(old_lvol_ids)
                if not lvol_info:
                    self.logger.warning(
                        f"[permanent] Could not map clone {clone_name} "
                        f"to lvol — skipping FIO"
                    )
                    continue
                clone_lvol_name, clone_lvol_id = lvol_info
                client = self.fio_node[
                    list(node_pvc_map.keys()).index(node_id)
                    % len(self.fio_node)
                ]
                try:
                    device, failed_cmds = self._connect_lvol_on_client(
                        clone_lvol_name, client
                    )
                    if failed_cmds:
                        self.record_failed_secondary_connects(
                            clone_name, client, failed_cmds
                        )
                except Exception as exc:
                    self.logger.warning(
                        f"[permanent] NVMe connect failed for clone "
                        f"{clone_name}: {exc}"
                    )
                    continue
                self.ssh_obj.clone_mount_gen_uuid(client, device)
                mount_point = f"{self.mount_path}/{clone_name}"
                self.ssh_obj.mount_path(
                    node=client, device=device, mount_path=mount_point
                )
                sleep_n_sec(5)
                log_file = f"{self.log_path}/{clone_name}.log"
                self.ssh_obj.delete_files(
                    client, [f"{mount_point}/*fio*"]
                )
                self._start_client_fio(
                    clone_name, client, mount_point, log_file
                )
                self.clone_details[clone_name] = {
                    "snap_name": snap_name, "job_name": None,
                    "configmap_name": None, "lvol_name": clone_lvol_name,
                    "lvol_id": clone_lvol_id, "device": device,
                    "mount_path": mount_point, "client": client,
                    "log_file": log_file, "storage_class": clone_sc,
                    "fs_type": clone_fs_type,
                }
                self.clone_mount_details[clone_lvol_name] = {
                    "ID": clone_lvol_id, "snapshot": snap_name,
                    "Mount": mount_point, "Device": device,
                    "Log": log_file, "Client": client,
                    "clone_pvc": clone_name,
                }
            else:
                clone_job = f"fio-{clone_name}"
                clone_cm = f"fiocfg-{clone_name}"
                clone_node_id = self._get_pvc_node_id(clone_name)
                avoid = (
                    self._get_k8s_node_for_storage_node(clone_node_id)
                    if clone_node_id else None
                )
                fio_config, warmup_config = self._build_fio_config(clone_name)
                try:
                    self.k8s_utils.create_fio_job(
                        clone_job, clone_name, clone_cm, fio_config,
                        image=self.FIO_IMAGE, cleanup_before_fio=True,
                        avoid_node=avoid, warmup_config=warmup_config,
                    )
                except Exception as exc:
                    self.logger.warning(
                        f"[permanent] Clone FIO Job failed for "
                        f"{clone_name}: {exc}"
                    )
                self.clone_details[clone_name] = {
                    "snap_name": snap_name, "job_name": clone_job,
                    "configmap_name": clone_cm, "storage_class": clone_sc,
                    "fs_type": clone_fs_type,
                }

            self.logger.info(
                f"[permanent] Created snapshot {snap_name} "
                f"for node {node_id}"
            )
            sleep_n_sec(10)

        self.k8s_utils.log_fio_pvc_mapping(
            self.pvc_details, self.clone_details,
            snapshot_details=self.snapshot_details,
        )

    def _delete_dynamic_pvcs(self, count: int):
        """Delete *count* dynamic (non-permanent) PVCs and their
        snapshots/clones, then recreate replacements.
        """
        self._ensure_k8s_utils()
        dynamic = [
            p for p in self.pvc_details
            if p not in self.permanent_pvcs
        ]
        if not dynamic:
            self.logger.info("[dynamic] No dynamic PVCs to delete")
            return

        count = min(count, len(dynamic))
        targets = random.sample(dynamic, count)
        deleted_node_ids = []

        for pvc_name in targets:
            self.logger.info(
                f"[dynamic] Deleting dynamic PVC tree: {pvc_name}"
            )
            pvc_info = self.pvc_details[pvc_name]

            # Delete clones for each snapshot of this PVC
            for snap_name in list(pvc_info["snapshots"]):
                if snap_name in self.permanent_snapshots:
                    continue
                clones_to_delete = [
                    cn for cn, cd in self.clone_details.items()
                    if cd["snap_name"] == snap_name
                    and cn not in self.permanent_clones
                ]
                for clone_name in clones_to_delete:
                    clone_info = self.clone_details[clone_name]

                    if self.use_client_fio:
                        client = clone_info["client"]
                        self._kill_fio_on_client(clone_name, client)
                        sleep_n_sec(5)
                        try:
                            self.ssh_obj.unmount_path(
                                client, clone_info["mount_path"]
                            )
                            self.ssh_obj.remove_dir(
                                client,
                                dir_path=clone_info["mount_path"],
                            )
                        except Exception as exc:
                            self.logger.warning(
                                f"[dynamic] Clone unmount failed: {exc}"
                            )
                        self._disconnect_lvol_on_client(
                            clone_info["lvol_name"], client
                        )
                        self.clone_mount_details.pop(
                            clone_info.get("lvol_name"), None
                        )
                    else:
                        try:
                            self.k8s_utils.delete_job(
                                clone_info["job_name"]
                            )
                            self.k8s_utils.delete_configmap(
                                clone_info["configmap_name"]
                            )
                        except Exception as exc:
                            self.logger.warning(
                                f"[dynamic] Clone Job cleanup failed: "
                                f"{exc}"
                            )

                    try:
                        self.k8s_utils.delete_pvc(clone_name)
                    except Exception as exc:
                        self.logger.warning(
                            f"[dynamic] Clone PVC delete failed: {exc}"
                        )
                        self.record_pending_clone_delete(
                            clone_name, clone_info
                        )
                    del self.clone_details[clone_name]

                # Delete the snapshot
                try:
                    self.k8s_utils.delete_volume_snapshot(snap_name)
                except Exception as exc:
                    self.logger.warning(
                        f"[dynamic] Snapshot delete failed: {exc}"
                    )
                    self.record_pending_snapshot_delete(
                        snap_name,
                        self.snapshot_details.get(snap_name, {}),
                    )
                self.snapshot_details.pop(snap_name, None)
                if snap_name in self.snapshot_names:
                    self.snapshot_names.remove(snap_name)

            # Stop FIO for the PVC itself
            if self.use_client_fio:
                client = pvc_info["client"]
                self._kill_fio_on_client(pvc_name, client)
                sleep_n_sec(5)
                try:
                    self.ssh_obj.unmount_path(
                        client, pvc_info["mount_path"]
                    )
                    self.ssh_obj.remove_dir(
                        client, dir_path=pvc_info["mount_path"]
                    )
                except Exception as exc:
                    self.logger.warning(
                        f"[dynamic] PVC unmount failed: {exc}"
                    )
                self._disconnect_lvol_on_client(
                    pvc_info["lvol_name"], client
                )
                self.lvol_mount_details.pop(
                    pvc_info.get("lvol_name"), None
                )
            else:
                try:
                    self.k8s_utils.delete_job(pvc_info["job_name"])
                    self.k8s_utils.delete_configmap(
                        pvc_info["configmap_name"]
                    )
                except Exception as exc:
                    self.logger.warning(
                        f"[dynamic] PVC Job cleanup failed: {exc}"
                    )

            try:
                self.k8s_utils.delete_pvc(pvc_name)
            except Exception as exc:
                self.logger.warning(
                    f"[dynamic] PVC delete failed: {exc}"
                )
                self.record_pending_pvc_delete(pvc_name, pvc_info)

            node_id = pvc_info.get("node_id")
            if node_id and node_id in self.node_vs_pvc:
                if pvc_name in self.node_vs_pvc[node_id]:
                    self.node_vs_pvc[node_id].remove(pvc_name)
            del self.pvc_details[pvc_name]
            if node_id:
                deleted_node_ids.append(node_id)

        sleep_n_sec(30)

        # Recreate dynamic PVCs (unpinned — cluster is fully online)
        if deleted_node_ids:
            self.logger.info(
                f"[dynamic] Recreating {len(deleted_node_ids)} "
                f"dynamic PVCs"
            )
            self.create_pvcs_with_fio(len(deleted_node_ids))

    # ── Single-resource deletion helpers ─────────────────────────────

    def _stop_fio_and_disconnect_clone(self, clone_name: str):
        """Stop FIO, unmount, and disconnect NVMe for a clone."""
        clone_info = self.clone_details[clone_name]
        if not self.use_client_fio:
            try:
                self.k8s_utils.delete_job(clone_info["job_name"])
                self.k8s_utils.delete_configmap(
                    clone_info["configmap_name"]
                )
            except Exception:
                pass
        else:
            client = clone_info.get("client")
            if client:
                self._kill_fio_on_client(clone_name, client)
                sleep_n_sec(2)
                try:
                    self.ssh_obj.unmount_path(
                        client, clone_info["mount_path"]
                    )
                except Exception:
                    pass
                self._disconnect_lvol_on_client(
                    clone_info.get("lvol_name", ""), client
                )
                self.clone_mount_details.pop(
                    clone_info.get("lvol_name"), None
                )

    def _stop_fio_and_disconnect_pvc(self, pvc_name: str):
        """Stop FIO, unmount, and disconnect NVMe for a PVC."""
        pvc_info = self.pvc_details[pvc_name]
        if not self.use_client_fio:
            try:
                self.k8s_utils.delete_job(pvc_info["job_name"])
                self.k8s_utils.delete_configmap(
                    pvc_info["configmap_name"]
                )
            except Exception:
                pass
        else:
            client = pvc_info.get("client")
            if client:
                self._kill_fio_on_client(pvc_name, client)
                sleep_n_sec(2)
                try:
                    self.ssh_obj.unmount_path(
                        client, pvc_info["mount_path"]
                    )
                except Exception:
                    pass
                self._disconnect_lvol_on_client(
                    pvc_info.get("lvol_name", ""), client
                )
                self.lvol_mount_details.pop(
                    pvc_info.get("lvol_name"), None
                )

    def _delete_clone_chain(self, clone_name: str) -> int:
        """Delete clone → snapshot → source PVC (full chain cleanup).

        Returns the number of resources removed (for cap accounting).
        Only deletes snapshot/source PVC if they are dynamic (not
        permanent) and have no other dependents.
        """
        removed = 0
        clone_info = self.clone_details.get(clone_name)
        if not clone_info:
            return 0
        snap_name = clone_info.get("snap_name", "")

        # Step 1: delete the clone PVC
        self._stop_fio_and_disconnect_clone(clone_name)
        try:
            self.k8s_utils.delete_pvc(clone_name)
        except Exception:
            pass
        del self.clone_details[clone_name]
        removed += 1
        self.logger.info(f"[cap] Deleted clone {clone_name}")

        # Step 2: delete the snapshot if no other clones reference it
        if (snap_name
                and snap_name not in self.permanent_snapshots
                and snap_name in self.snapshot_details):
            other_clones = [
                cn for cn, cd in self.clone_details.items()
                if cd.get("snap_name") == snap_name
            ]
            if not other_clones:
                parent_pvc = self.snapshot_details.get(
                    snap_name, {}
                ).get("pvc_name")
                try:
                    self.k8s_utils.delete_volume_snapshot(snap_name)
                except Exception:
                    pass
                if (parent_pvc and parent_pvc in self.pvc_details
                        and snap_name
                        in self.pvc_details[parent_pvc]["snapshots"]):
                    self.pvc_details[parent_pvc][
                        "snapshots"
                    ].remove(snap_name)
                self.snapshot_details.pop(snap_name, None)
                if snap_name in self.snapshot_names:
                    self.snapshot_names.remove(snap_name)
                self.logger.info(
                    f"[cap] Deleted snapshot {snap_name} "
                    f"(chain cleanup from clone {clone_name})"
                )

                # Step 3: delete the source PVC if it is dynamic, has
                # no remaining snapshots, and is not the last on its node
                if (parent_pvc
                        and parent_pvc not in self.permanent_pvcs
                        and parent_pvc in self.pvc_details):
                    remaining_snaps = [
                        s for s in self.pvc_details[parent_pvc].get(
                            "snapshots", []
                        )
                        if s in self.snapshot_details
                    ]
                    node_id = self.pvc_details[parent_pvc].get("node_id")
                    node_pvcs = self.node_vs_pvc.get(node_id, [])
                    safe = len(node_pvcs) > 1
                    if not remaining_snaps and safe:
                        self._stop_fio_and_disconnect_pvc(parent_pvc)
                        try:
                            self.k8s_utils.delete_pvc(parent_pvc)
                        except Exception:
                            pass
                        if node_id and node_id in self.node_vs_pvc:
                            if parent_pvc in self.node_vs_pvc[node_id]:
                                self.node_vs_pvc[node_id].remove(
                                    parent_pvc
                                )
                        del self.pvc_details[parent_pvc]
                        removed += 1
                        self.logger.info(
                            f"[cap] Deleted source PVC {parent_pvc} "
                            f"(chain cleanup from clone {clone_name})"
                        )

        return removed

    def _delete_pvc_with_deps(self, pvc_name: str) -> int:
        """Delete a PVC and its dependent clones/snapshots.

        Returns the number of resources removed.
        """
        removed = 0
        pvc_info = self.pvc_details[pvc_name]

        # First delete all dynamic clones + snapshots of this PVC
        for snap_name in list(pvc_info.get("snapshots", [])):
            if snap_name in self.permanent_snapshots:
                continue
            clones = [
                cn for cn, cd in self.clone_details.items()
                if cd.get("snap_name") == snap_name
                and cn not in self.permanent_clones
            ]
            for cn in clones:
                self._stop_fio_and_disconnect_clone(cn)
                try:
                    self.k8s_utils.delete_pvc(cn)
                except Exception:
                    pass
                del self.clone_details[cn]
                removed += 1
                self.logger.info(
                    f"[cap] Deleted clone {cn} "
                    f"(dep of PVC {pvc_name})"
                )
            try:
                self.k8s_utils.delete_volume_snapshot(snap_name)
            except Exception:
                pass
            self.snapshot_details.pop(snap_name, None)
            if snap_name in self.snapshot_names:
                self.snapshot_names.remove(snap_name)
            self.logger.info(
                f"[cap] Deleted snapshot {snap_name} "
                f"(dep of PVC {pvc_name})"
            )

        # Now delete the PVC itself
        self._stop_fio_and_disconnect_pvc(pvc_name)
        try:
            self.k8s_utils.delete_pvc(pvc_name)
        except Exception:
            pass
        node_id = pvc_info.get("node_id")
        if node_id and node_id in self.node_vs_pvc:
            if pvc_name in self.node_vs_pvc[node_id]:
                self.node_vs_pvc[node_id].remove(pvc_name)
        del self.pvc_details[pvc_name]
        removed += 1
        self.logger.info(f"[cap] Deleted PVC {pvc_name}")

        return removed

    def _enforce_lvol_cap(self):
        """Delete dynamic resources if total exceeds MAX_TOTAL_LVOLS.

        Randomly picks between dynamic clones and dynamic PVCs for
        deletion.  When a clone is picked the full chain is cleaned up:
        clone → snapshot → source PVC.  When a PVC is picked its
        dependent clones/snapshots are removed first.
        """
        total = self._count_total_resources()
        if total <= self.MAX_TOTAL_LVOLS:
            self.logger.info(
                f"[cap] Total resources: {total} <= "
                f"{self.MAX_TOTAL_LVOLS} (within cap)"
            )
            return

        excess = total - self.MAX_TOTAL_LVOLS
        self.logger.info(
            f"[cap] Total resources: {total} exceeds cap "
            f"{self.MAX_TOTAL_LVOLS} by {excess} — pruning"
        )

        # Build per-node PVC counts for safety check (never remove
        # the last PVC on a node)
        def _node_pvc_counts():
            counts = {}
            for pinfo in self.pvc_details.values():
                nid = pinfo.get("node_id", "unknown")
                counts.setdefault(nid, 0)
                counts[nid] += 1
            return counts

        while excess > 0:
            # Collect candidates each round (lists shrink as we delete)
            dynamic_clones = [
                cn for cn in self.clone_details
                if cn not in self.permanent_clones
            ]
            node_counts = _node_pvc_counts()
            dynamic_pvcs = [
                p for p in self.pvc_details
                if p not in self.permanent_pvcs
                and node_counts.get(
                    self.pvc_details[p].get("node_id", "unknown"), 0
                ) > 1
            ]

            candidates = (
                [("clone", cn) for cn in dynamic_clones]
                + [("pvc", pn) for pn in dynamic_pvcs]
            )
            if not candidates:
                self.logger.warning(
                    "[cap] No more deletable resources — "
                    f"excess={excess}"
                )
                break

            kind, name = random.choice(candidates)
            if kind == "clone":
                removed = self._delete_clone_chain(name)
            else:
                removed = self._delete_pvc_with_deps(name)
            excess -= removed

        self.logger.info(
            f"[cap] After pruning: {self._count_total_resources()} "
            f"total resources (cap={self.MAX_TOTAL_LVOLS})"
        )

    # ── Main run loop ─────────────────────────────────────────────────────

    def run(self):
        """Resilient run loop: permanent resources + dynamic
        post-recovery."""
        self._ensure_k8s_utils()
        self._initialize_outage_log()
        self.start_nvme_iostat_monitor()
        self.logger.info(
            "=== Starting K8sNativeResilientFailoverTest ==="
        )

        # ── Cluster config ──
        cluster_details = self.sbcli_utils.get_cluster_details()
        self.max_fault_tolerance = cluster_details.get(
            "max_fault_tolerance", 1
        )
        self.logger.info(
            f"Cluster max_fault_tolerance: "
            f"{self.max_fault_tolerance}"
        )
        if self.npcs == 1:
            self.npcs = self.max_fault_tolerance
        if self.npcs > self.max_fault_tolerance:
            self.logger.warning(
                f"npcs={self.npcs} exceeds max_fault_tolerance="
                f"{self.max_fault_tolerance} — cluster may not "
                f"survive all simultaneous outages!"
            )
        if self.max_fault_tolerance >= 2:
            self.logger.info(
                f"FTT={self.max_fault_tolerance} — outage "
                f"candidates include ALL nodes"
            )
        self.logger.info(
            f"Running with npcs={self.npcs} simultaneous outages"
        )
        self._drop_outage_types_needing_force()

        # ── Clean slate ──
        try:
            self.sbcli_utils.delete_all_clones()
        except Exception:
            pass
        try:
            self.sbcli_utils.delete_all_snapshots()
        except Exception:
            pass
        try:
            self.sbcli_utils.delete_all_lvols()
        except Exception:
            pass
        try:
            self.sbcli_utils.delete_storage_pool(self.pool_name)
        except Exception:
            pass
        pool_test = self.sbcli_utils.add_storage_pool(
            pool_name=self.pool_name
        )
        self.pool_name = (
            self.pool_name
            if pool_test == self.pool_name
            else pool_test
        )

        cluster_id = self.cluster_id or ""
        self.k8s_utils.create_storage_class(
            name=self.STORAGE_CLASS_NAME,
            cluster_id=cluster_id,
            pool_name=self.pool_name,
            ndcs=self.ndcs,
            npcs=self.npcs,
        )
        self.k8s_utils.create_storage_class(
            name=self.XFS_STORAGE_CLASS_NAME,
            cluster_id=cluster_id,
            pool_name=self.pool_name,
            ndcs=self.ndcs,
            npcs=self.npcs,
            fs_type="xfs",
        )
        # Namespaced (shared-subsystem) StorageClass. Created here with the
        # others rather than lazily on first use: a silent fallback to the
        # default class would leave every PVC in its own subsystem and surface
        # much later as a confusing "nothing shared" assertion. Same shape as
        # k8s_native_namespace_failover.py.
        self.k8s_utils.create_storage_class(
            name=self.NAMESPACE_SC_NAME,
            cluster_id=cluster_id,
            pool_name=self.pool_name,
            ndcs=self.ndcs,
            npcs=self.npcs,
            max_namespace_per_subsys=self.max_namespace_per_subsys,
        )
        self._namespace_sc_ready = True
        self.logger.info(
            f"[namespace] StorageClass {self.NAMESPACE_SC_NAME} ready "
            f"(max_namespace_per_subsys={self.max_namespace_per_subsys})"
        )
        if self.tls_enabled:
            self.logger.info("TLS enabled — ensuring encryption pool exists")
            self.sbcli_utils.ensure_pool_exists(
                self.CRYPTO_POOL_NAME,
                cluster_id=self.cluster_id,
                encryption=True,
            )
            self.logger.info(
                "TLS enabled — creating crypto StorageClass "
                "with encryption=True"
            )
            self.k8s_utils.create_storage_class(
                name=self.CRYPTO_STORAGE_CLASS_NAME,
                cluster_id=cluster_id,
                pool_name=self.CRYPTO_POOL_NAME,
                ndcs=self.ndcs,
                npcs=self.npcs,
                encryption=True,
            )
        self.k8s_utils.delete_volume_snapshot_class(
            self.SNAPSHOT_CLASS_NAME
        )
        self.k8s_utils.create_volume_snapshot_class(
            self.SNAPSHOT_CLASS_NAME
        )
        sleep_n_sec(5)

        # ── Populate storage node maps ──
        storage_nodes = self.sbcli_utils.get_storage_nodes()
        for result in storage_nodes["results"]:
            self.sn_nodes.append(result["uuid"])
            self.sn_nodes_with_sec.append(result["uuid"])
            self.sn_primary_secondary_map[result["uuid"]] = (
                result["secondary_node_id"]
            )
        self.logger.info(
            f"Storage nodes: {len(self.sn_nodes)}, "
            f"secondary map: {self.sn_primary_secondary_map}"
        )

        # ── Phase 1: Create permanent PVCs (2 per node, pinned) ──
        num_permanent = (
            self.PERMANENT_PVCS_PER_NODE * len(self.sn_nodes)
        )
        pinned_ids = []
        for node_id in self.sn_nodes:
            for _ in range(self.PERMANENT_PVCS_PER_NODE):
                pinned_ids.append(node_id)

        self._compute_fio_size(extra_jobs=num_permanent)
        self.logger.info(
            f"[permanent] Creating {num_permanent} permanent PVCs "
            f"({self.PERMANENT_PVCS_PER_NODE} per node, pinned)"
        )
        self.create_pvcs_with_fio(num_permanent, node_ids=pinned_ids)
        self.permanent_pvcs = set(self.pvc_details.keys())
        self.logger.info(
            f"[permanent] {len(self.permanent_pvcs)} permanent "
            f"PVCs: {sorted(self.permanent_pvcs)}"
        )
        if not self.permanent_pvcs:
            raise RuntimeError(
                "[permanent] FATAL: No permanent PVCs were created — "
                "PVC provisioning is completely broken. "
                "Check CSI controller logs for connectivity errors."
            )
        sleep_n_sec(30)
        self._ensure_per_node_coverage()

        # ── Phase 1b: namespaced (shared-subsystem) PVCs ──
        # Created before the snapshot phase so they are ordinary members of the
        # permanent set and get snapshots like everything else.
        self._create_namespaced_permanent_pvcs()
        self._assert_subsystem_sharing()

        # ── Phase 2: Create permanent snapshots (clones disabled) ──
        self.logger.info(
            "[permanent] Creating 1 snapshot per node (clones skipped)"
        )
        self._create_permanent_snapshots_and_clones()
        self.logger.info(
            f"[permanent] Permanent snapshots: "
            f"{sorted(self.permanent_snapshots)}"
        )
        sleep_n_sec(30)

        self.logger.info(
            f"[permanent] Setup complete: "
            f"{len(self.permanent_pvcs)} PVCs, "
            f"{len(self.permanent_snapshots)} snapshots, "
            f"{len(self.permanent_clones)} clones (permanent). "
            f"Total resources: {self._count_total_resources()}"
        )

        self._stress_loop()

    def _stress_loop(self):
        """Outage, recover and validate until something fails.

        Split out of run() so a subclass can replace the loop while keeping
        the permanent-resource bootstrap above it.
        """
        iteration = 1
        test_failed = False
        failure_reasons = []
        # --resume re-enters mid-run: prefixes restored, objects adopted,
        # clients remounted without mkfs, FIO re-kicked.
        resumed_at = self.resume_point()
        if resumed_at:
            iteration = resumed_at
            self.adopt_existing_objects()
            self.resume_reattach_clients()
        try:
            while True:
                self.checkpoint(iteration)
                self.logger.info(f"=== Iteration {iteration} ===")

                validation_thread = threading.Thread(
                    target=self.validate_iostats_continuously,
                    daemon=True,
                )
                validation_thread.start()

                if iteration > 1:
                    self._compute_fio_size()
                    self.restart_fio(iteration)

                # ── Outage phase ──
                outage_events = self.perform_n_plus_k_outages()

                # ── Operations during outage ──
                # Delete dynamic PVCs (deferred verification
                # happens post-recovery via validate_pending_deletions)
                dynamic_pvcs = [
                    p for p in self.pvc_details
                    if p not in self.permanent_pvcs
                ]
                del_count = 0
                if dynamic_pvcs:
                    del_count = min(
                        iteration, len(dynamic_pvcs)
                    )
                    del_count = max(del_count, 1)
                    self.logger.info(
                        f"[outage] Deleting {del_count} dynamic "
                        f"PVCs during outage"
                    )
                    self._delete_dynamic_pvcs(del_count)

                # Create new PVCs (will stay Pending until
                # cluster recovers — FIO starts post-recovery)
                create_count = max(del_count + 2, 2) if dynamic_pvcs else 2
                self.logger.info(
                    f"[outage] Creating {create_count} deferred "
                    f"PVCs (will bind after recovery)"
                )
                self._create_pvcs_deferred(create_count)

                sleep_n_sec(280)

                # ── Recovery phase ──
                for node, outage_type, _ in outage_events:
                    self.current_outage_node = node
                    if (outage_type == "container_stop"
                            and self.npcs > 1):
                        self.restart_nodes_after_failover(
                            outage_type, restart=True
                        )
                    else:
                        self.restart_nodes_after_failover(
                            outage_type
                        )
                    self.logger.info(
                        "Waiting for fallback recovery."
                    )
                    sleep_n_sec(100)

                # ── Health checks ──
                for node, _, _ in outage_events:
                    try:
                        self.sbcli_utils.wait_for_health_status(
                            node, True, timeout=300
                        )
                    except Exception as exc:
                        self.logger.warning(
                            f"Health check did not pass for "
                            f"{node}: {exc}"
                        )

                self.collect_outage_diagnostics("post_recovery")

                # ── Process deferred operations ──
                if self.use_client_fio:
                    try:
                        self.retry_failed_nvme_connects()
                    except AssertionError as exc:
                        msg = f"[iteration {iteration}] NVMe reconnect failed: {exc}"
                        self.logger.error(msg)
                        failure_reasons.append(msg)
                        test_failed = True
                    self.retry_failed_secondary_connects()
                self.validate_pending_deletions()

                # ── Bind deferred PVCs + start FIO ──
                self._compute_fio_size()
                self._bind_deferred_pvcs_and_start_fio()

                # ── Create snapshots + clones (post-recovery) ──
                if self._is_cluster_fully_online():
                    self.create_snapshots_and_clones()

                # ── Enforce lvol cap ──
                self._enforce_lvol_cap()

                # ── Validation phase ──
                sleep_n_sec(120)
                self.check_core_dump()

                time_duration = (
                    self.common_utils.calculate_time_duration(
                        start_timestamp=self.outage_start_time,
                        end_timestamp=self.outage_end_time,
                    )
                )
                try:
                    self.common_utils.validate_io_stats(
                        cluster_id=self.cluster_id,
                        start_timestamp=self.outage_start_time,
                        end_timestamp=self.outage_end_time,
                        time_duration=time_duration,
                        warn_only=True,
                    )
                except AssertionError as exc:
                    msg = (
                        f"[iteration {iteration}] IO validation "
                        f"failed — zero IO detected: {exc}"
                    )
                    self.logger.error(msg)
                    failure_reasons.append(msg)
                    test_failed = True
                self.validate_migration_for_node(
                    self.outage_start_time, 2000, None, 60
                )
                self.wait_for_fio_complete()
                try:
                    self.validate_fio_jobs()
                except Exception as exc:
                    msg = (
                        f"[iteration {iteration}] FIO validation "
                        f"failed: {exc}"
                    )
                    self.logger.error(msg)
                    failure_reasons.append(msg)
                    test_failed = True

                self.logger.info(
                    f"=== Iteration {iteration} complete "
                    f"(total resources: "
                    f"{self._count_total_resources()}) ==="
                )
                self.collect_outage_diagnostics(
                    f"end_iteration_{iteration}"
                )

                if test_failed:
                    self.logger.error(
                        f"[iteration {iteration}] Test marked "
                        f"as FAILED — stopping stress loop"
                    )
                    break

                iteration += 1

        except Exception as exc:
            test_failed = True
            failure_reasons.append(f"Unhandled exception: {exc}")
            raise
        finally:
            if test_failed:
                summary = "; ".join(failure_reasons) if failure_reasons else "unknown error"
                self.logger.error(
                    f"[cleanup] Test FAILED — reasons: {summary}"
                )
                self.logger.info(
                    "[cleanup] Skipping resource cleanup to "
                    "preserve state for debugging"
                )
                raise AssertionError(
                    f"Stress test failed: {summary}"
                )
            else:
                self._cleanup_all_k8s_resources()


class K8sNativeRapidFailoverNoGapTest(RapidFioLifecycle,
                                      K8sNativeResilientFailoverTest):
    """K8s-native twin of the docker RandomRapidFailoverNoGapV2WithMigration.

    Fires outages back-to-back so the next one lands while migration from the
    previous one is still in flight. That only holds if very little happens
    between recovery and the next outage, so everything the Resilient parent
    runs every iteration that costs real time moves to a checkpoint every
    ``validate_every`` outages:

      * ~500s of fixed sleeps (280 + 100 per node + 120)
      * ``validate_migration_for_node`` -- a deliberate drain wait, which is
        exactly what this test exists to avoid
      * three ``collect_outage_diagnostics`` calls

    The checkpoint itself no longer drains the FIO wave. ``wait_for_fio_complete``
    and ``validate_fio_jobs`` both block for a whole FIO runtime, which cost
    pnfs_rwx_rapid_nogap_k8s-20261106-223856 ~110 minutes per window against
    ~40 minutes of actual outages. They are replaced by
    ``_assert_fio_jobs_healthy`` plus ``rapid_check_and_revive``, neither of
    which waits; see the comment at the checkpoint for why nothing is lost.

    Everything else is inherited from the Resilient parent: permanent
    node-pinned PVCs with their snapshots and clones (which therefore age
    across the entire run), the dynamic churn helpers, and the lvol cap.
    """

    # Per-node lvstore and distrib dumps make every collect_outage_diagnostics
    # spawn a thread per node joined with a 180s timeout. That alone would blow
    # the gap budget, so they stay off in the hot path.
    COLLECT_DUMP_LVSTORE_K8S = False
    COLLECT_DISTRIB_PLACEMENT_DUMPS_K8S = False
    # ...but they are collected after EVERY outage on a background thread,
    # serially across nodes, placement for all nodes before any lvstore walk.
    # Dispatch is what keeps the gap clear; nothing in the loop may join the
    # thread, because a dump here takes 14-22 minutes against a 90s gap ceiling
    # (see the checkpoint, where a join used to cost the run 47 minutes).
    # A dump still in flight when the next one is due is skipped, so the slowest
    # case is lost dumps rather than a stalled loop. Without this the run cannot
    # be diagnosed: in k8s_native_rapid_failover_no_gap-20260911-032536
    # two uninvolved nodes aborted in `lvs_update_on_failover_cpl` and the only
    # placement maps in the whole run were from the post-failure sweep, an hour
    # after the event.
    BACKGROUND_NODE_DUMPS = True
    # perform_n_plus_k_outages collects diagnostics before each outage, which on
    # k8s is ~60-80s of kubectl exec sitting in the middle of the gap budget.
    COLLECT_PRE_OUTAGE_DIAGNOSTICS = False

    def __init__(self, **kwargs):
        kwargs["k8s_run"] = True
        super().__init__(**kwargs)
        self.test_name = "k8s_native_rapid_failover_no_gap"
        self.validate_every = 5
        self._iter = 0
        # Namespaced-volume config and helpers are inherited from
        # K8sNativeResilientFailoverTest.
        # FIO is only restarted at a checkpoint, so its runtime has to cover
        # every outage in the window; if it expires early the remaining outages
        # run against an idle cluster and the test quietly stops proving
        # anything.
        #
        # The equivalent docker run measured 877s per dual iteration, dominated
        # by restart-and-wait recovery. K8s recovers its two nodes in sequence
        # with a 120s settle per attempt inside restart_nodes_after_failover, so
        # it is not faster. Matching 900s until a real run gives a number.
        self.EXPECTED_ITERATION_SEC = 900
        # Matches the docker wave: a shade under validate_every x 900 so IO
        # spans the checkpoint window without over-running it.
        self.FIO_WAVE_RUNTIME_SEC = 4000

    def _compute_fio_size(self, extra_jobs: int = 0) -> str:
        """Size FIO as the parent does, then stretch its runtime to the window.

        The parent derives FIO_RUNTIME from fio_size alone, which is correct
        when FIO is restarted every iteration. Here it is restarted once per
        `validate_every` outages, so the runtime floor has to be the window.
        """
        result = super()._compute_fio_size(extra_jobs)
        window = self.FIO_WAVE_RUNTIME_SEC
        if self.FIO_RUNTIME < window:
            self.logger.info(
                f"[fio] Raising FIO_RUNTIME {self.FIO_RUNTIME}s -> {window}s so IO "
                f"spans all {self.validate_every} outages between checkpoints"
            )
            self.FIO_RUNTIME = window
        return result

    # ── churn ────────────────────────────────────────────────────────────────

    def _run_checkpoint_churn(self, iteration):
        """Delete some dynamic PVCs, create more, and reconcile past deletes.

        Permanent PVCs, snapshots and clones are never touched here -- they are
        meant to age across the whole run so we can see how long-lived volumes
        with accumulated history recover.
        """
        self.validate_pending_deletions()

        dynamic_pvcs = [p for p in self.pvc_details if p not in self.permanent_pvcs]
        if dynamic_pvcs:
            del_count = max(1, min(iteration, len(dynamic_pvcs) // 2))
            self.logger.info(f"[churn] Deleting {del_count} dynamic PVC(s)")
            self._delete_dynamic_pvcs(del_count)

        # Creating a PVC against a cluster that has not fully recovered leaves
        # it Pending until wait_pvc_bound times out, which fails the test for a
        # reason that has nothing to do with what it is testing. Health checks
        # already ran this iteration; this is the stronger all-nodes check.
        fully_online = self._is_cluster_fully_online()
        headroom = self.MAX_TOTAL_LVOLS - self._count_total_resources()
        if not fully_online:
            self.logger.warning(
                "[churn] Cluster not fully online; skipping create this checkpoint"
            )
        elif headroom <= 0:
            self.logger.info(
                f"[churn] At cap {self.MAX_TOTAL_LVOLS} "
                f"({self._count_total_resources()} resources); skipping create"
            )
        else:
            create_count = min(random.randint(5, 10), headroom)
            # Route roughly a third of the new PVCs through the namespaced
            # StorageClass so shared-subsystem volumes are in the mix too.
            ns_count = create_count // 3
            plain_count = create_count - ns_count
            if plain_count:
                self.logger.info(f"[churn] Creating {plain_count} dynamic PVC(s)")
                self.create_pvcs_with_fio(plain_count)
            if ns_count:
                # run() already created the class; this only covers a caller
                # that got here without it. No fallback to the default class --
                # that would quietly produce unshared PVCs.
                self._ensure_namespace_storage_class()
                self.logger.info(f"[churn] Creating {ns_count} namespaced PVC(s)")
                self.create_pvcs_with_fio(
                    ns_count, storage_class=self.NAMESPACE_SC_NAME)

        if fully_online:
            self.create_snapshots_and_clones()

        self._enforce_lvol_cap()
        self.logger.info(
            f"[churn] Total resources now {self._count_total_resources()}"
            f"/{self.MAX_TOTAL_LVOLS}"
        )

    # ── loop ─────────────────────────────────────────────────────────────────

    def _stress_loop(self):
        """Outage, recover, immediately outage again; validate on a checkpoint."""
        iteration = 1
        test_failed = False
        failure_reasons = []
        resumed_at = self.resume_point()
        if resumed_at:
            iteration = resumed_at
            self.adopt_existing_objects()
            self.resume_reattach_clients()

        # One monitor for the whole run. The parent starts a fresh daemon
        # thread every iteration and never stops any of them.
        threading.Thread(
            target=self.validate_iostats_continuously, daemon=True
        ).start()

        # Split the standing set into a permanent half and a churnable half,
        # and record the base runtime. Idempotent, and placed after any resume
        # adoption so a resumed run sees the objects it actually has.
        self.rapid_fio_init(self.FIO_RUNTIME)
        self.logger.info(budget_note())

        try:
            while True:
                stop = stop_reason()
                if stop:
                    # Top of an iteration: the previous outage recovered and
                    # its FIO was checked, so nothing is half-done. Breaking
                    # takes the test_failed=False path through `finally`,
                    # which cleans the k8s resources up and hands the
                    # workflow's collection steps the whole remaining job
                    # timeout. Being cancelled at the deadline instead leaves
                    # the PVCs, the Jobs and a live harness behind.
                    self.logger.info(f"{stop} — stopping after {iteration - 1} iterations")
                    break
                self.checkpoint(iteration)
                self.logger.info(f"=== Iteration {iteration} ===")

                # ── Outage phase ──
                # No diagnostics here: on k8s that is a per-node dump fan-out
                # and it is what lets migration drain before the next outage.
                self._pace_next_outage()
                outage_events = self.perform_n_plus_k_outages()
                for node, _, _ in outage_events:
                    try:
                        nd = self.sbcli_utils.get_storage_node_details(node)
                        self._outaged_since_checkpoint.add(nd[0]["mgmt_ip"])
                    except Exception as exc:
                        self.logger.warning(
                            f"Could not resolve IP for outage node {node}: {exc}"
                        )

                # ── Recovery phase ──
                for node, outage_type, _ in outage_events:
                    self.current_outage_node = node
                    if outage_type == "container_stop" and self.npcs > 1:
                        self.restart_nodes_after_failover(outage_type, restart=True)
                    else:
                        self.restart_nodes_after_failover(outage_type)

                for node, _, _ in outage_events:
                    try:
                        # wait_for_balancing=False is the whole point of this test.
                        # The k8s health check otherwise waits up to 600s per node
                        # for balancing_on_restart -- data migration -- to drain
                        # before it even looks at the health flag. At two nodes per
                        # iteration that measured ~20 minutes of gap on
                        # k8s_native_rapid_failover_no_gap-20260910-192856, so
                        # migration had always finished before the next outage.
                        self.sbcli_utils.wait_for_health_status(
                            node, True, timeout=300, wait_for_balancing=False
                        )
                    except Exception as exc:
                        self.logger.warning(
                            f"Health check did not pass for {node}: {exc}"
                        )

                if self.use_client_fio:
                    try:
                        self.retry_failed_nvme_connects()
                    except AssertionError as exc:
                        msg = f"[iteration {iteration}] NVMe reconnect failed: {exc}"
                        self.logger.error(msg)
                        failure_reasons.append(msg)
                        test_failed = True
                    self.retry_failed_secondary_connects()

                self._mark_nodes_online()

                # Read the FIO logs now, while the outage that caused any
                # error is still the last thing that happened. Previously
                # nothing looked at a log until the checkpoint, so a failure
                # could not be attributed to an outage at all. Anything real
                # raises RapidFioFailure out of the loop and into the failure
                # diagnostics below.
                self.rapid_after_outage(f"after outage {self._iter + 1}")

                # Nodes are online here and the next cycle opens with
                # _pace_next_outage()'s 50-90s sleep, so this runs inside time
                # the loop was going to spend waiting. One background thread,
                # nodes walked serially, placement dumps before lvstore walks.
                self.collect_node_dumps_async(f"after_outage_{self._iter + 1}")

                # ── Checkpoint ──
                self._iter += 1
                if self._iter % self.validate_every == 0:
                    self.logger.info(
                        f"[checkpoint] {self._iter} outages -- validating"
                    )
                    # Deliberately NOT joining the in-flight dump here.
                    #
                    # The checkpoint was assumed not to be gap-sensitive, and it
                    # is: checkpoint() runs before _pace_next_outage() in this
                    # loop, so every second spent here lands inside the next
                    # gap. wait_for_node_dumps() joins with a 900s timeout, and
                    # a dump on this cluster takes 14-22 minutes, so the join
                    # ran to its full timeout and the gap went with it -- run
                    # 46853908049 fired its next outage 2857.3s after the nodes
                    # came online against a 90s ceiling, twice, by which time
                    # migration had long since drained and the outage tested
                    # sequential failover instead of rapid failover.
                    #
                    # The dump is a daemon thread and is joined at failure and
                    # in the finally block, which is what wait_for_node_dumps()
                    # is documented for; letting it keep running across the
                    # checkpoint costs nothing, because collect_node_dumps_async
                    # already skips a dispatch while one is in flight.
                    self.collect_outage_diagnostics(f"checkpoint_{self._iter}")

                    # The balancing-aware health check runs here rather than in the
                    # hot path, so migration is still verified to drain -- once per
                    # window instead of after every outage.
                    for node, _, _ in outage_events:
                        try:
                            self.sbcli_utils.wait_for_health_status(node, True, timeout=300)
                        except Exception as exc:
                            self.logger.warning(
                                f"[checkpoint] Health check did not pass for {node}: {exc}"
                            )

                    # Only nodes actually outaged since the last checkpoint can
                    # have dropped a core; a network outage aborts the node.
                    self.check_core_dump(nodes=self._outaged_since_checkpoint)
                    self._outaged_since_checkpoint.clear()

                    # The wave is NOT drained here, deliberately. It used to
                    # be, twice over: wait_for_fio_complete() blocks until
                    # every Job reports completion, and validate_fio_jobs()
                    # then blocks again inside k8s_utils.validate_fio_job,
                    # which calls wait_job_complete and insists on
                    # status == "succeeded". Between them the checkpoint cost
                    # a whole FIO wave.
                    #
                    # Measured on pnfs_rwx_rapid_nogap_k8s-20261106-223856,
                    # from the node_dumps_after_outage_* timestamps: the five
                    # outages of a window took ~40 minutes and the checkpoint
                    # that followed took ~110, the same shape in all seven
                    # windows of the run. 88 node-outages in 22h24m, while the
                    # docker twin did 91 in 10h15m on the same day.
                    #
                    # Nothing is given up by not waiting. rapid_after_outage()
                    # reads these same logs after EVERY outage, so a real IO
                    # error has already stopped the run long before here;
                    # rapid_check_and_revive repeats that scan and also
                    # catches a job that is overdue, which is the "volume
                    # stopped taking IO" case the barrier was credited with.
                    # The docker twin dropped the identical barrier -- see the
                    # "NOT manage_fio_threads" note in
                    # continuous_failover_ha_multi_client_quick_outage.py,
                    # where it was 88 of that run's 105 minutes.
                    #
                    # restart_fio() deletes each Job before recreating it and
                    # waits for the volume to be released, so a wave still
                    # running is torn down there; it never needed draining.
                    #
                    # Order matters: resume anything we quiesced ourselves
                    # before judging it, and save the logs before restart_fio
                    # deletes the pods that hold them.
                    self._resume_quiesced_fio()
                    self._save_all_fio_logs()
                    self._save_fio_mapping_summary()
                    try:
                        self._assert_fio_jobs_healthy(iteration)
                    except Exception as exc:
                        msg = f"[iteration {iteration}] FIO validation failed: {exc}"
                        self.logger.error(msg)
                        failure_reasons.append(msg)
                        test_failed = True
                    # Raises RapidFioFailure on a real IO error, which the
                    # outer handler turns into failure diagnostics.
                    self.rapid_check_and_revive("at checkpoint")

                    self._run_checkpoint_churn(iteration)
                    # Sizing has to follow churn: it divides the per-node data
                    # target by the object count churn just changed.
                    self._compute_fio_size()
                    self.restart_fio(iteration)

                self.logger.info(
                    f"=== Iteration {iteration} complete "
                    f"(total resources: {self._count_total_resources()}) ==="
                )

                if test_failed:
                    self.logger.error(
                        f"[iteration {iteration}] Test marked as FAILED -- stopping"
                    )
                    break

                iteration += 1

        except Exception as exc:
            test_failed = True
            failure_reasons.append(f"Unhandled exception: {exc}")
            # Per-iteration diagnostics were dropped to hold the gap budget, so
            # this is the only place left that captures state at the break.
            try:
                # Keep whatever the last checkpoint was still collecting, then
                # take a full synchronous set -- the run is over, so the gap
                # budget no longer applies.
                self.wait_for_node_dumps()
                self.collect_outage_diagnostics(
                    "failure", force_node_dumps=True, serial=True
                )
                self.check_core_dump(nodes=self._outaged_since_checkpoint)
            except Exception:
                self.logger.exception("Failure diagnostics collection failed")
            raise
        finally:
            # A checkpoint dump is a daemon thread, so anything still running
            # here would be dropped at exit and the collection lost.
            self.wait_for_node_dumps()
            if test_failed:
                summary = "; ".join(failure_reasons) if failure_reasons else "unknown error"
                self.logger.error(f"[cleanup] Test FAILED -- reasons: {summary}")
                # A cordon is not debug state. Preserving the PVCs, the Jobs
                # and the cluster for inspection is the point of this branch;
                # leaving a worker of shared infrastructure unschedulable is
                # not, and it is not even ours to keep.
                #
                # _cleanup_all_k8s_resources uncordons first "whatever else
                # fails below" -- but this branch skips that method whole, so
                # the uncordon went with it. Run 41015882185 cordoned
                # worker-5 at 08:42:15 for a storage_node_reboot, failed at
                # 08:56:33 before the recovery path uncordoned it, and took
                # this branch. The next bring-up then saw five workers and
                # refused the 2+2 stripe, reporting stripe width rather than
                # a cordon.
                try:
                    left = self.k8s_utils.uncordon_all_workers()
                    if left:
                        self.logger.warning(
                            "[cleanup] uncordoned %s on the way out; the run "
                            "failed between a cordon and its uncordon, and a "
                            "cordon left behind fails the NEXT bring-up",
                            ", ".join(left))
                except Exception as exc:                  # noqa: BLE001
                    self.logger.error(
                        "[cleanup] COULD NOT UNCORDON (%s). The next "
                        "bring-up may refuse on stripe width; uncordon by "
                        "hand before rerunning.", str(exc)[:140])
                self.logger.info(
                    "[cleanup] Skipping resource cleanup to preserve state "
                    "for debugging (cordons excepted, see above)"
                )
                raise AssertionError(f"Stress test failed: {summary}")
            else:
                self._cleanup_all_k8s_resources()



    def _assert_fio_jobs_healthy(self, iteration):
        """Fail on a job that died, without waiting for any job to finish.

        This is the half of validate_fio_jobs() worth keeping once the
        checkpoint stops draining the wave. That method judged a job by
        ``status == "succeeded"``, which answers two questions at once --
        "did it finish?" and "did it finish well?" -- and could only answer
        the first by waiting. Here the first question is not asked: a job
        still doing IO is exactly what a checkpoint should find.

        What it does catch is the case the barrier used to catch and the
        lifecycle deliberately will not: a job that is not running, wrote no
        run summary, and was not evicted by us. rapid_check_and_revive logs
        that and moves on, because relaunching would erase whatever stopped
        it -- correct in the hot path, but a volume in that state has had no
        IO since, and every outage until the next checkpoint lands on an idle
        one. That is a failed run, not a warning.

        Pod phase and reason are included because the usual causes
        (ImagePullBackOff, OOMKilled, a failed mount) are invisible in the
        FIO log, which is the whole reason this is not a log scan.
        """
        dead = []
        for name, rec in self.fio_jobs():
            if self.fio_job_alive(name, rec):
                continue
            if self.rapid_job_finished_cleanly(name, rec):
                continue
            if self.rapid_job_was_evicted(name, rec):
                continue
            job = (rec or {}).get("job_name") or "?"
            detail = {}
            try:
                self._ensure_k8s_utils()
                pod = self.k8s_utils.get_job_pod_name(job)
                if pod:
                    detail = self.k8s_utils.get_pod_status_detail(pod) or {}
            except Exception:                         # noqa: BLE001
                pass
            dead.append(
                f"{name} (job {job}, phase={detail.get('phase')}, "
                f"reason={detail.get('reason')}, "
                f"msg={str(detail.get('message', ''))[:120]!r})")

        if dead:
            raise RuntimeError(
                f"[checkpoint {iteration}] {len(dead)} FIO job(s) stopped "
                f"without an error and without a run summary, and we did not "
                f"evict them. Their volumes have taken no IO since, so the "
                f"outages in this window landed on idle volumes:\n    "
                + "\n    ".join(dead[:8]))

    def restart_fio_for(self, name, record, runtime=None):
        """Relaunch a single job's FIO. Every other job keeps running.

        restart_fio(iteration) restarts them all at once, which is the barrier
        this lifecycle exists to remove. This is the one-job version of the
        same launch, and it deliberately reuses the same helpers so the FIO
        parameters cannot drift apart from the per-iteration path.

        *runtime* is applied. Both _start_client_fio and _build_fio_config now
        take it as an optional argument defaulting to FIO_RUNTIME, so every
        existing caller is unaffected and the rapid lineage can stagger its
        relaunches the way the docker one does.
        """
        self._ensure_k8s_utils()
        record = record if record is not None else {}
        seq = getattr(self, "_rapid_relaunch_seq", 0) + 1
        self._rapid_relaunch_seq = seq

        if getattr(self, "use_client_fio", False):
            client = record.get("client")
            mount_point = record.get("mount_path")
            if not client or not mount_point:
                raise RuntimeError(
                    f"[rapid-fio] cannot relaunch {name}: client={client!r} "
                    f"mount_path={mount_point!r}")
            log_file = f"{self.log_path}/{name}-r{seq}.log"
            # Kill first even though the job is believed finished: a job that
            # ended cleanly can still have a straggler, and two fio processes
            # on one mount would report corruption that is ours, not the
            # product's.
            self._kill_fio_on_client(name, client)
            bs = f"{2 ** random.randint(2, 7)}K"
            try:
                self._run_fio_warmup_ssh(name, client, mount_point, bs)
            except Exception as exc:                  # noqa: BLE001
                self.logger.warning(
                    "[rapid-fio] warmup failed for %s: %s -- launching anyway; "
                    "a missed warmup can only cause a stale-header warning, "
                    "not a missed defect", name, str(exc)[:120])
            record["log_file"] = log_file
            self._start_client_fio(name, client, mount_point, log_file, bs=bs,
                                   runtime=runtime)
            self.logger.info("[rapid-fio] relaunched %s on %s -> %s",
                             name, client, log_file)
            return

        # Job mode: replace the Job and its ConfigMap under fresh names, since
        # a Job's pod template is immutable and a completed Job cannot be
        # restarted in place.
        old_job = record.get("job_name")
        old_cm = record.get("configmap_name")
        new_job = f"fio-{name}-r{seq}"[:60]
        new_cm = f"fiocfg-{name}-r{seq}"[:60]
        if old_job:
            try:
                self.k8s_utils.delete_job(old_job)
            except Exception as exc:                  # noqa: BLE001
                self.logger.warning(
                    "[rapid-fio] could not delete old job %s: %s", old_job,
                    str(exc)[:120])
        if old_cm:
            try:
                self.k8s_utils.delete_configmap(old_cm)
            except Exception:                         # noqa: BLE001
                pass
        # The checkpoint relaunch and the quiesce relaunch both wait here and
        # this one did not, which left the lifecycle path as the only one that
        # could create a replacement while the old VolumeAttachment was still
        # standing. That is a Multi-Attach waiting to happen, and worse, it is
        # the one plausible way the harness could itself produce a verify
        # failure -- so it has to be off the table before a corruption finding
        # can be pinned on the product.
        self._wait_volume_released(name)
        fio_config, warmup_config = self._build_fio_config(name, runtime=runtime)
        nid = record.get("node_id")
        avoid = self._get_k8s_node_for_storage_node(nid) if nid else None
        self.k8s_utils.create_fio_job(
            new_job, name, new_cm, fio_config,
            image=self.FIO_IMAGE,
            cleanup_before_fio=True,
            avoid_node=avoid,
            warmup_config=warmup_config,
        )
        record["job_name"] = new_job
        record["configmap_name"] = new_cm
        self.logger.info("[rapid-fio] relaunched %s as job %s", name, new_job)

    # ── RapidFioLifecycle hooks ──────────────────────────────────────────
    # Two FIO modes live here. With CLIENT_IP set the suite drives fio over
    # ssh on client hosts, exactly as docker does, and the log is a file on
    # the shared mount. Without it fio runs as a k8s Job and the log is inside
    # a pod. fio_log_text is the seam that hides the difference; everything
    # above it is identical.

    def fio_jobs(self):
        """Every PVC and clone currently under FIO."""
        jobs = []
        for name, det in (getattr(self, "pvc_details", None) or {}).items():
            jobs.append((name, det))
        for name, det in (getattr(self, "clone_details", None) or {}).items():
            jobs.append((name, det))
        return jobs

    def fio_log_path(self, name, record):
        """Only meaningful in client mode; Job mode reads pod logs instead."""
        if not getattr(self, "use_client_fio", False):
            return None
        return (record or {}).get("log_file")

    def fio_log_text(self, name, record):
        if getattr(self, "use_client_fio", False):
            return super().fio_log_text(name, record)
        job = (record or {}).get("job_name")
        if not job:
            return ""
        try:
            self._ensure_k8s_utils()
            out = []
            for pod in (self.k8s_utils.get_job_pod_names(job) or []):
                out.append(self.k8s_utils.get_pod_logs(pod, tail=2000) or "")
            return "\n".join(out)
        except Exception as exc:                      # noqa: BLE001
            self.logger.warning("[rapid-fio] could not read logs for %s: %s",
                                name, str(exc)[:120])
            return ""

    def fio_error_text(self, name, record):
        """All containers, not just the benchmark.

        The warmup is an init container, and `kubectl logs <pod>` without -c
        never returns it. It wrote 24 GiB over 8m19s in run 41015882185 while
        nodes were being shut down and rebooted under it, and not one line of
        its output was ever read.
        """
        if getattr(self, "use_client_fio", False):
            return super().fio_error_text(name, record)
        job = (record or {}).get("job_name")
        if not job:
            return ""
        try:
            self._ensure_k8s_utils()
            out = []
            for pod in (self.k8s_utils.get_job_pod_names(job) or []):
                out.append(
                    self.k8s_utils.get_pod_logs_all_containers(pod) or "")
            return chr(10).join(out)
        except Exception as exc:                      # noqa: BLE001
            self.logger.warning(
                "[rapid-fio] could not read every container's log for %s: "
                "%s", name, str(exc)[:120])
            return ""

    def fio_job_alive(self, name, record):
        """Is this job still doing IO?

        Unknown counts as alive in both modes. A job reported dead because one
        ssh or kubectl call failed would be relaunched on top of one that is
        still writing, which is worse than checking again next cycle.
        """
        if getattr(self, "use_client_fio", False):
            client = (record or {}).get("client")
            if not client:
                return False
            try:
                out, _err = self.ssh_obj.exec_command(
                    node=client,
                    command=(f"sudo tmux list-sessions -F '#S' 2>/dev/null "
                             f"| grep -qx '[f]io_{name}_fio' && echo ALIVE "
                             f"|| echo GONE"),
                    timeout=60, max_retries=1)
                return "ALIVE" in (out or "")
            except Exception:                         # noqa: BLE001
                return True
        job = (record or {}).get("job_name")
        if not job:
            return False
        try:
            self._ensure_k8s_utils()
            # .status.active, not "does it have pods": a Job that finished
            # keeps its pod in Completed state forever, so pod existence
            # would report every finished job as still running and nothing
            # would ever be relaunched.
            return self.k8s_utils.job_active(job)
        except Exception:                             # noqa: BLE001
            return True

    def rapid_job_was_evicted(self, name, record):
        """True when this Job has no pod left, or its pod was Evicted.

        storage_node_reboot cordons and drains the worker, which evicts the
        FIO pod; with restartPolicy: Never and backoffLimit: 0 the Job never
        gets another one. The Job object survives with zero pods, which is
        indistinguishable from a silent death by log alone -- and is in fact
        our own doing.

        Zero pods counts as evicted: whether the drain evicted it or the pod
        was collected afterwards, the log is gone either way and there is no
        evidence left for the cautious path to protect.
        """
        if getattr(self, "use_client_fio", False):
            return False
        job = (record or {}).get("job_name")
        if not job:
            return False
        try:
            self._ensure_k8s_utils()
            pods = self.k8s_utils.get_job_pod_names(job) or []
            if not pods:
                return True
            for pod in pods:
                detail = self.k8s_utils.get_pod_status_detail(pod) or {}
                reason = f"{detail.get('reason', '')} {detail.get('message', '')}"
                if "evict" in reason.lower():
                    return True
        except Exception as exc:                      # noqa: BLE001
            # Unknown is not "we did it": fall back to the cautious path
            # rather than relaunch over something we cannot account for.
            self.logger.warning(
                "[rapid-fio] could not tell whether %s was evicted (%s); "
                "treating it as a silent death", name, str(exc)[:120])
            return False
        return False

    def fio_relaunch(self, name, record, runtime):
        """Start this one job again.

        Deliberately delegates to restart_fio_for rather than reimplementing
        the launch: the FIO parameters live in one place and a lifecycle that
        drifted from them would be measuring something else.
        """
        if hasattr(self, "restart_fio_for"):
            return self.restart_fio_for(name, record, runtime)
        raise NotImplementedError(
            "[rapid-fio] k8s needs restart_fio_for(name, record, runtime) to "
            "relaunch a single job; restart_fio(iteration) restarts them all "
            "and would defeat the point of a per-job lifecycle.")

class K8sNativeQuickFailoverTest(K8sNativeBasicFailoverTest):
    """Quick K8s-native failover test for Talos environments.

    Identical to K8sNativeBasicFailoverTest but limited to a fixed number
    of outage iterations (default 2).  Useful for local/CI validation on
    Talos clusters where a full stress run is not needed.

    Selectable via: --testname K8sNativeQuickFailover
    Override iterations with env var: K8S_QUICK_ITERATIONS=3
    """

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.test_name = "k8s_native_quick_failover"
        self.max_iterations = int(
            os.environ.get("K8S_QUICK_ITERATIONS", "2")
        )

    def run(self):
        """Run the basic failover test with a capped iteration count."""
        self._ensure_k8s_utils()
        self._initialize_outage_log()
        self.start_nvme_iostat_monitor()
        self.logger.info(
            f"=== Starting K8sNativeQuickFailoverTest "
            f"(max {self.max_iterations} iterations) ==="
        )

        # ── Cluster config ──
        cluster_details = self.sbcli_utils.get_cluster_details()
        self.max_fault_tolerance = cluster_details.get(
            "max_fault_tolerance", 1
        )
        self.logger.info(
            f"Cluster max_fault_tolerance: {self.max_fault_tolerance}"
        )
        if self.npcs == 1:
            self.npcs = self.max_fault_tolerance
        if self.npcs > self.max_fault_tolerance:
            self.logger.warning(
                f"npcs={self.npcs} exceeds max_fault_tolerance="
                f"{self.max_fault_tolerance} — cluster may not "
                f"survive all simultaneous outages!"
            )
        if self.max_fault_tolerance >= 2:
            self.logger.info(
                f"FTT={self.max_fault_tolerance} — outage "
                f"candidates include ALL nodes"
            )
        self.logger.info(
            f"Running with npcs={self.npcs} simultaneous outages"
        )
        self._drop_outage_types_needing_force()

        # ── Clean slate ──
        try:
            self.sbcli_utils.delete_all_clones()
        except Exception:
            pass
        try:
            self.sbcli_utils.delete_all_snapshots()
        except Exception:
            pass
        try:
            self.sbcli_utils.delete_all_lvols()
        except Exception:
            pass
        try:
            self.sbcli_utils.delete_storage_pool(self.pool_name)
        except Exception:
            pass
        actual_pool = self.sbcli_utils.add_storage_pool(pool_name=self.pool_name)
        if actual_pool and actual_pool != self.pool_name:
            self.logger.info(f"Pool name resolved: {self.pool_name!r} -> {actual_pool!r}")
            self.pool_name = actual_pool

        cluster_id = self.cluster_id or ""
        self.k8s_utils.create_storage_class(
            name=self.STORAGE_CLASS_NAME,
            cluster_id=cluster_id,
            pool_name=self.pool_name,
            ndcs=self.ndcs,
            npcs=self.npcs,
        )
        self.k8s_utils.create_storage_class(
            name=self.XFS_STORAGE_CLASS_NAME,
            cluster_id=cluster_id,
            pool_name=self.pool_name,
            ndcs=self.ndcs,
            npcs=self.npcs,
            fs_type="xfs",
        )
        self.k8s_utils.delete_volume_snapshot_class(self.SNAPSHOT_CLASS_NAME)
        self.k8s_utils.create_volume_snapshot_class(self.SNAPSHOT_CLASS_NAME)
        sleep_n_sec(5)

        # Populate storage node maps
        storage_nodes = self.sbcli_utils.get_storage_nodes()
        for result in storage_nodes["results"]:
            self.sn_nodes.append(result["uuid"])
            self.sn_nodes_with_sec.append(result["uuid"])
            self.sn_primary_secondary_map[result["uuid"]] = result["secondary_node_id"]
        self.logger.info(
            f"Storage nodes: {len(self.sn_nodes)}, "
            f"secondary map: {self.sn_primary_secondary_map}"
        )

        # ── One-time setup: Create PVCs (1 per node, pinned) ──
        self.total_pvcs = len(self.sn_nodes)
        self._compute_fio_size(extra_jobs=self.total_pvcs)
        self.logger.info(f"Creating {self.total_pvcs} PVCs (1 per node, pinned)")
        self.create_pvcs_with_fio(self.total_pvcs, node_ids=list(self.sn_nodes))
        sleep_n_sec(30)
        self._ensure_per_node_coverage()

        # ── One-time setup: Create snapshots + clones ──
        self.logger.info(f"Creating {self.num_clones} snapshots + clones (with FIO file cleanup)")
        self.create_snapshots_and_clones_with_cleanup(self.num_clones)
        sleep_n_sec(30)

        # ── Outage loop (capped at max_iterations) ──
        iteration = 1
        test_failed = False
        try:
            while iteration <= self.max_iterations:
                self.logger.info(
                    f"=== Iteration {iteration}/{self.max_iterations} ==="
                )

                # Start background IO stats validation
                validation_thread = threading.Thread(
                    target=self.validate_iostats_continuously, daemon=True
                )
                validation_thread.start()

                if iteration > 1:
                    self._compute_fio_size()
                    self.restart_fio(iteration)

                # Outage phase
                outage_events = self.perform_n_plus_k_outages()
                sleep_n_sec(280)

                # Recovery phase: bring all nodes online
                for node, outage_type, node_outage_dur in outage_events:
                    self.current_outage_node = node
                    if outage_type == "container_stop" and self.npcs > 1:
                        self.restart_nodes_after_failover(outage_type, restart=True)
                    else:
                        self.restart_nodes_after_failover(outage_type)
                    self.logger.info("Waiting for fallback recovery.")
                    sleep_n_sec(100)

                # Health check after all nodes are online
                for node, outage_type, node_outage_dur in outage_events:
                    try:
                        self.sbcli_utils.wait_for_health_status(node, True, timeout=300)
                    except Exception as exc:
                        self.logger.warning(f"Health check did not pass for {node}: {exc}")

                self.collect_outage_diagnostics("post_recovery")

                # Process deferred operations
                if self.use_client_fio:
                    try:
                        self.retry_failed_nvme_connects()
                    except AssertionError as exc:
                        self.logger.error(f"[iteration {iteration}] {exc}")
                        test_failed = True
                    self.retry_failed_secondary_connects()
                self.validate_pending_deletions()

                # Validation phase
                sleep_n_sec(120)
                self.check_core_dump()

                time_duration = self.common_utils.calculate_time_duration(
                    start_timestamp=self.outage_start_time,
                    end_timestamp=self.outage_end_time,
                )
                try:
                    self.common_utils.validate_io_stats(
                        cluster_id=self.cluster_id,
                        start_timestamp=self.outage_start_time,
                        end_timestamp=self.outage_end_time,
                        time_duration=time_duration,
                        warn_only=True,
                    )
                except AssertionError as exc:
                    self.logger.error(
                        f"[iteration {iteration}] IO validation failed — "
                        f"zero IO detected: {exc}"
                    )
                    test_failed = True
                self.validate_migration_for_node(self.outage_start_time, 2000, None, 60)
                self.wait_for_fio_complete()
                self.validate_fio_jobs()

                self.logger.info(
                    f"=== Iteration {iteration}/{self.max_iterations} complete ==="
                )
                self.collect_outage_diagnostics(f"end_iteration_{iteration}")

                if test_failed:
                    self.logger.error(
                        f"[iteration {iteration}] Test marked as FAILED — "
                        f"stopping stress loop"
                    )
                    break

                iteration += 1

            if not test_failed:
                self.logger.info(
                    f"=== All {self.max_iterations} iterations completed "
                    f"successfully ==="
                )

        except Exception:
            test_failed = True
            raise
        finally:
            if test_failed:
                self.logger.info("[cleanup] Test failed — skipping resource cleanup to preserve state for debugging")
                raise AssertionError("Quick failover test failed — see errors above")
            else:
                self._cleanup_all_k8s_resources()


class K8sNativeScaleBreakTest(K8sNativeFailoverTest):
    """Scale-out breaking-point test: double pod count each iteration until failure.

    Iteration 1: 4 pods with FIO → single node outage (7.5 min) → validate
    Iteration 2: 8 pods  → outage → validate
    Iteration 3: 16 pods → outage → validate
    ...continues until PVC provisioning, FIO, or cluster health fails.

    FIO parameters (per requirement):
      - block size: random 4K-128K
      - r/w mix: 70/30
      - iodepth: 32
      - numjobs: 1 (one job per PVC to stay within capacity)
      - max_latency: suite-wide (utils.fio_defaults.FIO_MAX_LATENCY)
      - runtime: 15 min per iteration
      - no verify (scale test, not integrity test)
    """

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.test_name = "k8s_native_scale_break"

        # PVC sizing: small PVCs since we may create 256+
        self.pvc_size = "20Gi"
        self.int_pvc_size = 20

        # FIO: fixed runtime, aggressive params — one job per PVC to avoid
        # exceeding PVC capacity (size is per-job, so numjobs>1 multiplies it)
        self.fio_num_jobs = 1
        self.FIO_RUNTIME = 900          # 15 min, fixed
        self.fio_size = "8G"            # default; _compute_fio_size scales it

        # Scale parameters
        self.initial_pod_count = int(
            os.environ.get("SCALE_BREAK_INITIAL_PODS", "4")
        )

        # Outage: single node, 7.5 min offline
        self.npcs = 1
        self.OUTAGE_DURATION = 450      # 7.5 min

        # graceful_shutdown and operator_shutdown are safe for FIO pods on
        # same worker (they shut down the storage node process, not the K8s
        # worker itself).
        self.outage_types = ["graceful_shutdown", "operator_shutdown"]
        self.outage_types2 = ["graceful_shutdown", "operator_shutdown"]
        # TODO: Add "container_stop" and "interface_full_network_interrupt"
        #       when running on OpenShift (separated compute/storage workers).
        #       Network outage on a worker kills FIO pods there → false failure.

        # No lvol cap — we WANT to push to breaking
        self.MAX_TOTAL_LVOLS = 9999

        # Parallel PVC creation config
        self.CREATE_BATCH_SIZE = 50       # PVCs per batch
        self.CREATE_MAX_WORKERS = 10      # threads per batch
        self.CREATE_BATCH_PAUSE = 10      # seconds between batches
        self.BOUND_WAIT_TIMEOUT = 3600    # 1h hard cap for all PVCs to bind
        self.BOUND_STALL_TIMEOUT = 300    # stop if no new PVCs bind for 5 min
        self.BOUND_POLL_INTERVAL = 15     # seconds between bound checks
        self.FIO_START_WORKERS = 10       # threads for FIO job creation

        # Per-iteration results tracking
        self.iteration_results: list[dict] = []

    # ── FIO config ────────────────────────────────────────────────────────

    def _build_fio_config(self, name: str,
                          runtime: int | None = None) -> tuple[str, str | None]:
        """Build FIO config for scale-break test.

        Key differences from parent:
          - rwmixread=70 (parent: 50)
          - iodepth=32  (parent: 1)
          - max_latency: suite-wide, same as parent
          - No verify, no warmup
        """
        bs = f"{2 ** random.randint(2, 7)}k"
        run_id = _rand_seq(6)

        main_config = (
            f"[global]\n"
            f"name={name}-fio\n"
            f"filename_format=/spdkvol/fio-{run_id}.$jobnum\n"
            f"rw=randrw\n"
            f"rwmixread=70\n"
            f"bs={bs}\n"
            f"iodepth=32\n"
            f"direct=1\n"
            f"ioengine=libaio\n"
            f"size={self.fio_size}\n"
            f"numjobs={self.fio_num_jobs}\n"
            f"time_based\n"
            f"runtime={runtime or self.FIO_RUNTIME}\n"
            f"group_reporting\n"
            f"max_latency={FIO_MAX_LATENCY}\n"
            f"write_iolog=/spdkvol/{name}-iolog.log\n"
            f"log_avg_msec=1000\n"
            f"write_bw_log=/spdkvol/{name}-fio\n"
            f"write_lat_log=/spdkvol/{name}-fio\n"
            f"write_iops_log=/spdkvol/{name}-fio\n"
            f"\n"
            f"[job1]\n"
        )

        # No warmup: no verify headers to pre-fill
        return main_config, None

    def _compute_fio_size(self, extra_jobs: int = 0) -> str:
        """Compute fio_size dynamically but keep FIO_RUNTIME fixed at 900s."""
        saved_runtime = self.FIO_RUNTIME
        result = super()._compute_fio_size(extra_jobs)
        self.FIO_RUNTIME = saved_runtime
        return result

    # ── Parallel PVC creation ─────────────────────────────────────────────

    def create_pvcs_with_fio(self, count: int, node_ids: list[str] | None = None,
                             storage_class: str | None = None):
        """Create PVCs and start FIO using parallel batches.

        Overrides the parent's sequential loop with a 3-phase approach:
          A. Fire PVCs in parallel batches (ThreadPoolExecutor)
          B. Bulk wait for Bound (single kubectl query per poll)
          C. Start FIO jobs in parallel
        """
        self._ensure_k8s_utils()
        existing_count = len(self.pvc_details)

        # ── Generate PVC names and StorageClass assignments ──
        pvc_specs: list[tuple[str, str, str]] = []  # (name, sc, fs_type)
        for i in range(count):
            pvc_name = f"pvc-{_rand_seq(12)}"
            if storage_class:
                sc_name = storage_class
            elif self.tls_enabled and (existing_count + i) % 2 == 1:
                sc_name = self.CRYPTO_STORAGE_CLASS_NAME
            else:
                sc_name = random.choice([
                    self.STORAGE_CLASS_NAME,
                    self.XFS_STORAGE_CLASS_NAME,
                ])
            fs_type = "xfs" if sc_name == self.XFS_STORAGE_CLASS_NAME else "ext4"
            pvc_specs.append((pvc_name, sc_name, fs_type))

        pvc_names = [s[0] for s in pvc_specs]
        # Map name → (sc, fs_type) for Phase C
        sc_map = {s[0]: (s[1], s[2]) for s in pvc_specs}

        # ── Phase A: Fire PVCs in parallel batches ──
        self.logger.info(
            f"[scale_break] Phase A: Firing {count} PVCs in batches of "
            f"{self.CREATE_BATCH_SIZE} (workers={self.CREATE_MAX_WORKERS})"
        )
        fired: list[str] = []
        errors = 0

        for batch_start in range(0, len(pvc_names), self.CREATE_BATCH_SIZE):
            batch = pvc_names[batch_start:batch_start + self.CREATE_BATCH_SIZE]
            with ThreadPoolExecutor(
                max_workers=self.CREATE_MAX_WORKERS
            ) as pool:
                futures = {}
                for name in batch:
                    target_node = None
                    if node_ids:
                        idx = pvc_names.index(name)
                        if idx < len(node_ids):
                            target_node = node_ids[idx]
                    sc_name = sc_map[name][0]
                    futures[pool.submit(
                        self.k8s_utils.create_pvc,
                        name, self.pvc_size, sc_name,
                        node_id=target_node,
                    )] = name
                for f in as_completed(futures, timeout=300):
                    name = futures[f]
                    try:
                        f.result(timeout=60)
                        fired.append(name)
                    except Exception as exc:
                        errors += 1
                        self.logger.warning(
                            f"[scale_break] PVC fire failed for "
                            f"{name}: {exc}"
                        )

            done = min(batch_start + len(batch), len(pvc_names))
            self.logger.info(
                f"[scale_break] Phase A: Fired {done}/{count} "
                f"(ok={len(fired)}, errors={errors})"
            )
            # Pause between batches (not after last)
            if batch_start + self.CREATE_BATCH_SIZE < len(pvc_names):
                time.sleep(self.CREATE_BATCH_PAUSE)

        self.logger.info(
            f"[scale_break] Phase A done: {len(fired)}/{count} PVCs fired"
        )
        if not fired:
            return

        # ── Phase B: Bulk wait for Bound ──
        self.logger.info(
            f"[scale_break] Phase B: Waiting for {len(fired)} PVCs to "
            f"bind (timeout={self.BOUND_WAIT_TIMEOUT}s, "
            f"stall={self.BOUND_STALL_TIMEOUT}s)"
        )
        ns = self.k8s_utils.namespace
        deadline = time.time() + self.BOUND_WAIT_TIMEOUT
        target = set(fired)
        bound: set[str] = set()
        last_progress_time = time.time()
        last_bound_count = 0

        while time.time() < deadline and len(bound) < len(target):
            try:
                out, _ = self.k8s_utils._exec_kubectl(
                    f"kubectl get pvc -n {ns} --no-headers "
                    f"-o custom-columns=NAME:.metadata.name,"
                    f"STATUS:.status.phase "
                    f"2>/dev/null || true",
                    supress_logs=True,
                )
                for line in (out or "").strip().splitlines():
                    parts = line.split()
                    if (len(parts) >= 2 and parts[1] == "Bound"
                            and parts[0] in target):
                        bound.add(parts[0])
            except Exception as exc:
                self.logger.warning(
                    f"[scale_break] Bulk PVC query failed: {exc}"
                )

            current_count = len(bound)
            pending = len(target) - current_count

            if current_count > last_bound_count:
                last_progress_time = time.time()
                last_bound_count = current_count

            if pending > 0:
                stall_elapsed = round(time.time() - last_progress_time)
                self.logger.info(
                    f"[scale_break] Phase B: {current_count}/{len(target)} "
                    f"Bound, {pending} pending "
                    f"(stall={stall_elapsed}s/{self.BOUND_STALL_TIMEOUT}s)"
                )
                if stall_elapsed >= self.BOUND_STALL_TIMEOUT:
                    self.logger.warning(
                        f"[scale_break] Binding stalled — no new PVCs "
                        f"bound for {stall_elapsed}s, stopping wait"
                    )
                    break
                time.sleep(self.BOUND_POLL_INTERVAL)

        self.logger.info(
            f"[scale_break] Phase B done: {len(bound)}/{len(target)} Bound"
        )

        # Clean up unbound PVCs
        unbound = target - bound
        if unbound:
            self.logger.warning(
                f"[scale_break] Cleaning up {len(unbound)} unbound PVCs"
            )
            for name in unbound:
                try:
                    self.k8s_utils.delete_pvc(name)
                except Exception:
                    pass

        if not bound:
            return

        # ── Phase C: Start FIO jobs in parallel ──
        fio_timeout = max(600, len(bound) * 5)
        self.logger.info(
            f"[scale_break] Phase C: Starting FIO jobs on "
            f"{len(bound)} bound PVCs "
            f"(workers={self.FIO_START_WORKERS}, "
            f"timeout={fio_timeout}s)"
        )
        details_lock = threading.Lock()

        def _start_fio_for_pvc(pvc_name: str):
            sc_name, fs_type = sc_map[pvc_name]
            job_name = f"fio-{pvc_name}"
            cm_name = f"fiocfg-{pvc_name}"

            node_id = self._get_pvc_node_id(pvc_name)
            avoid = (
                self._get_k8s_node_for_storage_node(node_id)
                if node_id else None
            )
            fio_config, warmup_config = self._build_fio_config(pvc_name)
            try:
                self.k8s_utils.create_fio_job(
                    job_name, pvc_name, cm_name, fio_config,
                    image=self.FIO_IMAGE,
                    avoid_node=avoid,
                    warmup_config=warmup_config,
                )
            except Exception as exc:
                self.logger.warning(
                    f"[scale_break] FIO Job creation failed for "
                    f"{pvc_name}: {exc}"
                )

            with details_lock:
                self.pvc_details[pvc_name] = {
                    "job_name": job_name,
                    "configmap_name": cm_name,
                    "snapshots": [],
                    "node_id": node_id,
                    "storage_class": sc_name,
                    "fs_type": fs_type,
                }
                if node_id:
                    self.node_vs_pvc.setdefault(
                        node_id, []
                    ).append(pvc_name)

        with ThreadPoolExecutor(
            max_workers=self.FIO_START_WORKERS
        ) as pool:
            fio_futures = {
                pool.submit(_start_fio_for_pvc, name): name
                for name in sorted(bound)
            }
            for f in as_completed(fio_futures, timeout=fio_timeout):
                name = fio_futures[f]
                try:
                    f.result(timeout=120)
                except Exception as exc:
                    self.logger.warning(
                        f"[scale_break] FIO start failed for "
                        f"{name}: {exc}"
                    )

        self.logger.info(
            f"[scale_break] Phase C done: {len(self.pvc_details)} PVCs "
            f"with FIO jobs registered"
        )
        self.k8s_utils.log_fio_pvc_mapping(
            self.pvc_details, self.clone_details,
            snapshot_details=self.snapshot_details,
        )

    # ── Outage helpers ────────────────────────────────────────────────────

    def _perform_single_outage(self) -> tuple[str, str]:
        """Pick one random storage node and trigger an outage.

        Returns (node_uuid, outage_type)
        """
        node = random.choice(list(self.sn_nodes))
        outage_type = random.choice(self.outage_types2)

        self.current_outage_node = node
        self.current_outage_nodes = [node]

        self.logger.info(
            f"[scale_break] Triggering {outage_type} on node {node}"
        )
        self.collect_outage_diagnostics(f"pre_outage_{node[:8]}")
        self.outage_start_time = int(datetime.now().timestamp())

        if outage_type == "operator_shutdown":
            self._operator_shutdown_node(node)
        else:
            self._graceful_shutdown_node(node)
        self.log_outage_event(node, outage_type, "Outage started")

        return node, outage_type

    def _recover_node(self, node: str, outage_type: str):
        """Recover node after the outage duration has elapsed."""
        self.logger.info(
            f"[scale_break] Recovering node {node} from {outage_type}"
        )
        self.restart_nodes_after_failover(outage_type)

        try:
            self.sbcli_utils.wait_for_health_status(node, True, timeout=300)
        except Exception as exc:
            self.logger.warning(
                f"[scale_break] Health check did not pass for {node}: {exc}"
            )

        self.outage_end_time = int(datetime.now().timestamp())
        self.collect_outage_diagnostics("post_recovery")

    # ── Summary ───────────────────────────────────────────────────────────

    def _log_scale_break_summary(self, break_reason: str | None,
                                capacity_reached: bool = False):
        """Log a formatted summary table of all iterations."""
        all_passed = all(
            r["status"] == "PASS" for r in self.iteration_results
        )
        self.logger.info("=" * 70)
        if capacity_reached and all_passed:
            self.logger.info(
                "SCALE BREAK TEST SUMMARY — PASSED (capacity reached)"
            )
        elif all_passed:
            self.logger.info("SCALE BREAK TEST SUMMARY — PASSED")
        else:
            self.logger.info("SCALE BREAK TEST SUMMARY — FAILED")
        self.logger.info("=" * 70)
        self.logger.info(
            f"{'Iter':<6} {'Pods':<8} {'Status':<8} {'Duration':<12} Reason"
        )
        self.logger.info("-" * 70)
        for r in self.iteration_results:
            self.logger.info(
                f"{r['iteration']:<6} {r['pod_count']:<8} {r['status']:<8} "
                f"{r['duration_s']}s{'':<7} {r['reason']}"
            )
        self.logger.info("-" * 70)
        if capacity_reached and all_passed:
            max_pods = max(
                (r["pod_count"] for r in self.iteration_results), default=0
            )
            self.logger.info(
                f"MAX LVOL REACHED: {max_pods} lvols — "
                f"all passed final FIO validation"
            )
        elif break_reason:
            self.logger.info(f"BREAKING POINT: {break_reason}")
        else:
            self.logger.info(
                "Test did not reach a breaking point (manual stop?)"
            )
        self.logger.info("=" * 70)

    # ── Main loop ─────────────────────────────────────────────────────────

    def run(self):
        self._ensure_k8s_utils()
        self._initialize_outage_log()
        self.start_nvme_iostat_monitor()
        self.logger.info("=== Starting K8sNativeScaleBreakTest ===")

        # ── Cluster config ──
        cluster_details = self.sbcli_utils.get_cluster_details()
        self.max_fault_tolerance = cluster_details.get(
            "max_fault_tolerance", 1
        )
        self.logger.info(
            f"Cluster max_fault_tolerance: {self.max_fault_tolerance}"
        )

        # ── Clean slate ──
        for cleanup_fn in (
            self.sbcli_utils.delete_all_clones,
            self.sbcli_utils.delete_all_snapshots,
            self.sbcli_utils.delete_all_lvols,
        ):
            try:
                cleanup_fn()
            except Exception:
                pass
        try:
            self.sbcli_utils.delete_storage_pool(self.pool_name)
        except Exception:
            pass
        pool_test = self.sbcli_utils.add_storage_pool(
            pool_name=self.pool_name
        )
        if pool_test and pool_test != self.pool_name:
            self.pool_name = pool_test

        cluster_id = self.cluster_id or ""
        self.k8s_utils.create_storage_class(
            name=self.STORAGE_CLASS_NAME,
            cluster_id=cluster_id,
            pool_name=self.pool_name,
            ndcs=self.ndcs,
            npcs=self.npcs,
        )
        self.k8s_utils.create_storage_class(
            name=self.XFS_STORAGE_CLASS_NAME,
            cluster_id=cluster_id,
            pool_name=self.pool_name,
            ndcs=self.ndcs,
            npcs=self.npcs,
            fs_type="xfs",
        )
        if self.tls_enabled:
            self.sbcli_utils.ensure_pool_exists(
                self.CRYPTO_POOL_NAME,
                cluster_id=self.cluster_id,
                encryption=True,
            )
            self.k8s_utils.create_storage_class(
                name=self.CRYPTO_STORAGE_CLASS_NAME,
                cluster_id=cluster_id,
                pool_name=self.CRYPTO_POOL_NAME,
                ndcs=self.ndcs,
                npcs=self.npcs,
                encryption=True,
            )
        sleep_n_sec(5)

        # Populate storage node maps
        storage_nodes = self.sbcli_utils.get_storage_nodes()
        for result in storage_nodes["results"]:
            self.sn_nodes.append(result["uuid"])
            self.sn_nodes_with_sec.append(result["uuid"])
            self.sn_primary_secondary_map[result["uuid"]] = (
                result["secondary_node_id"]
            )
        self.logger.info(
            f"Storage nodes: {len(self.sn_nodes)}, "
            f"secondary map: {self.sn_primary_secondary_map}"
        )

        # ── Scale-break iteration loop ──
        iteration = 1
        target_pods = self.initial_pod_count
        test_failed = False
        break_reason = None
        capacity_reached = False

        try:
            while True:
                iter_start = time.time()
                self.logger.info(
                    f"=== Iteration {iteration}: target {target_pods} pods ==="
                )

                # ── Phase 1: Scale up PVCs ──
                current_count = len(self.pvc_details)
                new_count = target_pods - current_count
                if new_count > 0:
                    self.logger.info(
                        f"[scale_break] Creating {new_count} new PVCs "
                        f"({current_count} existing + {new_count} = "
                        f"{target_pods} target)"
                    )
                    self._compute_fio_size(extra_jobs=new_count)
                    try:
                        self.create_pvcs_with_fio(new_count)
                    except Exception as exc:
                        break_reason = (
                            f"PVC/FIO setup failed at {target_pods} pods: "
                            f"{exc}"
                        )
                        self.logger.error(
                            f"[scale_break] BREAK: {break_reason}"
                        )
                        test_failed = True
                        break

                actual_count = len(self.pvc_details)
                if actual_count < target_pods:
                    # Capacity exhaustion — not a failure yet.
                    # Run a final FIO validation on all existing lvols
                    # to determine pass/fail.
                    capacity_reached = True
                    break_reason = (
                        f"Capacity reached: "
                        f"{actual_count}/{target_pods} PVCs created"
                    )
                    self.logger.info(
                        f"[scale_break] {break_reason} — "
                        f"running final FIO validation on "
                        f"{actual_count} existing lvols"
                    )
                    break

                # Restart FIO on ALL PVCs for synchronized start
                if iteration > 1:
                    self._compute_fio_size()
                    self.restart_fio(iteration=iteration)

                self.logger.info(
                    f"[scale_break] {actual_count} PVCs with FIO running "
                    f"(fio_size={self.fio_size}, "
                    f"runtime={self.FIO_RUNTIME}s)"
                )
                sleep_n_sec(30)

                # ── Phase 2: Trigger single node outage ──
                node, outage_type = self._perform_single_outage()

                # ── Phase 3: Node offline for 7.5 min ──
                self.logger.info(
                    f"[scale_break] Sleeping {self.OUTAGE_DURATION}s "
                    f"during outage..."
                )
                sleep_n_sec(self.OUTAGE_DURATION)

                # ── Phase 4: Recover node ──
                self._recover_node(node, outage_type)

                # ── Phase 5: Wait for FIO completion ──
                fio_timeout = self.FIO_RUNTIME + 600
                try:
                    failed_jobs = self.wait_for_fio_complete(
                        timeout=fio_timeout
                    )
                except Exception as exc:
                    break_reason = (
                        f"FIO wait timed out at {target_pods} pods: {exc}"
                    )
                    self.logger.error(
                        f"[scale_break] BREAK: {break_reason}"
                    )
                    test_failed = True
                    break

                if failed_jobs:
                    break_reason = (
                        f"FIO jobs failed/stuck at {target_pods} pods: "
                        f"{len(failed_jobs)} jobs — "
                        f"{sorted(failed_jobs)[:5]}"
                    )
                    self.logger.error(
                        f"[scale_break] BREAK: {break_reason}"
                    )
                    test_failed = True
                    break

                # ── Phase 6: Validate ──
                fio_failed = False
                try:
                    self.validate_fio_jobs()
                except (RuntimeError, AssertionError) as exc:
                    break_reason = (
                        f"FIO validation failed at {target_pods} pods: "
                        f"{exc}"
                    )
                    self.logger.error(
                        f"[scale_break] BREAK: {break_reason}"
                    )
                    fio_failed = True
                    test_failed = True

                try:
                    self.check_core_dump()
                except Exception as exc:
                    if not break_reason:
                        break_reason = (
                            f"Core dump at {target_pods} pods: {exc}"
                        )
                    self.logger.error(
                        f"[scale_break] Core dump at "
                        f"{target_pods}: {exc}"
                    )
                    test_failed = True

                if self.outage_start_time and self.outage_end_time:
                    time_duration = (
                        self.common_utils.calculate_time_duration(
                            start_timestamp=self.outage_start_time,
                            end_timestamp=self.outage_end_time,
                        )
                    )
                    try:
                        self.common_utils.validate_io_stats(
                            cluster_id=self.cluster_id,
                            start_timestamp=self.outage_start_time,
                            end_timestamp=self.outage_end_time,
                            time_duration=time_duration,
                            warn_only=True,
                        )
                    except AssertionError as exc:
                        self.logger.warning(
                            f"[scale_break] IO stats warning at "
                            f"{target_pods}: {exc}"
                        )

                iter_duration = int(time.time() - iter_start)
                self.iteration_results.append({
                    "iteration": iteration,
                    "pod_count": target_pods,
                    "status": (
                        "FAIL" if (fio_failed or test_failed) else "PASS"
                    ),
                    "duration_s": iter_duration,
                    "reason": break_reason or "OK",
                })

                self.logger.info(
                    f"=== Iteration {iteration} complete: "
                    f"{target_pods} pods, "
                    f"{'FAIL' if test_failed else 'PASS'}, "
                    f"{iter_duration}s ==="
                )
                self.collect_outage_diagnostics(
                    f"end_iteration_{iteration}_{target_pods}pods"
                )

                if test_failed:
                    break

                # Double for next iteration
                iteration += 1
                target_pods *= 2

            # ── Final FIO validation when capacity was reached ──
            if capacity_reached and not test_failed:
                actual_count = len(self.pvc_details)
                self.logger.info(
                    f"[scale_break] Capacity reached at {actual_count} "
                    f"lvols — restarting FIO on all existing lvols for "
                    f"final validation"
                )
                self._compute_fio_size()
                self.restart_fio(iteration=iteration)
                sleep_n_sec(30)

                fio_timeout = self.FIO_RUNTIME + 600
                try:
                    failed_jobs = self.wait_for_fio_complete(
                        timeout=fio_timeout
                    )
                except Exception as exc:
                    break_reason = (
                        f"Final FIO wait failed after capacity reached: "
                        f"{exc}"
                    )
                    self.logger.error(
                        f"[scale_break] {break_reason}"
                    )
                    test_failed = True

                if not test_failed and failed_jobs:
                    break_reason = (
                        f"Final FIO jobs failed/stuck after capacity "
                        f"reached: {len(failed_jobs)} jobs — "
                        f"{sorted(failed_jobs)[:5]}"
                    )
                    self.logger.error(
                        f"[scale_break] {break_reason}"
                    )
                    test_failed = True

                if not test_failed:
                    try:
                        self.validate_fio_jobs()
                    except (RuntimeError, AssertionError) as exc:
                        break_reason = (
                            f"Final FIO validation failed after capacity "
                            f"reached: {exc}"
                        )
                        self.logger.error(
                            f"[scale_break] {break_reason}"
                        )
                        test_failed = True

                if not test_failed:
                    try:
                        self.check_core_dump()
                    except Exception as exc:
                        break_reason = (
                            f"Core dump after capacity reached: {exc}"
                        )
                        self.logger.error(
                            f"[scale_break] {break_reason}"
                        )
                        test_failed = True

                # Record final validation iteration
                iter_duration = int(time.time() - iter_start)
                status = "FAIL" if test_failed else "PASS"
                self.iteration_results.append({
                    "iteration": iteration,
                    "pod_count": actual_count,
                    "status": status,
                    "duration_s": iter_duration,
                    "reason": (
                        break_reason if test_failed
                        else f"CAPACITY REACHED — all {actual_count} "
                             f"lvols passed final FIO validation"
                    ),
                })

                if not test_failed:
                    self.logger.info(
                        f"=== PASS: Capacity reached at {actual_count} "
                        f"lvols — all existing lvols passed final FIO "
                        f"validation ==="
                    )

        except Exception as exc:
            if not break_reason:
                break_reason = f"Unhandled exception: {exc}"
            test_failed = True
            self.logger.error(f"[scale_break] Unhandled: {exc}")
            traceback.print_exc()
        finally:
            self._log_scale_break_summary(break_reason, capacity_reached)
            if test_failed and self.preserve_resources_on_failure:
                self.logger.info(
                    "[scale_break] Preserving K8s resources (FIO pods, PVCs, "
                    "snapshots) for debugging (--preserve_resources_on_failure)"
                )
            else:
                self._cleanup_all_k8s_resources()

        if test_failed:
            raise RuntimeError(
                f"Scale-break test failed: {break_reason}"
            )
