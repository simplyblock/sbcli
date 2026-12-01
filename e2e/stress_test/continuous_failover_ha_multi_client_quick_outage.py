# stress_test/continuous_failover_ha_multi_client_quick_outage.py
# Fast outages with long-running FIO, no churn beyond initial setup.
# - Create lvols, snapshots, clones ONCE at the beginning
# - Start 30min FIO on all mounts (lvols + clones)
# - Run fast outages (as soon as node is ONLINE again)
# - Every 5 outages: wait for all FIO to complete, validate, then (optionally) wait for migration window
# - Graceful shutdown: suspend -> wait SUSPENDED -> shutdown -> wait OFFLINE -> keep offline 5 min -> restart
# - After any restart: 15–30s idle then immediately next outage

import os
import random
import string
import threading
import time
from datetime import datetime

from exceptions.custom_exception import LvolNotConnectException
from stress_test.lvol_ha_stress_fio import TestLvolHACluster
from stress_test.rapid_fio_lifecycle import RapidFioLifecycle
from utils import ssh_utils
from utils.common_utils import sleep_n_sec
from utils.run_budget import budget_note, stop_reason


def _rand_id(n=15, first_alpha=True):
    letters = string.ascii_uppercase
    digits = string.digits
    allc = letters + digits
    if first_alpha:
        return random.choice(letters) + ''.join(random.choices(allc, k=n-1))
    return ''.join(random.choices(allc, k=n))


class RandomRapidFailoverNoGap(RapidFioLifecycle, TestLvolHACluster):
    """
    - Minimal churn (only bootstrap creates)
    - Long FIO (30 mins) on every lvol/clone
    - Outage pacing: next outage right after ONLINE; add 15–30s buffer post-restart
    - Validate FIO and pause for migration every 5 outages
    """

    def __init__(self, **kwargs):
        super().__init__(**kwargs)

        # Base knobs
        self.total_lvols = 20
        self.lvol_size = "50G"
        self.int_lvol_size = 50
        self.fio_numjobs = 2

        # Validation cadence & FIO runtime
        self.validate_every = 5
        self._iter = 0
        self._per_wave_fio_runtime = 900      # 15 minutes
        self._fio_wait_timeout = 1800         # wait for all to finish

        # Internal state
        self.fio_threads = []
        self.lvol_mount_details = {}
        self.clone_mount_details = {}
        self.sn_nodes = []
        self.sn_nodes_with_sec = []
        self.sn_primary_secondary_map = {}
        self.node_vs_lvol = {}
        self.snapshot_names = []
        self.snap_vs_node = {}
        # Lvols that share an NVMe subsystem (namespaced parents and children).
        # Empty for V1; V2 fills it. Seeding snapshots/clones skips these because
        # the clone connect path assumes one subsystem per lvol and its error
        # branch disconnects the whole subsystem.
        self._namespaced_lvols = set()
        self.current_outage_node = None
        self.outage_start_time = None
        self.outage_end_time = None
        self.first_outage_ts = None            # track the first outage for migration window
        self.test_name = "longfio_nochurn_rapid_outages"
        # Maps node_uuid -> (node_ip, local_tmp_log_dir) for ongoing network outages
        self._local_outage_log_dirs = {}

        self.outage_types = [
            "graceful_shutdown",
            "container_stop",
            "interface_full_network_interrupt",
        ]
        self.available_fabrics = ["tcp"]   # overwritten in run() via fabric detection
        self.k8s_utils = None              # initialised in run() when k8s_test=True

        # Names
        self.lvol_base = f"lvl{_rand_id(12)}"
        self.clone_base = f"cln{_rand_id(12)}"
        self.snap_base = f"snap{_rand_id(12)}"

        # Logging file for outages
        self.outage_log_file = os.path.join("logs", f"outage_log_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log")
        self._init_outage_log()

    # ---------- small utilities ----------

    def _init_outage_log(self):
        os.makedirs(os.path.dirname(self.outage_log_file), exist_ok=True)
        with open(self.outage_log_file, "w") as f:
            f.write("Timestamp,Node,Outage_Type,Event\n")

    def _log_outage_event(self, node, outage_type, event):
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with open(self.outage_log_file, "a") as f:
            f.write(f"{ts},{node},{outage_type},{event}\n")

    def _short_bs(self):
        # return f"{2 ** random.randint(2, 7)}K"  # 4K–128K
        return f"{2 ** 6}K"

    def _pick_outage(self):
        random.shuffle(self.outage_types)
        return self.outage_types[0]

    # ---------- cluster bootstrap ----------

    def _wait_cluster_active(self, timeout=900, poll=5):
        """
        Poll `sbctl cluster list` until status ACTIVE.
        Avoids 400 in_activation when creating lvol/snap/clone during bring-up.
        """
        end = datetime.now().timestamp() + timeout
        while datetime.now().timestamp() < end:
            try:
                info = self.ssh_obj.cluster_list(self.mgmt_nodes[0], self.cluster_id)  # must wrap "sbctl cluster list"
                self.logger.info(info)
                # Expect a single row with Status
                status = str(info).upper()
                if "ACTIVE" in status:
                    return
            except Exception as e:
                self.logger.info(f"ERROR: {e}")
            sleep_n_sec(poll)
        raise RuntimeError("Cluster did not become ACTIVE within timeout")

    def _bootstrap_cluster(self):
        # Ensure Cluster is ACTIVE
        self._wait_cluster_active()

        # create pool
        self.sbcli_utils.add_storage_pool(pool_name=self.pool_name)

        # discover storage nodes
        storage_nodes = self.sbcli_utils.get_storage_nodes()
        for res in storage_nodes['results']:
            self.sn_nodes.append(res["uuid"])
            self.sn_nodes_with_sec.append(res["uuid"])
            self.sn_primary_secondary_map[res["uuid"]] = res["secondary_node_id"]
        
        self.logger.info(f"[LFNG] SN sec map: {self.sn_primary_secondary_map}")

        # This lane also runs no-bootstrap against a live cluster, so check
        # before provisioning anything that the cluster is not still carrying
        # the previous run's data.
        self.assert_capacity_to_start()

        # initial lvols + mount + then later clone from snapshots
        self._compute_fio_size(extra_lvols=self.total_lvols)
        self._create_lvols(count=self.total_lvols)  # start_fio=False → we launch after clones
        self._seed_snapshots_and_clones()           # also mounts clones

        # Start 30 min FIO on all (lvols + clones)
        self._compute_fio_size()
        self._kick_fio_for_all(runtime=self._per_wave_fio_runtime)

        # start container logs
        if not self.k8s_test:
            for node in self.storage_nodes:
                self.ssh_obj.restart_docker_logging(
                    node_ip=node,
                    containers=self.container_nodes[node],
                    log_dir=os.path.join(self.docker_logs_path, node),
                    test_name=self.test_name
                )
        else:
            self.runner_k8s_log.restart_logging()

    # ---------- lvol / fio helpers ----------

    def _create_lvols(self, count=1):
        for _ in range(count):
            fs_type = random.choice(["ext4", "xfs"])
            is_crypto = random.choice([True, False])
            fabric = random.choice(self.available_fabrics)
            name_core = f"{self.lvol_base}_{_rand_id(6, first_alpha=False)}"
            lvol_name = name_core if not is_crypto else f"c{name_core}"

            kwargs = dict(
                lvol_name=lvol_name,
                pool_name=self.pool_name,
                size=self.lvol_size,
                crypto=is_crypto,
                fabric=fabric,
            )

            # Avoid outage node & partner during initial placement
            if self.current_outage_node:
                skip_nodes = [self.current_outage_node, self.sn_primary_secondary_map.get(self.current_outage_node)]
                skip_nodes += [p for p, s in self.sn_primary_secondary_map.items() if s == self.current_outage_node]
                host_id = [n for n in self.sn_nodes_with_sec if n not in skip_nodes]
                if host_id:
                    kwargs["host_id"] = host_id[0]

            # Ensure cluster ACTIVE before creating
            self._wait_cluster_active()

            try:
                self.sbcli_utils.add_lvol(**kwargs)
            except Exception as e:
                self.logger.warning(f"[LFNG] lvol create failed ({lvol_name}) → {e}; retry once after ACTIVE gate")
                self._wait_cluster_active()
                self.sbcli_utils.add_lvol(**kwargs)

            # record
            lvol_id = self.sbcli_utils.get_lvol_id(lvol_name)
            self.lvol_mount_details[lvol_name] = {
                "ID": lvol_id,
                "Command": None,
                "Mount": None,
                "Device": None,
                "MD5": None,
                "FS": fs_type,
                "Log": f"{self.log_path}/{lvol_name}.log",
                "snapshots": [],
                "iolog_base_path": f"{self.log_path}/{lvol_name}_fio_iolog",
            }

            # refresh list
            self.ssh_obj.exec_command(node=self.mgmt_nodes[0], command=f"{self.base_cmd} lvol list", supress_logs=True)

            # track node placement
            lvol_node_id = self.sbcli_utils.get_lvol_details(lvol_id=lvol_id)[0]["node_id"]
            self.node_vs_lvol.setdefault(lvol_node_id, []).append(lvol_name)

            # connect
            connect_ls = self.sbcli_utils.get_lvol_connect_str(lvol_name=lvol_name)
            self.lvol_mount_details[lvol_name]["Command"] = connect_ls

            client_node = random.choice(self.fio_node)
            self.lvol_mount_details[lvol_name]["Client"] = client_node

            initial = self.ssh_obj.get_devices(node=client_node)
            for c in connect_ls:
                _, err = self.ssh_obj.exec_command(node=client_node, command=c)
                if err:
                    nqn = self.sbcli_utils.get_lvol_details(lvol_id=lvol_id)[0]["nqn"]
                    self.ssh_obj.disconnect_nvme(node=client_node, nqn_grep=nqn)
                    self.logger.info(f"[LFNG] connect error → clean lvol {lvol_name}")
                    self.sbcli_utils.delete_lvol(lvol_name=lvol_name, max_attempt=120, skip_error=True)
                    sleep_n_sec(3)
                    del self.lvol_mount_details[lvol_name]
                    self.node_vs_lvol[lvol_node_id].remove(lvol_name)
                    break

            final = self.ssh_obj.get_devices(node=client_node)
            new_dev = None
            for d in final:
                if d not in initial:
                    new_dev = f"/dev/{d.strip()}"
                    break
            if not new_dev:
                raise LvolNotConnectException("LVOL did not connect")

            # The diff takes the first new device, which is only safe while
            # this lvol's subsystem holds nothing else. These lvols are
            # namespaced, so a sibling can join and a connect can surface two
            # namespaces at once; picking the wrong one and formatting it
            # destroys a live volume (see docker_allnodes_data_corruption_rca_20260911_1629).
            self._assert_device_unclaimed(client_node, new_dev, lvol_name)

            self.lvol_mount_details[lvol_name]["Device"] = new_dev
            self.ssh_obj.format_disk(node=client_node, device=new_dev, fs_type=fs_type)

            mnt = f"{self.mount_path}/{lvol_name}"
            self.ssh_obj.mount_path(node=client_node, device=new_dev, mount_path=mnt)
            self.lvol_mount_details[lvol_name]["Mount"] = mnt

            # clean old logs
            self.ssh_obj.delete_files(client_node, [
                f"{mnt}/*fio*",
                f"{self.log_path}/local-{lvol_name}_fio*",
                f"{self.log_path}/{lvol_name}_fio_iolog*"
            ])

    def _seed_snapshots_and_clones(self):
        """Create one snapshot and one clone per lvol (best effort). Mount clones on same client."""
        for lvol, det in list(self.lvol_mount_details.items()):
            # Ensure ACTIVE
            self._wait_cluster_active()

            snap_name = f"{self.snap_base}_{_rand_id(8, first_alpha=False)}"
            out, err = self.ssh_obj.add_snapshot(self.mgmt_nodes[0], det["ID"], snap_name)
            if "(False," in str(out) or "(False," in str(err):
                self.logger.warning(f"[LFNG] snapshot create failed for {lvol} → skip clone")
                continue

            self.snapshot_names.append(snap_name)
            node_id = self.sbcli_utils.get_lvol_details(lvol_id=det["ID"])[0]["node_id"]
            self.snap_vs_node[snap_name] = node_id
            det["snapshots"].append(snap_name)

            snap_id = self.ssh_obj.get_snapshot_id(self.mgmt_nodes[0], snap_name)
            clone_name = f"{self.clone_base}_{_rand_id(8, first_alpha=False)}"
            try:
                self.ssh_obj.add_clone(self.mgmt_nodes[0], snap_id, clone_name)
            except Exception as e:
                self.logger.warning(f"[LFNG] clone create failed for {lvol} → {e}")
                continue

            # connect clone
            fs_type = det["FS"]
            client = det["Client"]

            self.clone_mount_details[clone_name] = {
                "ID": self.sbcli_utils.get_lvol_id(clone_name),
                "Command": None,
                "Mount": None,
                "Device": None,
                "MD5": None,
                "FS": fs_type,
                "Log": f"{self.log_path}/{clone_name}.log",
                "snapshot": snap_name,
                "Client": client,
                "iolog_base_path": f"{self.log_path}/{clone_name}_fio_iolog",
            }

            connect_ls = self.sbcli_utils.get_lvol_connect_str(lvol_name=clone_name)
            self.clone_mount_details[clone_name]["Command"] = connect_ls

            # A clone inherits its parent's NQN. If some other client already
            # holds that subsystem we MUST connect from that same client --
            # two hosts on one subsystem corrupts data.
            clone_nqn = self._nqn_from_connect_cmds(connect_ls)
            if clone_nqn:
                # Ask the registry, not the bookkeeping. The old version
                # scanned each volume's stored connect command for this NQN,
                # which can never match a namespaced child: a child is
                # adopted by rescanning a subsystem, so it has no connect
                # command and _register_and_mount_device stores
                # "Command": None. The subsystem this clone inherits was
                # held by exactly such a child in run 20261029-031030, the
                # scan found nothing, and the clone was connected on the
                # other client -- two hosts on nsid 1 for 4h 33m.
                _owner = ssh_utils.nqn_owner(clone_nqn)
                if _owner and _owner != client:
                    self.logger.info(
                        f"[clone_connect] {clone_nqn[-24:]} already held on "
                        f"{_owner}; moving clone {clone_name} from {client} "
                        f"to {_owner} -- two clients on one subsystem is two "
                        f"clients on every namespace in it"
                    )
                    client = _owner
                    self.clone_mount_details[clone_name]["Client"] = client

            initial = self.ssh_obj.get_devices(node=client)
            clone_already_connected = False
            for c in connect_ls:
                _, err = self.ssh_obj.exec_command(node=client, command=c)
                if not self.nvme_connect_ok(err):
                    # Defer rather than delete: the volume is usually healthy and
                    # only the connect flaked. Deleting it here, and disconnecting
                    # the NQN, would also drop every sibling in a shared subsystem.
                    self.logger.warning(
                        f"[clone_connect] connect failed for {clone_name}: {err}")
                    self.record_failed_nvme_connect(
                        clone_name, c, client=client, error=err)
                elif err:
                    clone_already_connected = True

            final = self.ssh_obj.get_devices(node=client)
            new_dev = None
            for d in final:
                if d not in initial:
                    new_dev = f"/dev/{d.strip()}"
                    break
            if not new_dev and clone_already_connected and clone_nqn:
                # The subsystem was already connected, so nothing new appears in
                # the diff. Resolve by NQN *and* ns_id: one namespace per lvol
                # means the NQN alone can return a sibling's device.
                clone_ns = None
                try:
                    _cd = self.sbcli_utils.get_lvol_details(
                        lvol_id=self.clone_mount_details[clone_name]["ID"])
                    clone_ns = _cd[0].get("ns_id") if _cd else None
                except Exception as exc:
                    self.logger.warning(
                        f"[clone_connect] could not read ns_id for {clone_name}: {exc}")
                if isinstance(clone_ns, int) and clone_ns >= 1:
                    self.ssh_obj.rescan_live_nvme_controllers(client)
                    sleep_n_sec(3)
                    _dev = self.ssh_obj.get_nvme_device_for_nqn(
                        client, clone_nqn, ns_id=clone_ns)
                    # Keyed by (client, device), not device alone. There
                    # are two clients and the kernel numbers devices per
                    # host, so /dev/nvme12n7 on .165 and /dev/nvme12n7 on
                    # .166 are different disks on different machines that
                    # happen to share a path string. Comparing bare paths
                    # made one client's volume reserve the other client's
                    # device: run 20261015-225408 refused /dev/nvme12n7 for
                    # clnOCXUWYB9UC70_WVKRKYFU on .166 because
                    # clnOCXUWYB9UC70_G5GMOBVA already held /dev/nvme12n7
                    # on .165, and bootstrap failed with "Clone did not
                    # connect" on a device that was free.
                    claimed = {
                        (d.get("Client"), d.get("Device"))
                        for d in list(self.lvol_mount_details.values())
                        + list(self.clone_mount_details.values())
                    }
                    if _dev and (client, _dev) not in claimed:
                        new_dev = _dev
                        self.logger.info(
                            f"[clone_connect] {clone_name} shares a subsystem; "
                            f"resolved nsid={clone_ns} to {new_dev}")
                    elif _dev:
                        # Name who holds it and on what NQN. Run
                        # 20261015-174302 failed here and the log could not
                        # say which of the two resolutions was wrong:
                        # clnD3SLDSFR9Z4W_ON1TPG6A and _EFGWFS74 are clones
                        # of DIFFERENT snapshots, so they sit in different
                        # subsystems, and ns_id=3 in each is legal -- yet
                        # both resolved to /dev/nvme4n3. Without the NQN and
                        # the holder there is no way to tell whether the
                        # first resolution stole this device or the second
                        # one mis-resolved.
                        holder = next(
                            (n for n, d in list(self.lvol_mount_details.items())
                             + list(self.clone_mount_details.items())
                             if (d.get("Client"), d.get("Device"))
                             == (client, _dev)), "unknown")
                        self.logger.warning(
                            f"[clone_connect] resolved {_dev} for {clone_name} "
                            f"(nqn={clone_nqn} nsid={clone_ns}) but it is "
                            f"already held by {holder}; refusing it")
                        try:
                            self.logger.warning(
                                "[clone_connect] nvme state on %s: %s",
                                client,
                                self.ssh_obj.exec_command(
                                    node=client,
                                    # list-subsys shows PATHS, not namespaces,
                                    # and that is the one fact needed here --
                                    # run 20261015-225408 dumped it and still
                                    # could not say which namespace belongs to
                                    # which subsystem. `nvme list -o json`
                                    # carries DevicePath + SubsystemNQN per
                                    # device; the sysfs walk is the kernel's
                                    # own view of the same mapping, so the two
                                    # disagreeing is itself the answer.
                                    command=(
                                        "echo '--- nvme list ---'; "
                                        "sudo nvme list -o json 2>/dev/null; "
                                        "echo '--- sysfs ---'; "
                                        "for d in /sys/class/nvme-subsystem/*; "
                                        "do [ -r \"$d/subsysnqn\" ] || continue; "
                                        "echo \"$(basename $d) $(cat $d/subsysnqn)\"; "
                                        "for n in \"$d\"/nvme*n*; do "
                                        "[ -e \"$n\" ] || continue; "
                                        "echo \"    $(basename $n) nsid=$(cat $n/nsid 2>/dev/null)\"; "
                                        "done; done"),
                                    supress_logs=True)[0])
                        except Exception as exc:          # noqa: BLE001
                            self.logger.warning(
                                "[clone_connect] could not dump nvme state: %s",
                                exc)
                else:
                    self.logger.warning(
                        f"[clone_connect] {clone_name} reports ns_id={clone_ns!r}; "
                        f"refusing to resolve without a valid NSID")
            if not new_dev:
                raise LvolNotConnectException("Clone did not connect")

            self.clone_mount_details[clone_name]["Device"] = new_dev
            if fs_type == "xfs":
                self.ssh_obj.clone_mount_gen_uuid(client, new_dev)
            mnt = f"{self.mount_path}/{clone_name}"
            self.ssh_obj.mount_path(node=client, device=new_dev, mount_path=mnt)
            self.clone_mount_details[clone_name]["Mount"] = mnt

            # purge old logs
            self.ssh_obj.delete_files(client, [
                f"{self.log_path}/local-{clone_name}_fio*",
                f"{self.log_path}/{clone_name}_fio_iolog*",
                f"{mnt}/*fio*"
            ])

    # ── RapidFioLifecycle hooks ──────────────────────────────────────────
    # Client-side FIO: one tmux session per job on a client host, writing to a
    # log on the shared NFS mount. Both of those are what make the lifecycle
    # cheap here -- the log is a local read for the runner, and liveness is a
    # single ps per client on a connection the suite already holds open.

    def fio_jobs(self):
        """Every lvol and clone currently under FIO."""
        jobs = []
        for name, det in (self.lvol_mount_details or {}).items():
            jobs.append((name, det))
        for name, det in (self.clone_mount_details or {}).items():
            jobs.append((name, det))
        return jobs

    def fio_log_path(self, name, record):
        return (record or {}).get("Log")

    def fio_job_alive(self, name, record):
        """Is this job's tmux session still there?

        `[f]io_` rather than `fio_`: the shell running this check carries the
        pattern in its own command line, so an unbracketed match finds itself
        and every job looks alive forever. That exact bug cost a run in
        September -- see _docker_fio_running in the lblk matrix.
        """
        client = (record or {}).get("Client")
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
        except Exception as exc:                      # noqa: BLE001
            # Unknown is not dead. Reporting a job gone because one ssh call
            # failed would relaunch a job that is still writing.
            self.logger.warning(
                "[rapid-fio] could not check %s on %s (%s); assuming alive",
                name, client, str(exc)[:100])
            return True

    def fio_relaunch(self, name, record, runtime):
        """Start one job again, in place, without touching the others.

        Any straggler is killed first. Liveness here is "does this job's tmux
        session exist", and a session can be gone while a process it started is
        not, so the check can say finished a moment too early. Two fio jobs
        writing the same files report corruption that is ours -- and a verify
        failure is the one result this suite exists to produce, so it must
        never be one we caused. The kill costs a second and removes the whole
        question.
        """
        client = record["Client"]
        # This is only ever called for a job the lifecycle has already found
        # finished, so nothing should be running. Check anyway and refuse if
        # something is: a relaunch on top of a live fio is the one mistake
        # here that produces fake corruption rather than a failed test.
        if self._fio_running_for(name, client):
            raise RuntimeError(
                f"[rapid-fio] refusing to relaunch {name}: fio is still "
                f"running on {client} despite the job reporting finished. "
                f"Two writers on one volume produce verify failures that read "
                f"as storage corruption.")

        # Clear the previous run's files before starting, the same as the mass
        # path does. Two reasons. Space: a finished run leaves its files at the
        # size it used, and self.fio_size shrinks as churn adds objects, so
        # stale larger files sit there consuming the volume -- which is how a
        # 19G volume came to report 6G free and have its --size cut to 2G.
        # And provenance: a fresh run writing into a previous run's files under
        # a different randseed is the same two-layouts-one-file confusion that
        # made the last set of verify failures look like storage corruption,
        # just separated in time rather than concurrent.
        #
        # Safe here only because nothing is running -- the check above has
        # already established that, which is why the delete follows it rather
        # than leading.
        self.ssh_obj.delete_files(client, [f"{record['Mount']}/*"])
        self.ssh_obj.run_fio_test(
            record["Client"], None, record["Mount"], record["Log"],
            size=self.fio_size, name=f"{name}_fio", rw="randrw",
            bs=self._short_bs(), nrfiles=8, iodepth=1, numjobs=2,
            time_based=True, runtime=runtime, log_avg_msec=1000,
            iolog_file=record["iolog_base_path"],
            verify="md5", verify_dump=1, verify_fatal=1, retries=6,
            use_latency=False,
        )

    def _fio_running_for(self, name, client):
        """Is a fio for this volume alive on this client?

        Asks the tmux session, via the same check the lifecycle uses. This
        used to count pids from

            ps -ef | grep -i '<name>_fio' | awk '{print $2}'

        and call it running at more than two. find_process_name brackets
        nothing and does not pass -w, so its own pipeline always matches, and
        "more than two" was a guess at how much of that self-noise to tolerate
        -- on a client already running twenty other jobs the grep, the `sh -c`
        around it and the ssh invocation clear that bar between them with no
        fio for this volume anywhere.

        Run 46581662580 is what that costs. nscAEFH4IUK was created at
        05:40:46, mounted at 05:40:58, and never had fio started for it at
        all; at 05:50:23 this check reported it "already running", the caller
        skipped the launch, and the lifecycle then declined to relaunch a job
        that had written no summary -- correctly, since that is how it avoids
        hiding a real failure. The volume sat idle until the FIO-log validator
        failed the whole run twenty minutes later, four outages in.

        fio_job_alive asks `tmux list-sessions | grep -qx '[f]io_<name>_fio'`:
        exact match, bracketed, and true only when the session this harness
        started is really there. Its docstring names this same bug from
        September. One question, asked one way, in both places.

        Unknown still counts as running. Getting that wrong this way costs a
        relaunch we skip; the other way puts a second writer on the volume,
        which is the failure this whole path exists to avoid.
        """
        return self.fio_job_alive(name, {"Client": client})

    def _kick_fio_for_all(self, runtime=None):
        """Start verified fio (PID-checked; auto-rerun) for all lvols + clones."""
        # Split permanent from churnable and record the base runtime. Safe to
        # call on every wave: it only acts once.
        self.rapid_fio_init(runtime)
        # small stagger to avoid SSH bursts
        def _launch(name, det):
            # Jitter this job's runtime the same way a relaunch does. Without
            # it the whole first wave is started with one flat runtime and
            # therefore ends within seconds of itself -- which is the bunching
            # the jitter was added to prevent, left in place for the largest
            # cohort of the run. The relaunches that follow were already
            # spread; the cohort they replace was not.
            job_runtime = (self.rapid_runtime_for(name)
                           if getattr(self, "_rapid_lifecycle_ready", False)
                           else runtime)
            self.ssh_obj.run_fio_test(
                det["Client"], None, det["Mount"], det["Log"],
                size=self.fio_size, name=f"{name}_fio", rw="randrw",
                bs=self._short_bs(), nrfiles=8, iodepth=1, numjobs=2,
                time_based=True, runtime=job_runtime, log_avg_msec=1000,
                iolog_file=det["iolog_base_path"],
                verify="md5", verify_dump=1, verify_fatal=1, retries=6,
                use_latency=False
            )

        # Start fio only where none is running. A job already under way is
        # left to finish its own runtime, and the lifecycle relaunches it when
        # it genuinely ends -- picking up whatever self.fio_size is by then.
        #
        # This used to relaunch everything unconditionally, which was safe only
        # while the checkpoint drained fio first. Once that barrier went, the
        # delete below started landing on live jobs: the files went out from
        # under a running fio, space_check read the free space as collapsed
        # because the deleted bytes were still held open, cut --size, and a
        # second fio came up on the same names with a different randseed. Two
        # writers, and verify failures that read exactly like storage handing
        # back the wrong block.
        #
        # Killing the old job would also close that hole, and an earlier fix
        # did just that. Letting it finish is better: a kill throws away the
        # verification work in flight, and the whole reason the barrier was
        # removed was to stop treating IO as something to interrupt between
        # outages. Nothing here needs the job restarted -- it needs one to be
        # running.
        for name, det in (list(self.lvol_mount_details.items())
                          + list(self.clone_mount_details.items())):
            if self._fio_running_for(name, det["Client"]):
                self.logger.info(
                    "[fio-launch] %s already has fio running; leaving it to "
                    "finish (the lifecycle relaunches it when it ends)", name)
                continue
            self.ssh_obj.delete_files(det["Client"], [f"/mnt/{name}/*"])
            t = threading.Thread(target=_launch, args=(name, det))
            t.start()
            self.fio_threads.append(t)
            sleep_n_sec(0.2)

    # ---------- outage flow ----------

    def _boot_id(self, node_ip):
        """The host's current boot_id, or None if it cannot be read.

        /proc/sys/kernel/random/boot_id is regenerated on every boot, so a
        change across a reboot is proof the kernel restarted -- which no
        exit status from `sudo reboot` can give us. None on failure, and the
        caller treats a missing reading as "cannot confirm" rather than as
        either answer.
        """
        try:
            out, _ = self.ssh_obj.exec_command(
                node=node_ip, command="cat /proc/sys/kernel/random/boot_id",
                timeout=30, max_retries=1)
            return (out or "").strip() or None
        except Exception as exc:                      # noqa: BLE001
            self.logger.warning("[V2] could not read boot_id on %s: %s",
                                node_ip, exc)
            return None

    def _perform_outage(self):
        random.shuffle(self.sn_nodes)
        self.current_outage_node = self.sn_nodes[0]
        outage_type = self._pick_outage()

        if self.first_outage_ts is None:
            self.first_outage_ts = int(datetime.now().timestamp())

        # Collect diagnostics for ALL nodes before outage (parallel)
        self.collect_outage_diagnostics(f"pre_outage_node_{self.current_outage_node}")

        self.outage_start_time = int(datetime.now().timestamp())
        self._log_outage_event(self.current_outage_node, outage_type, "Outage started")
        self.logger.info(f"[LFNG] Outage={outage_type} node={self.current_outage_node}")

        node_details = self.sbcli_utils.get_storage_node_details(self.current_outage_node)
        node_ip = node_details[0]["mgmt_ip"]
        node_rpc_port = node_details[0]["rpc_port"]

        if outage_type == "graceful_shutdown":
            self.logger.info(f"Issuing graceful shutdown (no --force) for node {self.current_outage_node}.")
            deadline = time.time() + 300  # 5 minutes
            while True:
                try:
                    self.sbcli_utils.shutdown_node(node_uuid=self.current_outage_node, force=False)
                except Exception as e:
                    self.logger.warning(f"shutdown_node raised (may already be shutting down): {e}")
                sleep_n_sec(20)
                node_detail = self.sbcli_utils.get_storage_node_details(self.current_outage_node)
                if node_detail[0]["status"] == "offline":
                    self.logger.info(f"Node {self.current_outage_node} is offline.")
                    break
                if time.time() >= deadline:
                    raise RuntimeError(
                        f"Node {self.current_outage_node} did not go offline within 5 minutes of graceful shutdown."
                    )
                self.logger.info(f"Node {self.current_outage_node} not yet offline; retrying shutdown...")

        elif outage_type == "container_stop":
            if self.k8s_test and self.k8s_utils:
                self.k8s_utils.stop_spdk_pod(node_ip)
            else:
                self.ssh_obj.stop_spdk_process(node_ip, node_rpc_port, self.cluster_id)
            self.sbcli_utils.wait_for_storage_node_status(self.current_outage_node, ["offline", "unreachable"], timeout=900)

        elif outage_type == "interface_full_network_interrupt":
            # Before cutting the network: start local-tmp logging alongside NFS logging
            # so logs are preserved even when the NFS mount becomes unreachable.
            if not self.k8s_test and node_ip in self.container_nodes:
                ts = int(datetime.now().timestamp())
                local_log_dir = f"/tmp/outage_logs/{self.current_outage_node}_{ts}"
                self.ssh_obj.start_local_docker_logging(
                    node_ip,
                    self.container_nodes[node_ip],
                    local_log_dir,
                    self.test_name,
                )
                self._local_outage_log_dirs[self.current_outage_node] = (node_ip, local_log_dir)
                self.logger.info(
                    f"[LFNG] Local logging started alongside NFS on {node_ip} → {local_log_dir}"
                )

            # Down all active data interfaces for ~300s (5 minutes) with ping verification
            active = self.ssh_obj.get_active_interfaces(node_ip)
            self.ssh_obj.disconnect_all_active_interfaces(node_ip, active, 300)
            sleep_n_sec(200)
            try:
                self.sbcli_utils.wait_for_storage_node_status(self.current_outage_node, ["offline", "down"], timeout=130)
            except Exception as _:
                self.logger.info("Node might have not aborted! Checking if online.")

        return outage_type

    def restart_nodes_after_failover(self, outage_type):

        self.logger.info(f"[LFNG] Recover outage={outage_type} node={self.current_outage_node}")

        # Only wait for ONLINE (skip deep health)
        if outage_type == 'graceful_shutdown':
            try:
                if self.k8s_test:
                    self.sbcli_utils.restart_node(node_uuid=self.current_outage_node, force=True)
                else:
                    self.ssh_obj.restart_node(self.mgmt_nodes[0], node_id=self.current_outage_node, force=True)
            except Exception:
                pass
            self.sbcli_utils.wait_for_storage_node_status(self.current_outage_node, "online", timeout=900)
        elif outage_type == 'container_stop':
            self.sbcli_utils.wait_for_storage_node_status(self.current_outage_node, "online", timeout=900)
        elif "network_interrupt" in outage_type:
            self.sbcli_utils.wait_for_storage_node_status(self.current_outage_node, "online", timeout=900)

        self._log_outage_event(self.current_outage_node, outage_type, "Node online")
        self.outage_end_time = int(datetime.now().timestamp())

        # If we started local logging before a network outage, copy it to NFS now
        if self.current_outage_node in self._local_outage_log_dirs:
            _nip, _local_dir = self._local_outage_log_dirs.pop(self.current_outage_node)
            nfs_target = os.path.join(self.docker_logs_path, _nip, "local_logs")
            self.ssh_obj.flush_local_logs_to_nfs(_nip, _local_dir, nfs_target)
            self.logger.info(f"[LFNG] Flushed local outage logs to NFS: {nfs_target}")

        # Collect diagnostics for ALL nodes after recovery (parallel)
        self.collect_outage_diagnostics(f"post_recovery_node_{self.current_outage_node}")

        # keep container log streaming going
        if not self.k8s_test:
            for node in self.storage_nodes:
                self.ssh_obj.restart_docker_logging(
                    node_ip=node,
                    containers=self.container_nodes[node],
                    log_dir=os.path.join(self.docker_logs_path, node),
                    test_name=self.test_name
                )
        else:
            self.runner_k8s_log.restart_logging()

        self._log_block_sizes("post_recovery")

        # small cool-down before next outage (dumps already add delay)
        sleep_n_sec(10)

    # ---------- main ----------

    def run(self):
        self.logger.info("[LFNG] Starting RandomRapidFailoverNoGap")

        # Fabric detection
        cluster_details = self.sbcli_utils.get_cluster_details()
        fabric_rdma = cluster_details.get("fabric_rdma", False)
        fabric_tcp = cluster_details.get("fabric_tcp", True)
        if fabric_rdma and fabric_tcp:
            self.available_fabrics = ["tcp", "rdma"]
        elif fabric_rdma:
            self.available_fabrics = ["rdma"]
        else:
            self.available_fabrics = ["tcp"]

        # K8s: initialise pod-management utils + restrict outage types
        if self.k8s_test:
            from utils.k8s_utils import K8sUtils
            self.k8s_utils = K8sUtils(
                ssh_obj=self.ssh_obj,
                mgmt_node=self.mgmt_nodes[0],
            )
            self.outage_types = [t for t in self.outage_types if "network_interrupt" not in t]
            self.logger.info(f"[LFNG] K8s mode — outage types: {self.outage_types}")

        self.logger.info(f"[LFNG] fabrics={self.available_fabrics}")

        self._bootstrap_cluster()
        sleep_n_sec(5)

        iteration = 1
        while True:
            if self.dump_validation_errors:
                raise RuntimeError(
                    f"Placement dump validation failed: {self.dump_validation_errors}"
                )
            outage_type = self._perform_outage()
            self.restart_nodes_after_failover(outage_type)

            self._iter += 1
            if self._iter % self.validate_every == 0:
                self.logger.info(f"[LFNG] {self._iter} outages → wait & validate all FIO")
                # Join launch threads so we know all jobs issued
                for t in self.fio_threads:
                    t.join(timeout=10)
                self.fio_threads = []

                # Wait for all fio jobs to end (they’re 30min jobs)
                self.common_utils.manage_fio_threads(self.fio_node, [], timeout=self._fio_wait_timeout)

                self.collect_outage_diagnostics("validation_checkpoint")

                # Validate logs
                for det in self.lvol_mount_details.values():
                    self.common_utils.validate_fio_test(det["Client"], log_file=det["Log"])
                for det in self.clone_mount_details.values():
                    self.common_utils.validate_fio_test(det["Client"], log_file=det["Log"])

                # Optional: wait for migration window after FIO completes
                # (replace with your actual migration-check, if any)
                self.logger.info("[LFNG] FIO validated; pausing briefly for migration window")
                sleep_n_sec(10)

                # Re-kick next 30min wave
                self._compute_fio_size()
                self._kick_fio_for_all(runtime=self._per_wave_fio_runtime)
                self.logger.info("[LFNG] Next FIO wave started")

            self.assert_capacity_headroom(f"after iter {iteration}")
            self.logger.info(f"[LFNG] Iter {iteration} complete → starting next outage ASAP")
            iteration += 1


class RandomRapidFailoverNoGapV2WithMigration(RandomRapidFailoverNoGap):
    """
    Improved successor to RandomRapidFailoverNoGap.  All V1 infrastructure
    (bootstrap, FIO management, snapshot/clone, outage logging) is reused.

    New in V2
    ---------
    - Fabric auto-detection: reads cluster fabric_rdma / fabric_tcp flags and
      assigns fabric ("tcp" | "rdma") randomly per lvol.
    - ndcs / npcs taken from self.ndcs / self.npcs (CLI kwargs, same for
      all lvols in the run).  Custom per-lvol geometry is a future addition.
    - ft-aware outage node selection:
        ft >= 2   → any node (cluster can survive two simultaneous failures)
        ft <  2 + self.npcs >= 2 → avoid the secondary partner of the last
                    outaged node so consecutive outages don’t threaten the
                    same replica group back-to-back.
    - Restart with 4-attempt retry; final attempt uses force=True.
    - Outage pacing: 30–60 s gap between outage-end and next-outage-start
      (V1 used 18–30 s).
    - K8s support:
        • container_stop → kubectl delete SPDK pod (via K8sUtils)
        • interface_full_network_interrupt removed from outage pool
        • graceful_shutdown restart uses sbcli_utils.restart_node
        • logging restarts use runner_k8s_log.restart_logging()
    """

    # docker keeps the per-outage collectors off (see COLLECT_DUMP_LVSTORE_DOCKER
    # for why), but without any placement map this test cannot be diagnosed. In
    # longfio_nochurn_rapid_outages_v2-20260911-044533 one network outage aborted
    # the other three SPDK nodes with "DISTRIBD Unable to read stripe vuid=13"
    # and "vuid=34", and the only maps in the run were from bootstrap and from
    # the post-failure sweep two hours later. See
    # docker_rapid_fio_hang_rca_20260911.md.
    #
    # This path is safe where the synchronous collector was not: it runs on one
    # background thread, serially across nodes, placement dumps for every node
    # before any lvstore walk, dispatched into the 50-90s pacing sleep so the
    # loop never waits on it, and joined at the checkpoint before FIO restarts.
    #
    # Residual risk, accepted deliberately: unlike the checkpoint-only version
    # this does run while FIO is active, which is the load condition the docker
    # collector was disabled for. Serial + placement-first keeps one node's app
    # thread busy at a time instead of four. If SPDK trouble shows up right
    # after an "[node_dumps_bg]" line, this is the first suspect.
    BACKGROUND_NODE_DUMPS = True

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.test_name = "longfio_nochurn_rapid_outages_v2"
        self.available_fabrics = ["tcp"]   # overwritten in run()
        self.max_fault_tolerance = 1       # overwritten in run()
        self._last_outage_node = None      # for non-related node selection
        self.k8s_utils = None              # initialised in run() when k8s_test=True
        # Same four outages as LblkRapidOutageStressDocker, so a failure
        # here and a failure there are comparable. The base keeps
        # storage_node_reboot out of its default list and documents the
        # branch at _perform_outage as opt-in; lblk_stress.py opts in the
        # same way.
        #
        # Added 2026-10-15, reverted the same day when the run hit 52 FIO
        # I/O errors in 1h03m on its second reboot, and restored on
        # 2026-10-17 at Raunak's request. Expect that failure to come
        # back until SFAM-2827 is fixed: one reboot leaves every peer
        # unhealthy for ~50s, because UNREACHABLE counts as a state where
        # peer connections must still work, so two reboots a few minutes
        # apart overlap into a window with no healthy node and no usable
        # path. Reboot is also the only one of the four that reloads a
        # node's lvstore from disk, which on lblk goes back through the
        # kernel block layer, so the coverage is worth the noise.
        if "storage_node_reboot" not in self.outage_types:
            self.outage_types.append("storage_node_reboot")
        # Gap pacing (MIN/MAX_OUTAGE_GAP_SEC, _node_online_ts,
        # _outaged_since_checkpoint) comes from TestClusterBase.
        # Bootstrap objects are pinned: mounted, running FIO, never deleted, so
        # they age across the whole run and we see how long-lived volumes
        # recover. Churn objects are API-only and are the ones we delete.
        self.total_lvols = 12
        self.MAX_TOTAL_OBJECTS = 65       # lvols + clones, pinned and churn together
        self.CHURN_CREATE_PER_CHECKPOINT = (5, 10)
        self._churn_lvols = {}            # name -> id, no dependents
        # lvol+snapshot+clone chains, only ever deleted whole and in order
        self._churn_groups = []           # [{lvol, snap, clone}]
        self._churn_ns_parent = None      # namespaced-subsystem parent lvol name
        self.max_namespace_per_subsys = 10
        # Namespaced volumes are part of the standing set, not just churn. Churn
        # only runs at a checkpoint, so on a run that fails early (as
        # longfio_nochurn_rapid_outages_v2-20260910-135445 did, in iteration 2)
        # nothing namespaced ever got created and every lvol had
        # max_namespace_per_subsys=1. These are created at bootstrap instead, so
        # shared-subsystem volumes are present from the first outage onward.
        self.NAMESPACED_PARENTS = 3
        self.CHILDREN_PER_PARENT = 2
        self.parent_to_children = {}      # parent lvol name -> [child names]
        self._nqn_to_parent = {}          # subsystem nqn -> parent lvol name
        # FIO is kicked once per checkpoint, so one wave has to outlast every
        # outage in the window, and the wait timeout has to exceed the runtime
        # or the checkpoint join gives up on FIO that is still legitimately
        # running.
        #
        # Measured, not estimated: in the 20260910 run one dual iteration took
        # 877s (14:11:28 outage to 14:26:05 next outage), dominated by
        # graceful_shutdown recovery at 853s -- _recover_node_after_failover
        # allows 8 attempts, each a restart plus a 300s wait, with 60s backoff
        # when a concurrent restart is rejected. An earlier 400s estimate would
        # have left FIO covering barely two of the five outages in a window.
        self.EXPECTED_ITERATION_SEC = 900
        # 5 x 900 = 4500s would cover the window exactly; 4000 is deliberately a
        # little under, which is fine while iterations come in around 800s and
        # loses IO only on the tail of the last outage if they run to 900s.
        # The wait has to stay above the runtime or the checkpoint join gives up
        # on FIO that is still legitimately running.
        # 8000, up from 4000. On lblk_rapid_outage_docker-20260924-171741 the
        # five outages of a wave took fifteen minutes end to end (17:39-17:54)
        # while the wave itself ran 4000s, so IO outlasted the outages it was
        # there to cover by a wide margin and the run was dominated by waiting
        # for it. Doubling the runtime keeps IO under every outage of a longer
        # or slower wave; it does not make the run faster, and if the aim is
        # more outages per hour the lever is the number of outages per
        # checkpoint, not this.
        self.FIO_WAVE_RUNTIME_SEC = 8000
        self._per_wave_fio_runtime = self.FIO_WAVE_RUNTIME_SEC

        # Runtime is not the whole wall clock. `--time_based --runtime` starts
        # counting only once FIO has laid out its files, and with
        # --size=19G --nrfiles=8 that comes first and is not free. Measured on
        # lblk_rapid_outage_docker-20260924-171741: launched 17:38, job
        # processes forked 18:16 -- 38 minutes of layout -- then 4000s of
        # runtime, due to finish 19:22:40.
        #
        # The budget was a flat 5000, which expired at 19:22:12: twenty-eight
        # seconds before the job it was waiting for would have exited. The run
        # failed with "FIO process list not empty" naming a job that went on to
        # write a clean summary (run=4000001msec) a minute later.
        #
        # So it is sized as layout allowance plus runtime. Erring long costs
        # only the time to notice a genuine hang; erring short fails runs that
        # were working, which is the worse of the two and is what happened.
        self.FIO_LAYOUT_ALLOWANCE_SEC = 3600
        self._fio_wait_timeout = (self.FIO_WAVE_RUNTIME_SEC
                                  + self.FIO_LAYOUT_ALLOWANCE_SEC)

    # ── helper: ft-aware single-node selection ───────────────────────────────

    def _pick_outage_node_v2(self):
        """Return one node UUID to outage, respecting fault-tolerance rules.

        - ft >= 2    : any node is safe
        - ft <  2 + self.npcs >= 2 : avoid the secondary partner of the last
          outaged node so the same replica group isn’t hit back-to-back.
        """
        all_nodes = self.sn_nodes[:]
        random.shuffle(all_nodes)

        if self.max_fault_tolerance >= 2:
            return all_nodes[0]

        if self.npcs >= 2 and self._last_outage_node:
            partner = self.sn_primary_secondary_map.get(self._last_outage_node)
            avoid = {self._last_outage_node}
            if partner:
                avoid.add(partner)
            candidates = [n for n in all_nodes if n not in avoid]
            if candidates:
                return candidates[0]

        return all_nodes[0]

    # ── Override 1: lvol creation — fabric + ndcs/npcs ───────────────────────

    def _create_lvols(self, count=1):
        for _ in range(count):
            fs_type = random.choice(["ext4", "xfs"])
            is_crypto = random.choice([True, False])
            fabric = random.choice(self.available_fabrics)
            ndcs, npcs_geom = self.ndcs, self.npcs

            name_core = f"{self.lvol_base}_{_rand_id(6, first_alpha=False)}"
            lvol_name = name_core if not is_crypto else f"c{name_core}"

            self.logger.info(
                f"[V2] Creating lvol {lvol_name!r}: fs={fs_type}, crypto={is_crypto}, "
                f"fabric={fabric}, ndcs={ndcs}, npcs={npcs_geom}"
            )

            add_kwargs = dict(
                lvol_name=lvol_name,
                pool_name=self.pool_name,
                size=self.lvol_size,
                crypto=is_crypto,
                fabric=fabric,
                distr_ndcs=ndcs,
                distr_npcs=npcs_geom,
            )

            # Avoid outage node & partner during initial placement
            if self.current_outage_node:
                skip_nodes = [
                    self.current_outage_node,
                    self.sn_primary_secondary_map.get(self.current_outage_node),
                ]
                skip_nodes += [
                    p for p, s in self.sn_primary_secondary_map.items()
                    if s == self.current_outage_node
                ]
                host_id = [n for n in self.sn_nodes_with_sec if n not in skip_nodes]
                if host_id:
                    add_kwargs["host_id"] = host_id[0]

            self._wait_cluster_active()
            try:
                self.sbcli_utils.add_lvol(**add_kwargs)
            except Exception as e:
                self.logger.warning(
                    f"[V2] lvol create failed ({lvol_name}, ndcs={ndcs}, npcs={npcs_geom}): {e}; "
                    f"retrying with cluster default geometry"
                )
                add_kwargs["distr_ndcs"] = 0
                add_kwargs["distr_npcs"] = 0
                self._wait_cluster_active()
                try:
                    self.sbcli_utils.add_lvol(**add_kwargs)
                except Exception as e2:
                    self.logger.warning(f"[V2] Retry lvol create failed ({lvol_name}): {e2}; skipping")
                    continue

            lvol_id = self.sbcli_utils.get_lvol_id(lvol_name)
            self.lvol_mount_details[lvol_name] = {
                "ID": lvol_id,
                "Command": None,
                "Mount": None,
                "Device": None,
                "MD5": None,
                "FS": fs_type,
                "Log": f"{self.log_path}/{lvol_name}.log",
                "snapshots": [],
                "iolog_base_path": f"{self.log_path}/{lvol_name}_fio_iolog",
            }

            self.ssh_obj.exec_command(
                node=self.mgmt_nodes[0],
                command=f"{self.base_cmd} lvol list",
                supress_logs=True,
            )

            lvol_node_id = self.sbcli_utils.get_lvol_details(lvol_id=lvol_id)[0]["node_id"]
            self.node_vs_lvol.setdefault(lvol_node_id, []).append(lvol_name)

            connect_ls = self.sbcli_utils.get_lvol_connect_str(lvol_name=lvol_name)
            self.lvol_mount_details[lvol_name]["Command"] = connect_ls

            client_node = random.choice(self.fio_node)
            self.lvol_mount_details[lvol_name]["Client"] = client_node

            initial = self.ssh_obj.get_devices(node=client_node)
            for c in connect_ls:
                _, err = self.ssh_obj.exec_command(node=client_node, command=c)
                if err:
                    nqn = self.sbcli_utils.get_lvol_details(lvol_id=lvol_id)[0]["nqn"]
                    self.ssh_obj.disconnect_nvme(node=client_node, nqn_grep=nqn)
                    self.logger.info(f"[V2] connect error → cleaning lvol {lvol_name}")
                    self.sbcli_utils.delete_lvol(lvol_name=lvol_name, max_attempt=120, skip_error=True)
                    sleep_n_sec(3)
                    del self.lvol_mount_details[lvol_name]
                    self.node_vs_lvol[lvol_node_id].remove(lvol_name)
                    break

            if lvol_name not in self.lvol_mount_details:
                continue

            final = self.ssh_obj.get_devices(node=client_node)
            new_dev = None
            for d in final:
                if d not in initial:
                    new_dev = f"/dev/{d.strip()}"
                    break
            if not new_dev:
                raise LvolNotConnectException(f"[V2] LVOL {lvol_name!r} did not connect")

            # The diff takes the first new device, which is only safe while
            # this lvol's subsystem holds nothing else. These lvols are
            # namespaced, so a sibling can join and a connect can surface two
            # namespaces at once; picking the wrong one and formatting it
            # destroys a live volume (see docker_allnodes_data_corruption_rca_20260911_1629).
            self._assert_device_unclaimed(client_node, new_dev, lvol_name)

            self.lvol_mount_details[lvol_name]["Device"] = new_dev
            self.ssh_obj.format_disk(node=client_node, device=new_dev, fs_type=fs_type)

            mnt = f"{self.mount_path}/{lvol_name}"
            self.ssh_obj.mount_path(node=client_node, device=new_dev, mount_path=mnt)
            self.lvol_mount_details[lvol_name]["Mount"] = mnt

            self.ssh_obj.delete_files(client_node, [
                f"{mnt}/*fio*",
                f"{self.log_path}/local-{lvol_name}_fio*",
                f"{self.log_path}/{lvol_name}_fio_iolog*",
            ])

        # Namespaced parents and children join the standing set here, while we
        # are still inside _bootstrap_cluster's create step -- so the snapshot,
        # clone and FIO stages that follow treat them like any other member.
        self._create_namespaced_lvols()
        self._assert_subsystem_sharing()

    # ── Override 2: outage — ft-aware node selection + K8s ───────────────────

    def _perform_outage(self):
        self.current_outage_node = self._pick_outage_node_v2()

        # K8s: drop network-interrupt from the eligible pool
        available_types = list(self.outage_types)
        if self.k8s_test:
            available_types = [t for t in available_types if "network_interrupt" not in t]
            if not available_types:
                available_types = ["graceful_shutdown"]
        random.shuffle(available_types)
        outage_type = available_types[0]

        if self.first_outage_ts is None:
            self.first_outage_ts = int(datetime.now().timestamp())

        # Diagnostics deliberately NOT collected here. On docker this is ~40
        # sequential SSH commands and was the single biggest contributor to the
        # gap before the next outage; it now runs once per checkpoint instead.
        self._pace_next_outage()

        self.outage_start_time = int(datetime.now().timestamp())
        self._log_outage_event(self.current_outage_node, outage_type, "Outage started")
        self.logger.info(
            f"[V2] Outage={outage_type} node={self.current_outage_node} "
            f"ft={self.max_fault_tolerance}"
        )

        node_details = self.sbcli_utils.get_storage_node_details(self.current_outage_node)
        node_ip = node_details[0]["mgmt_ip"]
        node_rpc_port = node_details[0]["rpc_port"]
        self._outaged_since_checkpoint.add(node_ip)

        if outage_type == "graceful_shutdown":
            deadline = time.time() + 300
            while True:
                try:
                    self.sbcli_utils.shutdown_node(node_uuid=self.current_outage_node, force=False)
                except Exception as e:
                    self.logger.warning(f"[V2] shutdown_node raised: {e}")
                sleep_n_sec(30)
                nd = self.sbcli_utils.get_storage_node_details(self.current_outage_node)
                if nd[0]["status"] == "offline":
                    self.logger.info(f"[V2] Node {self.current_outage_node} offline.")
                    break
                if time.time() >= deadline:
                    raise RuntimeError(
                        f"[V2] Node {self.current_outage_node} did not go offline within 5 min."
                    )
                self.logger.info(f"[V2] Node {self.current_outage_node} not yet offline; retrying...")

        elif outage_type == "container_stop":
            if self.k8s_test and self.k8s_utils:
                self.k8s_utils.stop_spdk_pod(node_ip)
            else:
                self.ssh_obj.stop_spdk_process(node_ip, node_rpc_port, self.cluster_id)
            self.sbcli_utils.wait_for_storage_node_status(
                self.current_outage_node, ["offline", "unreachable"], timeout=900
            )

        elif outage_type == "storage_node_reboot":
            # Not in the default outage_types: this branch exists so a
            # subclass CAN opt in. Without it, appending the type to
            # outage_types would select it, fall through the if/elif chain
            # below, and count an outage that never happened.
            self.ssh_obj.notify_outage_started([node_ip])
            boot_id_before = self._boot_id(node_ip)
            self.ssh_obj.reboot_node(node_ip)
            try:
                self.sbcli_utils.wait_for_storage_node_status(
                    self.current_outage_node, ["offline", "unreachable"],
                    timeout=900
                )
            except TimeoutError:
                # A reboot the control plane never saw is not a failed test.
                # Run 46371930918 died here on outage 24 after 3h43m: vm201
                # was rebooted at 11:01:45, the host answered ssh again 28s
                # later, SPDK was serving 6 bdevs by 11:04:53, and the
                # StorageNodeMonitor logged every check True for the 145
                # cycles that followed. It had seen the gap -- Connection
                # refused on :5000 and :4420 between 11:02:22 and 11:03:48 --
                # and correctly declined to condemn a node that came back.
                # The wait then spent its whole budget on a status the
                # cluster was never going to publish and failed a healthy
                # four-node cluster.
                #
                # So the reboot is confirmed by the host, not by the
                # cluster's opinion of it. A changed boot_id means the kernel
                # came up again, which is the thing this outage asked for;
                # the outage was simply shorter than the monitor's tolerance.
                # An UNCHANGED boot_id is the real failure -- `sudo reboot`
                # returns no status, so a reboot that never happened looks
                # exactly like one that did until you check this.
                boot_id_after = self._boot_id(node_ip)
                if boot_id_before and boot_id_after and boot_id_before != boot_id_after:
                    self.logger.warning(
                        "[V2] %s rebooted (boot_id %s -> %s) but never left "
                        "'online': it returned before the control plane's "
                        "failure tolerance elapsed. The outage happened and "
                        "drove no state transition, so this iteration "
                        "exercised no failover. Continuing.",
                        node_ip, boot_id_before[:8], boot_id_after[:8])
                else:
                    raise AssertionError(
                        f"[V2] {node_ip} never left 'online' and its boot_id "
                        f"did not change ({boot_id_before} -> "
                        f"{boot_id_after}), so the host did not reboot. "
                        f"`sudo reboot` reports no status, so a refused or "
                        f"lost reboot is indistinguishable from a successful "
                        f"one without this check."
                    )

        elif outage_type == "interface_full_network_interrupt":
            if not self.k8s_test and node_ip in self.container_nodes:
                ts = int(datetime.now().timestamp())
                local_log_dir = f"/tmp/outage_logs/{self.current_outage_node}_{ts}"
                self.ssh_obj.start_local_docker_logging(
                    node_ip,
                    self.container_nodes[node_ip],
                    local_log_dir,
                    self.test_name,
                )
                self._local_outage_log_dirs[self.current_outage_node] = (node_ip, local_log_dir)

            # 30 s  → network blip; SPDK stays running, tests reconnect path
            # 300 s → triggers SPDK abort, tests full restart/recovery
            # 600 s → same as 300 s but longer outage window
            # outage_dur = random.choice([30, 300, 600])
            outage_dur = random.choice([300, 600])
            outage_type = f"interface_full_network_interrupt_{outage_dur}sec"
            self.logger.info(f"[V2] Network outage duration: {outage_dur}s")

            active = self.ssh_obj.get_active_interfaces(node_ip)
            self.ssh_obj.disconnect_all_active_interfaces(node_ip, active, outage_dur)
            # disconnect_all_active_interfaces blocks for outage_dur seconds then reconnects

            if outage_dur >= 300:
                # Long outage: SPDK should have aborted; wait for offline detection
                sleep_n_sec(200)
                try:
                    self.sbcli_utils.wait_for_storage_node_status(
                        self.current_outage_node, ["offline", "down"], timeout=130
                    )
                except Exception:
                    self.logger.info("[V2] Node may not have aborted; will check in recovery.")
            else:
                # Short blip: SPDK likely stayed alive; brief stabilisation wait
                sleep_n_sec(30)

        return outage_type

    # ── Override 3: restart — 4-retry + 30–60 s gap + K8s ───────────────────

    def restart_nodes_after_failover(self, outage_type):
        self.logger.info(f"[V2] Recovering outage={outage_type} node={self.current_outage_node}")

        if outage_type == "graceful_shutdown":
            max_retries = 4
            retry_delay = 10
            for attempt in range(max_retries):
                # Logging is restarted once after recovery, not around every
                # attempt -- three sweeps across every storage node cost more
                # than the whole gap budget.
                try:
                    force = (attempt == max_retries - 1)
                    if force:
                        self.logger.info("[V2] Restart node with force=True (last attempt).")
                    else:
                        self.logger.info(f"[V2] Restart node attempt {attempt + 1}/{max_retries}.")
                    if self.k8s_test:
                        self.sbcli_utils.restart_node(
                            node_uuid=self.current_outage_node, force=force
                        )
                    else:
                        self.ssh_obj.restart_node(
                            node=self.mgmt_nodes[0],
                            node_id=self.current_outage_node,
                            force=force,
                        )
                    self.sbcli_utils.wait_for_storage_node_status(
                        self.current_outage_node, "online", timeout=300
                    )
                    break
                except Exception:
                    if attempt < max_retries - 1:
                        self.logger.info(
                            f"[V2] Restart attempt {attempt + 1} failed; retrying in {retry_delay}s…"
                        )
                        sleep_n_sec(retry_delay)
                    else:
                        self.logger.info("[V2] All restart attempts exhausted.")
                        raise
            # Safety-net wait
            self.sbcli_utils.wait_for_storage_node_status(
                self.current_outage_node, "online", timeout=300
            )

        elif outage_type == "container_stop":
            self.sbcli_utils.wait_for_storage_node_status(
                self.current_outage_node, "online", timeout=900
            )

        elif outage_type == "storage_node_reboot":
            # The machine is coming back on its own; what has to be waited out
            # is the whole stack behind it. Longer than the others because a
            # reboot is: kernel, then the node agent, then SPDK.
            self.sbcli_utils.wait_for_storage_node_status(
                self.current_outage_node, "online", timeout=1200
            )
            # Second remount, because the first one can be missed. A reboot
            # drops /mnt/nfs_share -- there is no fstab entry -- and
            # SshUtils.reboot_node remounts it, but only if ssh comes back
            # inside ITS budget, which is 300s against the 1200s allowed
            # here. A reboot whose ssh returns late therefore carries on
            # with the path unmounted, and nothing notices: writes still
            # succeed, straight onto the root filesystem. That is how
            # 192.168.10.201 accumulated 20G, hit 95% and stopped coming
            # back in run 20261004-082535.
            #
            # Goes through _remount_nfs_after_reboot rather than calling
            # ensure_nfs_mounted directly: that helper is where the
            # SKIP_NFS escape hatch and the "it landed on the root
            # filesystem" warning live, and calling the mount underneath it
            # would quietly ignore both. It greps the mount table first, so
            # on the normal path -- where reboot_node already remounted --
            # this is a no-op.
            try:
                node_ip = self.sbcli_utils.get_storage_node_details(
                    self.current_outage_node)[0]["mgmt_ip"]
                self.ssh_obj._remount_nfs_after_reboot(node_ip)
            except Exception as exc:                  # noqa: BLE001
                self.logger.warning(
                    "[nfs] post-reboot remount check on %s failed: %s",
                    self.current_outage_node, str(exc)[:160])

        elif "network_interrupt" in outage_type:
            self.sbcli_utils.wait_for_storage_node_status(
                self.current_outage_node, "online", timeout=900
            )

        self._log_outage_event(self.current_outage_node, outage_type, "Node online")
        # Start the gap clock here, not at the end of this method: everything
        # below (log flush, logging restart, cooldown) is exactly the idle time
        # the budget is meant to cover.
        self._mark_nodes_online()
        self.outage_end_time = int(datetime.now().timestamp())
        self._last_outage_node = self.current_outage_node

        # Flush local network-outage logs to NFS
        if self.current_outage_node in self._local_outage_log_dirs:
            _nip, _local_dir = self._local_outage_log_dirs.pop(self.current_outage_node)
            nfs_target = os.path.join(self.docker_logs_path, _nip, "local_logs")
            self.ssh_obj.flush_local_logs_to_nfs(_nip, _local_dir, nfs_target)
            self.logger.info(f"[V2] Flushed local outage logs to NFS: {nfs_target}")

        # Diagnostics and per-lvol block-size probing both moved to the
        # checkpoint; see _perform_outage for why.

        # Restart container log streaming
        if not self.k8s_test:
            for node in self.storage_nodes:
                self.ssh_obj.restart_docker_logging(
                    node_ip=node,
                    containers=self.container_nodes[node],
                    log_dir=os.path.join(self.docker_logs_path, node),
                    test_name=self.test_name,
                )
        else:
            self.runner_k8s_log.restart_logging()

        # One outage is now complete. Check FIO here rather than at the
        # checkpoint: a failure is detected within this cycle and is
        # attributable to THIS outage, and any job that reached the end of its
        # runtime is relaunched on the spot instead of the loop waiting for
        # the whole wave. Measured at about a second.
        self.rapid_after_outage(f"after {outage_type}")

        # small cool-down before next outage
        sleep_n_sec(10)

    # ── namespaced (shared-subsystem) volumes in the standing set ────────────

    def _create_namespaced_lvols(self):
        """Create namespaced parent/child lvols and mount every namespace.

        A child created with ``namespace=True`` is auto-grouped into an existing
        parent subsystem, so it does NOT get its own controller and must not be
        `nvme connect`-ed again. Only the parent is connected; the children are
        surfaced with a namespace rescan and then resolved by (NQN, NSID) via
        get_nvme_device_for_nqn -- the before/after device diff the plain path
        uses cannot tell which new block device belongs to which child.
        """
        client_node = random.choice(self.fio_node)
        self.logger.info(f"[namespace] all namespaced volumes pinned to client {client_node}")
        for _ in range(self.NAMESPACED_PARENTS):
            parent = f"nsp{_rand_id(8, first_alpha=False)}"
            fs_type = random.choice(["ext4", "xfs"])

            self._wait_cluster_active()
            try:
                self.sbcli_utils.add_lvol(
                    lvol_name=parent,
                    pool_name=self.pool_name,
                    size=self.lvol_size,
                    max_namespace_per_subsys=self.max_namespace_per_subsys,
                )
                parent_id = self.sbcli_utils.get_lvol_id(parent)
            except Exception as exc:
                self.logger.warning(f"[namespace] parent create failed ({parent}): {exc}")
                continue
            if not parent_id:
                self.logger.warning(f"[namespace] parent {parent} created but no id resolved")
                continue

            parent_nqn = self.sbcli_utils.get_lvol_details(lvol_id=parent_id)[0]["nqn"]
            self.logger.info(
                f"[namespace] parent {parent} ({parent_id}) nqn={parent_nqn} "
                f"max_namespace_per_subsys={self.max_namespace_per_subsys}"
            )

            if not self._connect_and_mount(parent, parent_id, client_node, fs_type):
                continue
            self._namespaced_lvols.add(parent)
            self.parent_to_children[parent] = []
            self._nqn_to_parent[parent_nqn] = parent

            # children join the parent's subsystem, each taking its own NSID
            for _c in range(self.CHILDREN_PER_PARENT):
                child = f"nsc{_rand_id(8, first_alpha=False)}"
                self._wait_cluster_active()
                try:
                    self.sbcli_utils.add_lvol(
                        lvol_name=child,
                        pool_name=self.pool_name,
                        size=self.lvol_size,
                        namespace=True,
                    )
                    child_id = self.sbcli_utils.get_lvol_id(child)
                except Exception as exc:
                    self.logger.warning(f"[namespace] child create failed ({child}): {exc}")
                    continue
                if not child_id:
                    continue

                details = self.sbcli_utils.get_lvol_details(lvol_id=child_id)[0]
                child_nqn, child_ns = details.get("nqn"), details.get("ns_id")
                if child_nqn != parent_nqn:
                    # The backend auto-groups into any subsystem with room, so a
                    # child can join an earlier parent. Record it against the
                    # subsystem it actually joined rather than the one we asked
                    # for, or parent_to_children reports the wrong topology.
                    # Not a fault: namespace=True asks for a shared subsystem,
                    # not for THIS parent's. Logged at info so it stops reading
                    # like a defect -- it happens on every run, and treating it
                    # as one sent us looking at the control plane when the gap
                    # was that we never connected the subsystem it chose.
                    self.logger.info(
                        f"[namespace] child {child} joined {child_nqn} rather than "
                        f"the parent subsystem {parent_nqn}; connecting it there"
                    )
                # Resolving without a usable NSID would hand back "any head on
                # this NQN" -- in a shared subsystem that is very likely the
                # parent's namespace, and we would then mkfs the parent. Refuse
                # rather than risk it.
                if not isinstance(child_ns, int) or child_ns < 1:
                    self.logger.warning(
                        f"[namespace] child {child} reported ns_id={child_ns!r}; "
                        f"refusing to resolve its device without a valid NSID"
                    )
                    continue

                self.ssh_obj.rescan_live_nvme_controllers(client_node)
                sleep_n_sec(3)
                device = self.ssh_obj.get_nvme_device_for_nqn(
                    client_node, child_nqn, ns_id=child_ns)

                # A rescan only re-reads controllers the client is ALREADY
                # connected to, so it can never reveal a subsystem nobody has
                # connected. Asking for namespace=True does not promise the
                # parent's subsystem -- the control plane places the child
                # wherever it likes, and children regularly form a subsystem
                # of their own headed by the first of them. When that happens
                # the parent's connection is no help and the child has to be
                # connected on its own terms.
                #
                # Every run since at least 2026-10-17 placed children outside
                # the parent subsystem; it only stopped surfacing devices once
                # enough of them landed in a subsystem the client had never
                # connected (2 children -> 0 lost, 6 -> all 6 lost), which is
                # what failed run 20261020-052956 at bootstrap.
                #
                # get_lvol_connect_str asks the control plane for THIS lvol's
                # connect command, so it targets the right subsystem whatever
                # that turned out to be. Only run it when no device is already
                # there, so a child sharing an open subsystem does not get a
                # second controller.
                if not device:
                    self.logger.info(
                        f"[namespace] child {child} not reachable yet; connecting "
                        f"its own subsystem {child_nqn[-28:]}"
                    )
                    try:
                        for c in self.sbcli_utils.get_lvol_connect_str(lvol_name=child):
                            _, err = self.ssh_obj.exec_command(node=client_node, command=c)
                            if err:
                                self.logger.warning(
                                    f"[namespace] connect failed for child {child}: {err}")
                    except Exception as exc:                      # noqa: BLE001
                        self.logger.warning(
                            f"[namespace] could not build a connect string for "
                            f"child {child}: {exc}")
                    self.ssh_obj.rescan_live_nvme_controllers(client_node)
                    sleep_n_sec(3)
                    device = self.ssh_obj.get_nvme_device_for_nqn(
                        client_node, child_nqn, ns_id=child_ns)

                if not device:
                    self.logger.warning(
                        f"[namespace] no device surfaced for child {child} "
                        f"(nqn={child_nqn} nsid={child_ns}) even after connecting; "
                        f"skipping"
                    )
                    continue

                # Belt and braces: never format a device another volume already
                # owns, whatever the NSID bookkeeping said.
                claimed = {d.get("Device") for d in self.lvol_mount_details.values()}
                claimed |= {d.get("Device") for d in self.clone_mount_details.values()}
                if device in claimed:
                    self.logger.warning(
                        f"[namespace] resolved {device} for child {child}, but that "
                        f"device is already in use; skipping to avoid reformatting it"
                    )
                    continue

                # Register the subsystem against this client before anything
                # else can want it. A child found by rescan never ran an
                # `nvme connect`, so ssh_utils' own hook never saw it and the
                # registry would not know the subsystem is in use -- which is
                # how a clone inheriting the same NQN came to be connected on
                # the other client.
                _prev = ssh_utils.claim_nqn(child_nqn, client_node)
                if _prev:
                    self.logger.warning(
                        f"[namespace] child {child} resolved on {client_node} "
                        f"but its subsystem {child_nqn[-28:]} is held by "
                        f"{_prev}; leaving the holder as {_prev} so later "
                        f"volumes follow it there")

                self.logger.info(
                    f"[namespace] child {child} nsid={child_ns} -> {device} "
                    f"(subsystem {child_nqn[-28:]}, requested against "
                    f"{parent})")
                self._register_and_mount_device(child, child_id, client_node, fs_type, device)
                self._namespaced_lvols.add(child)
                owner = self._nqn_to_parent.get(child_nqn, parent)
                self.parent_to_children.setdefault(owner, []).append(child)

        total_children = sum(len(c) for c in self.parent_to_children.values())
        self.logger.info(
            f"[namespace] {len(self.parent_to_children)} parent(s) with "
            f"{total_children} child namespace(s): {self.parent_to_children}"
        )

    def _connect_and_mount(self, lvol_name, lvol_id, client_node, fs_type):
        """Connect a brand-new subsystem, then format and mount its namespace."""
        connect_ls = self.sbcli_utils.get_lvol_connect_str(lvol_name=lvol_name)
        initial = self.ssh_obj.get_devices(node=client_node)
        for c in connect_ls:
            _, err = self.ssh_obj.exec_command(node=client_node, command=c)
            if err:
                self.logger.warning(f"[namespace] connect failed for {lvol_name}: {err}")
                return False
        final = self.ssh_obj.get_devices(node=client_node)
        new_dev = next((f"/dev/{d.strip()}" for d in final if d not in initial), None)
        if not new_dev:
            self.logger.warning(f"[namespace] {lvol_name} did not surface a device")
            return False
        self._register_and_mount_device(lvol_name, lvol_id, client_node, fs_type, new_dev)
        self.lvol_mount_details[lvol_name]["Command"] = connect_ls
        return True

    def _register_and_mount_device(self, lvol_name, lvol_id, client_node, fs_type, device):
        """Record an lvol in lvol_mount_details and mount *device* for it.

        Registering here is what gets these volumes picked up by
        _seed_snapshots_and_clones, _kick_fio_for_all and the FIO validation --
        they are ordinary members of the standing set, just namespaced.
        """
        self.lvol_mount_details[lvol_name] = {
            "ID": lvol_id,
            "Command": None,
            "Mount": None,
            "Device": device,
            "MD5": None,
            "FS": fs_type,
            "Log": f"{self.log_path}/{lvol_name}.log",
            "snapshots": [],
            "iolog_base_path": f"{self.log_path}/{lvol_name}_fio_iolog",
            "Client": client_node,
        }
        self.ssh_obj.format_disk(node=client_node, device=device, fs_type=fs_type)
        mnt = f"{self.mount_path}/{lvol_name}"
        self.ssh_obj.mount_path(node=client_node, device=device, mount_path=mnt)
        self.lvol_mount_details[lvol_name]["Mount"] = mnt
        self.ssh_obj.delete_files(client_node, [
            f"{mnt}/*fio*",
            f"{self.log_path}/local-{lvol_name}_fio*",
            f"{self.log_path}/{lvol_name}_fio_iolog*",
        ])

    # ── churn: exercise create/delete while migration is still in flight ─────

    def _total_object_count(self):
        """Everything backed by an lvol: pinned bootstrap objects plus churn.

        A group contributes its lvol and, when the clone was created, the
        clone; the snapshot is not itself an lvol.
        """
        grouped = sum(1 + (1 if g.get("clone") else 0) for g in self._churn_groups)
        return (len(self.lvol_mount_details) + len(self.clone_mount_details)
                + len(self._churn_lvols) + grouped)

    def _churn_create(self):
        """Create a few dynamic lvols, and snapshot/clone some of them.

        API only -- no connect, no mkfs, no mount. _seed_snapshots_and_clones
        does all of that and takes minutes per object (it contains two
        get_snapshot_id polls that each block up to 600s); this is 2-4 API
        calls per object, which is what makes it affordable at a checkpoint.
        """
        # An lvol add against a cluster still in activation comes back 400, so
        # settle first. This is the checkpoint, where a wait is already fine.
        try:
            self._wait_cluster_active()
        except Exception as exc:
            self.logger.warning(
                f"[churn] Cluster did not report active ({exc}); skipping create"
            )
            return

        low, high = self.CHURN_CREATE_PER_CHECKPOINT
        wanted = random.randint(low, high)
        created = 0
        for _ in range(wanted):
            if self._total_object_count() >= self.MAX_TOTAL_OBJECTS:
                self.logger.info(
                    f"[churn] At object cap {self.MAX_TOTAL_OBJECTS}; stopping create"
                )
                break

            name = f"churn{_rand_id(10, first_alpha=False)}"
            shape = random.choice(["plain", "crypto", "namespaced"])
            kwargs = {
                "lvol_name": name,
                "pool_name": self.pool_name,
                "size": self.lvol_size,
                "crypto": shape == "crypto",
            }
            if shape == "namespaced":
                if self._churn_ns_parent is None:
                    # The first namespaced lvol opens a subsystem that later
                    # ones are auto-grouped into, so they share one NVMe
                    # subsystem and each take their own NSID.
                    kwargs["max_namespace_per_subsys"] = self.max_namespace_per_subsys
                else:
                    kwargs["namespace"] = True

            try:
                self.sbcli_utils.add_lvol(**kwargs)
                lvol_id = self.sbcli_utils.get_lvol_id(lvol_name=name)
            except Exception as exc:
                self.logger.warning(f"[churn] create failed for {name} ({shape}): {exc}")
                continue
            if not lvol_id:
                self.logger.warning(f"[churn] {name} created but no id resolved")
                continue

            if shape == "namespaced" and self._churn_ns_parent is None:
                self._churn_ns_parent = name

            created += 1
            self.logger.info(f"[churn] created {shape} lvol {name} ({lvol_id})")

            # Snapshot + clone roughly half of them, so the delete path has
            # dependent objects to work through rather than bare lvols. Those
            # become a group that is only ever deleted as a unit, in dependency
            # order, because a snapshot cannot go while a clone of it exists
            # and an lvol cannot go while it still has a snapshot.
            group = None
            if random.random() < 0.5:
                group = self._churn_snapshot_and_clone(name, lvol_id)
            if group:
                group["lvol"] = (name, lvol_id)
                self._churn_groups.append(group)
            else:
                self._churn_lvols[name] = lvol_id

        self.logger.info(
            f"[churn] created {created} lvol(s); total objects now "
            f"{self._total_object_count()}/{self.MAX_TOTAL_OBJECTS}"
        )

    def _churn_snapshot_and_clone(self, lvol_name, lvol_id):
        """Snapshot *lvol_name* and clone it. Returns the group, or None."""
        snap_name = f"csnap{_rand_id(10, first_alpha=False)}"
        try:
            self.sbcli_utils.add_snapshot(lvol_id, snap_name)
            snap_id = self.sbcli_utils.get_snapshot_id(snap_name)
        except Exception as exc:
            self.logger.warning(f"[churn] snapshot failed for {lvol_name}: {exc}")
            return None
        if not snap_id:
            self.logger.warning(f"[churn] snapshot {snap_name} created but no id resolved")
            return None

        clone_name = f"cclone{_rand_id(10, first_alpha=False)}"
        try:
            self.sbcli_utils.add_clone(snap_id, clone_name)
            clone_id = self.sbcli_utils.get_lvol_id(lvol_name=clone_name)
        except Exception as exc:
            self.logger.warning(f"[churn] clone failed for {snap_name}: {exc}")
            clone_id = None

        self.logger.info(
            f"[churn] created snapshot {snap_name}"
            + (f" + clone {clone_name}" if clone_id else " (clone failed)")
        )
        return {
            "snap": (snap_name, snap_id),
            "clone": (clone_name, clone_id) if clone_id else None,
        }

    def _fire_lvol_delete(self, name, lvol_id, kind):
        """Issue a delete and defer the verification to the next checkpoint.

        sbcli_utils.delete_lvol polls for up to 15 minutes, which is unusable
        even at a checkpoint, so send the raw DELETE and let
        validate_pending_deletions reconcile later.
        """
        try:
            self.sbcli_utils.delete_request(api_url=f"/lvol/{lvol_id}")
            self.logger.info(f"[churn] delete issued for {kind} {name} ({lvol_id})")
        except Exception as exc:
            self.logger.warning(f"[churn] delete request failed for {name}: {exc}")
        self.record_pending_lvol_delete(name, lvol_id)

    def _churn_delete(self):
        """Delete a subset of churn objects, without waiting for any of them.

        Dependency order is not optional here: a snapshot cannot be deleted
        while a clone of it exists, and an lvol cannot be deleted while it
        still has a snapshot. Groups are therefore deleted whole -- clone,
        then snapshot, then lvol -- so we never leave the reconciler chasing a
        delete that can never succeed.
        """
        # Plain lvols: nothing depends on them.
        plain = [n for n in self._churn_lvols if n != self._churn_ns_parent]
        for name in random.sample(plain, len(plain) // 2):
            self._fire_lvol_delete(name, self._churn_lvols.pop(name), "lvol")

        # Groups: whole chain or nothing.
        doomed = random.sample(self._churn_groups, len(self._churn_groups) // 2)
        for group in doomed:
            self._churn_groups.remove(group)
            if group.get("clone"):
                cname, cid = group["clone"]
                self._fire_lvol_delete(cname, cid, "clone")
            sname, sid = group["snap"]
            try:
                self.sbcli_utils.delete_snapshot(
                    snap_id=sid, skip_error=True, wait=False
                )
                self.logger.info(f"[churn] delete issued for snapshot {sname} ({sid})")
            except Exception as exc:
                self.logger.warning(f"[churn] snapshot delete failed for {sname}: {exc}")
            self.record_pending_snapshot_delete(sname, sid)

            lname, lid = group["lvol"]
            if lname == self._churn_ns_parent:
                # Deleting the subsystem owner would strand its namespaced
                # children, so it stays for the life of the run.
                self._churn_lvols[lname] = lid
                continue
            self._fire_lvol_delete(lname, lid, "lvol")

    def _run_checkpoint_churn(self):
        """Reconcile last checkpoint's deletes, then create and delete more."""
        self.validate_pending_deletions()
        self._churn_delete()
        self._churn_create()

    # ── Override 4: dual (simultaneous) outage support ───────────────────────

    def _pick_non_related_pair(self):
        """Return (node_a, node_b) where neither is the other's secondary partner,
        or None if no such pair exists.

        Used when npcs >= 2 but ft < 2: each replica group must keep at least
        one node alive, so the two chosen nodes must be from different groups.
        """
        all_nodes = self.sn_nodes[:]
        random.shuffle(all_nodes)
        for i, node_a in enumerate(all_nodes):
            sec_a = self.sn_primary_secondary_map.get(node_a)
            related = {node_a}
            if sec_a:
                related.add(sec_a)
            # Also nodes whose secondary IS node_a
            for p, s in self.sn_primary_secondary_map.items():
                if s == node_a:
                    related.add(p)
            for node_b in all_nodes[i + 1:]:
                if node_b not in related:
                    return node_a, node_b
        return None

    def _pick_outage_pair(self):
        """Return (node_a, node_b) for a simultaneous dual outage, or None for single outage.

        Decision tree:
          npcs < 2              → single outage only (only 1 secondary per primary)
          npcs >= 2, ft >= 2    → any two nodes (cluster survives any 2 simultaneous failures)
          npcs >= 2, ft < 2     → non-related nodes only (different replica groups)
        """
        if self.npcs < 2:
            return None

        all_nodes = self.sn_nodes[:]
        random.shuffle(all_nodes)

        if self.max_fault_tolerance >= 2:
            # Any two nodes are safe
            if len(all_nodes) >= 2:
                return all_nodes[0], all_nodes[1]
            return None

        # ft < 2: must pick nodes from different replica groups
        return self._pick_non_related_pair()

    def _execute_outage_for_node(self, node_uuid, result_dict, errors_list):
        """Thread worker: perform one outage on node_uuid.
        Stores the final outage_type string in result_dict[node_uuid].
        """
        try:
            nd = self.sbcli_utils.get_storage_node_details(node_uuid)
            node_ip = nd[0]["mgmt_ip"]
            node_rpc_port = nd[0]["rpc_port"]
            self._outaged_since_checkpoint.add(node_ip)

            available_types = list(self.outage_types)
            if self.k8s_test:
                available_types = [t for t in available_types if "network_interrupt" not in t]
            random.shuffle(available_types)
            outage_type = available_types[0]

            self._log_outage_event(node_uuid, outage_type, "Outage started")
            self.logger.info(f"[V2-dual] Outage={outage_type} node={node_uuid}")

            if outage_type == "graceful_shutdown":
                deadline = time.time() + 300
                while True:
                    try:
                        self.sbcli_utils.shutdown_node(node_uuid=node_uuid, force=False)
                    except Exception as e:
                        self.logger.warning(f"[V2-dual] shutdown_node raised for {node_uuid}: {e}")
                    sleep_n_sec(30)
                    node_status = self.sbcli_utils.get_storage_node_details(node_uuid)
                    if node_status[0]["status"] == "offline":
                        self.logger.info(f"[V2-dual] Node {node_uuid} offline.")
                        break
                    if time.time() >= deadline:
                        raise RuntimeError(f"[V2-dual] {node_uuid} did not go offline within 5 min.")
                    self.logger.info(f"[V2-dual] {node_uuid} not offline yet; retrying...")
                sleep_n_sec(60)

            elif outage_type == "container_stop":
                if self.k8s_test and self.k8s_utils:
                    self.k8s_utils.stop_spdk_pod(node_ip)
                else:
                    self.ssh_obj.stop_spdk_process(node_ip, node_rpc_port, self.cluster_id)
                self.sbcli_utils.wait_for_storage_node_status(
                    node_uuid, ["offline", "unreachable"], timeout=900
                )

            elif outage_type == "interface_full_network_interrupt":
                if not self.k8s_test and node_ip in self.container_nodes:
                    ts = int(datetime.now().timestamp())
                    local_log_dir = f"/tmp/outage_logs/{node_uuid}_{ts}"
                    self.ssh_obj.start_local_docker_logging(
                        node_ip, self.container_nodes[node_ip], local_log_dir, self.test_name
                    )
                    self._local_outage_log_dirs[node_uuid] = (node_ip, local_log_dir)

                outage_dur = random.choice([30, 300, 600])
                outage_type = f"interface_full_network_interrupt_{outage_dur}sec"
                self.logger.info(f"[V2-dual] NW outage {outage_dur}s on {node_uuid}")

                active = self.ssh_obj.get_active_interfaces(node_ip)
                self.ssh_obj.disconnect_all_active_interfaces(node_ip, active, outage_dur)

                if outage_dur >= 300:
                    sleep_n_sec(200)
                    try:
                        self.sbcli_utils.wait_for_storage_node_status(
                            node_uuid, ["offline", "down"], timeout=130
                        )
                    except Exception:
                        self.logger.info(f"[V2-dual] {node_uuid} may not have aborted.")
                else:
                    sleep_n_sec(30)

            result_dict[node_uuid] = outage_type

        except Exception as e:
            self.logger.error(f"[V2-dual] Outage error for {node_uuid}: {e}")
            errors_list.append((node_uuid, e))

    def _recover_node_after_failover(self, node_uuid, outage_type):
        """Thread worker: wait for node_uuid to come back online after an outage."""
        self.logger.info(f"[V2-dual] Recovering node={node_uuid} outage_type={outage_type}")

        if outage_type == "graceful_shutdown":
            max_retries = 8
            for attempt in range(max_retries):
                try:
                    force = (attempt == max_retries - 1)
                    if force:
                        self.logger.info(f"[V2-dual] Restart {node_uuid} with force=True (last attempt).")
                    else:
                        self.logger.info(f"[V2-dual] Restart {node_uuid} attempt {attempt + 1}/{max_retries}.")
                    if self.k8s_test:
                        self.sbcli_utils.restart_node(node_uuid=node_uuid, force=force)
                        restart_out = ""
                    else:
                        restart_out = " ".join(
                            self.ssh_obj.restart_node(
                                node=self.mgmt_nodes[0], node_id=node_uuid, force=force
                            )
                        )
                    self.logger.info(f"[V2-dual] restart_node output for {node_uuid}: {restart_out!r}")
                    if "already restarting" in restart_out or "ERROR" in restart_out:
                        # Another node is still restarting; wait for it to finish then retry
                        self.logger.info(
                            f"[V2-dual] Concurrent restart rejected for {node_uuid}; "
                            f"waiting 60s before retry (attempt {attempt + 1})"
                        )
                        sleep_n_sec(60)
                        continue
                    self.sbcli_utils.wait_for_storage_node_status(node_uuid, "online", timeout=300)
                    break
                except Exception:
                    if attempt < max_retries - 1:
                        sleep_n_sec(15)
                    else:
                        raise
            # Safety-net
            self.sbcli_utils.wait_for_storage_node_status(node_uuid, "online", timeout=300)

        elif outage_type == "container_stop":
            self.sbcli_utils.wait_for_storage_node_status(node_uuid, "online", timeout=900)

        elif "network_interrupt" in outage_type:
            self.sbcli_utils.wait_for_storage_node_status(node_uuid, "online", timeout=900)

        self._log_outage_event(node_uuid, outage_type, "Node online")

        # Flush local outage logs if any
        if node_uuid in self._local_outage_log_dirs:
            _nip, _local_dir = self._local_outage_log_dirs.pop(node_uuid)
            nfs_target = os.path.join(self.docker_logs_path, _nip, "local_logs")
            self.ssh_obj.flush_local_logs_to_nfs(_nip, _local_dir, nfs_target)
            self.logger.info(f"[V2-dual] Flushed local logs for {node_uuid}")

    def _dual_outage_cycle(self, node_a, node_b):
        """Perform simultaneous outages on two non-related nodes then recover both in parallel."""
        self.logger.info(f"[V2-dual] Starting dual outage: {node_a} + {node_b}")
        if self.first_outage_ts is None:
            self.first_outage_ts = int(datetime.now().timestamp())

        # Diagnostics moved to the checkpoint; see _perform_outage.
        self._pace_next_outage()

        self.outage_start_time = int(datetime.now().timestamp())

        result_dict = {}
        errors = []

        t_a = threading.Thread(
            target=self._execute_outage_for_node, args=(node_a, result_dict, errors)
        )
        t_b = threading.Thread(
            target=self._execute_outage_for_node, args=(node_b, result_dict, errors)
        )
        t_a.start()
        t_b.start()
        for _t in (t_a, t_b):
            _t.join(timeout=1200)
            if _t.is_alive():
                self.logger.error("[V2-dual] An outage thread did not finish within 1200s")
                errors.append(("unknown", RuntimeError("Outage thread timed out after 1200s")))

        if errors:
            raise RuntimeError(f"[V2-dual] Outage thread errors: {errors}")

        # Recover both nodes in parallel
        rec_errors = []

        def _do_recover(node_uuid, ot):
            try:
                self._recover_node_after_failover(node_uuid, ot)
            except Exception as e:
                self.logger.error(f"[V2-dual] Recovery error for {node_uuid}: {e}")
                rec_errors.append((node_uuid, e))

        rec_threads = [
            threading.Thread(target=_do_recover, args=(nu, ot))
            for nu, ot in result_dict.items()
        ]
        for t in rec_threads:
            t.start()
        for t in rec_threads:
            t.join(timeout=1200)  # 20 min max; avoid blocking forever on a hung recovery
            if t.is_alive():
                self.logger.error(
                    "[V2-dual] A recovery thread did not finish within 1200s; "
                    "treating as recovery failure"
                )
                rec_errors.append(("unknown", RuntimeError("Recovery thread timed out after 1200s")))

        if rec_errors:
            raise RuntimeError(f"[V2-dual] Recovery errors: {rec_errors}")

        # Both nodes are online as of here; see the note in the single path.
        self._mark_nodes_online()
        self.outage_end_time = int(datetime.now().timestamp())
        self._last_outage_node = node_b

        # Restart container/k8s logging after all nodes are recovered
        if not self.k8s_test:
            for node in self.storage_nodes:
                self.ssh_obj.restart_docker_logging(
                    node_ip=node,
                    containers=self.container_nodes[node],
                    log_dir=os.path.join(self.docker_logs_path, node),
                    test_name=self.test_name,
                )
        else:
            self.runner_k8s_log.restart_logging()

        self.logger.info("[V2-dual] Both nodes online; waiting 10s before next outage.")
        sleep_n_sec(10)

        return result_dict

    def _pre_bootstrap_hook(self):
        """Runs just before the cluster is bootstrapped. Override to alter setup."""

    # ── Override 5: run — read cluster config then delegate ──────────────────

    def run(self):
        self.logger.info("[V2] Starting RandomRapidFailoverNoGapV2WithMigration")

        cluster_details = self.sbcli_utils.get_cluster_details()

        # Fabric detection
        fabric_rdma = cluster_details.get("fabric_rdma", False)
        fabric_tcp = cluster_details.get("fabric_tcp", True)
        if fabric_rdma and fabric_tcp:
            self.available_fabrics = ["tcp", "rdma"]
        elif fabric_rdma:
            self.available_fabrics = ["rdma"]
        else:
            self.available_fabrics = ["tcp"]

        # Fault tolerance
        self.max_fault_tolerance = cluster_details.get("max_fault_tolerance", 1)

        self.logger.info(
            f"[V2] fabrics={self.available_fabrics}, "
            f"ft={self.max_fault_tolerance}, npcs_cli={self.npcs}"
        )

        # K8s: initialise pod-management utils + restrict outage types
        if self.k8s_test:
            from utils.k8s_utils import K8sUtils
            self.k8s_utils = K8sUtils(
                ssh_obj=self.ssh_obj,
                mgmt_node=self.mgmt_nodes[0],
            )
            self.outage_types = [
                t for t in self.outage_types if "network_interrupt" not in t
            ]
            self.logger.info(f"[V2] K8s mode — outage types: {self.outage_types}")

        # Delegate to parent bootstrap + outage loop.
        # All overridden methods (_create_lvols, _perform_outage,
        # restart_nodes_after_failover) are dispatched through self.
        self._pre_bootstrap_hook()
        self._bootstrap_cluster()
        sleep_n_sec(5)
        self._mark_nodes_online()

        try:
            self._outage_loop()
        except Exception:
            # Per-iteration diagnostics were dropped to keep the outage gap under
            # budget, so this is now the only place that captures cluster state
            # at the moment things broke.
            self.logger.exception("[V2] Outage loop failed; collecting diagnostics")
            try:
                self.wait_for_node_dumps()
                self.collect_outage_diagnostics(
                    "failure", force_node_dumps=True, serial=True
                )
                self.check_core_dump(nodes=self._outaged_since_checkpoint)
            except Exception:
                self.logger.exception("[V2] Failure diagnostics collection failed")
            raise

    def _outage_loop(self):
        """Outage, recover, and checkpoint until something raises."""
        iteration = 1
        # --resume re-enters here instead of at 1, with the previous run's
        # random name prefixes restored so its objects are recognisable.
        resumed_at = self.resume_point()
        if resumed_at:
            iteration = resumed_at
            self.adopt_existing_objects()
            self.resume_reattach_clients()
        self.logger.info(f"[V2] {budget_note()}")
        while True:
            stop = stop_reason()
            if stop:
                # Top of an iteration, so nothing is half-done: the previous
                # outage recovered and its FIO was checked. Breaking here
                # returns through run() normally, which is what gets the
                # end-of-run validation and leaves the workflow's collection
                # steps the whole job timeout to work in. Being cancelled at
                # the job deadline instead gets none of that.
                self.logger.info(
                    f"[V2] {stop} — stopping after {self._iter} outages"
                )
                break
            self.checkpoint(iteration)
            if self.dump_validation_errors:
                raise RuntimeError(
                    f"[V2] Placement dump validation failed: {self.dump_validation_errors}"
                )
            # Pick outage strategy based on npcs and ft:
            #   npcs < 2              → single (only 1 secondary, can't afford 2 simultaneous)
            #   npcs >= 2, ft >= 2    → dual any nodes
            #   npcs >= 2, ft < 2     → dual non-related nodes only
            pair = self._pick_outage_pair()
            if pair:
                self.logger.info(
                    f"[V2] Dual outage (npcs={self.npcs}, ft={self.max_fault_tolerance}): "
                    f"{pair[0]} + {pair[1]}"
                )
                self._dual_outage_cycle(*pair)
            else:
                self.logger.info(
                    f"[V2] Single outage (npcs={self.npcs}, ft={self.max_fault_tolerance})"
                )
                outage_type = self._perform_outage()
                self.restart_nodes_after_failover(outage_type)

            # Nodes are back online here, and the next cycle opens with
            # _pace_next_outage()'s 50-90s sleep, so this collection runs inside
            # time the loop was going to spend waiting. It is one background
            # thread walking the nodes serially, placement first.
            self.collect_node_dumps_async(f"after_outage_{self._iter + 1}")

            self._iter += 1
            if self._iter % self.validate_every == 0:
                self.logger.info(f"[V2] {self._iter} outages → wait & validate all FIO")
                for t in self.fio_threads:
                    t.join(timeout=10)
                self.fio_threads = []

                # NOT manage_fio_threads. That blocked until every job in
                # the wave had exited -- 88 of the 105 minutes of
                # lblk_rapid_outage_docker-20260924-171741 -- and then failed
                # the run 28 seconds before the last job would have finished
                # cleanly. rapid_after_outage has been reading these same logs
                # after every outage since, so by here a failure would already
                # have stopped the run; there is nothing left to wait for.
                self.rapid_check_and_revive("at checkpoint")

                self._log_block_sizes("checkpoint")

                # Only the nodes actually outaged since the last checkpoint can
                # have dropped a core -- a network outage aborts the node.
                self.check_core_dump(nodes=self._outaged_since_checkpoint)
                self._outaged_since_checkpoint.clear()

                for det in self.lvol_mount_details.values():
                    self.common_utils.validate_fio_test(det["Client"], log_file=det["Log"])
                for det in self.clone_mount_details.values():
                    self.common_utils.validate_fio_test(det["Client"], log_file=det["Log"])

                self._run_checkpoint_churn()

                self.logger.info("[V2] FIO validated; pausing briefly for migration window")
                sleep_n_sec(10)

                # FIO has drained above, so the cluster is idle for this whole
                # block. Let any in-flight dump finish here rather than have it
                # straddle the FIO restart: an lvstore walk with queued alceml IO
                # underneath it is the combination the docker collector was
                # disabled for.
                self.wait_for_node_dumps()

                self._compute_fio_size()
                self._kick_fio_for_all(runtime=self._per_wave_fio_runtime)
                self.logger.info("[V2] Next FIO wave started")

            self.assert_capacity_headroom(f"after iter {iteration}")
            self.logger.info(f"[V2] Iter {iteration} complete → starting next outage")
            iteration += 1


class RandomRapidFailoverNoGapV2NoMigration(RandomRapidFailoverNoGapV2WithMigration):
    """
    Identical to RandomRapidFailoverNoGapV2WithMigration but with migration disabled.

    Before any test activity the Docker Swarm service
    ``app_TasksRunnerMigration`` is scaled to 0 replicas so that migration
    tasks are never processed, via the ``_pre_bootstrap_hook`` the parent calls.
    Everything else -- outage loop, gap budget, churn, checkpoint -- is
    inherited, so the two variants cannot drift apart.

    Note this is a no-op under k8s: there is no equivalent scale-to-zero for
    the k8s migration task runner, so on k8s this behaves exactly like the
    WithMigration variant.
    """

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.test_name = "longfio_nochurn_rapid_outages_v2_no_migration"

    def _disable_migration_service(self):
        """Scale the migration task-runner service to 0 (Docker Swarm only)."""
        if self.k8s_test:
            self.logger.info("[V2-NM] K8s mode — skipping Docker migration service disable")
            return
        self.logger.info("[V2-NM] Disabling migration service (replicas → 0)")
        out, err = self.ssh_obj.exec_command(
            self.mgmt_nodes[0],
            "docker service update app_TasksRunnerMigration --force --replicas 0",
        )
        self.logger.info(f"[V2-NM] Migration service update: out={out!r} err={err!r}")

    def _pre_bootstrap_hook(self):
        self._disable_migration_service()
