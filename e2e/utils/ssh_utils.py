from __future__ import annotations

import gzip
import json

# paramiko.common.logging.basicConfig(level=paramiko.common.DEBUG)
import os
import random
import re
import shlex
import shutil
import string
import subprocess
import threading
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import ClassVar

import paramiko
import paramiko.buffered_pipe
import paramiko.ssh_exception
from exceptions.custom_exception import NodeUnreachableTimeout
from logger_config import setup_logger
from utils.fio_defaults import FIO_MAX_LATENCY

# import importlib
# from glob import glob
from utils.placement_dump_check import PlacementDump

# import importlib
# from glob import glob


# KEY_PATH before KEY_NAME. KEY_NAME is a bare filename this joins onto
# ~/.ssh, which silently requires the key to live there; the pipelines write it
# to a path of their own and export that path, so honouring it directly removes
# an assumption that only holds by coincidence today.
_key_path = os.environ.get("KEY_PATH")
_key_name = os.environ.get("KEY_NAME")
if _key_path and os.path.isfile(_key_path):
    SSH_KEY_LOCATION = _key_path
elif _key_name:
    SSH_KEY_LOCATION = os.path.join(Path.home(), ".ssh", _key_name)
elif os.environ.get("K8S_LOCAL_KUBECTL", "").lower() in ("1", "true", "yes"):
    SSH_KEY_LOCATION = ""
else:
    raise OSError(
        "KEY_PATH or KEY_NAME is required for SSH access to nodes. "
        "The pipelines set KEY_PATH when they install the lab key from the "
        "LAB_SSH_PRIVATE_KEY secret; set one of them, or use "
        "K8S_LOCAL_KUBECTL=1 for k8s-native tests."
    )

def generate_random_string(length=6):
    """Generate a random string of uppercase letters and digits."""
    return ''.join(random.choices(string.ascii_uppercase + string.digits, k=length))


def get_parent_device(device: str) -> str:
    """
    Convert an NVMe namespace device (/dev/nvmeXnY or /dev/nvmeXnYpZ) to controller (/dev/nvmeX).

    Examples:
      /dev/nvme0n1      -> /dev/nvme0
      /dev/nvme0n2      -> /dev/nvme0
      /dev/nvme12n1     -> /dev/nvme12
      /dev/nvme0n1p1    -> /dev/nvme0
      nvme0n1           -> /dev/nvme0
    """
    if not device:
        return device

    dev = device.strip()
    if not dev.startswith("/dev/"):
        dev = f"/dev/{dev}"

    base = dev.split("/")[-1]  # nvme0n1 or nvme0n1p1

    m = re.match(r"^(nvme\d+)(n\d+)(p\d+)?$", base)
    if m:
        return f"/dev/{m.group(1)}"

    # if it's already controller like /dev/nvme0
    m2 = re.match(r"^(nvme\d+)$", base)
    if m2:
        return f"/dev/{m2.group(1)}"

    # fallback: strip after first 'n' (safer than returning nvme0n)
    if "nvme" in base and "n" in base:
        return f"/dev/{base.split('n')[0]}"

    return dev

#: Which client holds each NVMe subsystem, keyed by NQN.
#:
#: Two hosts on one subsystem is two hosts on every namespace in it, which
#: corrupts data and presents as a verify failure rather than as an error.
#: The control plane decides which subsystem a namespaced child or a clone
#: lands in -- "namespace=True asks for a shared subsystem, not for THIS
#: parent's" -- so a lane cannot predict it and must look it up.
#:
#: Process-wide rather than per-SshUtils: a run has one SshUtils but the
#: invariant is about the cluster, and a second instance must not be able to
#: hand the same subsystem to a second client.
_NQN_OWNER: dict[str, str] = {}
_NQN_LOCK = threading.Lock()

#: Set E2E_ALLOW_SHARED_NQN=1 to downgrade the refusal to a warning. For a
#: test that deliberately multi-attaches, nothing else.
_ALLOW_SHARED = os.getenv("E2E_ALLOW_SHARED_NQN") == "1"

#: `--nqn=X`, `--nqn X` and `-n X` all appear: the control plane supplies its
#: own connect string and get_lvol_connect_str builds the fallback.
_NQN_RE = re.compile(r"(?:--nqn[= ]|(?<!\w)-n\s+)(\S+)")


def nqn_in_command(command: str) -> str | None:
    """The subsystem NQN an `nvme connect` names, or None if it is not one."""
    if not command or "nvme connect" not in command:
        return None
    m = _NQN_RE.search(command)
    if not m:
        return None
    return m.group(1).strip().strip("'\"")


def nqn_owner(nqn: str) -> str | None:
    """The client currently holding *nqn*, or None if nobody does."""
    with _NQN_LOCK:
        return _NQN_OWNER.get(nqn)


def client_for_nqn(nqn: str, preferred: str) -> str:
    """The client a connect for *nqn* must run on.

    *preferred* when nobody holds the subsystem yet, otherwise the holder.
    Call this instead of assuming: a namespaced child or a clone joins
    whatever subsystem the control plane chose, which may already be open on
    another client, and connecting it a second time elsewhere is the bug this
    module exists to make impossible.
    """
    return nqn_owner(nqn) or preferred


def claim_nqn(nqn: str, node: str) -> str | None:
    """Record *node* as the holder of *nqn* without running a connect.

    Needed because a namespaced child is often reached by RESCANNING a
    subsystem the client already has open -- no `nvme connect` runs for it, so
    exec_command never sees it and the registry would not know the subsystem
    is in use. That blind spot is what let a clone open the same subsystem on
    a second client in run 20261029-031030.

    Returns the previous holder when it was somebody else, so the caller can
    report it; the binding is left with the original holder.
    """
    if not nqn:
        return None
    with _NQN_LOCK:
        owner = _NQN_OWNER.get(nqn)
        if owner is None:
            _NQN_OWNER[nqn] = node
            return None
        return None if owner == node else owner


def release_nqn(nqn: str, node: str | None = None) -> None:
    """Forget the holder of *nqn*, after a real disconnect.

    Not called on a volume delete. While any namespace of the subsystem is
    still connected the binding holds -- a deleted parent does not move the
    subsystem, and dropping the binding early is how the second client gets
    let back in.
    """
    with _NQN_LOCK:
        if node is None or _NQN_OWNER.get(nqn) == node:
            _NQN_OWNER.pop(nqn, None)


def release_all_nqns_on(node: str) -> None:
    """Forget every subsystem held by *node* -- for `nvme disconnect-all`."""
    with _NQN_LOCK:
        for nqn in [n for n, owner in _NQN_OWNER.items() if owner == node]:
            del _NQN_OWNER[nqn]


def _claim_or_refuse(node: str, command: str, logger=None) -> None:
    """Record *node* as the holder, or refuse a second client outright.

    Raises RuntimeError rather than warning. A warning here produces a verify
    failure hours later that reads as storage corruption, and three of those
    have been investigated as product defects in this archive.
    """
    if "disconnect-all" in (command or ""):
        release_all_nqns_on(node)
        return
    if "nvme disconnect" in (command or ""):
        m = _NQN_RE.search(command or "")
        if m:
            release_nqn(m.group(1).strip().strip("'\""), node)
        return

    nqn = nqn_in_command(command)
    if not nqn:
        return
    with _NQN_LOCK:
        owner = _NQN_OWNER.get(nqn)
        if owner is None:
            _NQN_OWNER[nqn] = node
            return
        if owner == node:
            return
    msg = (
        f"[subsystem] refusing to connect {nqn} on {node}: it is already "
        f"connected on {owner}. Two clients on one subsystem means two "
        f"clients on every namespace in it, which corrupts data and surfaces "
        f"as an fio verify failure that looks like storage. Use "
        f"ssh_utils.client_for_nqn(nqn, preferred) to place this volume on "
        f"the client that already holds its subsystem, and rescan there."
    )
    if _ALLOW_SHARED:
        if logger:
            logger.warning("%s (allowed by E2E_ALLOW_SHARED_NQN)", msg)
        return
    raise RuntimeError(msg)


class SshUtils:
    """Class to perform all ssh level operationa
    """

    def __init__(self, bastion_server):
        self.ssh_connections = dict()
        self.bastion_server = bastion_server
        self.base_cmd = os.environ.get("SBCLI_CMD", "sbcli-dev")
        self.logger = setup_logger(__name__)
        self.fio_runtime = {}
        self.ssh_user = os.environ.get("SSH_USER", None)
        self.log_monitor_threads = {}
        self.log_monitor_stop_flags = {}
        self.ssh_semaphore = threading.Semaphore(10)  # Max 10 SSH calls in parallel (tune as needed)
        self._bastion_client = None
        self._reconnect_locks = defaultdict(threading.Lock)
        # Last resort, after every key has been refused. The pipelines pass
        # SSH_PASSWORD through for exactly this, and _try_connect only sends it
        # when it has no key left to offer. None when unset, which is what
        # makes the key-only path unchanged.
        self.ssh_pass = os.environ.get("SSH_PASSWORD") or None
        self.distrib_dump_paths = {}

        # Per-node SSH health, so a node that never comes back fails the run
        # instead of letting it grind on for hours. Keyed by node IP, like
        # ssh_connections / _reconnect_locks above.
        #   first_fail : when the current unhealthy stretch began (None = healthy)
        #   consec_ok  : successes since the last retry-exhausted failure
        #   fails      : retry-exhausted failures in the current stretch
        #   last_err   : last error text, used in the failure message
        self._node_ssh_health = {}
        self._node_health_lock = threading.Lock()
        # 2h. The longest *intentional* outage across the last 12 runs was
        # 56 min, so this has ~2x headroom and cannot fire on a planned outage.
        self._ssh_down_sec = int(os.getenv("SSH_NODE_DOWN_SEC", "7200"))
        # A single success must NOT clear the clock. A dying node keeps
        # answering trivial commands (echo, a log redirect) while anything
        # touching the wedged IO path hangs, so one lucky success would reset
        # the timer forever and the rule would never fire. Require a run of
        # consecutive successes before calling a node healed.
        self._ssh_heal_ok = int(os.getenv("SSH_HEAL_OK_COUNT", "3"))

    # ------------------------------------------------------------------
    # Per-node SSH health tracking
    # ------------------------------------------------------------------
    def _health_entry(self, node):
        return self._node_ssh_health.setdefault(
            node, {"first_fail": None, "consec_ok": 0, "fails": 0, "last_err": ""}
        )

    def _record_ssh_ok(self, node):
        """One successful command. Only heals after _ssh_heal_ok in a row."""
        with self._node_health_lock:
            h = self._health_entry(node)
            h["consec_ok"] += 1
            if h["first_fail"] is not None and h["consec_ok"] >= self._ssh_heal_ok:
                down_for = time.time() - h["first_fail"]
                self.logger.info(
                    f"[ssh-health] {node} recovered after {down_for/60:.1f} min "
                    f"and {h['consec_ok']} consecutive successes"
                )
                h["first_fail"] = None
                h["fails"] = 0
                h["last_err"] = ""

    def _record_ssh_failure(self, node, err_text=""):
        """One retry-exhausted failure. Returns seconds unhealthy so far."""
        with self._node_health_lock:
            h = self._health_entry(node)
            h["consec_ok"] = 0
            h["fails"] += 1
            h["last_err"] = (err_text or "")[:500]
            if h["first_fail"] is None:
                h["first_fail"] = time.time()
            return time.time() - h["first_fail"], h["fails"]

    def notify_outage_started(self, node_ips):
        """Reset the unreachable clock for nodes we are deliberately downing.

        The tests reboot nodes, stop containers and cut NICs on purpose, so SSH
        failure is expected. Resetting here (rather than exempting the node
        outright) means a planned outage never trips the threshold, while a node
        that never comes back still does — an outright exemption would suppress
        the alert forever, because ``current_outage_nodes`` is not cleared until
        the *next* outage cycle begins.
        """
        if isinstance(node_ips, str):
            node_ips = [node_ips]
        with self._node_health_lock:
            for ip in node_ips or []:
                if not ip:
                    continue
                self._node_ssh_health[ip] = {
                    "first_fail": None, "consec_ok": 0, "fails": 0, "last_err": ""
                }
        self.logger.info(
            f"[ssh-health] cleared unreachable clock for planned outage on {node_ips}"
        )

    def get_unreachable_nodes(self, threshold_sec=None):
        """Nodes unhealthy for longer than the threshold.

        Returns ``[(node, seconds_down, fail_count, last_err), ...]``. Intended
        to be polled from the stress ``run()`` loop, which catches the case
        where nothing happens to issue another command against the dead node.
        """
        limit = self._ssh_down_sec if threshold_sec is None else threshold_sec
        now = time.time()
        out = []
        with self._node_health_lock:
            for node, h in self._node_ssh_health.items():
                if h["first_fail"] is None:
                    continue
                down = now - h["first_fail"]
                if down >= limit:
                    out.append((node, down, h["fails"], h["last_err"]))
        return out

    def _probe_node_alive(self, node):
        """Cheap liveness check used as the final gate before failing a node.

        Stops a node being failed on thin evidence — e.g. one failure two hours
        ago and very little traffic since. Deliberately bypasses the health
        bookkeeping so it cannot recurse.
        """
        try:
            ssh = self.ssh_connections.get(node)
            if not ssh or not ssh.get_transport() or not ssh.get_transport().is_active():
                self.connect(node, is_bastion_server=(node == self.bastion_server))
                ssh = self.ssh_connections.get(node)
            if not ssh:
                return False
            _, stdout, _ = ssh.exec_command("echo __sb_alive__", timeout=20)
            return "__sb_alive__" in stdout.read().decode(errors="replace")
        except Exception as exc:
            self.logger.warning(f"[ssh-health] liveness probe failed for {node}: {exc}")
            return False

    def _candidate_usernames(self, explicit_user) -> list[str]:
        if explicit_user:
            if isinstance(explicit_user, (list, tuple)):
                return list(explicit_user)
            return [str(explicit_user)]
        return ["ec2-user", "ubuntu", "rocky", "root"]
    
    def _load_private_keys(self) -> list[paramiko.PKey]:
        """
        Try Ed25519 then RSA. If SSH_KEY_LOCATION/env points to a file, use it.
        Else try ~/.ssh/id_ed25519 and ~/.ssh/id_rsa. If SSH_KEY_PATH is a dir, load all files from it.
        """
        # The same chain the pipelines build, in the same order: the CI key
        # first because it is the one that is supposed to work, then
        # simplyblock-us-east-2.pem while some nodes may still authorise it,
        # then the generic developer keys. Paramiko is handed every candidate
        # and tries them in turn, so an unusable one costs an attempt rather
        # than the connection.
        paths = []
        # explicit single file via KEY_PATH / KEY_NAME → SSH_KEY_LOCATION
        if SSH_KEY_LOCATION and os.path.isfile(SSH_KEY_LOCATION):
            paths.append(SSH_KEY_LOCATION)
        home = os.path.join(Path.home(), ".ssh")
        paths.append(os.path.join(home, "simplyblock-us-east-2.pem"))
        paths.extend([os.path.join(home, "id_ed25519"), os.path.join(home, "id_rsa")])

        keys = []
        seen = set()
        for p in paths:
            if not os.path.exists(p) or p in seen:
                continue
            seen.add(p)
            try:
                keys.append(paramiko.Ed25519Key.from_private_key_file(p))
                continue
            except Exception:
                pass
            try:
                keys.append(paramiko.RSAKey.from_private_key_file(p))
            except Exception:
                pass
        if not keys and not self.ssh_pass:
            raise FileNotFoundError("No usable SSH private key found and SSH_PASS not set.")
        return keys

    def _try_connect(self, host: str, username: str, pkey: paramiko.PKey | None, password: str | None, sock=None, timeout=30):
        cli = paramiko.SSHClient()
        cli.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        cli.connect(
            hostname=host,
            username=username,
            pkey=pkey,
            password=(password if pkey is None else None),
            timeout=timeout,
            banner_timeout=timeout,
            auth_timeout=timeout,
            allow_agent=False,
            look_for_keys=False,
            sock=sock
        )
        return cli

    # def connect(self, address: str, port: int = 22,
    #         bastion_server_address: str = None,
    #         username: str = "ec2-user",
    #         is_bastion_server: bool = False):
    #     """Connect to cluster nodes"""
    #     # --- prep usernames list ---
    #     default_users = ["ec2-user", "ubuntu", "rocky", "root"]
    #     if getattr(self, "ssh_user", None):
    #         if isinstance(self.ssh_user, (list, tuple)):
    #             usernames = list(self.ssh_user)
    #         else:
    #             usernames = [str(self.ssh_user)]
    #     else:
    #         usernames = default_users

    #     # Load key (Ed25519 -> RSA fallback)
    #     if not os.path.exists(SSH_KEY_LOCATION):
    #         raise FileNotFoundError(f"SSH private key not found at {SSH_KEY_LOCATION}")
    #     try:
    #         private_key = paramiko.Ed25519Key(filename=SSH_KEY_LOCATION)
    #     except Exception:
    #         private_key = paramiko.RSAKey.from_private_key_file(SSH_KEY_LOCATION)

    #     # Helper to store/replace a connection
    #     def _store(host, client):
    #         if self.ssh_connections.get(host):
    #             try:
    #                 self.ssh_connections[host].close()
    #             except Exception:
    #                 pass
    #         self.ssh_connections[host] = client

    #     # ---------- direct connection ----------
    #     bastion_server_address = bastion_server_address or self.bastion_server
    #     if not bastion_server_address:
    #         self.logger.info(f"Connecting directly to {address} on port {port}...")
    #         last_err = None
    #         for user in usernames:
    #             ssh = paramiko.SSHClient()
    #             ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    #             try:
    #                 ssh.connect(
    #                     hostname=address,
    #                     username=user,
    #                     port=port,
    #                     pkey=private_key,
    #                     timeout=300,
    #                     banner_timeout=30,
    #                     auth_timeout=30,
    #                     allow_agent=False,
    #                     look_for_keys=False,
    #                 )
    #                 self.logger.info(f"Connected directly to {address} as '{user}'.")
    #                 _store(address, ssh)
    #                 return
    #             except Exception as e:
    #                 last_err = e
    #                 self.logger.info(f"Direct login failed for '{user}': {repr(e)}")
    #                 try:
    #                     ssh.close()
    #                 except Exception:
    #                     pass
    #         raise Exception(f"All usernames failed for {address}. Last error: {repr(last_err)}")

    #     # ---------- connect to bastion ----------
    #     self.logger.info(f"Connecting to bastion server {bastion_server_address}...")
    #     bastion_ssh = paramiko.SSHClient()
    #     bastion_ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    #     last_err = None
    #     bastion_user_used = None
    #     for b_user in usernames:
    #         try:
    #             bastion_ssh.connect(
    #                 hostname=bastion_server_address,
    #                 username=b_user,
    #                 port=port,
    #                 pkey=private_key,
    #                 timeout=300,
    #                 banner_timeout=30,
    #                 auth_timeout=30,
    #                 allow_agent=False,
    #                 look_for_keys=False,
    #             )
    #             self.logger.info(f"Connected to bastion as '{b_user}'.")
    #             _store(bastion_server_address, bastion_ssh)
    #             bastion_user_used = b_user
    #             break
    #         except Exception as e:
    #             last_err = e
    #             self.logger.info(f"Bastion login failed for '{b_user}': {repr(e)}")
    #     if bastion_user_used is None:
    #         raise Exception(f"All usernames failed for bastion {bastion_server_address}. Last error: {repr(last_err)}")
    #     if is_bastion_server:
    #         return  # caller only needed bastion

    #     # ---------- tunnel to target through bastion ----------
    #     self.logger.info(f"Connecting to target server {address} through bastion server...")
    #     transport = bastion_ssh.get_transport()
    #     last_err = None
    #     for user in usernames:
    #         # IMPORTANT: open a NEW channel for each username attempt
    #         try:
    #             channel = transport.open_channel(
    #                 "direct-tcpip",
    #                 (address, port),
    #                 ("localhost", 0),
    #             )
    #         except paramiko.ssh_exception.ChannelException as ce:
    #             self.logger.error(
    #                 f"Channel open failed: {repr(ce)} — check AllowTcpForwarding/PermitOpen on bastion."
    #             )
    #             raise
    #         target_ssh = paramiko.SSHClient()
    #         target_ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    #         try:
    #             target_ssh.connect(
    #                 address,
    #                 username=user,
    #                 port=port,
    #                 sock=channel,
    #                 pkey=private_key,
    #                 timeout=300,
    #                 banner_timeout=30,
    #                 auth_timeout=30,
    #                 allow_agent=False,
    #                 look_for_keys=False,
    #             )
    #             self.logger.info(f"Connected to {address} as '{user}' via bastion '{bastion_user_used}'.")
    #             _store(address, target_ssh)
    #             return
    #         except Exception as e:
    #             last_err = e
    #             self.logger.info(f"Target login failed for '{user}': {repr(e)}")
    #             try:
    #                 target_ssh.close()
    #             except Exception:
    #                 pass
    #             try:
    #                 channel.close()
    #             except Exception:
    #                 pass

    #     raise Exception(
    #         f"Tunnel established, but all usernames failed for target {address}. Last error: {repr(last_err)}"
    #     )
        self._bastion_client = None
        self._reconnect_locks = defaultdict(threading.Lock)   
        # Last resort, after every key has been refused. The pipelines pass
        # SSH_PASSWORD through for exactly this, and _try_connect only sends it
        # when it has no key left to offer. None when unset, which is what
        # makes the key-only path unchanged.
        self.ssh_pass = os.environ.get("SSH_PASSWORD") or None
        self.distrib_dump_paths = {}

    def _candidate_usernames(self, explicit_user) -> list[str]:
        if explicit_user:
            if isinstance(explicit_user, (list, tuple)):
                return list(explicit_user)
            return [str(explicit_user)]
        return ["ec2-user", "ubuntu", "rocky", "root"]
    
    def _load_private_keys(self) -> list[paramiko.PKey]:
        """
        Try Ed25519 then RSA. If SSH_KEY_LOCATION/env points to a file, use it.
        Else try ~/.ssh/id_ed25519 and ~/.ssh/id_rsa. If SSH_KEY_PATH is a dir, load all files from it.
        """
        # The same chain the pipelines build, in the same order: the CI key
        # first because it is the one that is supposed to work, then
        # simplyblock-us-east-2.pem while some nodes may still authorise it,
        # then the generic developer keys. Paramiko is handed every candidate
        # and tries them in turn, so an unusable one costs an attempt rather
        # than the connection.
        paths = []
        # explicit single file via KEY_PATH / KEY_NAME → SSH_KEY_LOCATION
        if SSH_KEY_LOCATION and os.path.isfile(SSH_KEY_LOCATION):
            paths.append(SSH_KEY_LOCATION)
        home = os.path.join(Path.home(), ".ssh")
        paths.append(os.path.join(home, "simplyblock-us-east-2.pem"))
        paths.extend([os.path.join(home, "id_ed25519"), os.path.join(home, "id_rsa")])

        keys = []
        seen = set()
        for p in paths:
            if not os.path.exists(p) or p in seen:
                continue
            seen.add(p)
            try:
                keys.append(paramiko.Ed25519Key.from_private_key_file(p))
                continue
            except Exception:
                pass
            try:
                keys.append(paramiko.RSAKey.from_private_key_file(p))
            except Exception:
                pass
        if not keys and not self.ssh_pass:
            raise FileNotFoundError("No usable SSH private key found and SSH_PASS not set.")
        return keys

    def _try_connect(self, host: str, username: str, pkey: paramiko.PKey | None, password: str | None, sock=None, timeout=30):
        cli = paramiko.SSHClient()
        cli.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        cli.connect(
            hostname=host,
            username=username,
            pkey=pkey,
            password=(password if pkey is None else None),
            timeout=timeout,
            banner_timeout=timeout,
            auth_timeout=timeout,
            allow_agent=False,
            look_for_keys=False,
            sock=sock
        )
        return cli

    # def connect(self, address: str, port: int = 22,
    #         bastion_server_address: str = None,
    #         username: str = "ec2-user",
    #         is_bastion_server: bool = False):
    #     """Connect to cluster nodes"""
    #     # --- prep usernames list ---
    #     default_users = ["ec2-user", "ubuntu", "rocky", "root"]
    #     if getattr(self, "ssh_user", None):
    #         if isinstance(self.ssh_user, (list, tuple)):
    #             usernames = list(self.ssh_user)
    #         else:
    #             usernames = [str(self.ssh_user)]
    #     else:
    #         usernames = default_users

    #     # Load key (Ed25519 -> RSA fallback)
    #     if not os.path.exists(SSH_KEY_LOCATION):
    #         raise FileNotFoundError(f"SSH private key not found at {SSH_KEY_LOCATION}")
    #     try:
    #         private_key = paramiko.Ed25519Key(filename=SSH_KEY_LOCATION)
    #     except Exception:
    #         private_key = paramiko.RSAKey.from_private_key_file(SSH_KEY_LOCATION)

    #     # Helper to store/replace a connection
    #     def _store(host, client):
    #         if self.ssh_connections.get(host):
    #             try:
    #                 self.ssh_connections[host].close()
    #             except Exception:
    #                 pass
    #         self.ssh_connections[host] = client

    #     # ---------- direct connection ----------
    #     bastion_server_address = bastion_server_address or self.bastion_server
    #     if not bastion_server_address:
    #         self.logger.info(f"Connecting directly to {address} on port {port}...")
    #         last_err = None
    #         for user in usernames:
    #             ssh = paramiko.SSHClient()
    #             ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    #             try:
    #                 ssh.connect(
    #                     hostname=address,
    #                     username=user,
    #                     port=port,
    #                     pkey=private_key,
    #                     timeout=300,
    #                     banner_timeout=30,
    #                     auth_timeout=30,
    #                     allow_agent=False,
    #                     look_for_keys=False,
    #                 )
    #                 self.logger.info(f"Connected directly to {address} as '{user}'.")
    #                 _store(address, ssh)
    #                 return
    #             except Exception as e:
    #                 last_err = e
    #                 self.logger.info(f"Direct login failed for '{user}': {repr(e)}")
    #                 try:
    #                     ssh.close()
    #                 except Exception:
    #                     pass
    #         raise Exception(f"All usernames failed for {address}. Last error: {repr(last_err)}")

    #     # ---------- connect to bastion ----------
    #     self.logger.info(f"Connecting to bastion server {bastion_server_address}...")
    #     bastion_ssh = paramiko.SSHClient()
    #     bastion_ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    #     last_err = None
    #     bastion_user_used = None
    #     for b_user in usernames:
    #         try:
    #             bastion_ssh.connect(
    #                 hostname=bastion_server_address,
    #                 username=b_user,
    #                 port=port,
    #                 pkey=private_key,
    #                 timeout=300,
    #                 banner_timeout=30,
    #                 auth_timeout=30,
    #                 allow_agent=False,
    #                 look_for_keys=False,
    #             )
    #             self.logger.info(f"Connected to bastion as '{b_user}'.")
    #             _store(bastion_server_address, bastion_ssh)
    #             bastion_user_used = b_user
    #             break
    #         except Exception as e:
    #             last_err = e
    #             self.logger.info(f"Bastion login failed for '{b_user}': {repr(e)}")
    #     if bastion_user_used is None:
    #         raise Exception(f"All usernames failed for bastion {bastion_server_address}. Last error: {repr(last_err)}")
    #     if is_bastion_server:
    #         return  # caller only needed bastion

    #     # ---------- tunnel to target through bastion ----------
    #     self.logger.info(f"Connecting to target server {address} through bastion server...")
    #     transport = bastion_ssh.get_transport()
    #     last_err = None
    #     for user in usernames:
    #         # IMPORTANT: open a NEW channel for each username attempt
    #         try:
    #             channel = transport.open_channel(
    #                 "direct-tcpip",
    #                 (address, port),
    #                 ("localhost", 0),
    #             )
    #         except paramiko.ssh_exception.ChannelException as ce:
    #             self.logger.error(
    #                 f"Channel open failed: {repr(ce)} — check AllowTcpForwarding/PermitOpen on bastion."
    #             )
    #             raise
    #         target_ssh = paramiko.SSHClient()
    #         target_ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    #         try:
    #             target_ssh.connect(
    #                 address,
    #                 username=user,
    #                 port=port,
    #                 sock=channel,
    #                 pkey=private_key,
    #                 timeout=300,
    #                 banner_timeout=30,
    #                 auth_timeout=30,
    #                 allow_agent=False,
    #                 look_for_keys=False,
    #             )
    #             self.logger.info(f"Connected to {address} as '{user}' via bastion '{bastion_user_used}'.")
    #             _store(address, target_ssh)
    #             return
    #         except Exception as e:
    #             last_err = e
    #             self.logger.info(f"Target login failed for '{user}': {repr(e)}")
    #             try:
    #                 target_ssh.close()
    #             except Exception:
    #                 pass
    #             try:
    #                 channel.close()
    #             except Exception:
    #                 pass

    #     raise Exception(
    #         f"Tunnel established, but all usernames failed for target {address}. Last error: {repr(last_err)}"
    #     )

    def connect(self, address: str, port: int = 22,
            bastion_server_address: str | None = None,
            username: str = "ec2-user",
            is_bastion_server: bool = False):
        """
        Connect to a host directly or via bastion, trying multiple usernames and keys,
        with optional password fallback.
        """
        # Resolve bastion
        bastion_server_address = bastion_server_address or self.bastion_server

        usernames = self._candidate_usernames(self.ssh_user or username)
        keys = self._load_private_keys()
        password = self.ssh_pass

        def _store(host, client):
            if self.ssh_connections.get(host):
                try:
                    self.ssh_connections[host].close()
                except Exception:
                    pass
            self.ssh_connections[host] = client

        # --- NO BASTION: direct connect ---
        if not bastion_server_address:
            last_err = None
            self.logger.info(f"Connecting directly to {address} on port {port}...")
            for user in usernames:
                # try keys
                for key in keys:
                    try:
                        cli = self._try_connect(address, user, key, None, timeout=30)
                        self.logger.info(f"Connected directly to {address} as '{user}' (key {key.get_fingerprint().hex()[:16]}).")
                        _store(address, cli)
                        return
                    except Exception as e:
                        last_err = e
                # then password
                if password:
                    try:
                        cli = self._try_connect(address, user, None, password, timeout=30)
                        self.logger.info(f"Connected directly to {address} as '{user}' (password).")
                        _store(address, cli)
                        return
                    except Exception as e:
                        last_err = e
            raise Exception(f"All usernames failed for {address}. Last error: {last_err!r}")

        # --- VIA BASTION ---
        # ensure bastion client (reuse if alive)
        if (not self._bastion_client) or (not self._bastion_client.get_transport()) or (not self._bastion_client.get_transport().is_active()):
            last_err = None
            self.logger.info(f"Connecting to bastion server {bastion_server_address}...")
            for b_user in self._candidate_usernames(self.ssh_user or username):
                for key in keys:
                    try:
                        cli = self._try_connect(bastion_server_address, b_user, key, None, timeout=30)
                        self._bastion_client = cli
                        self.logger.info(f"Connected to bastion as '{b_user}'.")
                        break
                    except Exception as e:
                        last_err = e
                else:
                    if password:
                        try:
                            cli = self._try_connect(bastion_server_address, b_user, None, password, timeout=30)
                            self._bastion_client = cli
                            self.logger.info(f"Connected to bastion as '{b_user}' (password).")
                            break
                        except Exception as e:
                            last_err = e
                    continue
                break
            if (not self._bastion_client) or (not self._bastion_client.get_transport()) or (not self._bastion_client.get_transport().is_active()):
                raise Exception(f"All usernames failed for bastion {bastion_server_address}. Last error: {last_err!r}")

        if is_bastion_server:
            # caller only wanted bastion connection open
            _store(bastion_server_address, self._bastion_client)
            return

        # open a channel through bastion → target
        self.logger.info(f"Connecting to target server {address} through bastion server...")
        bastion_transport = self._bastion_client.get_transport()

        last_err = None
        for user in usernames:
            # new channel for each attempt
            chan = bastion_transport.open_channel("direct-tcpip", (address, port), ("127.0.0.1", 0))
            # try keys
            for key in keys:
                try:
                    cli = self._try_connect(address, user, key, None, sock=chan, timeout=30)
                    self.logger.info(f"Connected to {address} as '{user}' via bastion (key {key.get_fingerprint().hex()[:16]}).")
                    _store(address, cli)
                    return
                except Exception as e:
                    last_err = e
            # then password
            if password:
                try:
                    cli = self._try_connect(address, user, None, password, sock=chan, timeout=30)
                    self.logger.info(f"Connected to {address} as '{user}' via bastion (password).")
                    _store(address, cli)
                    return
                except Exception as e:
                    last_err = e
            try:
                chan.close()
            except Exception:
                pass

        raise Exception(f"Tunnel established, but all usernames failed for target {address}. Last error: {last_err!r}")



    # def exec_command(self, node, command, timeout=360, max_retries=3, stream_callback=None, supress_logs=False):
    #     """Executes a command on a given machine with streaming output and retry mechanism.

    #     Args:
    #         node (str): Machine to run command on.
    #         command (str): Command to run.
    #         timeout (int): Timeout in seconds.
    #         max_retries (int): Number of retries in case of failures.
    #         stream_callback (callable, optional): A callback function for streaming output. Defaults to None.

    #     Returns:
    #         tuple: Final output and error strings after command execution.
    #     """
    #     retry_count = 0
    #     while retry_count < max_retries:
    #         with self.ssh_semaphore:
    #             ssh_connection = self.ssh_connections.get(node)
    #             try:
    #                 # Ensure the SSH connection is active, otherwise reconnect
    #                 if not ssh_connection or not ssh_connection.get_transport().is_active() or retry_count > 0:
    #                     self.logger.info(f"Reconnecting SSH to node {node}")
    #                     self.connect(
    #                         address=node,
    #                         is_bastion_server=True if node == self.bastion_server else False
    #                     )
    #                     ssh_connection = self.ssh_connections[node]
                    
    #                 if not supress_logs:
    #                     self.logger.info(f"Executing command: {command}")
    #                 stdin, stdout, stderr = ssh_connection.exec_command(command, timeout=timeout)

    #                 output = []
    #                 error = []

    #                 # Read stdout and stderr dynamically if stream_callback is provided
    #                 if stream_callback:
    #                     while not stdout.channel.exit_status_ready():
    #                         # Process stdout
    #                         if stdout.channel.recv_ready():
    #                             chunk = stdout.channel.recv(1024).decode()
    #                             output.append(chunk)
    #                             stream_callback(chunk, is_error=False)  # Callback for stdout

    #                         # Process stderr
    #                         if stderr.channel.recv_stderr_ready():
    #                             chunk = stderr.channel.recv_stderr(1024).decode()
    #                             error.append(chunk)
    #                             stream_callback(chunk, is_error=True)  # Callback for stderr

    #                         time.sleep(0.1)

    #                     # Finalize any remaining output
    #                     if stdout.channel.recv_ready():
    #                         chunk = stdout.channel.recv(1024).decode()
    #                         output.append(chunk)
    #                         stream_callback(chunk, is_error=False)

    #                     if stderr.channel.recv_stderr_ready():
    #                         chunk = stderr.channel.recv_stderr(1024).decode()
    #                         error.append(chunk)
    #                         stream_callback(chunk, is_error=True)
    #                 else:
    #                     # Default behavior: Read the entire output at once
    #                     output = stdout.read().decode()
    #                     error = stderr.read().decode()

    #                 # Combine the output into strings
    #                 output = "".join(output) if isinstance(output, list) else output
    #                 error = "".join(error) if isinstance(error, list) else error

    #                 # Log the results
    #                 if output:
    #                     if not supress_logs:
    #                         self.logger.info(f"Command output: {output}")
    #                 if error:
    #                     if not supress_logs:
    #                         self.logger.error(f"Command error: {error}")

    #                 if not output and not error:
    #                     if not supress_logs:
    #                         self.logger.warning(f"Command '{command}' executed but returned no output or error.")

    #                 return output, error

    #             except EOFError as e:
    #                 self.logger.error(f"EOFError occurred while executing command '{command}': {e}. Retrying ({retry_count + 1}/{max_retries})...")
    #                 retry_count += 1
    #                 time.sleep(2)  # Short delay before retrying

    #             except paramiko.SSHException as e:
    #                 self.logger.error(f"SSH command failed: {e}. Retrying ({retry_count + 1}/{max_retries})...")
    #                 retry_count += 1
    #                 time.sleep(2)  # Short delay before retrying

    #             except paramiko.buffered_pipe.PipeTimeout as e:
    #                 self.logger.error(f"SSH command failed: {e}. Retrying ({retry_count + 1}/{max_retries})...")
    #                 retry_count += 1
    #                 time.sleep(2)  # Short delay before retrying

    #             except Exception as e:
    #                 self.logger.error(f"SSH command failed (General Exception): {e}. Retrying ({retry_count + 1}/{max_retries})...")
    #                 retry_count += 1
    #                 time.sleep(2)  # Short delay before retrying

    #     # If we exhaust retries, return failure
    #     self.logger.error(f"Failed to execute command '{command}' on node {node} after {max_retries} retries.")
    #     return "", "Command failed after max retries"

    @staticmethod
    def _recv_exit_status_bounded(channel, timeout):
        """``recv_exit_status()`` with a bound.

        paramiko's ``recv_exit_status()`` waits on an event with no timeout of
        its own — the ``timeout`` passed to ``exec_command`` only bounds the
        reads. When the remote host disappears *during* a command (``sudo
        reboot``, a forced shutdown, a NIC going down) the exit-status message
        never arrives, the event never fires, and the call blocks forever.

        That is what wedged a docker stress run for six hours: a
        ``storage_node_reboot`` outage ran ``sudo reboot`` through
        ``exec_command`` and the thread parked in ``recv_exit_status()`` while
        four nodes sat unreachable.

        Raising ``TimeoutError`` here lands in the existing retry handler (it
        is an ``OSError``, which that handler catches), so
        the call fails cleanly after ``max_retries`` instead of hanging.
        """
        if channel.status_event.wait(timeout=timeout):
            return channel.recv_exit_status()
        raise TimeoutError(
            f"timed out after {timeout}s waiting for command exit status "
            f"(remote host likely went away mid-command)"
        )

    def exec_command(self, node, command, timeout=360, max_retries=3, stream_callback=None, supress_logs=False, raise_on_error=False):
        '''
        Execute a command with auto-reconnect (serialized per node), optional streaming,
        and proper exit-status capture to reduce “ran but no output” confusion.
        If raise_on_error=True, raises RuntimeError when exit_status != 0.
        '''
        # One subsystem, one client. Checked here because every lane runs its
        # connect strings through this method, so no test can miss it by not
        # calling a helper -- which is exactly how the previous guard was
        # bypassed for namespaced children.
        _claim_or_refuse(node, command, self.logger)

        retry = 0
        while retry < max_retries:
            with self.ssh_semaphore:
                # serialize reconnect attempts per node
                lock = self._reconnect_locks[node]
                with lock:
                    ssh = self.ssh_connections.get(node)
                    if not ssh or not ssh.get_transport() or not ssh.get_transport().is_active() or retry > 0:
                        if not supress_logs:
                            self.logger.info(f"Reconnecting SSH to node {node}")
                        # if node is the bastion itself
                        self.connect(node, is_bastion_server=(node == self.bastion_server))
                        ssh = self.ssh_connections[node]

                try:
                    if not supress_logs:
                        self.logger.info(f"Executing command on {node}: {command}")
                    stdin, stdout, stderr = ssh.exec_command(command, timeout=timeout)
                    output_chunks, error_chunks = [], []

                    if stream_callback:
                        while not stdout.channel.exit_status_ready():
                            if stdout.channel.recv_ready():
                                chunk = stdout.channel.recv(8192).decode(errors="replace")
                                output_chunks.append(chunk)
                                stream_callback(chunk, is_error=False)
                            if stderr.channel.recv_stderr_ready():
                                chunk = stderr.channel.recv_stderr(8192).decode(errors="replace")
                                error_chunks.append(chunk)
                                stream_callback(chunk, is_error=True)
                            time.sleep(0.05)

                        # flush remaining
                        while stdout.channel.recv_ready():
                            chunk = stdout.channel.recv(8192).decode(errors="replace")
                            output_chunks.append(chunk)
                            stream_callback(chunk, is_error=False)
                        while stderr.channel.recv_stderr_ready():
                            chunk = stderr.channel.recv_stderr(8192).decode(errors="replace")
                            error_chunks.append(chunk)
                            stream_callback(chunk, is_error=True)

                        exit_status = self._recv_exit_status_bounded(stdout.channel, timeout)
                        out = "".join(output_chunks)
                        err = "".join(error_chunks)
                    else:
                        out = stdout.read().decode(errors="replace")
                        err = stderr.read().decode(errors="replace")
                        exit_status = self._recv_exit_status_bounded(stdout.channel, timeout)

                    if (not supress_logs) and out:
                        self.logger.info(f"Command output [{node}]: {out.strip()}")
                    if (not supress_logs) and err:
                        self.logger.error(f"Command error [{node}]: {err.strip()}")

                    if exit_status != 0 and not err:
                        # some tools write nothing on stderr but non-zero exit
                        err = f"Non-zero exit status: {exit_status}"

                    if not out and not err:
                        if not supress_logs:
                            self.logger.warning(f"Command '{command}' executed but returned no output or error.")

                    if raise_on_error and exit_status != 0:
                        raise RuntimeError(
                            f"Command failed on {node} (exit {exit_status}): {command}\n{err.strip()}"
                        )

                    self._record_ssh_ok(node)
                    return out, err

                except (OSError, EOFError, paramiko.SSHException, paramiko.buffered_pipe.PipeTimeout) as e:
                    retry += 1
                    self.logger.error(f"SSH command failed ({type(e).__name__}): {e}. Retrying ({retry}/{max_retries})...")
                    time.sleep(min(2 * retry, 5))

                except Exception as e:
                    retry += 1
                    self.logger.error(f"SSH command failed (General): {e}. Retrying ({retry}/{max_retries})...")
                    time.sleep(min(2 * retry, 5))

        # Retries exhausted. Note this is OUTSIDE the while loop on purpose: the
        # `except Exception` inside it catches everything and retries, so a raise
        # in there would be swallowed by the very handler we need to escape.
        self.logger.error(f"Failed to execute command '{command}' on node {node} after {max_retries} retries.")
        down_for, fail_count = self._record_ssh_failure(
            node, f"last command: {command}"
        )
        if down_for >= self._ssh_down_sec:
            # Final gate: confirm the node really is gone before failing the run.
            if self._probe_node_alive(node):
                self.logger.warning(
                    f"[ssh-health] {node} unhealthy for {down_for/60:.1f} min but "
                    f"liveness probe succeeded; clearing and continuing"
                )
                self._record_ssh_ok(node)
                with self._node_health_lock:
                    self._node_ssh_health[node] = {
                        "first_fail": None, "consec_ok": self._ssh_heal_ok,
                        "fails": 0, "last_err": ""
                    }
            else:
                raise NodeUnreachableTimeout(
                    f"Node {node} has been SSH-unreachable for "
                    f"{down_for/3600:.2f}h ({fail_count} failed commands, "
                    f"threshold {self._ssh_down_sec/3600:.2f}h) and a liveness "
                    f"probe also failed. Last command: {command}"
                )
        # Historic behaviour for everything below the threshold: no caller
        # checks this sentinel, which is why the threshold check above exists.
        return "", "Command failed after max retries"


    def format_disk(self, node, device, fs_type="ext4"):
        """Format disk on the given node

        Args:
            node (str): Node to perform ssh operation on
            device (str): Device path
        """
        force = "-F"
        if fs_type == "xfs":
            force = "-f"
        command = f"sudo mkfs.{fs_type} {force} {device}"
        self.exec_command(node, command)

    def mount_path(self, node, device, mount_path):
        """Mount device to given path on given node

        Args:
            node (str): Node to perform ssh operation on
            device (str): Device path
            mount_path (_type_): Mount path to perform mount on
        """
        try:
            if "/mnt/nfs_share" not in mount_path:
                command = f"sudo rm -rf {mount_path}"
                self.exec_command(node, command)
        except Exception as e:
            self.logger.info(e)

        time.sleep(3)

        self.make_directory(node=node, dir_name=mount_path)

        time.sleep(3)

        command = f"sudo mount {device} {mount_path}"
        self.exec_command(node, command)

    def is_mountpoint(self, node, path):
        """Check if *path* is an active mount point on *node*.

        Returns True only when the path is a mount point backed by a
        real block device (not just a directory on the root filesystem).
        """
        out, _ = self.exec_command(
            node,
            f"mountpoint -q {path} && echo MOUNTED || echo NOT_MOUNTED",
            max_retries=2,
        )
        return "MOUNTED" in (out or "")

    def is_block_device(self, node, device):
        """Return True if *device* exists as a block device on *node*."""
        out, _ = self.exec_command(
            node,
            f"test -b {device} && echo EXISTS || echo MISSING",
            max_retries=1,
        )
        return "EXISTS" in (out or "")

    def wait_for_block_device(self, node, device, timeout=30, interval=3):
        """Wait up to *timeout* seconds for *device* to appear as a block device.

        Useful when an NVMe namespace was just added and the kernel
        needs time to register the block device, especially when the
        primary multipath controller is reconnecting and the device
        needs to appear through an alternate live path.

        Returns True if the device appeared, False if timed out.
        """
        elapsed = 0
        while elapsed < timeout:
            if self.is_block_device(node, device):
                return True
            time.sleep(interval)
            elapsed += interval
        return False

    def rescan_live_nvme_controllers(self, node):
        """Run ns-rescan only on NVMe controllers in 'live' state.

        Controllers in 'connecting' or 'resetting' state are skipped
        since they cannot discover new namespaces reliably.

        Returns the list of controllers that were rescanned.
        """
        # Get controller states from sysfs
        cmd = (
            "for c in /sys/class/nvme/nvme*; do "
            "  name=$(basename $c); "
            "  state=$(cat $c/state 2>/dev/null || echo unknown); "
            "  echo \"$name $state\"; "
            "done"
        )
        out, _ = self.exec_command(node, cmd, supress_logs=True)
        rescanned = []
        for line in (out or "").strip().splitlines():
            parts = line.strip().split()
            if len(parts) < 2:
                continue
            ctrl_name, state = parts[0], parts[1]
            if state == "live":
                self.exec_command(
                    node,
                    f"sudo nvme ns-rescan /dev/{ctrl_name}",
                    supress_logs=True,
                )
                rescanned.append(ctrl_name)
        return rescanned

    def unmount_path(self, node, device):
        """Unmount device to given path on given node

        Args:
            node (str): Node to perform ssh operation on
            device (str): Device path
        """
        if "/mnt/nfs_share" not in device:
            command = f"sudo umount {device}"
            self.exec_command(node, command)
    
    def get_devices(self, node):
        """Get devices on a machine

        Args:
            node (str): Node to perform ssh operation on
        """
        command = "lsblk -dn -o NAME"
        output, _ = self.exec_command(node, command)

        return output.strip().split()
    
    # def run_fio_test(self, node, device=None, directory=None, log_file=None, **kwargs):
    #     """
    #     Run FIO with optional 'ensure_running' that verifies process presence and retries start  up to N times.

    #     kwargs:
    #     - ensure_running: bool (default False)
    #     - max_start_retries: int (default 3)
    #     """
    #     location = ""
    #     if device:
    #         location = f"--filename={device}"
    #     if directory:
    #         location = f"--directory={directory}"

    #     runtime     = kwargs.get("runtime", 3600)
    #     name        = kwargs.get("name", f"fio_{_rid(6)}")
    #     ioengine    = kwargs.get("ioengine", "libaio")
    #     iodepth     = kwargs.get("iodepth", 1)
    #     time_based  = "--time_based" if kwargs.get("time_based", True) else ""
    #     rw          = kwargs.get("rw", "randrw")
    #     bs          = kwargs.get("bs", "4K")
    #     size        = kwargs.get("size", "1G")
    #     rwmixread   = kwargs.get("rwmixread", 70)
    #     numjobs     = kwargs.get("numjobs", 2)
    #     nrfiles     = kwargs.get("nrfiles", 8)
    #     log_avg_ms  = kwargs.get("log_avg_msec", 1000)
    #     output_fmt  = f' --output-format={kwargs["output_format"]} ' if kwargs.get("output_format") else ''
    #     output_file = f" --output={kwargs['output_file']} " if kwargs.get("output_file") else ''
    #     iolog_base  = kwargs.get("iolog_file")

    #     iolog_opt   = f"--write_iolog={iolog_base}" if iolog_base else ""
    #     log_opt     = f"--log_avg_msec={log_avg_ms}" if log_avg_ms else ""

    #     command = (
    #         f"sudo fio --name={name} {location} --ioengine={ioengine} --direct=1 --iodepth={iodepth} "
    #         f"{time_based} --runtime={runtime} --rw={rw} --max_latency=20s --bs={bs} --size={size} --rwmixread={rwmixread} "
    #         f"--verify=md5 --verify_dump=1 --verify_fatal=1 --numjobs={numjobs} --nrfiles={nrfiles} "
    #         f"{log_opt} {iolog_opt} {output_fmt}{output_file}"
    #     )
    #     if kwargs.get("debug"):
    #         command += " --debug=all"
    #     if log_file:
    #         command += f" > {log_file} 2>&1"

    #     ensure_running   = bool(kwargs.get("ensure_running", False))
    #     max_start_retries = int(kwargs.get("max_start_retries", 3))

    #     launch_retries = 3
    #     for attempt in range(1, launch_retries + 1):

    #         try:
    #             self.logger.info(f"Starting FIO on {node}: {name} → {location} (attempt {attempt}/{launch_retries})")
    #             self.exec_command(node=node, command=f"sudo {command}", max_retries=2)
    #             break
    #         except Exception as e:
    #             self.logger.error(f"FIO start failed: {e}")
    #             if attempt == launch_retries:
    #                 raise
    #             time.sleep(1.0 * attempt)

    #     # Ensure process is up (pgrep name)
    #     start_retries = 6
    #     for i in range(start_retries):
    #         out, err  = self.exec_command(
    #             node=node,
    #             command=f"pgrep -fa 'fio.*{name}' || true",
    #             max_retries=1,
    #         )
    #         if out.strip():
    #             self.logger.info(f"FIO is running for {name}: {out.strip().splitlines()[0]}")
    #             return
    #         # Not running yet → small backoff and try again
    #         time.sleep(2 + i)
    #         # If still not, try re-launch quickly
    #         if i >= 2:
    #             self.logger.warning(f"FIO still not running for {name}; re-issuing start (try {i-1}/{start_retries-3})")
    #             try:
    #                 self.exec_command(node=node, command=f"sudo {command}", max_retries=1)
    #             except Exception as e:
    #                 self.logger.warning(f"Re-start attempt raised: {e}")

    #     # If we get here, fio didn’t stick
    #     raise RuntimeError(f"FIO failed to stay running for job {name} on {node}")

        # def _is_running():
        #     # Use pgrep on job name (fio --name=<name>) for a quick check
        #     # Fall back to ps+grep if pgrep not present.
        #     try:
        #         out, _ = self.exec_command(node=node, command=f"pgrep -fl 'fio.*--name={name}'", max_retries=1)
        #         return bool(out.strip())
        #     except Exception:
        #         out, _ = self.exec_command(node=node, command=f"ps ax | grep -E 'fio.*--name={name}' | grep -v grep || true", max_retries=1)
        #         return bool(out.strip())

        # # Try to start; handle EOF/channel close by reconnect+retry
        # attempts = 0
        # while True:
        #     attempts += 1
        #     try:
        #         self.exec_command(node=node, command=command, max_retries=3)
        #     except Exception as e:
        #         # Channel/EOF during start is common in churn; retry a few times
        #         if attempts < max_start_retries:
        #             self.logger.error(f"FIO start error ({e}); retrying {attempts}/{max_start_retries} in 2s")
        #             time.sleep(2)
        #             continue
        #         else:
        #             raise

        #     if not ensure_running:
        #         return

        #     # Verify started; retry if not
        #     time.sleep(1.0)
        #     if _is_running():
        #         return

        #     if attempts >= max_start_retries:
        #         raise RuntimeError(f"FIO failed to start after {max_start_retries} attempts for job '{name}'")

        #     self.logger.warning(f"FIO not detected running for '{name}'; retrying start {attempts}/{max_start_retries}")
        #     time.sleep(1.0)

    def run_fio_test(self, node, device=None, directory=None, log_file=None, **kwargs):
        """
        Start FIO in a detached tmux session so it survives SSH channel drops during fast outages.
        Verifies process presence and re-kicks a few times if missing.
        """
        location = ""
        if device:
            location = f"--filename={device}"
        if directory:
            location = f"--directory={directory}"

        runtime     = kwargs.get("runtime", 3600)
        name        = kwargs.get("name", f"fio_{_rid(6)}")
        ioengine    = kwargs.get("ioengine", "libaio")
        iodepth     = kwargs.get("iodepth", 1)
        time_based  = "--time_based" if kwargs.get("time_based", True) else ""
        rw          = kwargs.get("rw", "randrw")
        bs          = kwargs.get("bs", "4K")
        size        = kwargs.get("size", "1G")
        rwmixread   = kwargs.get("rwmixread", 70)
        numjobs     = kwargs.get("numjobs", 2)
        nrfiles     = kwargs.get("nrfiles", 8)
        log_avg_ms  = kwargs.get("log_avg_msec", 1000)
        # NOT kwargs: the ceiling is a suite-wide constant so that "did
        # IO stay under it" means the same thing in every lane and on
        # both platforms. use_latency stays a choice -- whether to have
        # a ceiling at all is a different question from what it is.
        max_latency = FIO_MAX_LATENCY
        use_latency = kwargs.get("use_latency", True)
        output_fmt  = f' --output-format={kwargs["output_format"]} ' if kwargs.get("output_format") else ''
        output_file = f" --output={kwargs['output_file']} " if kwargs.get("output_file") else ''
        iolog_base  = kwargs.get("iolog_file")
        fio_log_base = kwargs.get("fio_log_file")

        iolog_opt   = f"--write_iolog={iolog_base}" if iolog_base else ""
        log_opt     = f"--log_avg_msec={log_avg_ms}" if log_avg_ms else ""
        fio_log_opt = (
            f"--write_bw_log={fio_log_base} "
            f"--write_lat_log={fio_log_base} "
            f"--write_iops_log={fio_log_base}"
        ) if fio_log_base else ""
        latency = f" --max_latency={max_latency}" if use_latency else ""

        # Unique seed per FIO process to prevent identical IO patterns
        # across concurrent processes (FIO defaults to time-based seeding
        # which collides when multiple processes start simultaneously).
        randseed = kwargs.get("randseed", random.randint(1, 2**63))

        # verify_backlog: required for rw/randrw + verify=md5 to avoid false
        # err=84.  FIO's rand_seed PRNG is shared between writes and verify-
        # reads; in rw modes the interleaving makes seeds unpredictable.
        # Setting verify_backlog enables TD_F_VER_BACKLOG which bypasses the
        # rand_seed check while still verifying data via MD5.  Auto-enable
        # for mixed read-write workloads unless the caller explicitly opts out.
        verify_backlog = kwargs.get("verify_backlog")
        if verify_backlog is None and rw in ("rw", "randrw", "readwrite"):
            verify_backlog = 4096
        vbacklog_opt = f" --verify_backlog={verify_backlog}" if verify_backlog else ""

        verify_backlog_batch = kwargs.get("verify_backlog_batch")
        if verify_backlog_batch is None and verify_backlog:
            verify_backlog_batch = 32
        vbatch_opt = f" --verify_backlog_batch={verify_backlog_batch}" if verify_backlog_batch else ""

        # Pre-flight: check free space and auto-adjust FIO size if needed
        target_path = directory or device
        if target_path and not kwargs.get("skip_space_check"):
            try:
                size = self.check_fio_space(node, target_path, size, numjobs)
            except Exception as exc:
                self.logger.warning(f"[space_check] Non-fatal error: {exc}")

        # raw fio command
        fio_cmd = (
            f"fio --name={name} {location} --ioengine={ioengine} --direct=1 --iodepth={iodepth} "
            f"{time_based} --runtime={runtime} --rw={rw} {latency} --bs={bs} --size={size} --rwmixread={rwmixread} "
            f"--verify=md5 --verify_dump=1 --verify_fatal=1 --randseed={randseed}{vbacklog_opt}{vbatch_opt} "
            f"--numjobs={numjobs} --nrfiles={nrfiles} "
            f"{log_opt} {iolog_opt} {fio_log_opt} {output_fmt}{output_file}"
        ).strip()

        if kwargs.get("debug"):
            fio_cmd += " --debug=all"

        # run fio under tmux so HUP/SSH channel drops don't kill it
        session = f"fio_{name}"
        if log_file:
            fio_cmd = f"{fio_cmd} > {log_file} 2>&1"

        def _running():
            """(is FIO alive for this job, first matching process line)."""
            out, _ = self.exec_command(
                node=node, command=f"pgrep -fa 'fio.*{name}' || true",
                max_retries=1, supress_logs=True)
            tmux_ok, _ = self.exec_command(
                node=node,
                command=f"sudo tmux has-session -t {session} 2>/dev/null || echo MISSING",
                max_retries=1, supress_logs=True)
            return bool(out.strip()) and "MISSING" not in tmux_ok, out

        # Never start FIO over a job that is already writing.
        #
        # This used to run `tmux new-session || tmux kill-session; tmux
        # new-session`, so a caller that asked twice killed the running job
        # -- SIGKILL, wherever it was, including part-way through a 64 KiB
        # write -- and started a second job with a NEW random seed on the
        # same file. Reading back a block caught mid-write then fails as
        # "verify: bad magic header", which is reported as data corruption
        # and is not: run 20261019-211527 failed that way, and did it 51
        # times across 34 volumes in one run.
        #
        # The fallback was harmless from March 2026 until 0e0f48347 made FIO
        # a service that runs ACROSS outages (2026-09-25); before that FIO
        # ran in waves and nothing ever started it on a volume that already
        # had it. Finding it already running is now the normal case, and the
        # right answer is to leave it alone.
        already, out = _running()
        if already:
            self.logger.info(
                f"FIO already running for {name} on {node}, leaving it: "
                f"{out.strip().splitlines()[0]}")
            return

        # Nothing is running, so a leftover session is an empty husk and is
        # safe to clear -- that is the only case this kill may touch.
        start_cmd = (
            f"sudo tmux kill-session -t {session} 2>/dev/null || true; "
            f"sudo tmux new-session -d -s {session} \"{fio_cmd}\""
        )
        self.logger.info(f"Starting FIO on {node}: {name} in tmux session '{session}'")
        self.exec_command(node=node, command=start_cmd, max_retries=2)

        # Ensure process is up: check tmux & pgrep
        for i in range(8):
            ok, out = _running()
            if ok:
                self.logger.info(f"FIO is running for {name}: {out.strip().splitlines()[0]}")
                return
            if i >= 2:
                # Re-check immediately before re-issuing: the start may have
                # landed between the poll and here, and re-issuing would then
                # kill the job we were waiting for.
                ok, out = _running()
                if ok:
                    self.logger.info(f"FIO is running for {name}: {out.strip().splitlines()[0]}")
                    return
                self.logger.warning(f"FIO not detected yet for {name}; re-issuing start (try {i-1}/8)")
                self.exec_command(node=node, command=start_cmd, max_retries=1, supress_logs=False)
            time.sleep(2 + i)

        raise RuntimeError(f"FIO failed to stay running for job {name} on {node}")

        
    def find_process_name(self, node, process_name, return_pid=False):
        if return_pid:
            command = "ps -ef | grep -i '%s' | awk '{print $2}'" % process_name
        else:
            command = "ps -ef | grep -i '%s'" % process_name
        output, error = self.exec_command(node=node,
                                          command=command)
                                    
        data = output.strip().split("\n")

        return data
    
    def kill_processes(self, node, pid=None, process_name=None):
        """Kill the given process

        Args:
            node (str): Node to kill process on
            pid (int, optional): Kill the given pid. Defaults to None.
            process_name (str, optional): Kill the process with name. Defaults to None.
        """
        if pid:
            kill_command = f"sudo kill -9 {pid}"
            self.exec_command(node, kill_command)
        if process_name:
            kill_command = f"sudo pkill {process_name}"
            self.exec_command(node, kill_command)

    def read_file(self, node, file_name):
        """Read the given file

        Args:
            node (str): Machine to read file from
            file_name (str): File path

        Returns:
            str: Output of file name
        """
        cmd = f"sudo cat {file_name}"
        output, _ = self.exec_command(node=node, command=cmd)
        return output
    
    def delete_file_dir(self, node, entity, recursive=False):
        """Deletes file or directory

        Args:
            node (str): Node to delete entity on
            entity (str): Path to file or directory
            recursive (bool, optional): Delete with all its content. Defaults to False.

        Returns:
            _type_: _description_
        """
        rec = "r" if recursive else ""
        cmd = f'sudo rm -{rec}f {entity}'
        self.logger.info(f"Delete command: {cmd}")
        output, _ = self.exec_command(node=node, command=cmd)
        return output
    
    def delete_old_folders(self, node, folder_path, days=3):
        """
        Deletes folders older than the given number of days on a remote machine.

        Args:
            node (str): The IP address of the remote machine.
            folder_path (str): The base directory to check for old folders.
            days (int): The number of days beyond which folders should be deleted.
        """
        # Get the current date from the remote machine
        # get_date_command = "date +%s"
        # remote_timestamp, error = self.exec_command(node, get_date_command)
        
        # if error:
        #     self.logger.error(f"Failed to fetch remote date from {node}: {error}")
        #     return
        
        # # Convert remote timestamp to an integer
        # remote_timestamp = int(remote_timestamp.strip())
        
        # # Calculate threshold timestamp in seconds
        # threshold_timestamp = remote_timestamp - (days * 86400)
        
        # # Construct the remote find command using remote timestamps
        # command = f"""
        #     find {folder_path} -mindepth 1 -maxdepth 1 -type d \
        #     -printf '%T@ %p\n' | awk '$1 < {threshold_timestamp} {{print $2}}' | xargs -I {{}} rm -rf {{}}
        # """

        # self.logger.info(f"Executing remote folder cleanup on {node}: {command}")
        
        # _, error = self.exec_command(node, command)

        # if error:
        #     self.logger.error(f"Failed to delete old folders on {node}: {error}")
        # else:
        #     self.logger.info(f"Old folders deleted successfully on {node}.")

    
    def find_core_dumps(self, node, since_epoch=0, location="/etc/simplyblock"):
        """Core dumps in *location* on *node* that are NEWER than since_epoch.

        Returns a list of {"name", "size", "mtime"}.

        The age filter is the point. cleanup_logs() only runs before the FIRST
        test of a run (e2e.py gates it on `i == 0`), so a core left by test 3
        is still sitting there when test 7 looks. Until now that did not
        matter, because the first core found ended the run outright; the
        moment a core is allowed to be expected, an old one would be charged
        to whichever test happened to look next.
        """
        # Anchored patterns, not *core*: that also matches any file with
        # "core" inside its name (a test file called notacore matched in
        # testing), and a false core fails a whole run. The two real
        # shapes are systemd-coredump's core.reactor_0.<...>.zst and the
        # spdk_core_dump that ultra's run_distr.sh writes explicitly.
        # Two separate find calls rather than one with escaped parens: `\\(`
        # is an invalid escape inside an f-string, and -o binds looser than
        # the implicit -a before -printf, so an ungrouped `-o` would apply
        # -printf to the second branch only and silently miss the first.
        cmd = (f"sudo sh -c \"find {location} -maxdepth 1 "
               f"-name 'core.*' -printf '%T@|%s|%f\\n'; "
               f"find {location} -maxdepth 1 "
               f"-name 'spdk_core_dump*' -printf '%T@|%s|%f\\n'\" "
               f"2>/dev/null || true")
        out, _ = self.exec_command(node=node, command=cmd)
        found = []
        for line in (out or "").splitlines():
            parts = line.strip().split("|")
            if len(parts) != 3:
                continue
            try:
                mtime, size = float(parts[0]), int(parts[1])
            except ValueError:
                continue
            if mtime <= since_epoch:
                continue
            found.append({"name": parts[2], "size": size, "mtime": mtime})
        return found

    def describe_core_dump(self, node, core_name):
        """Best-effort detail for one core: signal, and a stack if we can get one.

        There is no gdb in the SPDK image, so the backtrace cannot be taken
        inside the container that produced the core. systemd-coredump is in
        use on these nodes (ultra's run_distr.sh calls `coredumpctl dump`), so
        `coredumpctl info` is asked first -- it keeps what it captured at dump
        time, which survives the container being recreated. The container log
        does not: on 2026-10-08 the spdk_4424 log began at 15:12:27 for a core
        written at 15:07:30, so the two SPDK_WARNLOG lines that precede the
        abort were already gone.

        Returns text, always. "nothing" is a legitimate answer and is said
        plainly rather than left to look like an error.
        """
        pid = ""
        bits = core_name.split(".")
        for b in bits:
            if b.isdigit() and len(b) >= 4 and len(b) <= 8:
                pid = b          # core.reactor_0.0.<hash>.<pid>.<ts>.zst
        chunks = []
        probes = [
            ("coredumpctl info", f"sudo coredumpctl info {pid} 2>&1 | head -80"
                                 if pid else
                                 "sudo coredumpctl info 2>&1 | head -80"),
            ("coredumpctl list", "sudo coredumpctl list --no-pager 2>&1 | tail -10"),
            ("file", (f"sudo zstd -dc /etc/simplyblock/{core_name} 2>/dev/null "
                      f"| head -c 4096 | file - 2>&1 | head -2")),
        ]
        for label, cmd in probes:
            try:
                out, err = self.exec_command(node=node, command=cmd,
                                             timeout=120, max_retries=1)
            except Exception as exc:                  # noqa: BLE001
                chunks.append(f"--- {label}: could not run ({str(exc)[:120]})")
                continue
            body = (out or err or "").strip()
            chunks.append(f"--- {label}:\n{body or '(no output)'}")
        return '\n'.join(chunks)

    def list_files(self, node, location):
        """List the entities in given location on a node
        Args:
            node (str): Node IP
            location (str): Location to perform ls
        """
        cmd = f"sudo ls -l {location}"
        output, error = self.exec_command(node=node, command=cmd)
        return output
    
    def stop_spdk_process(self, node, rpc_port, cluster_id):
        """Stops spdk process and waits until the specific spdk_{rpc_port} container is exited or gone.

        If the container is not killed within 20 seconds, the kill command is retried.
        A maximum of 50 kill attempts is allowed.

        Note: Uses an exact container name filter (``^spdk_{rpc_port}$``) so that
        hosts running multiple SPDK containers (2 nodes per host) only track the
        targeted container, not its sibling.

        Args:
            node (str): Node IP
            rpc_port: RPC port identifying the specific SPDK container
            cluster_id: Cluster ID
        """
        max_attempts = 50
        attempt = 0

        kill_cmd = (
            f"curl -sS "
            f"\"http://0.0.0.0:5000/snode/spdk_process_kill?rpc_port={rpc_port}&cluster_id={cluster_id}\""
        )
        output, error = self.exec_command(node=node, command=kill_cmd)
        # record the time when the kill command was last sent
        last_kill_time = time.time()

        # Filter by the exact container name for this rpc_port so that
        # sibling SPDK containers on the same host are not considered.
        container_name = f"spdk_{rpc_port}"

        while attempt < max_attempts:
            # Check only the targeted container, not all spdk_* containers
            status_cmd = (
                f"sudo docker ps -a --filter 'name=^{container_name}$' "
                f"--format '{{{{.Status}}}}'"
            )
            status_output, err = self.exec_command(node=node, command=status_cmd)
            status_output = status_output.strip()

            # If no container found (removed), exit the loop
            if not status_output:
                break

            # Container is in "Exited" state — kill succeeded
            if "Exited" in status_output:
                break

            # If 20 seconds have passed since the last kill command, retry the kill command.
            if time.time() - last_kill_time >= 20:
                output, error = self.exec_command(node=node, command=kill_cmd)
                last_kill_time = time.time()
                attempt += 1

            # Wait a short period before checking again
            time.sleep(2)

        return output


    def get_mount_points(self, node, base_path):
        """Get all mount points on the node."""
        cmd = "sudo mount | grep %s | awk '{print $3}'" % base_path
        output, error = self.exec_command(node=node, command=cmd)
        return output.strip().split()

    def remove_dir(self, node, dir_path):
        """Remove directory on the node."""
        if "/mnt/nfs_share" not in dir_path:
            cmd = f"sudo rm -rf {dir_path}"
            output, error = self.exec_command(node=node, command=cmd)
            return output, error
        return None, None

    # nvmeXcYnZ is the per-controller view of a namespace. Under native NVMe
    # multipath it is NOT a block device -- only the subsystem-level head
    # nvmeXnZ is. Returning one of these looks like a located device and then
    # fails `test -b`, which is how a healthy NSID-2 clone was reported missing
    # in n_plus_k_failover_multi_client_ha_all_nodes-20260907-090440:
    #   sysfs lookup -> nvme18c18n1
    #   test -b /dev/nvme18c18n1 -> MISSING
    _CONTROLLER_SCOPED_NS = re.compile(r"^nvme\d+c\d+n\d+$")
    _HEAD_NS = re.compile(r"^nvme(\d+)n(\d+)$")

    @classmethod
    def _pick_ns_device(cls, names, ns_id=None):
        """Choose the head namespace device for *ns_id* out of *names*.

        Drops controller-scoped nvmeXcYnZ entries. When *ns_id* is given, only
        a device whose trailing nZ matches it is acceptable -- a subsystem can
        hold many namespaces and returning the wrong one is worse than
        returning nothing, because the caller then mounts another volume's
        device. Without *ns_id* the first head device wins (legacy behaviour).
        """
        heads = []
        for raw in names:
            name = (raw or "").strip().rstrip(':').lstrip('/').removeprefix('dev/')
            if not name or cls._CONTROLLER_SCOPED_NS.match(name):
                continue
            m = cls._HEAD_NS.match(name)
            if m:
                heads.append((name, int(m.group(2))))
        if ns_id is not None:
            for name, nsid in heads:
                if nsid == int(ns_id):
                    return name
            return None
        return heads[0][0] if heads else None

    @staticmethod
    def _parse_nvme_list_json(raw, nqn):
        """Namespace device names for *nqn* from ``nvme list -o json`` output.

        Handles both nvme-cli schemas. The old flat one carries the NQN on each
        device; the 2.x one nests Subsystems -> Namespaces (or
        Subsystems -> Controllers -> Namespaces). Assuming only the flat schema
        made this lookup return nothing on a host that plainly had the
        subsystem connected (same run as above), which pushed every caller onto
        the broken sysfs fallback.
        """
        try:
            data = json.loads(raw or "")
        except (ValueError, TypeError):
            return []

        want = (nqn or "").strip()
        found = []

        def _ns_names(container):
            out = []
            for ns in container.get("Namespaces") or []:
                if isinstance(ns, dict):
                    out.append(ns.get("NameSpace") or ns.get("DevicePath") or "")
            return out

        for dev in (data.get("Devices") or []):
            if not isinstance(dev, dict):
                continue
            # Flat schema: NQN and device path on the same object.
            if (dev.get("SubsystemNQN") or "").strip() == want:
                if dev.get("DevicePath"):
                    found.append(dev["DevicePath"])
                found.extend(_ns_names(dev))
            for subsys in (dev.get("Subsystems") or []):
                if not isinstance(subsys, dict):
                    continue
                if (subsys.get("SubsystemNQN") or "").strip() != want:
                    continue
                found.extend(_ns_names(subsys))
                for ctrl in (subsys.get("Controllers") or []):
                    if isinstance(ctrl, dict):
                        found.extend(_ns_names(ctrl))
        return [f for f in found if f]

    def get_nvme_device_for_nqn(self, node, nqn, ns_id=None):
        """Return the block-device path (e.g. /dev/nvme2n2) connected for *nqn*.

        *ns_id* is the namespace this volume occupies in the subsystem. Pass it
        whenever it is known: a shared subsystem holds one namespace per lvol,
        so without it this can hand back a sibling volume's device.

        Only subsystem-level head devices (nvmeXnZ) that pass ``test -b`` are
        returned. Returns the path string, or None.
        """
        candidates = []

        raw, _ = self.exec_command(
            node=node, command="sudo nvme list -o json 2>/dev/null",
            supress_logs=True)
        candidates.extend(self._parse_nvme_list_json(raw, nqn))

        # sysfs is the version-independent source, and the only one that sees a
        # subsystem whose namespace nvme-cli has not picked up.
        heads, _scan_ok = self.get_ns_heads_for_nqn(node, nqn)
        candidates.extend(name for _nsid, name in heads)

        # Prefer the requested nsid; only fall back to "any head" when the
        # caller did not tell us which namespace it wants.
        for want_ns in ([ns_id] if ns_id is not None else [None]):
            name = self._pick_ns_device(candidates, want_ns)
            if name and self.is_block_device(node, f"/dev/{name}"):
                return f"/dev/{name}"

        if candidates:
            self.logger.info(
                "[nqn_lookup] %s: subsystem %s present but no usable block "
                "device for ns_id=%s; candidates=%s",
                node, nqn, ns_id, sorted(set(candidates)))
        return None

    def disconnect_nvme(self, node, nqn_grep):
        """Disconnect NVMe device on the node."""
        cmd = f"sudo nvme disconnect -n {nqn_grep}"
        output, error = self.exec_command(node=node, command=cmd)
        return output, error
    
    def disconnect_lvol_node_device(self, node, device):
        """Disconnects given lvol nqn for a specific device.
        Used to disconnect either on primary or secondary. not both.

        Device format: /dev/nvme1
        """
        device = get_parent_device(device)
        cmd = f"sudo nvme disconnect -d {device}"
        output, error = self.exec_command(node=node, command=cmd)
        return output, error

    def get_nvme_subsystems(self, node, nqn_filter="lvol"):
        """Get NVMe subsystems on the node."""
        cmd = "sudo nvme list-subsys | grep -i %s | awk '{print $3}' | cut -d '=' -f 2" % nqn_filter
        output, error = self.exec_command(node=node, command=cmd)
        return output.strip().split()

    # Marker the sysfs probe prints last, so an empty result can be told apart
    # from a probe that never ran (ssh hiccup, sudo denied, shell error). That
    # distinction is what lets safe_disconnect_nvme fail CLOSED.
    _NS_SCAN_OK = "__NS_SCAN_OK__"

    def get_ns_heads_for_nqn(self, node, nqn):
        """Head namespaces of *nqn* on *node*, read from sysfs.

        Returns ``(heads, ok)`` where *heads* is a list of ``(nsid, device)``
        tuples for subsystem-level head devices only, and *ok* is False when the
        probe itself did not complete (so the caller must not read an empty list
        as "no namespaces").

        sysfs rather than ``nvme list`` on purpose. The JSON schema moved between
        nvme-cli versions (flat ``Devices[*].SubsystemNQN`` vs nested
        ``Devices[*].Subsystems[*].Namespaces[*]``), and a parser written for one
        silently finds nothing in the other -- which is how a namespace-count
        guard can report 0 for a subsystem holding three namespaces. sysfs has no
        such versioning.

        BOTH loops are needed; do not "simplify" this to one:
          loop 1: kernels that expose head namespaces directly under the
            subsystem dir have them at depth 1. The nvmeXcYnZ entries one level
            further down (inside the controller dir) are the per-controller view
            and are NOT block devices under native multipath.
          loop 2: other kernels expose nothing under the subsystem dir at all --
            verified on RHCOS 2026-09-08, where
            /sys/class/nvme-subsystem/nvme-subsys0 has no nvme*n* children and
            only /sys/block/nvme0n1 resolves. /sys/block also cannot contain a
            controller-scoped name, so this loop is the safe one.
        """
        cmd = (
            'for d in /sys/class/nvme-subsystem/*; do '
            '  [ -r "$d/subsysnqn" ] || continue; '
            f'  [ "$(cat "$d/subsysnqn" 2>/dev/null)" = "{nqn}" ] || continue; '
            '  for n in "$d"/nvme*n*; do '
            '    [ -e "$n" ] || continue; '
            '    nm=$(basename "$n"); '
            '    echo "$(cat "$n/nsid" 2>/dev/null):$nm"; '
            '  done; '
            'done; '
            'for b in /sys/block/nvme*n*; do '
            '  [ -e "$b" ] || continue; '
            '  nm=$(basename "$b"); q=""; '
            '  [ -r "$b/device/subsysnqn" ] && q=$(cat "$b/device/subsysnqn" 2>/dev/null); '
            # /sys/block/<dev> is a symlink, so "$b/.." resolves lexically to
            # /sys/block and never to the subsystem. Resolve it first.
            '  if [ -z "$q" ]; then '
            '    p=$(readlink -f "$b" 2>/dev/null); '
            '    [ -n "$p" ] && [ -r "${p%/*}/subsysnqn" ] && q=$(cat "${p%/*}/subsysnqn" 2>/dev/null); '
            '  fi; '
            f'  [ "$q" = "{nqn}" ] && echo "$(cat "$b/nsid" 2>/dev/null):$nm"; '
            'done; '
            f'echo {self._NS_SCAN_OK}'
        )
        out, _ = self.exec_command(node=node, command=cmd, supress_logs=True)
        text = out or ""
        ok = self._NS_SCAN_OK in text
        heads = {}
        for tok in text.split():
            if tok == self._NS_SCAN_OK or ":" not in tok:
                continue
            nsid, _, name = tok.partition(":")
            if not name or self._CONTROLLER_SCOPED_NS.match(name):
                continue
            if not self._HEAD_NS.match(name):
                continue
            heads[name] = nsid  # dedupe: both loops can report the same head
        return sorted(((v, k) for k, v in heads.items()),
                      key=lambda t: (t[0] == "", t[0])), ok

    def get_namespace_count_for_nqn(self, node, nqn):
        """Namespaces visible on *node* for subsystem *nqn*.

        Returns an int, or **None** when it could not be determined. Callers
        must treat None as "unknown" and take the conservative branch; the old
        contract returned -1 here and every caller read that as "go ahead".
        """
        heads, ok = self.get_ns_heads_for_nqn(node, nqn)
        if not ok:
            self.logger.warning(
                f"Namespace count for NQN {nqn} on {node} is UNKNOWN "
                f"(sysfs probe did not complete)")
            return None
        return len(heads)

    def safe_disconnect_nvme(self, node, nqn):
        """Disconnect an NVMe subsystem only when it is safe to do so.

        A namespaced clone lives in some other lvol's subsystem, so
        disconnecting the subsystem to clean up ONE volume tears down every
        sibling on that NQN and kills their IO. So this only disconnects when
        the subsystem is known to hold at most one namespace.

        FAILS CLOSED. The previous version disconnected whenever the count was
        <= 1 *or* unknown (-1), and the count came from an nvme-cli JSON parser
        written against one of the two possible schemas -- so on a client whose
        nvme-cli emits the other shape it returned 0, 0 <= 1 passed, and
        deleting a master lvol would disconnect all of its clones. Silently.
        The asymmetry is stark: skipping leaves a namespace-less subsystem
        attached, which is harmless and cleared at teardown, while disconnecting
        wrongly destroys live IO. So anything other than a confident count of
        <= 1 now skips.

        Returns True if disconnect was performed, False if skipped.
        """
        ns_count = self.get_namespace_count_for_nqn(node=node, nqn=nqn)
        if ns_count is None:
            self.logger.warning(
                f"Skipping NVMe disconnect of {nqn} on {node}: namespace count "
                f"unknown, and disconnecting a shared subsystem would disrupt "
                f"sibling volumes. Server-side DELETE still removes the namespace."
            )
            return False
        if ns_count > 1:
            self.logger.warning(
                f"Subsystem {nqn} has {ns_count} namespaces on {node}; "
                f"skipping NVMe disconnect to avoid disrupting other volumes. "
                f"Server-side DELETE will remove the namespace."
            )
            return False
        self.logger.info(
            f"Disconnecting NVMe subsystem: {nqn} (namespaces on {node}: {ns_count})")
        self.disconnect_nvme(node=node, nqn_grep=nqn)
        return True

    def rescan_and_verify_ns_gone(self, node, nqn, ns_id=None, retries=3,
                                  interval=3):
        """After a server-side volume delete, make the client forget the namespace.

        Nothing else does this today. ``safe_disconnect_nvme`` correctly SKIPS a
        shared subsystem, and the server-side DELETE only removes the namespace
        from the target, so on the clone path there is no client-side step at
        all: the kernel keeps its ``nvme_ns_head`` for that NSID until something
        happens to trigger a scan.

        That residue is not cosmetic. NSIDs are recycled -- in
        n_plus_k_failover_multi_client_ha_all_nodes-20260907-090440, NSID 2 of one
        subsystem was freed at 17:42:41 and reissued to a different volume at
        17:55:24 with a different uuid/nguid. The client still held the retired
        identity (/dev/nvme18n2 was listed 13 minutes after the removal) and the
        kernel refused the new namespace outright:
            nvme nvme18: IDs don't match for shared namespace 2
        leaving a volume that the control plane called `online` with no block
        device anywhere.

        ``nvme ns-rescan`` makes the kernel re-read the controller's active NSID
        list and drop namespaces no longer advertised, releasing the head once
        nothing references it (the delete path unmounts first, so nothing does).

        Returns True if the namespace is gone, False if it lingers. A lingering
        namespace is reported rather than swallowed: it is the visible symptom of
        the NSID-reuse defect, so quietly cleaning up would hide the bug this
        exists to surface. It cannot be fixed client-side when a peer still
        advertises a conflicting identity for that NSID -- there the rescan keeps
        the stale head and logs the mismatch instead of removing it.
        """
        for attempt in range(1, retries + 1):
            self.rescan_live_nvme_controllers(node)
            heads, ok = self.get_ns_heads_for_nqn(node, nqn)
            if not ok:
                self.logger.warning(
                    f"[ns_cleanup] {node}: could not verify namespace removal "
                    f"for {nqn} (sysfs probe did not complete)")
                return False
            if ns_id is None:
                if not heads:
                    return True
                stale = heads
            else:
                stale = [(n, d) for n, d in heads if n == str(ns_id)]
                if not stale:
                    return True
            if attempt < retries:
                time.sleep(interval)
        self.logger.warning(
            f"[ns_cleanup] {node}: namespace ns_id={ns_id} of {nqn} is STILL "
            f"present after {retries} rescans: {stale}. The kernel is holding a "
            f"stale ns_head. If this NSID is reused by another volume the client "
            f"will reject it with \"IDs don't match for shared namespace\"."
        )
        return False
    
    def get_nvme_device_subsystems(self, node):
        """Get json for nvme device wise

        Args:
            node (str): Node with device

        Returns:
            List: List of dictionary with device details
        """
        cmd = "sudo nvme list-subsys -o json"
        out, _ = self.exec_command(node=node, command=cmd)
        try:
            subsys_info = json.loads(out)
            self.logger.info(f"Output: {subsys_info}")
            subsys_info = subsys_info[0]
            devices = []
            for s in subsys_info.get("Subsystems", []):
                for path in s.get("Paths", []):
                    if "Name" in s and "Address" in path:
                        address_str = path.get("Address", "")
                        traddr = ""
                        for part in address_str.split(","):
                            if part.startswith("traddr="):
                                traddr = part.split("=")[1]
                                break
                        devices.append({
                            "device": f"/dev/{path.get('Name')}",
                            "traddr": traddr,
                            "subnqn": s.get("NQN", "")
                        })
            return devices
        except Exception as e:
            self.logger.error(f"Failed to parse NVMe subsys output: {e}")
            return []

    def get_snapshots(self, node):
        """Get all snapshots on the node."""
        cmd = "%s snapshot list | grep -i ss | awk '{{print $2}}'" % self.base_cmd
        output, error = self.exec_command(node=node, command=cmd)
        return output.strip().split()
    
    def suspend_node(self, node, node_id):
        """Suspend node."""
        cmd = f"{self.base_cmd} -d sn suspend {node_id}"
        output, _ = self.exec_command(node=node, command=cmd)
        return output.strip().split()
    
    def shutdown_node(self, node, node_id, force=False):
        """Shutdown Node."""
        force_cmd = " --force" if force else ""
        cmd = f"{self.base_cmd} -d sn shutdown {node_id}{force_cmd}"
        output, _ = self.exec_command(node=node, command=cmd)
        return output.strip().split()
    
    def restart_node(self, node, node_id, force=False):
        """Shutdown Node."""
        force_cmd = " --force" if force else ""
        cmd = f"{self.base_cmd} -d sn restart {node_id}{force_cmd}"
        output, _ = self.exec_command(node=node, command=cmd)
        self.logger.info(f"Output: {output}")
        return output.strip().split()

    def get_lvol_id(self, node, lvol_name):
        """Get logical volume IDs on the node."""
        cmd = "%s lvol list | grep -i '%s ' | awk '{{print $2}}'" % (self.base_cmd, lvol_name)
        output, error = self.exec_command(node=node, command=cmd)
        return output.strip().split()
    
    def get_snapshot_id(self, node, snapshot_name):
        start = time.time()
        deadline = start + 600  # 10 minutes
        wait_interval = 10       # seconds between checks
        snapshot_id = ""

        while time.time() < deadline:
            cmd = "%s snapshot list | grep -i '%s ' | awk '{print $2}'" % (self.base_cmd, snapshot_name)
            output, error = self.exec_command(node=node, command=cmd)
            if output.strip():
                if hasattr(self, "logger"):
                    self.logger.info(f"Snapshot '{snapshot_name}' is visible with ID: {snapshot_id}")
                break
            time.sleep(wait_interval)

        if not output.strip():
            if hasattr(self, "logger"):
                self.logger.error(f"Timed out waiting for snapshot '{snapshot_name}' to appear within 10 minutes.")

        return output.strip()

    def get_snapshot_id_delete(self, node, snapshot_name):
        # snapshot_id = ""

        cmd = "%s snapshot list | grep -i '%s ' | awk '{print $2}'" % (self.base_cmd, snapshot_name)
        output, error = self.exec_command(node=node, command=cmd)
        if output.strip():
            if hasattr(self, "logger"):
                self.logger.info(f"Snapshot '{snapshot_name}' is visible: {output}")

        if not output.strip():
            if hasattr(self, "logger"):
                self.logger.error(f"No snapshot with give name'{snapshot_name}'")

        return output.strip()


    # A refusal from the CLI is conclusive: the object was not created, so
    # polling for it is pure waste. In
    # n_plus_k_failover_multi_client_ha_all_nodes-20260912-084155 `snapshot add`
    # answered "Cannot create snapshot: node LVStore restart in progress" on
    # both stdout and stderr, the caller ignored it, polled for ten minutes,
    # then issued `snapshot clone <empty> <name>` five times and failed the run
    # 24 minutes later with a message about the clone.
    # Deliberately narrow. These commands run with -d, so the output carries
    # unrelated debug lines that can contain "error" or "in progress"; matching
    # those would make a successful create look refused. Only phrases that mean
    # "the CLI did not perform the operation" belong here.
    CLI_REFUSAL_MARKERS = ("cannot create snapshot", "cannot create clone",
                           "cannot create lvol", "cannot delete snapshot",
                           "usage: sbctl", "usage: sbcli")

    # Of the refusals, these clear on their own: the cluster is mid-restart or
    # mid-migration and the same request will succeed once it settles. Worth
    # retrying. Anything else (a malformed command, a duplicate name) will fail
    # identically forever, so retrying only wastes the run's time.
    CLI_TRANSIENT_MARKERS = ("restart in progress", "is restarting",
                             "in_restart", "in_shutdown", "not ready",
                             "try again", "temporarily unavailable")

    @classmethod
    def _cli_refused(cls, output, error):
        """True when the CLI conclusively rejected the request."""
        blob = (str(output or "") + " " + str(error or "")).lower()
        return any(m in blob for m in cls.CLI_REFUSAL_MARKERS)

    @classmethod
    def _cli_refusal_is_transient(cls, output, error):
        """True when the refusal is one that clears on its own."""
        blob = (str(output or "") + " " + str(error or "")).lower()
        return any(m in blob for m in cls.CLI_TRANSIENT_MARKERS)

    def _run_with_transient_retry(self, node, cmd, what,
                                  retries=6, delay=20):
        """Run a create command, retrying only while the CLI refuses for a
        reason that clears on its own.

        Returns (output, error, refused). `refused` is True when the command was
        still being declined after the last attempt, which lets the caller skip
        the object instead of proceeding as though it exists. During a
        deliberate outage that is the correct outcome: the run should not fail
        because the cluster was legitimately busy, it should move on.
        """
        output = error = ""
        for attempt in range(1, retries + 1):
            output, error = self.exec_command(node=node, command=cmd)
            if not self._cli_refused(output, error):
                return output, error, False

            msg = (str(output or "") or str(error or "")).strip()[:180]
            if not self._cli_refusal_is_transient(output, error):
                if hasattr(self, "logger"):
                    self.logger.warning(
                        f"[{what}] refused permanently, not retrying: {msg}"
                    )
                return output, error, True

            if attempt == retries:
                if hasattr(self, "logger"):
                    self.logger.warning(
                        f"[{what}] still refused after {retries} attempts over "
                        f"~{retries * delay}s: {msg}"
                    )
                return output, error, True

            if hasattr(self, "logger"):
                self.logger.info(
                    f"[{what}] transient refusal ({attempt}/{retries}), "
                    f"retrying in {delay}s: {msg}"
                )
            time.sleep(delay)
        return output, error, True

    def add_snapshot(self, node, lvol_id, snapshot_name):
        cmd = f"{self.base_cmd} -d snapshot add {lvol_id} {snapshot_name}"
        output, error, refused = self._run_with_transient_retry(
            node, cmd, f"snapshot {snapshot_name}")

        # Still refused, e.g. the LVStore restart outlasted our retries. Do not
        # spend ten more minutes polling for something that was never created;
        # hand the message back so the caller can skip it.
        if refused:
            return output, error

        snapshot_id = self.get_snapshot_id(node=node, snapshot_name=snapshot_name)

        if not snapshot_id:
            if hasattr(self, "logger"):
                self.logger.error(f"Timed out waiting for snapshot '{snapshot_name}' to appear within 10 minutes.")

        return output, error

    def add_clone(self, node, snapshot_id, clone_name):
        # Without this, an empty id produces `snapshot clone  <name>`, which the
        # CLI answers with its usage text. That is what the caller then retried
        # five times in 20260912-084155.
        if not (snapshot_id or "").strip():
            raise ValueError(
                f"[clone] refusing to clone '{clone_name}' with an empty "
                f"snapshot id; the snapshot was never created"
            )
        cmd = f"{self.base_cmd} -d snapshot clone {snapshot_id} {clone_name}"
        output, error, _refused = self._run_with_transient_retry(
            node, cmd, f"clone {clone_name}")
        return output, error

    def delete_snapshot(self, node, snapshot_id, timeout=600, interval=30, skip_error=False):
        """
        Deletes a snapshot and waits until it is removed from the snapshot list.

        :param node: Node to execute command on
        :param snapshot_id: UUID of the snapshot
        :param timeout: Total time in seconds to wait for deletion (default 600s)
        :param interval: Time between each check (default 5s)
        :return: True if the snapshot is confirmed gone, False if it is still
                 present after *timeout* (only reachable with skip_error=True;
                 otherwise this raises). Callers deciding whether to defer a
                 retry must branch on this rather than assume failure.
        """
        # Pre-check if snapshot exists
        check_cmd = f"{self.base_cmd} snapshot list | grep -i '{snapshot_id}'"
        output, error = self.exec_command(node=node, command=check_cmd)
        if not output.strip():
            self.logger.warning(f"[Pre-check] Snapshot {snapshot_id} not found.")
            return True

        self.logger.info(f"[Delete] Deleting snapshot {snapshot_id}")
        del_cmd = f"{self.base_cmd} -d snapshot delete {snapshot_id} --force"
        output, error = self.exec_command(node=node, command=del_cmd)
        self.logger.info(f"[Delete] Command output: {output}")

        # Polling for deletion confirmation
        start_time = time.time()
        while time.time() - start_time < timeout:
            poll_cmd = f"{self.base_cmd} snapshot list | grep -i '{snapshot_id}'"
            poll_output, poll_error = self.exec_command(node=node, command=poll_cmd)

            if not poll_output.strip():
                self.logger.info(f"[Check] Snapshot {snapshot_id} successfully deleted.")
                return True

            self.logger.debug(f"[Check] Snapshot still exists. Retrying in {interval} seconds...")
            time.sleep(interval)
        
        if not skip_error:
            self.logger.error(f"[Failure] Snapshot {snapshot_id} was not deleted within {timeout} seconds.")
            raise Exception(f"Snapshot {snapshot_id} deletion failed after {timeout} seconds.")
        self.logger.error(f"[DEFERRED] Snapshot {snapshot_id} was not deleted within {timeout} seconds.")
        return False

    def delete_all_snapshots(self, node):
        patterns = ["snap", "ss", "snapshot"]
        for pattern in patterns:
            cmd = "%s snapshot list | grep -i %s | awk '{print $2}'" % (self.base_cmd, pattern)
            output, error = self.exec_command(node=node, command=cmd)

            list_snapshot = output.strip().split()
            for snapshot_id in list_snapshot:
                if "uuid" not in snapshot_id.lower():
                    self.delete_snapshot(node=node, snapshot_id=snapshot_id)

    def find_files(self, node, directory):
        command = f"sudo find {directory} -maxdepth 1 -type f"
        stdout, _ = self.exec_command(node, command)
        return stdout.splitlines()

    def generate_checksums(self, node, files):
        checksums = {}
        for file in files:
            command = f"md5sum {file}"
            stdout, _ = self.exec_command(node, command)
            parts = stdout.split()
            if len(parts) >= 2:
                checksums[file] = parts[0]
            elif len(parts) == 1:
                checksums[file] = parts[0]
            else:
                # Retry once — SSH under heavy concurrent load can return
                # empty output.
                self.logger.warning(
                    f"md5sum returned empty output for {file} on {node}, "
                    f"retrying …")
                time.sleep(1)
                stdout, _ = self.exec_command(node, command)
                parts = stdout.split()
                if len(parts) >= 2:
                    checksums[file] = parts[0]
                else:
                    raise RuntimeError(
                        f"md5sum failed for {file} on {node}: "
                        f"stdout={stdout!r}")
        return checksums

    def verify_checksums(self, node, files, checksums, clone_base=False, message=None, by_name=False):
        """Verify md5 checksums for a list of files.

        by_name=True: compare by filename only, ignoring directory path.
        Use this for backup-restore verification where the restored lvol is
        mounted at a different path than the original.
        """
        if not files:
            raise ValueError(
                message or "No files found in mount — restore may have failed or filesystem was formatted")
        if by_name:
            name_checksums = {os.path.basename(k): v for k, v in checksums.items()}
            if len(files) != len(name_checksums):
                raise ValueError(
                    message or
                    f"File count mismatch: restored has {len(files)}, expected {len(name_checksums)}")
        for file in files:
            command = f"md5sum {file}"
            stdout, _ = self.exec_command(node, command)
            checksum, _ = stdout.split()
            if clone_base:
                file_name = file.split("/")[-1]
                base_dir_name = file.split("/")[1].split("_")
                base_file_complete = base_dir_name[0] + "_" + base_dir_name[1] + "/" + file_name
                self.logger.info(f"Checksum for file {file}: Actual: {checksum}, Expected: {checksums[base_file_complete]}")
                if checksum != checksums[base_file_complete]:
                    raise ValueError(message or f"Checksum mismatch for file {file}")
                else:
                    self.logger.info(f"Checksum match for file: {file}")
            elif by_name:
                fname = os.path.basename(file)
                if fname not in name_checksums:
                    raise ValueError(message or f"No matching checksum for filename {fname}")
                expected = name_checksums[fname]
                self.logger.info(f"Checksum for file {file}: Actual: {checksum}, Expected: {expected}")
                if checksum != expected:
                    raise ValueError(message or f"Checksum mismatch for file {file}")
                else:
                    self.logger.info(f"Checksum match for file: {file}")
            else:
                self.logger.info(f"Checksum for file {file}: Actual: {checksum}, Expected: {checksums[file]}")
                if checksum != checksums[file]:
                    raise ValueError(message or f"Checksum mismatch for file {file}")
                else:
                    self.logger.info(f"Checksum match for file: {file}")

    def get_mount_free_gb(self, node, path):
        """Return free space in GB for the filesystem containing *path*."""
        # df --output=avail gives available 1K-blocks; convert to GB
        # Use max_retries=3 to handle transient SSH failures when many
        # parallel FIO launches all run df at the same time.
        out, _ = self.exec_command(
            node, f"df --output=avail -B1G '{path}' | tail -1",
            max_retries=3)
        try:
            return int(out.strip())
        except (ValueError, TypeError):
            return None

    @staticmethod
    def _parse_size_to_gb(size_str):
        """Convert a FIO size string (e.g. ``"5G"``, ``"500M"``) to float GB."""
        s = str(size_str).strip().upper()
        if s.endswith("G"):
            return float(s[:-1])
        if s.endswith("M"):
            return float(s[:-1]) / 1024
        if s.endswith("T"):
            return float(s[:-1]) * 1024
        return float(s) / (1024 ** 3)  # assume bytes

    def check_fio_space(self, node, mount_point, fio_size_str, numjobs):
        """Check free space and return an adjusted FIO size if needed.

        If the mount has enough room for ``fio_size_str * numjobs``, the
        original size string is returned unchanged.  Otherwise the size is
        reduced so that ``new_size * numjobs`` fits within 80 % of the
        available space (leaving headroom for FS metadata).

        Raises ``RuntimeError`` if *mount_point* is not an active mount —
        this prevents FIO from writing to the root filesystem when the
        NVMe block device has disappeared during a failover.

        Returns:
            The (possibly reduced) FIO ``--size`` value as a string, e.g.
            ``"5G"`` or ``"2G"``.
        """
        # Guard: ensure the path is a real mount, not a bare directory on
        # the root FS.  Without this check, ``df`` returns root-FS stats
        # and FIO fills the root partition instead of the NVMe volume.
        if not self.is_mountpoint(node, mount_point):
            raise RuntimeError(
                f"[space_check] {node}:{mount_point} is NOT a mount point — "
                f"block device may have disappeared; refusing to start FIO"
            )

        size_gb = self._parse_size_to_gb(fio_size_str)
        needed_gb = size_gb * numjobs

        avail_gb = self.get_mount_free_gb(node, mount_point)
        if avail_gb is None:
            # df failed — cap FIO size at 70% of the requested size to
            # avoid filling thin-provisioned lvols to 100%.  This is a
            # conservative fallback; the normal path uses actual df data.
            safe_gb = max(1, int(size_gb * 0.70))
            safe_str = f"{safe_gb}G"
            self.logger.warning(
                f"[space_check] Could not determine free space on "
                f"{node}:{mount_point} — capping size "
                f"{fio_size_str} -> {safe_str} (70% safety cap)")
            return safe_str

        self.logger.info(
            f"[space_check] {node}:{mount_point} — "
            f"available={avail_gb}G, needed={needed_gb:.1f}G "
            f"(size={fio_size_str} x {numjobs} jobs)")

        if avail_gb >= needed_gb:
            return fio_size_str

        # Reduce: use 80% of available space divided across jobs (min 1G)
        usable_gb = avail_gb * 0.80
        new_size_gb = max(1, int(usable_gb / max(1, numjobs)))
        new_size_str = f"{new_size_gb}G"
        self.logger.warning(
            f"[space_check] Adjusting FIO size: {fio_size_str} -> "
            f"{new_size_str} on {node}:{mount_point} "
            f"(available={avail_gb}G, jobs={numjobs})")
        return new_size_str

    def delete_files(self, node, files):
        for file in files:
            command = f"sudo rm -f {file}"
            self.exec_command(node, command)

    def make_directory(self, node, dir_name):
        cmd = f"sudo mkdir -p {dir_name}"
        self.exec_command(node, cmd)

    def restart_device_with_errors(self, node, device_id):
        # Induce errors on the device
        command = f"{self.base_cmd} sn device test-mode {device_id} --error rw"
        self.exec_command(node, command)

    def restart_jm_device(self, node, jm_device_id):
        command = f"{self.base_cmd} sn restart-jm-device {jm_device_id}"
        self.exec_command(node, command)

    def remove_jm_device(self, node, jm_device_id):
        command = f"{self.base_cmd} sn remove-jm-device {jm_device_id}"
        self.exec_command(node, command)
        
    def restart_device(self, node, device_id):
        command = f"{self.base_cmd} sn restart-device {device_id}"
        self.exec_command(node, command)

    def get_lvol_vs_device(self, node, lvol_id=None, nqn=None, ns_id=None):
        """Map lvol UUIDs to NVMe device paths.

        For parent/standalone lvols the UUID is extracted from the subsystem
        NQN and matched to the first namespace (NSID 1).

        For namespaced child lvols the caller must supply ``nqn`` (the
        subsystem NQN, which contains the *parent* UUID) and ``ns_id``
        (the child's namespace ID within that subsystem).  The method
        then locates the namespace whose NSID matches under the correct
        subsystem.
        """
        command = "sudo nvme list --output-format=json"
        output, _ = self.exec_command(
            node=node, command=command, supress_logs=True
        )
        data = json.loads(output)
        nvme_dict = {}

        total_subsystems = 0
        total_namespaces = 0

        for device in data.get('Devices', []):
            # Handle flat structure (2nd machine)
            if "ModelNumber" in device and "DevicePath" in device:
                model_number = device.get("ModelNumber")
                if model_number and lvol_id and lvol_id in model_number:
                    nvme_dict[lvol_id] = device["DevicePath"]

            # Handle structured Subsystems (1st machine)
            for subsystem in device.get('Subsystems', []):
                subsystem_nqn = subsystem.get('SubsystemNQN', '')
                if ':lvol:' not in subsystem_nqn:
                    continue

                total_subsystems += 1
                parent_uuid = subsystem_nqn.split(':lvol:')[-1]
                ns_list = subsystem.get('Namespaces', [])
                total_namespaces += len(ns_list)

                # ── Namespaced child lookup ──
                # When searching for a specific child lvol, match the
                # subsystem by NQN and then find the namespace by NSID.
                if lvol_id and nqn and ns_id is not None:
                    if subsystem_nqn == nqn:
                        for ns in ns_list:
                            if ns.get('NSID') == ns_id:
                                namespace = ns.get('NameSpace')
                                if namespace:
                                    nvme_dict[lvol_id] = f"/dev/{namespace}"
                                break

                # ── Parent / standalone lookup (NSID 1) ──
                if ns_list:
                    ns = ns_list[0]
                    namespace = ns.get('NameSpace')
                    if namespace:
                        nvme_dict[parent_uuid] = f"/dev/{namespace}"

        # Concise summary instead of dumping the full JSON
        if lvol_id:
            found = nvme_dict.get(lvol_id)
            if found:
                self.logger.info(
                    f"[device_lookup] lvol {lvol_id} -> {found} "
                    f"(subsystems={total_subsystems}, "
                    f"namespaces={total_namespaces})"
                )
            else:
                self.logger.warning(
                    f"[device_lookup] lvol {lvol_id} NOT FOUND "
                    f"(subsystems={total_subsystems}, "
                    f"namespaces={total_namespaces}, "
                    f"nqn={'yes' if nqn else 'no'}, "
                    f"ns_id={ns_id})"
                )
            return found

        self.logger.info(
            f"[device_lookup] mapped {len(nvme_dict)} lvols "
            f"(subsystems={total_subsystems}, "
            f"namespaces={total_namespaces})"
        )
        return nvme_dict

    # def get_already_mounted_points(self, node, mount_point):
    #     command = f"sudo df -h | grep ${mount_point}"
    #     output, _ = self.exec_command(node=node, command=command)
    #     lines = output.splitlines()
    #     filesystem = []
    #     for line in lines[1:]:
    #         columns = line.split()
    #         if len(columns) > 1:
    #             filesystem.append(columns[0])
    #     return filesystem

    def deploy_storage_node(self, node, max_lvol, max_prov_gb, ifname="eth0", branch='main', nodes_per_socket=1):
        """
        Runs 'sn configure' and 'sn deploy' on the node with provided configuration.

        Args:
            node (str): IP of the node.
            max_lvol (int): Maximum number of lvols.
            max_prov_gb (int): Maximum provision size in GB.
            ifname (str): Mgmt Interface (Default: eth0)
            nodes_per_socket (int): Number of nodes per socket (Default: 1). Set to 2 for dual-node-per-host.
        """
        cmd = f"pip install --force-reinstall git+https://github.com/simplyblock-io/sbcli.git@{branch}"
        self.exec_command(node=node, command=cmd)

        time.sleep(10)

        configure_cmd = f"{self.base_cmd} -d sn configure --nodes-per-socket {nodes_per_socket}"
        deploy_cmd = f"{self.base_cmd} sn deploy --ifname {ifname}"
        
        self.logger.info(f"Deploying storage node: {node}")
        self.exec_command(node=node, command=configure_cmd)
        self.exec_command(node=node, command=deploy_cmd)


    def add_storage_node(self, node, cluster_id, node_ip, ifname="eth0", partitions=0,
                         data_nic="eth1", disable_ha_jm=False, enable_test_device=False, 
                         spdk_debug=False, spdk_image=None, namespace=None):
        """Add new storage node

        Args:
            node (str): Mgmt Node ip to run this command on
            cluster_id (str): Cluster id
            node_ip (str): IP of storage node
            ifname (str, optional): Mgmt Interface. Defaults to "eth0".
            partitions (int, optional): Journal Partition. Defaults to 0.
            data_nic (str, optional): Ifname for data. Defaults to "eth1".
            disable_ha_jm (bool, optional): Disable HA feature. Defaults to False.
            enable_test_device (bool, optional): Enable test device. Defaults to False.
            spdk_debug (bool, optional): Enable debug logging. Defaults to False.
            spdk_image (_type_, optional): SPDK image to use while add node. Defaults to None.
        """

        
        cmd = (f"{self.base_cmd} --dev -d storage-node add-node --expansion "
               f"--journal-partition {partitions} ")
        
        if disable_ha_jm:
            cmd = f"{cmd} --disable-ha-jm"
        if enable_test_device:
            cmd = f"{cmd} --enable-test-device"
        if spdk_image:
            cmd = f"{cmd} --spdk-image {spdk_image}"
        if spdk_debug:
            cmd = f"{cmd} --spdk-debug"
        if namespace:
            cmd = f"{cmd} --namespace {namespace}"

        add_node_cmd = f"{cmd} {cluster_id} {node_ip}:5000 {ifname}"

        if data_nic:
            add_node_cmd = f"{add_node_cmd} --data-nics {data_nic}"
            
        self.exec_command(node=node, command=add_node_cmd)

    #: 512K dd blocks per unit of `file_size`, by suffix.
    _DD_BLOCKS_PER_UNIT: ClassVar = {"K": 1 / 512.0, "M": 2, "G": 2048}

    def create_random_files(self, node, mount_path, file_size, file_prefix="random_file", file_count=1):
        """Write `file_count` files of `file_size` random bytes into mount_path.

        `file_size` is a string with a K/M/G suffix and means what it says.
        It used to be read as `int(file_size[:-1]) * 2048` 512K blocks -- the
        suffix was sliced off and ignored, so every size was in GiB and
        "32M" asked for 32 GiB. Three of those onto a 2G volume is what a
        migration seed was doing.

        Raises on failure. It used to log "Aborting." and return normally,
        so a volume with nothing on it went on to be checksummed, compared
        against an empty set, and reported as verified.
        """
        n = float(file_size[:-1])
        unit = file_size[-1].upper()
        if unit not in self._DD_BLOCKS_PER_UNIT:
            raise ValueError(
                f"create_random_files: file_size {file_size!r} needs a K, M "
                f"or G suffix; a bare number has no meaning here.")
        count = max(1, round(n * self._DD_BLOCKS_PER_UNIT[unit]))
        for i in range(1, file_count + 1):
            file_path = f"{mount_path}/{file_prefix}_{i}"
            command = f"sudo dd if=/dev/urandom of={file_path} bs=512K count={count} status=none"
            retries = 3
            last = None
            for attempt in range(retries):
                try:
                    self.logger.info(f"Executing cmd: {command} (Attempt {attempt + 1}/{retries})")
                    output, error = self.exec_command(node, command, timeout=10000)
                    if error:
                        raise Exception(error)
                    break
                except Exception as e:
                    last = e
                    self.logger.error(f"Error during `dd` command: {e}. Retrying...")
            else:
                raise RuntimeError(
                    f"could not write {file_path} on {node} after {retries} "
                    f"attempts: {last}. Nothing was seeded, so every later "
                    f"checksum comparison would run over an empty set.")

    def get_active_interfaces(self, node_ip):
        """
        Get the list of active physical network interfaces on the node.

        Uses 'ip link show' (kernel-level) instead of nmcli for reliability.

        Args:
            node_ip (str): IP of the target node.
        Returns:
            list: List of active physical network interfaces.
        """
        try:
            cmd = (
                "ip -o link show up | awk -F': ' '{print $2}' | grep -Ev '^(docker|lo|veth|br-)'"
            )
            output, error = self.exec_command(node_ip, cmd)
            if error:
                self.logger.error(f"Error fetching active interfaces on {node_ip}: {error}")
                return []
            interfaces = [iface.strip() for iface in output.strip().split("\n") if iface.strip()]
            self.logger.info(f"Filtered active interfaces on {node_ip}: {interfaces}")
            return interfaces
        except Exception as e:
            self.logger.error(f"Failed to fetch active interfaces on {node_ip}: {e}")
            return []

    def get_interface_by_ip(self, node_ip, target_ip):
        """
        Resolve the Linux interface name that holds a given IP address.

        The simplyblock API returns data_nics with if_name values that may not
        match actual Linux interface names (e.g. 'ensp' vs 'eth1').  This method
        uses the reliable ip4_address and resolves the real interface via SSH.

        Args:
            node_ip (str): Management IP to SSH into.
            target_ip (str): The IP address to look up (from data_nics[*]["ip4_address"]).
        Returns:
            str or None: The Linux interface name, or None on failure.
        """
        try:
            cmd = f"ip -o addr show | grep '{target_ip}/' | awk '{{print $2}}'"
            output, error = self.exec_command(node_ip, cmd)
            if error or not output.strip():
                self.logger.error(
                    f"Could not resolve interface for IP {target_ip} on {node_ip}: {error}"
                )
                return None
            iface = output.strip().split("\n")[0]
            self.logger.info(f"Resolved IP {target_ip} -> interface {iface} on {node_ip}")
            return iface
        except Exception as e:
            self.logger.error(f"Failed to resolve interface for IP {target_ip} on {node_ip}: {e}")
            return None

    # def disconnect_all_active_interfaces(self, node_ip, interfaces, reconnect_time=300):
    #     """
    #     Disconnect all active network interfaces on a node in a single SSH call.

    #     Args:
    #         node_ip (str): IP of the target node.
    #         interfaces (list): List of active network interfaces to disconnect.
    #     """
    #     if not interfaces:
    #         self.logger.warning(f"No active interfaces to disconnect on node {node_ip}.")
    #         return

    #     # Combine disconnect commands for all interfaces
    #     disconnect_cmds = " && ".join([f"sudo nmcli connection down {iface}" for iface in interfaces])
    #     reconnect_cmds = " && ".join([f"sudo nmcli connection up {iface}" for iface in interfaces])

    #     cmd = (
    #         f'nohup sh -c "{disconnect_cmds} && sleep {reconnect_time} && {reconnect_cmds}" &'
    #     )
    #     self.logger.info(f"Executing combined disconnect command on node {node_ip}: {cmd}")
    #     try:
    #         self.exec_command(node_ip, cmd)
    #     except Exception as e:
    #         self.logger.error(f"Failed to execute combined disconnect command on {node_ip}: {e}")

    def _ping_once(self, ip: str, count: int = 1, wait: int = 1) -> bool:
        try:
            # Use system ping; True means "ping success"
            res = subprocess.run(["ping", "-c", str(count), "-W", str(wait), ip],
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            return res.returncode == 0
        except Exception:
            return False

    def disconnect_all_active_interfaces(
        self,
        node_ip: str,
        interfaces: list[str],
        duration_secs: int = 300,
        max_tries: int = 3,
    ):
        """
        Bring all given interfaces DOWN via ‘ip link set’, verify outage by ping,
        keep for duration, then bring them UP.

        Uses kernel-level ‘ip link set’ instead of nmcli for deterministic
        behavior — no NetworkManager state machine, no D-Bus timeouts, and
        ‘ip link set up’ always restores the link without re-negotiation.
        """
        if not interfaces:
            self.logger.info(f"No active interfaces provided for {node_ip}; skipping NIC down.")
            return

        down_cmd = " && ".join([f"ip link set {i} down" for i in interfaces])
        up_cmd   = " && ".join([f"ip link set {i} up" for i in interfaces])
        cmd = f'nohup sh -c "{down_cmd} && sleep {duration_secs} && {up_cmd}" &'

        try:
            self.logger.info(f"Executing ip link disconnect on node {node_ip}: {cmd}")
            out, err = self.exec_command(node=node_ip, command=cmd, max_retries=1, timeout=20)
            if err:
                raise Exception(err)
        except Exception as e:
            self.logger.info(f"Command: {cmd}, error: {e}! Checking pings!!")

        # Verify outage begins (best-effort). If ping still works, attempt to issue ‘down’ again.
        time.sleep(5)
        tries = 0
        if duration_secs < 100:
            attempts = 2
        else:
            attempts = 5
        down_only_cmd = f'nohup sh -c "{down_cmd}" &'
        while self._ping_once(node_ip) and attempts > 0:
            tries += 1
            if tries >= max_tries:
                self.logger.warning(f"Ping to {node_ip} still responding after NIC down attempts; continuing anyway.")
                break
            self.logger.info(f"Ping to {node_ip} still alive; retrying NIC down...")
            self.exec_command(node=node_ip, command=down_only_cmd, max_retries=2)
            time.sleep(3)
            attempts -= 1

    def check_tmux_installed(self, node_ip):
        """Check tmux installation
        """
        if self.ensure_tool(node_ip, "tmux"):
            return
        # ensure_tool already probed, installed and re-probed, with the whole
        # thing bounded. Reaching here means tmux is genuinely unavailable on
        # this node; it has logged why.
        self.logger.warning(
            f"tmux is not available on {node_ip}; anything that needs a "
            f"detached session on this node will be skipped.")

    def start_docker_logging(self, node_ip, containers, log_dir, test_name):
        """
        Start continuous Docker logs collection for all containers on a node.

        Args:
            ssh_obj (object): SSH utility object.
            node_ip (str): IP of the target node.
            containers (list): List of container names to log.
            log_dir (str): Directory to save log files.
            test_name (str): Name of the test for log identification.
        """
        try:
            # Ensure the log directory exists
            command_mkdir = f"sudo mkdir -p {log_dir} && sudo chmod 777 {log_dir}"
            self.exec_command(node_ip, command_mkdir)  # Do not wait for a response

            for container in containers:
                # Construct the log file path
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                log_file = f"{log_dir}/{container}_{test_name}_{node_ip}_{timestamp}_before_outage.txt"

                # Run the Docker log collection command with `setsid` to ensure persistence
                # command_logs = (
                #     f"sudo nohup setsid docker logs --follow {container} > {log_file} 2>&1 &"
                # )
                random_suffix = generate_random_string()
                tmux_session_name = f"{container}_logs_{random_suffix}"
                command_logs = (
                    f"sudo tmux new-session -d -s {tmux_session_name} "
                    f"\"docker logs --follow {container} > {log_file} 2>&1\""
                )
                self.exec_command(node_ip, command_logs)  # Start the process without waiting

                # Verify if the process is running (optional but helpful for debugging)
                # verify_command = f"ps aux | grep 'docker logs --follow {container}'"
                # output, _ = self.exec_command(node_ip, verify_command)
                # if output:
                #     output = output.strip()

                # if not output:
                #     raise RuntimeError("Docker logging process failed to start.")
                
                print(f"Docker logging started successfully for container '{container}'.")

        except Exception as e:
            raise RuntimeError(f"Failed to start Docker logging: {e}")

    def collect_final_docker_logs_simple(self, nodes, log_dir):
        """
        End-of-run: collect final docker logs from all containers on each node.
        - Auto-discovers containers via `docker ps -a`.
        - Writes logs to: <log_dir>/<node_ip>/containers-final-<ts>/
        - Captures: docker ps -a, docker logs, docker inspect (per container).
        - Nodes are collected in parallel (one thread per node) for speed.
        """
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")

        def _safe(name: str) -> str:
            # Keep it filesystem friendly
            return re.sub(r"[^A-Za-z0-9._-]+", "_", name).strip("_") or "unnamed"

        def _collect_node(node):
            """Collect all docker logs for a single node."""
            try:
                base_dir = os.path.join(log_dir, f"{node}", f"containers-final-{ts}")
                # Ensure base dir exists on the remote
                self.exec_command(node, f"bash -lc \"mkdir -p '{base_dir}' && chmod -R 777 '{base_dir}'\"")

                # Always save a full container listing for later forensics
                self.exec_command(
                    node,
                    f"bash -lc \"sudo docker ps -a > '{base_dir}/docker_ps_a_{_safe(node)}_{ts}.txt' 2>&1 || true\""
                )

                # Discover container names (include exited)
                out, _ = self.exec_command(node, "bash -lc \"sudo docker ps -a --format '{{.Names}}' 2>/dev/null || true\"")
                containers = [c.strip() for c in (out or "").splitlines() if c.strip()]

                if not containers:
                    self.exec_command(
                        node,
                        f"bash -lc \"echo 'No containers found' > '{base_dir}/_NO_CONTAINERS_{_safe(node)}_{ts}.txt'\""
                    )
                    return

                for c in containers:
                    sc = _safe(c)
                    cont_dir = f"{base_dir}/{sc}"
                    self.exec_command(node, f"bash -lc \"mkdir -p '{cont_dir}'\"")

                    # docker logs (timestamps; non-follow). Use a tmp file then mv for atomicity.
                    self.exec_command(
                        node,
                        "bash -lc "
                        f"\"sudo docker logs --timestamps {c} > '{cont_dir}/docker_logs_{sc}_{ts}.log.tmp' 2>&1 || true; "
                        f"mv -f '{cont_dir}/docker_logs_{sc}_{ts}.log.tmp' '{cont_dir}/docker_logs_{sc}_{ts}.log' || true\""
                    )

                    # Extract delay-qpair entries from SPDK container logs for quick analysis
                    if re.match(r'^spdk_\d+$', c):
                        self.exec_command(
                            node,
                            "bash -lc "
                            f"\"grep -E 'nvmf_tcp_dump_delay_req_status|delay-qpair' "
                            f"'{cont_dir}/docker_logs_{sc}_{ts}.log' "
                            f"> '{cont_dir}/delay_qpair_{sc}_{ts}.log' 2>/dev/null; "
                            f"[ -s '{cont_dir}/delay_qpair_{sc}_{ts}.log' ] || "
                            f"rm -f '{cont_dir}/delay_qpair_{sc}_{ts}.log'\""
                        )

                    # docker inspect (JSON)
                    self.exec_command(
                        node,
                        "bash -lc "
                        f"\"sudo docker inspect {c} > '{cont_dir}/docker_inspect_{sc}_{ts}.json.tmp' 2>&1 || true; "
                        f"mv -f '{cont_dir}/docker_inspect_{sc}_{ts}.json.tmp' '{cont_dir}/docker_inspect_{sc}_{ts}.json' || true\""
                    )

                    # Optional extras that often help:
                    # docker top (may fail on exited containers, so '|| true')
                    self.exec_command(
                        node,
                        f"bash -lc \"sudo docker top {c} > '{cont_dir}/docker_top_{sc}_{ts}.txt' 2>&1 || true\""
                    )

                    # container fs usage (size); harmless if unsupported
                    self.exec_command(
                        node,
                        f"bash -lc \"sudo docker inspect --size {c} > '{cont_dir}/docker_inspect_size_{sc}_{ts}.json' 2>&1 || true\""
                    )

                # For convenience, also dump names list used
                self.exec_command(
                    node,
                    f"bash -lc \"printf '%s\\n' {' '.join([repr(x) for x in containers])} > '{base_dir}/_containers_list_{_safe(node)}_{ts}.txt'\""
                )
            except Exception as exc:
                self.logger.warning(f"[collect_final_docker_logs] Node {node} failed: {exc}")

        # Collect all nodes in parallel
        threads = []
        for node in nodes:
            t = threading.Thread(target=_collect_node, args=(node,), daemon=True)
            threads.append(t)
            t.start()

        for t in threads:
            t.join(timeout=300)  # 5 min max per node


    def restart_docker_logging(self, node_ip, containers, log_dir, test_name, timeout=60, max_retries=2):
        """
        Restart Docker logs collection after an outage.

        Args:
            node_ip (str): IP of the target node.
            containers (list): List of container names to log.
            log_dir (str): Directory to save log files.
            test_name (str): Name of the test for log identification.
            timeout (int): SSH command timeout in seconds (default 60).
            max_retries (int): Max SSH retries per command (default 2).
        """
        try:
            self.exec_command(node_ip, f"sudo mkdir -p {log_dir} && sudo chmod 777 {log_dir}",
                             timeout=timeout, max_retries=max_retries)
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            for container in containers:
                log_file = f"{log_dir}/{container}_{test_name}_{node_ip}_{timestamp}_after_outage.txt"
                random_suffix = generate_random_string()
                tmux_session_name = f"{container}_logs_{random_suffix}"
                command_logs = (
                    f"sudo tmux new-session -d -s {tmux_session_name} "
                    f"\"docker logs --follow --tail 0 {container} > {log_file} 2>&1\""
                )
                self.logger.info(f"Restarting Docker log collection for container '{container}' on {node_ip}. Command: {command_logs}")
                self.exec_command(node_ip, command_logs, timeout=timeout, max_retries=max_retries)

                print(f"Docker logging started successfully for container '{container}'.")
        except Exception as e:
            self.logger.error(f"Failed to restart Docker log collection on node {node_ip}: {e}")

    def stop_node_docker_logging(self, node_ip):
        """
        Kill all running 'docker logs --follow' processes on *node_ip*.

        Called before a network-isolating outage (interface_full / interface_partial)
        so that tmux sessions that write to NFS paths are cleanly stopped before the
        NFS mount becomes unreachable.
        """
        try:
            # Kill every tmux session whose command contains 'docker logs --follow'
            # so we don't leave stale writers against a now-unavailable NFS path.
            self.exec_command(
                node_ip,
                "sudo bash -c \"tmux list-sessions -F '#{session_name}' 2>/dev/null | "
                "xargs -I{} sh -c \\\"tmux send-keys -t {} q Enter 2>/dev/null; "
                "tmux kill-session -t {} 2>/dev/null\\\" || true\"",
                supress_logs=True,
            )
            # Belt-and-suspenders: also kill any background docker-logs processes
            self.exec_command(
                node_ip,
                "sudo pkill -f 'docker logs --follow' 2>/dev/null || true",
                supress_logs=True,
            )
            self.logger.info(f"[local-log] Stopped NFS-targeted docker logging on {node_ip}")
        except Exception as e:
            self.logger.warning(f"[local-log] stop_node_docker_logging error on {node_ip}: {e}")

    def start_local_docker_logging(self, node_ip, containers, local_log_dir, test_name):
        """
        Start docker log collection writing to a LOCAL directory on *node_ip*.

        Unlike start_docker_logging(), the target path is on the node's own
        filesystem (e.g. /tmp/…) so it keeps working even when the NFS mount
        becomes unreachable during a network-isolating outage.

        Args:
            node_ip (str):      IP of the storage node.
            containers (list):  Container names to log.
            local_log_dir (str): Local path on the node (e.g. /tmp/outage_logs/…).
            test_name (str):    Test name embedded in the log file name.
        """
        try:
            self.exec_command(
                node_ip,
                f"sudo mkdir -p {local_log_dir} && sudo chmod 777 {local_log_dir}",
            )
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            for container in containers:
                log_file = (
                    f"{local_log_dir}/{container}_{test_name}_{node_ip}_{timestamp}_local_outage.txt"
                )
                session = f"{container}_local_{generate_random_string()}"

                # Resolve the Docker JSON log file path once.  Docker reuses the same
                # path when a container restarts, so `tail -F` on that file survives
                # container crashes/restarts — unlike `docker logs --follow` which exits
                # the moment the container dies and captures ALL historical logs first.
                log_path_out, _ = self.exec_command(
                    node_ip,
                    "sudo docker inspect --format '{{.LogPath}}' " + container,
                    supress_logs=True,
                )
                docker_log_path = log_path_out.strip()

                if docker_log_path:
                    # tail -F  : follow by file name; retries when removed/recreated
                    # -n 0     : start from the current end (no historical replay)
                    #            → local file contains ONLY outage-window log lines
                    cmd = (
                        f"sudo tmux new-session -d -s {session} "
                        f"\"tail -F -n 0 '{docker_log_path}' > '{log_file}' 2>&1\""
                    )
                    self.logger.info(
                        f"[local-log] Local logging started for '{container}' on {node_ip} "
                        f"(tail -F {docker_log_path}) → {log_file}"
                    )
                else:
                    # Fallback: container not yet inspectable — use docker logs --follow
                    self.logger.warning(
                        f"[local-log] Could not resolve log path for '{container}' on "
                        f"{node_ip}; falling back to docker logs --follow"
                    )
                    cmd = (
                        f"sudo tmux new-session -d -s {session} "
                        f"\"docker logs --follow {container} > {log_file} 2>&1\""
                    )

                self.exec_command(node_ip, cmd)
        except Exception as e:
            self.logger.warning(
                f"[local-log] start_local_docker_logging error on {node_ip}: {e}"
            )

    def flush_local_logs_to_nfs(self, node_ip, local_log_dir, nfs_log_dir):
        """
        Copy logs accumulated in *local_log_dir* on *node_ip* to *nfs_log_dir*.

        Called once the node's network is restored (after a network-isolating outage)
        to preserve the log data that was written locally during the outage.

        Requires rsync to be available on the node; falls back to cp -r if not.

        Args:
            node_ip (str):       IP of the storage node.
            local_log_dir (str): Source directory on the node (e.g. /tmp/outage_logs/…).
            nfs_log_dir (str):   Destination path on NFS (e.g. /mnt/nfs_share/…/node_ip/).
        """
        try:
            # Ensure destination directory exists on NFS
            self.exec_command(
                node_ip,
                f"sudo mkdir -p {nfs_log_dir} && sudo chmod 777 {nfs_log_dir}",
            )
            # Try rsync first (preserves timestamps and is idempotent)
            out, err = self.exec_command(
                node_ip,
                "which rsync 2>/dev/null",
                supress_logs=True,
            )
            if out and "rsync" in out:
                copy_cmd = (
                    f"sudo rsync -av --ignore-errors {local_log_dir}/ {nfs_log_dir}/ 2>&1 || true"
                )
            else:
                copy_cmd = f"sudo cp -r {local_log_dir}/. {nfs_log_dir}/ 2>&1 || true"

            self.exec_command(node_ip, copy_cmd)
            self.logger.info(
                f"[local-log] Flushed local outage logs from {local_log_dir} → {nfs_log_dir} on {node_ip}"
            )
            # Clean up local temp dir after successful copy
            self.exec_command(
                node_ip,
                f"sudo rm -rf {local_log_dir} 2>/dev/null || true",
                supress_logs=True,
            )
        except Exception as e:
            self.logger.warning(
                f"[local-log] flush_local_logs_to_nfs error on {node_ip}: {e}"
            )

    def get_running_containers(self, node_ip):
        """
        Fetch running containers from all storage nodes.

        Returns:
            dict: A dictionary mapping storage node IPs to a list of running container names.
        """
        containers_by_node = []
        try:
            cmd = "sudo docker ps --format '{{.Names}}'"
            output, error = self.exec_command(node_ip, cmd)
            if error:
                self.logger.error(f"Error fetching containers on {node_ip}: {error}")

            containers = output.strip().split("\n")
            containers_by_node = [c for c in containers if c and "monitoring" not in c]  # Filter out empty names
        except Exception as e:
            self.logger.error(f"Error fetching running containers on {node_ip}: {e}")
        return containers_by_node
    
    #: Where the shared log store lives. Same values the suite mounts with at
    #: setup (cluster_test_base), repeated here because a reboot drops the
    #: mount and nothing else puts it back.
    NFS_SERVER = "10.10.10.140"
    NFS_EXPORT = "/srv/nfs_share"
    NFS_MOUNT = "/mnt/nfs_share"

    def _remount_nfs_after_reboot(self, node_ip):
        """Put /mnt/nfs_share back after a reboot has dropped it.

        The mount is made once at setup and there is no fstab entry, so every
        reboot leaves the node with /mnt/nfs_share as an ordinary empty
        directory. Nothing notices, because writing to it still succeeds --
        it just goes to the root filesystem instead of the share.

        Run 20261004-082535 shows what that costs. Fourteen mount calls, all
        inside the first twenty seconds, then ten reboots over the next seven
        hours and no remount after any of them. 192.168.10.201 accumulated
        20G of run artefacts under the unmounted path, reached 95% full, and
        then could not come back from the reboot the outage loop issued --
        taking the run down at 8h17m and the node out of the lab entirely.
        Its peers, rebooted less often across the lab's history, sat at 51-77%.

        Best effort by design: a node that just rebooted into a run is more
        useful than one we refuse to continue with because a log mount did
        not come back. The warning is the signal.
        """
        if os.environ.get("SKIP_NFS", "").strip() in ("1", "true"):
            return
        try:
            self.ensure_nfs_mounted(node_ip, self.NFS_SERVER, self.NFS_EXPORT,
                                    self.NFS_MOUNT)
        except Exception as exc:                      # noqa: BLE001
            self.logger.warning(
                "[nfs] could not remount %s on %s after its reboot: %s. "
                "Anything written there now lands on the root filesystem, "
                "which is how a node fills up and stops coming back.",
                self.NFS_MOUNT, node_ip, str(exc)[:160])

    def reboot_node(self, node_ip, wait_time=300):
        """
        Reboot a node using SSH and wait for it to come online.

        Args:
            node_ip (str): IP address of the node to reboot.
            wait_time (int): Maximum time (in seconds) to wait for the node to come online.
        """
        try:
            self.logger.info(f"Initiating reboot for node: {node_ip}")
            # `sudo reboot` never returns an exit status: the host is gone
            # before it can be sent. Use a short timeout and a single attempt
            # so we do not burn max_retries * timeout discovering that.
            reboot_command = "sudo reboot"
            self.exec_command(
                node=node_ip, command=reboot_command, timeout=15, max_retries=1
            )
            self.logger.info(f"Reboot command executed for node: {node_ip}")
            
            # Disconnect the current SSH connection
            if node_ip in self.ssh_connections:
                self.ssh_connections[node_ip].close()
                del self.ssh_connections[node_ip]
            
            time.sleep(10)
            
            # Wait for the node to come online
            self.logger.info(f"Waiting for node {node_ip} to come online...")
            start_time = time.time()
            while time.time() - start_time < wait_time:
                try:
                    # Attempt to reconnect
                    self.connect(address=node_ip,
                                 bastion_server_address=self.bastion_server)
                    self.logger.info(f"Node {node_ip} is back online.")
                    self._remount_nfs_after_reboot(node_ip)
                    return True
                except Exception as e:
                    self.logger.info(f"Node {node_ip} is not online yet: {e}")
                    time.sleep(10)  # Wait before retrying
            
            self.logger.error(f"Node {node_ip} failed to come online within {wait_time} seconds.")
            return False

        except Exception as e:
            self.logger.error(f"Error during node reboot for {node_ip}: {e}")
            return False
        
    def perform_nw_outage(self, node_ip, node_data_nic_ip=None, nodes_check_ports_on=None, block_ports=None, block_all_ss_ports=False):
        """
        Simulate a partial network outage by blocking multiple ports at once using multiport matching.
        Optionally, block all ports listed by `ss` command for the given management IP.

        Args:
            node_ip (str): IP address of the target node.
            mgmt_ip (list, optional): IP addresses used to filter the `ss` command output.
            block_ports (list): List of ports to block.
            block_all_ss_ports (bool): If True, block all ports from the `ss` command for mgmt_ip.

        Returns:
            list: List of all blocked ports (unique).
        """
        try:
            if block_ports is None:
                block_ports = []
            else:
                block_ports = [str(port) for port in block_ports]

            # If flag is set, fetch and add all ports from the `ss` command filtered by mgmt_ip
            if block_all_ss_ports:
                if (not node_data_nic_ip) and (not nodes_check_ports_on):
                    raise ValueError("node_data_nic_ip and nodes_check_ports_on must be provided when block_all_ss_ports is True.")
                for node in nodes_check_ports_on:
                    source_node_ips = list(node_data_nic_ip)
                    source_node_ips.append(node_ip)
                    for source_node in source_node_ips:
                        cmd = "sudo ss -tnp | grep %s | awk '{print $5}'" % source_node
                        self.logger.info(f"Executing {cmd} on node: {node}")
                        ss_output, _ = self.exec_command(node, cmd)
                        self.logger.info(f"Output: {ss_output}")
                        ip_with_ports = ss_output.split()
                        ports_to_block = [str(r.split(":")[1]) for r in ip_with_ports]
                        block_ports.extend(ports_to_block)

            # Remove duplicates
            block_ports = [str(port) for port in block_ports]
            block_ports = list(dict.fromkeys(block_ports))
            block_ports = sorted(block_ports)

            block_ports = [port.strip() for port in block_ports if port.strip()]
            
            if "22" in block_ports:
                block_ports.remove("22")

            if block_ports:
                # Construct a single iptables rule for both INPUT & OUTPUT chains
                ports_str = ",".join(block_ports)
                # block_command = (
                #     f"sudo iptables -A INPUT -p tcp -m multiport --sports {ports_str} --dports {ports_str} -j DROP && "
                #     f"sudo iptables -A OUTPUT -p tcp -m multiport --sports {ports_str} --dports {ports_str} -j DROP"
                # )

                block_command = f"""
                    sudo iptables -A INPUT -p tcp -m multiport --dports {ports_str} -j REJECT;
                    sudo iptables -A INPUT -p tcp -m multiport --sports {ports_str} -j REJECT;
                    sudo iptables -A OUTPUT -p tcp -m multiport --dports {ports_str} -j REJECT;
                    sudo iptables -A OUTPUT -p tcp -m multiport --sports {ports_str} -j REJECT;
                """

                # for port in block_ports:
                #     block_command = (f"sudo iptables -A INPUT -p tcp --sport {port} --dport {port} -j DROP && "
                #                      f"sudo iptables -A OUTPUT -p tcp --sport {port} --dport {port} -j DROP"
                #                      )
                
                self.exec_command(node_ip, block_command)
                self.logger.info(f"Blocked ports {ports_str} on {node_ip}.")

            time.sleep(5)
            self.logger.info("Network outage: IPTable Rules List:")
            self.exec_command(node_ip, "sudo iptables -L -v -n --line-numbers")

        except Exception as e:
            self.logger.error(f"Failed to block ports on {node_ip}: {e}")

        return block_ports


    def remove_nw_outage(self, node_ip, blocked_ports):
        """
        Remove partial network outage by unblocking multiple ports at once.

        Args:
            node_ip (str): IP address of the target node.
            blocked_ports (list): List of ports to unblock.

        Returns:
            None
        """
        try:
            if blocked_ports:
                blocked_ports = list(dict.fromkeys(blocked_ports))
                blocked_ports = sorted(blocked_ports)
                ports_str = ",".join(blocked_ports)
                unblock_command = f"""
                    sudo iptables -D OUTPUT -p tcp -m multiport --sports {ports_str} -j REJECT;
                    sudo iptables -D OUTPUT -p tcp -m multiport --dports {ports_str} -j REJECT;
                    sudo iptables -D INPUT -p tcp -m multiport --dports {ports_str} -j REJECT;
                    sudo iptables -D INPUT -p tcp -m multiport --sports {ports_str} -j REJECT;
                """

                # for port in blocked_ports:
                #     unblock_command = (f"sudo iptables -D OUTPUT -p tcp --sport {port} --dport {port} -j DROP && "
                #                        f"sudo iptables -D INPUT -p tcp --sport {port} --dport {port} -j DROP"
                #                        )
                self.exec_command(node_ip, unblock_command)
                self.logger.info(f"Unblocked ports {ports_str} on {node_ip}.")

            time.sleep(5)
            self.logger.info("Network outage: IPTable Rules List:")
            self.exec_command(node_ip, "sudo iptables -L -v -n --line-numbers")

        except Exception as e:
            self.logger.error(f"Failed to unblock ports on {node_ip}: {e}")


    def set_aio_max_nr(self, node_ip, value=1048576):
        """
        Set the aio-max-nr value on the target node.

        Args:
            node_ip (str): IP address of the target node.
            value (int, optional): The aio-max-nr value to set. Defaults to 1048576.
        """
        try:
            # Check the current aio-max-nr value
            check_cmd = "sudo cat /proc/sys/fs/aio-max-nr"
            current_value, _ = self.exec_command(node_ip, check_cmd)

            if current_value.strip() == str(value):
                self.logger.info(f"aio-max-nr is already set to {value} on {node_ip}. No changes needed.")
                return
            
            self.logger.info(f"Updating aio-max-nr to {value} on {node_ip}.")

            # Set the new aio-max-nr value
            update_cmd = f'echo "fs.aio-max-nr = {value}" | sudo tee /etc/sysctl.d/99-sysctl.conf'
            self.exec_command(node_ip, update_cmd)

            # Apply the new setting
            apply_cmd = "sudo sysctl -p /etc/sysctl.d/99-sysctl.conf"
            self.exec_command(node_ip, apply_cmd)

            self.logger.info(f"Successfully updated aio-max-nr to {value} on {node_ip}.")

        except Exception as e:
            self.logger.error(f"Failed to update aio-max-nr on {node_ip}: {e}")

    def _keep_lvstore_dump(self, node_ip, dump_file_path, logs_path):
        """Copy one lvstore dump into the run directory on *node_ip*.

        The dump is written asynchronously by the control plane, so it can be
        a second or two behind the log line that names it; hence the short
        retry. A missing file is a warning and not an exception: losing a dump
        must never fail an outage the dump was only meant to describe.
        """
        dest = f"{logs_path}/lvstore_dumps"
        base = os.path.basename(dump_file_path)
        for attempt in range(4):
            out, _ = self.exec_command(
                node_ip,
                f"test -s '{dump_file_path}' && echo PRESENT || echo ABSENT",
                timeout=60, max_retries=1)
            if "PRESENT" in (out or ""):
                break
            time.sleep(3)
        else:
            self.logger.warning(
                "[node_dump] lvstore dump %s never appeared on %s; nothing to "
                "keep. The walk ran and its output is lost.",
                dump_file_path, node_ip)
            return
        self.exec_command(
            node_ip,
            f"sudo mkdir -p '{dest}' && sudo chmod 777 '{dest}' && "
            f"sudo cp -f '{dump_file_path}' '{dest}/{base}'",
            timeout=120, max_retries=1)
        out, _ = self.exec_command(
            node_ip, f"test -s '{dest}/{base}' && echo KEPT || echo MISSING",
            timeout=60, max_retries=1)
        if "KEPT" in (out or ""):
            self.logger.info("[node_dump] kept lvstore dump %s/%s", dest, base)
        else:
            self.logger.warning(
                "[node_dump] could not copy %s into %s -- is the NFS share "
                "mounted on %s?", dump_file_path, dest, node_ip)

    def dump_lvstore(self, node_ip, storage_node_id, logs_path=None,
                     dump_host=None):
        """
        Runs 'sn dump-lvstore' for a storage node and keeps the dump file.

        Args:
            node_ip (str): the host to run sbctl on -- the management node.
            storage_node_id (str): The Storage Node ID to dump lvstore.
            logs_path (str): run directory on the shared NFS mount. When set,
                the dump file is copied into ``<logs_path>/lvstore_dumps/``.
            dump_host (str): the host the dump file lands on, i.e. the STORAGE
                node. Defaults to *node_ip* for callers that do not say, which
                is only right when the two are the same machine.
                When None the file is left where it was written, which is the
                old behaviour and loses it (see below).

        Returns:
            str: the dump file path on *node_ip*, or None if not found.

        The copy is the point. Without it this method ran the lvstore walk,
        logged the path and returned, and nothing ever fetched the file:
        ``find <run dir> -iname '*lvs*'`` came back empty for every docker run,
        while 36 dumps had completed in longfio_nochurn_rapid_outages_v2-
        20261130-073622 alone. The files sit in /etc/simplyblock, and bring-up
        removes /etc/simplyblock on every node before the next run -- so each
        run deleted the previous run's dumps. We were paying for the walk,
        including the SPDK app-thread hold that the COLLECT_DUMP_LVSTORE notes
        in cluster_test_base blame for a retired device, and keeping none of
        the output.

        ``dump_lvstore_k8s`` always did this: "3. kubectl cp the file from
        spdk-container -> logs_path/<pod_name>/lvstore_dumps/". This is the
        docker half of that contract. The two must stay in step.

        No scp: logs_path is on the NFS share the nodes mount themselves, so
        the copy runs on *node_ip*, exactly as fetch_distrib_logs does it.
        """
        self.logger.info(f"Executing '{self.base_cmd} --dev -d sn dump-lvstore' on {node_ip} for Storage Node ID: {storage_node_id}")
        try:
            command = f"{self.base_cmd} --dev -d sn dump-lvstore {storage_node_id} 2>&1 | grep 'LVS dump file will be here'"
            self.logger.info(f"Executing '{self.base_cmd} --dev -d sn dump-lvstore' on {node_ip} for Storage Node ID: {storage_node_id}")
            
            output, error = self.exec_command(node_ip, command)

            # stderr is NOT a failure signal here, and the `2>&1` above is
            # why the grep can see anything at all. `sbctl --dev -d` writes
            # its INFO logging to stderr, so the line naming the dump file
            # never reached stdout and the grep matched nothing -- and then
            # this check saw that same ordinary logging and returned None.
            #
            # Together they meant the path was NEVER parsed. Across runs
            # 46371930918 and 46581662580 the log carries "Error executing
            # ... dump-lvstore" 44 times and "LVS dump file located" zero
            # times, while the dumps themselves ran fine. Every lvstore dump
            # this harness has taken on docker was dropped here, before the
            # copy alongside it could ever run.
            #
            # The only meaningful failure left is "no path in the output",
            # which the branch below reports with what it actually saw.

            # Extract only the LVS dump file path
            dump_file_path = None
            for line in ((output or "") + "\n" + (error or "")).split("\n"):
                if "LVS dump file will be here" in line:
                    dump_file_path = line.strip()
                    break

            if dump_file_path:
                # The logged line is "...: INFO: LVS dump file will be here:
                # /etc/simplyblock/LVS_dump_<node>_<port>_<lvs>_<iso>.txt".
                # Keep only the path; the old return value was the whole line,
                # which no caller could use as a path.
                if "LVS dump file will be here:" in dump_file_path:
                    dump_file_path = dump_file_path.split(
                        "LVS dump file will be here:", 1)[1].strip()
                self.logger.info(f"LVS dump file located: {dump_file_path}")
                if logs_path:
                    # The storage node, NOT node_ip. sbctl runs on the
                    # management node, but the file is written by the storage
                    # node's SPDK into its own /etc/simplyblock (bind-mounted
                    # into the container, so it shows up on the host too).
                    # Copying from the management node found nothing every
                    # single time -- "never appeared" 8 of 8 in run
                    # 46601152479, while vm201 had the file all along:
                    #     vm210 (mgmt)    /etc/simplyblock/LVS_dump_*  -> 0
                    #     vm201 (storage) /etc/simplyblock/LVS_dump_*  -> 1
                    # The filename says which host it belongs to
                    # (LVS_dump_vm201_4420_LVS_1_<iso>.txt), so the mistake
                    # was visible in the path being copied.
                    self._keep_lvstore_dump(dump_host or node_ip,
                                            dump_file_path, logs_path)
                return dump_file_path
            else:
                self.logger.warning(
                    f"No LVS dump file found in the output from {node_ip}. "
                    f"stdout={(output or '')[:200]!r} stderr={(error or '')[:200]!r}")
                return None

        except Exception as e:
            self.logger.error(f"Failed to dump lvstore on {node_ip}: {e}")
            return None
        
    # def fetch_distrib_logs(self, storage_node_ip, storage_node_id, logs_path):
    #     """
    #     Fetch distrib names using bdev_get_bdevs RPC, generate and execute RPC JSON,
    #     and copy logs from SPDK container.

    #     Args:
    #         storage_node_ip (str): IP of the storage node
    #         storage_node_id (str): ID of the storage node
    #     """
    #     self.logger.info(f"Fetching distrib logs for Storage Node ID: {storage_node_id} on {storage_node_ip}")

    #     # Step 1: Find the SPDK container
    #     find_container_cmd = "sudo docker ps --format '{{.Names}}' | grep -E '^spdk_[0-9]+$'"
    #     container_name_output, _ = self.exec_command(storage_node_ip, find_container_cmd)
    #     container_name = container_name_output.strip()

    #     if not container_name:
    #         self.logger.warning(f"No SPDK container found on {storage_node_ip}")
    #         return

    #     # Step 2: Get bdev_get_bdevs output
    #     # bdev_cmd = f"sudo docker exec {container_name} bash -c 'python spdk/scripts/rpc.py bdev_get_bdevs'"
    #     # bdev_output, error = self.exec_command(storage_node_ip, bdev_cmd)

    #     # if error:
    #     #     self.logger.error(f"Error running bdev_get_bdevs: {error}")
    #     #     return

    #     # # Step 3: Save full output to local file
    #     # timestamp = datetime.now().strftime("%d-%m-%y-%H-%M-%S")
    #     # raw_output_path = f"{Path.home()}/bdev_output_{storage_node_ip}_{timestamp}.json"
    #     # with open(raw_output_path, "w") as f:
    #     #     f.write(bdev_output)
    #     # self.logger.info(f"Saved raw bdev_get_bdevs output to {raw_output_path}")

    #     timestamp = datetime.now().strftime("%d-%m-%y-%H-%M-%S")
    #     base_path = f"{logs_path}/{storage_node_ip}/distrib_bdev_logs/"

    #     cmd = f"sudo mkdir -p '{base_path}'"
    #     self.exec_command(storage_node_ip, cmd)

    #     remote_output_path = f"bdev_output_{storage_node_ip}_{timestamp}.json"

    #     # 1. Run to capture output into a variable (for parsing)
    #     bdev_cmd = f"sudo docker exec {container_name} bash -c 'python spdk/scripts/rpc.py -s /mnt/ramdisk/{container_name}/spdk.sock bdev_get_bdevs'"
    #     bdev_output, error = self.exec_command(storage_node_ip, bdev_cmd)

    #     if error:
    #         self.logger.error(f"Error running bdev_get_bdevs: {error}")
    #         return

    #     # 2. Run again to save output on host machine (audit trail)
    #     bdev_save_cmd = (
    #         f"sudo bash -c \"docker exec {container_name} python spdk/scripts/rpc.py -s /mnt/ramdisk/{container_name}/spdk.sock bdev_get_bdevs > {remote_output_path}\"")

    #     self.exec_command(storage_node_ip, bdev_save_cmd)
    #     self.logger.info(f"Saved bdev_get_bdevs output to {remote_output_path} on {storage_node_ip}")


    #     # Step 4: Extract unique distrib names
    #     try:
    #         bdevs = json.loads(bdev_output)
    #         distribs = list({bdev['name'] for bdev in bdevs if bdev['name'].startswith('distrib_')})
    #     except json.JSONDecodeError as e:
    #         self.logger.error(f"JSON parsing failed: {e}")
    #         return

    #     if not distribs:
    #         self.logger.warning("No distrib names found in bdev_get_bdevs output.")
    #         return

    #     self.logger.info(f"Distributions found: {distribs}")

    #     # Step 5: Process each distrib
    #     for distrib in distribs:
    #         self.logger.info(f"Processing distrib: {distrib}")
    #         rpc_json = {
    #             "subsystems": [
    #                 {
    #                     "subsystem": "distr",
    #                     "config": [
    #                         {
    #                             "method": "distr_debug_placement_map_dump",
    #                             "params": {"name": distrib}
    #                         }
    #                     ]
    #                 }
    #             ]
    #         }

    #         rpc_json_str = json.dumps(rpc_json)
    #         remote_json_path = "/tmp/stack.json"

    #         # Save JSON file remotely
    #         create_json_command = f"echo '{rpc_json_str}' | sudo tee {remote_json_path}"
    #         self.exec_command(storage_node_ip, create_json_command)

    #         # Copy into container
    #         copy_json_command = f"sudo docker cp {remote_json_path} {container_name}:{remote_json_path}"
    #         self.exec_command(storage_node_ip, copy_json_command)

    #         # Run RPC inside container
    #         rpc_command = f"sudo docker exec {container_name} bash -c 'python scripts/rpc_sock.py {remote_json_path} /mnt/ramdisk/{container_name}/spdk.sock'"
    #         self.exec_command(storage_node_ip, rpc_command)

    #         # Find and copy log
    #         find_log_command = f"sudo docker exec {container_name} ls /tmp/ | grep {distrib}"
    #         log_file_name, _ = self.exec_command(storage_node_ip, find_log_command)
    #         log_file_name = log_file_name.strip().replace("\r", "").replace("\n", "")

    #         if not log_file_name:
    #             self.logger.error(f"No log file found for distrib {distrib}.")
    #             continue

    #         log_file_path = f"/tmp/{log_file_name}"
    #         local_log_path = f"{base_path}/{log_file_name}_{storage_node_ip}_{timestamp}"
    #         copy_log_cmd = f"sudo docker cp {container_name}:{log_file_path} {local_log_path}"
    #         self.exec_command(storage_node_ip, copy_log_cmd)

    #         self.logger.info(f"Fetched log for {distrib}: {local_log_path}")

    #         # Clean up
    #         delete_log_cmd = f"sudo docker exec {container_name} rm -f {log_file_path}"
    #         self.exec_command(storage_node_ip, delete_log_cmd)

    #     self.logger.info("All distrib logs retrieved successfully.")
    def _get_latest_alceml_dir_and_files(self, storage_node_ip: str):
        """
        Returns:
        (latest_dir_path or "", [list of txt files full paths])
        """
        cmd_latest = "sudo ls -1dt /etc/simplyblock/alceml_placement_maps/*/ 2>/dev/null | head -n 1 || true"
        latest_dir_out, _ = self.exec_command(storage_node_ip, cmd_latest)
        latest_dir = (latest_dir_out or "").strip()

        if not latest_dir:
            return "", []

        cmd_files = f"sudo ls -1 {shlex.quote(latest_dir)}/*.txt 2>/dev/null || true"
        files_out, _ = self.exec_command(storage_node_ip, cmd_files)
        files = [x.strip() for x in (files_out or "").splitlines() if x.strip()]
        return latest_dir.rstrip("/"), files


    def _validate_dump_files(self, file_paths):
        """
        Validates using ONLY:
        dump = PlacementDump()
        dump.parse(path)
        ok = dump.check_columns_allocation_consistency()
        Returns True if all files valid else False.
        """
        all_ok = True
        for fp in file_paths:
            try:
                dump = PlacementDump()
                dump.parse(fp)
                ok = dump.check_columns_allocation_consistency()
                if not ok:
                    self.logger.error(f"[PLACEMENT_DUMP] INVALID: {fp}")
                    all_ok = False
            except Exception as e:
                self.logger.error(f"[PLACEMENT_DUMP] ERROR validating {fp}: {e!r}")
                all_ok = False
        return all_ok

    def _validate_distrib_dumps(self, base_path, distribs, timeout=60):
        """
        For each distrib, reads rpc_{distrib}.log to find the 'Response:' file path,
        then checks the corresponding map txt file in base_path has lpgi data.

        - Retries FileNotFoundError for up to `timeout` seconds (default 1 hour) to
          handle NFS propagation delays.
        - Raises ValueError immediately if a file exists but contains no lpgi data
          (corrupt/invalid dump — fail fast, don't wait).
        - Returns True if all distribs are valid, False if any file is still missing
          after the timeout.
        """
        import time as _time

        def _read_with_retry(path):
            deadline = _time.time() + timeout
            attempt = 0
            while True:
                try:
                    with open(path, "r") as f:
                        return f.read()
                except FileNotFoundError:
                    if _time.time() >= deadline:
                        raise FileNotFoundError(
                            f"[PLACEMENT_DUMP] File not visible after {timeout}s: {path}"
                        )
                    attempt += 1
                    self.logger.warning(
                        f"[PLACEMENT_DUMP] File not yet visible (attempt {attempt}): {path}"
                    )
                    _time.sleep(5)

        all_ok = True
        for distrib in distribs:
            rpc_log_path = os.path.join(base_path, f"rpc_{distrib}.log")
            try:
                rpc_content = _read_with_retry(rpc_log_path)
            except Exception as e:
                self.logger.error(f"[PLACEMENT_DUMP] Cannot read rpc log {rpc_log_path}: {e}")
                all_ok = False
                continue

            match = re.search(r"Response:\s*(\S+\.txt)", rpc_content)
            if not match:
                self.logger.error(f"[PLACEMENT_DUMP] No Response file found in {rpc_log_path}. Log content: {rpc_content[:500]}")
                all_ok = False
                continue

            response_filename = os.path.basename(match.group(1))
            map_file_path = os.path.join(base_path, response_filename)
            try:
                map_content = _read_with_retry(map_file_path)
            except Exception as e:
                self.logger.error(f"[PLACEMENT_DUMP] Cannot read map file {map_file_path}: {e}")
                all_ok = False
                continue

            if not map_content.strip():
                self.logger.warning(f"[PLACEMENT_DUMP] Map file is empty (skipping): {map_file_path}")
            elif "lpgi:" not in map_content:
                # File exists but data is corrupt — raise immediately, do not retry
                raise ValueError(
                    f"[PLACEMENT_DUMP] Map file exists but contains no lpgi data (CORRUPT): {map_file_path}"
                )
            else:
                self.logger.info(f"[PLACEMENT_DUMP] Valid: {response_filename} (distrib={distrib})")

        return all_ok

    #: Biggest single file worth pulling out of /var/lib/simplyblock.
    #: The tree holds small JSON/metadata describing staged volumes and active
    #: volume stacks; anything much larger than this is not that, and copying
    #: it over ssh at teardown on every node is not a trade worth making.
    VOLUME_STATE_MAX_BYTES = 2 * 1024 * 1024

    def fetch_volume_state(self, storage_node_ip, storage_node_id, logs_path):
        """Pull /var/lib/simplyblock off a storage node.

        Asked for by dev: the tree holds staged volumes and active volume
        stacks, which is the state that says what a node believed it was
        serving. Every path-loss run so far ends on the same unanswered
        question -- run 20261003-080237 finishes with no new controller ever
        being created on any client -- and nothing is captured today that would
        show whether the node still had the subsystem staged.

        Unlike io_dump this directory always exists, so finding it empty or
        missing is itself worth a warning rather than an info line.

        Returns the number of files collected. Never raises: this runs in
        teardown and a diagnostic that cannot be fetched must not turn a
        passing test red.
        """
        node_id_short = str(storage_node_id)[:8]
        dest = f"{logs_path}/{storage_node_ip}_{node_id_short}/volume_state"
        root = "/var/lib/simplyblock"
        try:
            listing, _err = self.exec_command(
                storage_node_ip,
                f"sudo find {root} -type f -size -{self.VOLUME_STATE_MAX_BYTES}c "
                f"-printf '%P\n' 2>/dev/null || true",
                supress_logs=True)
            names = [n.strip() for n in (listing or "").splitlines() if n.strip()]
            if not names:
                self.logger.warning(
                    "[volume-state] %s: %s is empty or unreadable. It should "
                    "hold the staged volumes and active volume stacks, so an "
                    "empty tree is itself worth noting.", storage_node_ip, root)
                return 0
            self.logger.info("[volume-state] %s: collecting %d file(s) -> %s",
                             storage_node_ip, len(names), dest)
            got = 0
            for name in names:
                try:
                    data = self.read_file(storage_node_ip, f"{root}/{name}")
                    if not data:
                        continue
                    # %P keeps the tree shape, so recreate it rather than
                    # flattening -- which directory a file sits in is part of
                    # what distinguishes a staged volume from an active stack.
                    out_path = os.path.join(dest, *name.split("/"))
                    os.makedirs(os.path.dirname(out_path), exist_ok=True)
                    with open(out_path, "w") as fh:
                        fh.write(data)
                    got += 1
                except Exception as exc:              # noqa: BLE001
                    self.logger.warning(
                        "[volume-state] %s: could not fetch %s: %s",
                        storage_node_ip, name, str(exc)[:120])
            self.logger.info("[volume-state] %s: collected %d file(s)",
                             storage_node_ip, got)
            return got
        except Exception as exc:                      # noqa: BLE001
            self.logger.warning("[volume-state] %s: collection failed: %s",
                                storage_node_ip, str(exc)[:160])
            return 0

    def fetch_io_dumps(self, storage_node_ip, storage_node_id, logs_path):
        """Pull /etc/simplyblock/io_dump off a storage node, if it has one.

        Written by distrib (ultra `main-dump-io` and later) when an RPC such as
        events_update hangs for more than ten seconds. The directory is created
        by distrib itself and lives on the host mount, so it survives a
        container crash and restart -- which is also why nothing else cleans it
        and why it is worth taking a copy before the cluster goes away.

        Returns the number of files collected. Never raises: this runs in
        teardown alongside the other dumps, and a diagnostic that cannot be
        fetched must not turn a passing test red.
        """
        node_id_short = str(storage_node_id)[:8]
        dest = f"{logs_path}/{storage_node_ip}_{node_id_short}/io_dump"
        try:
            listing, _err = self.exec_command(
                storage_node_ip,
                "sudo find /etc/simplyblock/io_dump -maxdepth 1 -type f "
                "-printf '%f\\n' 2>/dev/null || true",
                supress_logs=True)
            names = [n.strip() for n in (listing or "").splitlines() if n.strip()]
            if not names:
                self.logger.info(
                    "[io_dump] %s: no /etc/simplyblock/io_dump content "
                    "(expected unless the spdk image carries the dump-io "
                    "change)", storage_node_ip)
                return 0
            os.makedirs(dest, exist_ok=True)
            self.logger.info("[io_dump] %s: collecting %d file(s) -> %s",
                             storage_node_ip, len(names), dest)
            got = 0
            for name in names:
                try:
                    # read_file rather than scp: the suite reaches these nodes
                    # through one ssh path already, and these dumps are small.
                    data = self.read_file(
                        storage_node_ip, f"/etc/simplyblock/io_dump/{name}")
                    if not data:
                        continue
                    with open(os.path.join(dest, name), "w") as fh:
                        fh.write(data)
                    got += 1
                except Exception as exc:              # noqa: BLE001
                    self.logger.warning("[io_dump] %s: could not fetch %s: %s",
                                        storage_node_ip, name, str(exc)[:120])
            if got:
                self.logger.warning(
                    "[io_dump] %s: collected %d IO dump(s). These are only "
                    "written when an RPC hung for >10s, so their presence is "
                    "itself a finding.", storage_node_ip, got)
            return got
        except Exception as exc:                      # noqa: BLE001
            self.logger.warning("[io_dump] %s: collection failed: %s",
                                storage_node_ip, str(exc)[:160])
            return 0

    def fetch_distrib_logs(self, storage_node_ip, storage_node_id, logs_path,
                           validate_async=False, error_sink=None):
        # 0) Find ALL SPDK containers on this host (dual-node hosts have 2)
        find_container_cmd = "sudo docker ps --format '{{.Names}}' | grep -E '^spdk_[0-9]+$' || true"
        container_name_out, _ = self.exec_command(storage_node_ip, find_container_cmd)
        containers = [c.strip() for c in (container_name_out or "").strip().splitlines() if c.strip()]
        if not containers:
            self.logger.warning(f"No SPDK container found on {storage_node_ip}")
            return True

        self.logger.info(f"[{storage_node_ip}] Found SPDK containers: {containers}")

        timestamp = datetime.now().strftime("%Y%m%d_%H-%M-%S")
        # Include node_id in path so dual-node hosts get separate directories
        node_id_short = storage_node_id[:8] if len(storage_node_id) > 8 else storage_node_id
        node_base_path = f"{logs_path}/{storage_node_ip}_{node_id_short}/distrib_bdev_logs"

        all_distribs = {}  # container_name -> list of distribs
        all_base_paths = {}  # container_name -> base_path

        for container_name in containers:
            # Per-container subdirectory
            base_path = f"{node_base_path}/{container_name}"
            all_base_paths[container_name] = base_path
            self.exec_command(storage_node_ip, f"sudo mkdir -p '{base_path}' && sudo chmod -R 777 '{base_path}'")

            # 1) Get bdevs via correct sock
            bdev_cmd = (
                f"sudo docker exec {container_name} bash -lc "
                f"\"sudo python spdk/scripts/rpc.py -s /mnt/ramdisk/{container_name}/spdk.sock bdev_get_bdevs\""
            )
            bdev_output, bdev_err = self.exec_command(storage_node_ip, bdev_cmd)
            if (bdev_err and bdev_err.strip()) and not bdev_output:
                self.logger.error(f"bdev_get_bdevs error on {storage_node_ip} ({container_name}): {bdev_err.strip()}")
                continue

            # Parse distrib names
            try:
                bdevs = json.loads(bdev_output)
                distribs = sorted({
                    b.get("name", "")
                    for b in bdevs
                    if isinstance(b, dict) and str(b.get("name","")).startswith("distrib_")
                })
            except json.JSONDecodeError as e:
                self.logger.error(f"JSON parsing failed on {storage_node_ip} ({container_name}): {e}")
                continue
            if not distribs:
                self.logger.warning(f"No distrib_* bdevs found on {storage_node_ip} ({container_name}).")
                continue
            self.logger.info(f"[{storage_node_ip}/{container_name}] Distributions: {distribs}")
            all_distribs[container_name] = distribs

            # 2) Run placement dump for each distrib with timeout + retry
            sock_path = shlex.quote(f"/mnt/ramdisk/{container_name}/spdk.sock")
            host_staging = f"/tmp/distrib_host_collect_{container_name}_{timestamp}"
            self.exec_command(storage_node_ip, f"mkdir -p '{host_staging}'")

            for distrib in distribs:
                try:
                    stack_file = f"/tmp/stack_{distrib}.json"
                    rpc_log = f"/tmp/rpc_{distrib}.log"
                    json_cfg = json.dumps({
                        "subsystems": [{
                            "subsystem": "distr",
                            "config": [{
                                "method": "distr_debug_placement_map_dump",
                                "params": {"name": distrib}
                            }]
                        }]
                    })

                    # Write JSON config into the container
                    write_cmd = (
                        f"echo {shlex.quote(json_cfg)} | "
                        f"sudo docker exec -i {container_name} tee {stack_file} > /dev/null"
                    )
                    self.exec_command(storage_node_ip, write_cmd)

                    # Try with 120s timeout first, then retry with 600s
                    rpc_succeeded = False
                    for attempt, tmo in enumerate([120, 600], 1):
                        rpc_cmd = (
                            f"sudo timeout {tmo} docker exec {container_name} bash -lc "
                            f"\"sudo python scripts/rpc_sock.py {stack_file} {sock_path} "
                            f"> {rpc_log} 2>&1\" 2>&1; echo EXIT_CODE=$?"
                        )
                        self.logger.info(
                            f"[{storage_node_ip}/{container_name}] "
                            f"Dumping {distrib} (attempt {attempt}, timeout={tmo}s)"
                        )
                        rpc_out, rpc_err = self.exec_command(
                            storage_node_ip, rpc_cmd, timeout=tmo + 30
                        )
                        combined = (rpc_out or "") + (rpc_err or "")
                        # timeout command returns exit code 124 on timeout
                        if "EXIT_CODE=124" in combined or "EXIT_CODE=137" in combined:
                            self.logger.warning(
                                f"[{storage_node_ip}/{container_name}] "
                                f"{distrib} RPC timed out after {tmo}s (attempt {attempt})"
                            )
                            continue
                        rpc_succeeded = True
                        break

                    if not rpc_succeeded:
                        self.logger.warning(
                            f"[{storage_node_ip}/{container_name}] "
                            f"{distrib} RPC timed out on all attempts — skipping"
                        )
                        # Cleanup container temp for this distrib
                        self.exec_command(
                            storage_node_ip,
                            f"sudo docker exec {container_name} bash -lc "
                            f"\"rm -f {stack_file} {rpc_log}\" || true"
                        )
                        continue

                    # Copy rpc log + any output files for this distrib
                    self.exec_command(
                        storage_node_ip,
                        f"sudo docker cp {container_name}:{rpc_log} "
                        f"'{host_staging}/rpc_{distrib}.log' 2>/dev/null || true"
                    )
                    ls_cmd = (
                        f"sudo docker exec {container_name} bash -lc "
                        f"\"ls /tmp/ 2>/dev/null | grep -F '{distrib}' || true\""
                    )
                    ls_out, _ = self.exec_command(storage_node_ip, ls_cmd)
                    for fname in (ls_out or "").splitlines():
                        fname = fname.strip()
                        if not fname:
                            continue
                        self.exec_command(
                            storage_node_ip,
                            f"sudo docker cp {container_name}:/tmp/{fname} "
                            f"'{host_staging}/{fname}' 2>/dev/null || true"
                        )

                    # Cleanup container temp for this distrib
                    self.exec_command(
                        storage_node_ip,
                        f"sudo docker exec {container_name} bash -lc "
                        f"\"rm -f {stack_file} {rpc_log}\" || true"
                    )
                except Exception as e:
                    self.logger.warning(
                        f"[{storage_node_ip}/{container_name}] "
                        f"Error dumping {distrib}: {e}"
                    )

            # Move staged files to final base_path
            self.exec_command(
                storage_node_ip,
                f"cp -rf '{host_staging}'/. '{base_path}'/ 2>/dev/null || true; "
                f"rm -rf '{host_staging}' || true"
            )
            self.logger.info(
                f"[{storage_node_ip}/{container_name}] Distrib logs saved to {base_path}"
            )

        if not all_distribs:
            self.logger.warning(f"No distribs found across any container on {storage_node_ip}")
            return True

        # ------------------------------
        # Validate placement dump files (per container)
        # ------------------------------
        if validate_async:
            _sink = error_sink if error_sink is not None else []
            _node_ip = storage_node_ip
            _all_distribs = dict(all_distribs)
            _all_base_paths = dict(all_base_paths)

            def _bg_validate():
                for cn, distribs in _all_distribs.items():
                    bp = _all_base_paths[cn]
                    try:
                        ok = self._validate_distrib_dumps(bp, distribs, timeout=3600)
                        if not ok:
                            msg = (
                                f"[PLACEMENT_DUMP] Validation FAILED for {_node_ip}/{cn} "
                                f"(file missing after 1 hour): {bp}"
                            )
                            self.logger.error(msg)
                            _sink.append(msg)
                        else:
                            self.logger.info(f"[{_node_ip}/{cn}] Placement dump validation passed (async).")
                    except ValueError as e:
                        self.logger.error(str(e))
                        _sink.append(str(e))
                    except Exception as e:
                        msg = f"[PLACEMENT_DUMP] Unexpected error for {_node_ip}/{cn}: {e}"
                        self.logger.error(msg)
                        _sink.append(msg)

            t = threading.Thread(target=_bg_validate, daemon=True)
            t.start()
            return t

        overall_ok = True
        for cn, distribs in all_distribs.items():
            bp = all_base_paths[cn]
            ok = self._validate_distrib_dumps(bp, distribs)
            if not ok:
                self.logger.error(f"[{storage_node_ip}/{cn}] Placement dump validation FAILED.")
                overall_ok = False
            else:
                self.logger.info(f"[{storage_node_ip}/{cn}] Placement dump validation passed.")

        return overall_ok

    def clone_mount_gen_uuid(self, node, device):
        """Repair the XFS filesystem and generate a new UUID.
        Args:
            node (str): Node to perform operations on.
            device (str): Device path to modify.

        """
        self.logger.info(f"Repairing XFS filesystem on {device} (forcing log removal).")
        self.exec_command(node, f"sudo xfs_repair -L {device}")  # Force repair and clear log

        self.logger.info(f"Generating new UUID for {device} on {node}.")
        self.exec_command(node, f"sudo xfs_admin -U generate {device}")  # Generate new UUID

    def check_and_install_tcpdump(self, node_ip):
        """Installs tcpdump on given node ip
        """
        # Routed through ensure_tool so a node with no package repo cannot
        # hang here -- see its docstring for what that cost once.
        if self.ensure_tool(node_ip, "tcpdump"):
            return
        self.logger.warning(
            f"tcpdump is not available on {node_ip}; its packet captures will "
            f"be empty. Not failing the test for a diagnostic.")

    def check_and_install_tshark(self, node_ip):
        """Check if tshark is installed on the remote node and install it if missing."""
        if self.ensure_tool(node_ip, "tshark"):
            return
        self.logger.warning(
            f"tshark is not available on {node_ip}; its captures will be "
            f"empty. Not failing the test for a diagnostic.")


    def start_tcpdump_logging(self, node_ip, log_dir):
        """Start tcpdump logging for various TCP anomalies on a remote node with proper background handling."""
        self.check_and_install_tcpdump(node_ip=node_ip)

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

        # Define log file names for each tcpdump command
        syn_timeout_log = f"{log_dir}/tcpdump_syn_timeout_{node_ip}_{timestamp}.txt"
        rcv_buffer_full_log = f"{log_dir}/tcpdump_rcv_buffer_full_{node_ip}_{timestamp}.txt"
        conn_reset_log = f"{log_dir}/tcpdump_conn_reset_{node_ip}_{timestamp}.txt"
        ack_timeout_log = f"{log_dir}/tcpdump_ack_timeout_{node_ip}_{timestamp}.txt"

        # Create tcpdump commands with `nohup` to detach from the SSH session
        tcpdump_commands = [
            f"sudo tmux new-session -d -s sync_timeout_log_session \"tcpdump -i ens16 -nn '(tcp[tcpflags] == 2 and tcp[14:2] > 1)' > {syn_timeout_log} 2>&1\"",
            f"sudo tmux new-session -d -s rcv_buffer_log_session \"tcpdump -i ens16 -nn -v '(tcp[13] & 0x10 != 0 and tcp[14:2] == 0)' > {rcv_buffer_full_log} 2>&1\"",
            f"sudo tmux new-session -d -s conn_reset_log_session \"tcpdump -i ens16 -nn '(tcp[13] & 0x04 != 0)' > {conn_reset_log} 2>&1\"",
            (
                "sudo tmux new-session -d -s ack_timeout_log_session "
                "\"tcpdump -i ens16 -nn -tttt | awk "
                "'/Flags \\\\[.\\\\]/ { "
                "if (prev_time != \\\"\\\") { "
                "diff = \\$1 - prev_time; "
                "if (diff > 0.5) print prev_time, \\\"->\\\", \\$1, \\\"ACK timeout:\\\", diff, \\\"sec\\\"; "
                "} "
                "prev_time = \\$1; "
                "}' > %s 2>&1\""
            ) % ack_timeout_log

        ]

        # Execute each tcpdump command remotely
        for cmd in tcpdump_commands:
            self.exec_command(node_ip, cmd)

        # Log the output filenames for reference
        self.logger.info(f"Started tcpdump for SYN timeouts on {node_ip}, saving to {syn_timeout_log}")
        self.logger.info(f"Started tcpdump for RCV buffer full on {node_ip}, saving to {rcv_buffer_full_log}")
        self.logger.info(f"Started tcpdump for Connection resets on {node_ip}, saving to {conn_reset_log}")
        self.logger.info(f"Started tcpdump for ACK timeouts on {node_ip}, saving to {ack_timeout_log}")

    def start_tshark_logging(self, node_ip, log_dir):
        """Start tshark logging for various TCP anomalies on a remote node with proper UTC timestamps."""
        self.check_and_install_tshark(node_ip=node_ip)

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

        # Define log file names for each tshark command
        syn_timeout_log = f"{log_dir}/tshark_syn_timeout_{node_ip}_{timestamp}.log"
        rcv_buffer_full_log = f"{log_dir}/tshark_rcv_buffer_full_{node_ip}_{timestamp}.log"
        conn_reset_log = f"{log_dir}/tshark_conn_reset_{node_ip}_{timestamp}.log"
        ack_timeout_log = f"{log_dir}/tshark_ack_timeout_{node_ip}_{timestamp}.log"

        # Tshark commands with fixed timestamps and proper filtering
        tshark_commands = [
            f"sudo tmux new-session -d -s sync_timeout_log_session \"tshark -i ens16 -Y 'tcp.flags.syn == 1 && tcp.window_size_value > 1' -t ud > {syn_timeout_log} 2>&1\"",
            f"sudo tmux new-session -d -s rcv_buffer_log_session \"tshark -i ens16 -Y 'tcp.flags.ack == 1 && tcp.window_size_value == 0' -t ud > {rcv_buffer_full_log} 2>&1\"",
            f"sudo tmux new-session -d -s conn_reset_log_session \"tshark -i ens16 -Y 'tcp.flags.reset == 1' -t ud > {conn_reset_log} 2>&1\"",
            f"sudo tmux new-session -d -s ack_timeout_log_session \"tshark -i ens16 -Y 'tcp.analysis.ack_rtt > 0.5' -t ud -T fields -e frame.time -e ip.src -e ip.dst -e tcp.seq -e tcp.ack -e tcp.analysis.ack_rtt > {ack_timeout_log} 2>&1\""
        ]


        # Execute each tshark command remotely
        for cmd in tshark_commands:
            self.exec_command(node_ip, cmd)

        # Log the output filenames for reference
        self.logger.info(f"Started tshark for SYN timeouts on {node_ip}, saving to {syn_timeout_log}")
        self.logger.info(f"Started tshark for RCV buffer full on {node_ip}, saving to {rcv_buffer_full_log}")
        self.logger.info(f"Started tshark for Connection resets on {node_ip}, saving to {conn_reset_log}")
        self.logger.info(f"Started tshark for ACK timeouts on {node_ip}, saving to {ack_timeout_log}")

    def stop_all_tcpdump(self, node_ip):
        """Kill all tcpdump processes on a remote node."""
        stop_command = """
        sudo pkill -f tcpdump && echo "All tcpdump processes stopped" || echo "No tcpdump process found"
        """
        self.exec_command(node_ip, stop_command)
        self.logger.info(f"Stopped all tcpdump processes on {node_ip}")

    def stop_all_tshark(self, node_ip):
        """Kill all tshark processes on a remote node."""
        stop_command = """
        sudo pkill -f tshark && echo "All tshark processes stopped" || echo "No tshark process found"
        """
        self.exec_command(node_ip, stop_command)
        self.logger.info(f"Stopped all tshark processes on {node_ip}")

    def start_full_pcap_capture(self, node_ip, log_dir, interface="any",
                                max_size_mb=500, max_files=3):
        """Start full packet capture in pcap format with file rotation.

        Captures all packets on the given interface.  Files rotate at
        *max_size_mb* MB, keeping at most *max_files* rotated files
        (total max disk = max_size_mb * max_files per node).

        Args:
            node_ip: Target node IP.
            log_dir: Directory to write pcap files into.
            interface: Network interface (default ``any``).
            max_size_mb: Rotate file after this many MB.
            max_files: Maximum number of rotated files to keep.
        """
        self.check_and_install_tcpdump(node_ip)
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        pcap_file = f"{log_dir}/full_capture_{node_ip}_{timestamp}.pcap"
        cmd = (
            f"sudo tmux new-session -d -s full_pcap_session "
            f"\"tcpdump -i {interface} -w {pcap_file} "
            f"-C {max_size_mb} -W {max_files} 2>&1\""
        )
        self.exec_command(node_ip, cmd)
        self.logger.info(
            f"Started full pcap capture on {node_ip} -> {pcap_file} "
            f"(rotate={max_size_mb}MB x{max_files})"
        )

    def stop_full_pcap_capture(self, node_ip):
        """Stop the full pcap capture tmux session on a node."""
        self.exec_command(
            node_ip,
            "sudo tmux kill-session -t full_pcap_session 2>/dev/null || true",
        )
        self.logger.info(f"Stopped full pcap capture on {node_ip}")

    def get_dmesg_logs_within_iso_window(self, node_ip, start_iso, end_iso):
        """
        Fetch dmesg logs with ISO timestamps on a remote node within a time window.

        Args:
            node_ip (str): Node IP to fetch logs from.
            start_iso (str): Start time in ISO 8601 format.
            end_iso (str): End time in ISO 8601 format.

        Returns:
            list: List of filtered dmesg log lines.
        """
        # Get dmesg logs in ISO format; fall back to plain dmesg on
        # minimal hosts (e.g. BusyBox) where --time-format is unsupported.
        cmd = "sudo dmesg --time-format=iso"
        output, error = self.exec_command(node_ip, cmd)

        if error:
            self.logger.warning(
                f"dmesg --time-format=iso failed on {node_ip}, "
                f"falling back to plain dmesg (time filtering disabled): {error}"
            )
            output, error2 = self.exec_command(node_ip, "sudo dmesg")
            if error2:
                self.logger.error(f"Error fetching dmesg logs from {node_ip}: {error2}")
                return []
            # Plain dmesg has no ISO timestamps, return all lines unfiltered
            return output.splitlines() if output else []

        logs_in_window = []
        start_time = datetime.fromisoformat(start_iso)
        end_time = datetime.fromisoformat(end_iso)

        for line in output.splitlines():
            try:
                timestamp_str = line.split()[0]
                log_time = datetime.fromisoformat(timestamp_str.replace(',', '.'))

                if start_time <= log_time <= end_time:
                    logs_in_window.append(line)
            except Exception as e:
                self.logger.debug(f"Skipping malformed dmesg line: {line} ({e})")

        return logs_in_window
    
    def ensure_tool(self, node_ip, binary, package=None, timeout=60):
        """Make sure netstat exists, without ever blocking the test.

        The previous version of this was one line:

            sudo apt-get update && sudo apt-get install -y net-tools               || sudo yum install -y net-tools

        and it cost a nine-hour run. Three things wrong with it:

        * **apt-get update HANGS on a node with no package-repo access.** It
          does not fail and fall through to the yum branch -- it sits there
          until the SSH command times out at 360s, then exec_command retries
          twice more, so one diagnostic helper burns 18 minutes per node.
        * **It ran unconditionally**, including on the overwhelming majority
          of nodes that already have netstat.
        * **A missing diagnostic should never stop a test.** netstat here
          feeds a log file nobody reads unless something else has already
          gone wrong.

        So: check first, install only if missing, bound the install, pick the
        package manager rather than chaining on failure, and carry on either
        way. Returns True if *binary* is available afterwards.

        Every tool the suite installs on a node goes through here, so the
        same hang cannot come back under a different package name.
        """
        pkg = package or binary
        try:
            out, _ = self.exec_command(
                node_ip, "command -v {binary} >/dev/null 2>&1 && echo yes || echo no",
                timeout=30, max_retries=1, supress_logs=True)
            if "yes" in (out or ""):
                return True
        except Exception as exc:                      # noqa: BLE001
            self.logger.debug(f"netstat probe on {node_ip} failed: "
                              f"{str(exc)[:120]}")
            return False

        # Detect the package manager instead of chaining installs on failure:
        # the chain is what let a hanging apt-get swallow the whole budget.
        try:
            mgr, _ = self.exec_command(
                node_ip,
                "for m in dnf yum apt-get; do command -v $m >/dev/null 2>&1 "
                "&& { echo $m; break; }; done",
                timeout=30, max_retries=1, supress_logs=True)
            mgr = (mgr or "").strip().splitlines()[0] if (mgr or "").strip() else ""
        except Exception:                             # noqa: BLE001
            mgr = ""
        if not mgr:
            self.logger.warning(
                f"{binary} is missing on {node_ip} and no package manager was "
                f"found; the netstat log for this node will be empty. Not "
                f"failing the test for a diagnostic.")
            return False

        if mgr == "apt-get":
            # -o options keep apt from waiting on a lock or a prompt, and the
            # whole thing is wrapped in `timeout` on the REMOTE side so a
            # hanging repo fetch cannot outlive our budget.
            cmd = (f"sudo timeout {timeout} apt-get -y "
                   f"-o Acquire::Retries=1 -o Acquire::http::Timeout=10 "
                   f"-o DPkg::Lock::Timeout=20 install {pkg}")
        else:
            cmd = (f"sudo timeout {timeout} {mgr} install -y {pkg}")

        try:
            self.exec_command(node_ip, f"{cmd} >/dev/null 2>&1 || true",
                              timeout=timeout + 30, max_retries=1,
                              supress_logs=True)
        except Exception as exc:                      # noqa: BLE001
            self.logger.warning(
                f"could not install {pkg} on {node_ip} "
                f"({str(exc)[:120]}); continuing without it.")
            return False

        try:
            out, _ = self.exec_command(
                node_ip, "command -v {binary} >/dev/null 2>&1 && echo yes || echo no",
                timeout=30, max_retries=1, supress_logs=True)
            ok = "yes" in (out or "")
        except Exception:                             # noqa: BLE001
            ok = False
        if not ok:
            self.logger.warning(
                f"{pkg} still not present on {node_ip} after an install "
                f"attempt; its netstat log will be empty.")
        return ok

    def start_netstat_dmesg_logging(self, node_ip, log_dir):
        """Start continuous netstat and dmesg logging without using watch."""
        self.ensure_tool(node_ip, "netstat", "net-tools")

        # Start logging netstat and dmesg by directly redirecting output to files
        netstat_log = f"{log_dir}/netstat_segments_{node_ip}.log"
        dmesg_log = f"{log_dir}/dmesg_tcp_{node_ip}.log"
        journalctl_log = f"{log_dir}/journalctl_{node_ip}.log"

        self.exec_command(node_ip, f"sudo tmux new-session -d -s netstat_log 'bash -c \"while true; do netstat -s | grep \\\"segments dropped\\\" >> {netstat_log}; sleep 5; done\"'")
        self.exec_command(node_ip, f"sudo tmux new-session -d -s dmesg_log 'bash -c \"while true; do sudo dmesg | grep -i \\\"tcp\\\" >> {dmesg_log}; sleep 5; done\"'")
        self.exec_command(node_ip, f"sudo tmux new-session -d -s journalctl_log 'bash -c \"while true; do sudo journalctl -k --no-tail | grep -i \\\"tcp\\\" >> {journalctl_log}; sleep 5; done\"'")

    def start_full_journal_dmesg_logging(self, node_ip, log_dir):
        """
        Start full (unfiltered) continuous journalctl and dmesg logging for a node.

        - journalctl_full_{node_ip}.log : live-followed full journal (all units, appended)
        - dmesg_full_{node_ip}.log      : full dmesg snapshot refreshed every 30 s
        """
        journalctl_full_log = f"{log_dir}/journalctl_full_{node_ip}.log"
        dmesg_full_log = f"{log_dir}/dmesg_full_{node_ip}.log"

        # Follow the full journal and append continuously
        self.exec_command(
            node_ip,
            f"sudo tmux new-session -d -s journalctl_full_log "
            f"'bash -c \"sudo journalctl -f -o short-precise >> {journalctl_full_log} 2>&1\"'"
        )
        # Refresh full dmesg snapshot every 30 s (overwrite avoids duplication).
        # Use dmesg -T for human-readable timestamps; fall back to plain
        # dmesg on minimal hosts (e.g. BusyBox) where -T is unsupported.
        self.exec_command(
            node_ip,
            f"sudo tmux new-session -d -s dmesg_full_log "
            f"'bash -c \"while true; do {{ sudo dmesg -T 2>/dev/null || sudo dmesg; }} > {dmesg_full_log}; sleep 30; done\"'"
        )

    def reset_iptables_in_spdk(self, node_ip):
        """
        Resets iptables rules inside the SPDK container on a given node.

        Args:
            node_ip (str): The IP address of the target node.
        """
        try:
            self.logger.info(f"Resetting iptables inside SPDK container on {node_ip}.")

            find_container_cmd = "sudo docker ps --format '{{.Names}}' | grep -E '^spdk_[0-9]+$'"

            container_name_output, _ = self.exec_command(node_ip, find_container_cmd)

            if container_name_output:
                containers = [c.strip() for c in container_name_output.strip().splitlines() if c.strip()]
                for container_name in containers:
                    self.logger.info(f"Resetting iptables in container {container_name} on {node_ip}.")
                    # Commands to run inside the SPDK container
                    iptables_reset_cmds = [
                        f"sudo docker exec {container_name} sudo iptables -L -v -n",
                        f"sudo docker exec {container_name} sudo iptables -P INPUT ACCEPT",
                        f"sudo docker exec {container_name} sudo iptables -P OUTPUT ACCEPT",
                        f"sudo docker exec {container_name} sudo iptables -P FORWARD ACCEPT",
                        f"sudo docker exec {container_name} sudo iptables -F",
                        f"sudo docker exec {container_name} sudo iptables -L -v -n"
                    ]

                    # Execute each command
                    for cmd in iptables_reset_cmds:
                        self.exec_command(node_ip, cmd)

                self.logger.info(f"Successfully reset iptables inside {len(containers)} SPDK container(s) on {node_ip}.")
            else:
                self.logger.warning(f"No SPDK container found on {node_ip}")
        except Exception as e:
            self.logger.error(f"Failed to reset iptables in SPDK container on {node_ip}: {e}")

    def check_remote_spdk_logs_for_keyword(self, node_ip, log_dir, test_name, keyword="ALCEMLD"):
        """
        Checks all 'spdk_{test_name}*.txt' files in log_dir on a remote node for the given keyword.
        If found, logs the timestamp and the full line containing the keyword.

        Args:
            node_ip (str): IP address of the remote node.
            log_dir (str): Directory where log files are stored.
            test_name (str): Name of the test (used to identify relevant log files).
            keyword (str, optional): The keyword to search for. Defaults to "ALCEMLD".

        Returns:
            dict: A dictionary with filenames as keys and a list of matching log lines (timestamp + error line).
        """
        try:
            # Find all log files matching 'spdk_{test_name}*.txt' pattern
            find_command = f"ls {log_dir}/spdk_{test_name}*.txt 2>/dev/null"
            output, _ = self.exec_command(node_ip, find_command)

            log_files = output.strip().split("\n") if output else []
            keyword_matches = {}

            for log_file in log_files:
                if not log_file:
                    continue  # Skip empty lines
                
                # Extract the full log line that contains the keyword, including the timestamp
                grep_command = f"grep '{keyword}' {log_file} || true"
                grep_output, _ = self.exec_command(node_ip, grep_command)

                if grep_output:
                    matched_lines = grep_output.strip().split("\n")
                    keyword_matches[log_file] = matched_lines  # Store all matched lines with timestamps
                else:
                    keyword_matches[log_file] = []

            return keyword_matches

        except Exception as e:
            self.logger.error(f"Failed to check logs for keyword '{keyword}' on node {node_ip}: {e}")
            return {}

    def get_container_id(self, node_ip, container):
        """Fetch container ID by name"""
        cmd = f"docker inspect --format='{{{{.Id}}}}' {container}"
        output, error = self.exec_command(node_ip, cmd, supress_logs=True)
        return output.strip() if output else None

    def monitor_container_logs(self, node_ip, containers, log_dir, test_name, poll_interval=10):
        """Monitor container logs and auto-detect new containers."""
        container_ids = {}
        known_containers = set(containers)
        stop_flag = threading.Event()

        def _monitor():
            while not stop_flag.is_set():
                try:
                    # Get current list of running containers
                    current_containers = self.get_running_containers(node_ip)

                    # Start logging for newly found containers
                    for container in current_containers:
                        if container not in known_containers:
                            self.logger.info(f"[{node_ip}] New container detected: {container}")
                            known_containers.add(container)

                    # Now monitor for restarts of all known containers
                    for container in list(known_containers):
                        try:
                            new_id = self.get_container_id(node_ip, container)
                            old_id = container_ids.get(container)

                            if not new_id:
                                continue  # container might have exited

                            if new_id != old_id:
                                container_ids[container] = new_id
                                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                                log_file = f"{log_dir}/{container}_{test_name}_{node_ip}_{timestamp}_restart.log"
                                session = f"{container}_restart_{generate_random_string()}"
                                self.logger.info(f"[{node_ip}] Logging for container: {container}")
                                cmd = (
                                    f"sudo tmux new-session -d -s {session} "
                                    f"\"docker logs --follow --tail 0 {container} > {log_file} 2>&1\""
                                )
                                self.exec_command(node_ip, cmd, supress_logs=True)
                        except Exception as e:
                            self.logger.error(f"Error monitoring container {container} on {node_ip}: {e}")

                except Exception as outer_e:
                    self.logger.error(f"[{node_ip}] Error during container polling: {outer_e}")

                time.sleep(poll_interval)

        thread = threading.Thread(target=_monitor, daemon=True)
        thread.start()

        self.log_monitor_threads[node_ip] = thread
        self.log_monitor_stop_flags[node_ip] = stop_flag
        self.logger.info(f"Started background log monitor on {node_ip} with poll interval {poll_interval}s")


    def stop_container_log_monitor(self, node_ip):
        """Stop Monitoring thread in teardown"""
        if node_ip in self.log_monitor_stop_flags:
            self.log_monitor_stop_flags[node_ip].set()
            self.logger.info(f"Stopping container log monitor thread for {node_ip}")

    def get_node_version(self, node: str) -> str:
        """
        Return ONLY the simplyblock app image tag (e.g. 25.10.4) from docker ps.
        Ignores simplyblock/spdk:* completely.
        """
        try:
            cmd = r"sudo docker ps --format '{{.Image}}'"
            output, _ = self.exec_command(node=node, command=cmd)

            images = [x.strip() for x in output.splitlines() if x.strip()]
            if not images:
                self.logger.error(f"[{node}] docker ps returned no containers")
                return "UNKNOWN"

            # Match: anything ending with /simplyblock:<tag>  (registry optional)
            # Exclude: anything containing /spdk:
            app_tags = []
            for img in images:
                self.logger.info(img)
                if "/spdk:" in img or img.startswith("simplyblock/spdk:"):
                    continue

                # accept:
                #   public.ecr.aws/simply-block/simplyblock:25.10.4
                #   .../simplyblock:25.10.4
                #   simplyblock:25.10.4  (if retagged locally)
                is_app = (
                    re.search(r"(^|.*/)(simplyblock):", img) is not None
                    or img.startswith("simplyblock:")
                )
                if not is_app:
                    continue

                # Extract tag
                if "@sha256:" in img:
                    app_tags.append("DIGEST")
                elif ":" in img:
                    app_tags.append(img.rsplit(":", 1)[1].strip())
                self.logger.info(app_tags)

            app_tags = [t for t in app_tags if t]
            if not app_tags:
                self.logger.warning(f"[{node}] No running simplyblock APP image found")
                return "UNKNOWN"

            uniq = sorted(set(app_tags))
            if len(uniq) > 1:
                self.logger.warning(f"[{node}] Multiple simplyblock APP image tags found: {uniq}")
                return ",".join(uniq)

            return uniq[0]

        except Exception as e:
            self.logger.error(f"Failed to fetch simplyblock app image version from node {node}: {e}")
            return "ERROR"


    def get_image_dict(self, node):
        """Get images dictionary

        Args:
            node (str): Node IP to check docker images list on

        Returns:
            dict: Image name vs the Image hash
        """
        cmd = "sudo docker images --format '{{.Repository}}:{{.Tag}} {{.ID}}'"
        output, _ = self.exec_command(node=node, command=cmd)
        image_map = {}
        for line in output.strip().split('\n'):
            if line:
                name_tag, img_id = line.strip().split()
                image_map[name_tag] = img_id
        return image_map
    
    def start_resource_monitors(self, node_ip, log_dir):
        """
        Starts background resource monitoring for:
        1. Root partition usage (df -h /)
        2. Container-wise memory usage (docker stats)
        3. System memory usage (free -h)

        Each logs every 10 seconds to separate files in log_dir.
        """
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        root_log = f"{log_dir}/root_partition_usage_{node_ip}_{timestamp}.txt"
        docker_mem_log = f"{log_dir}/docker_mem_usage_{node_ip}_{timestamp}.txt"
        system_mem_log = f"{log_dir}/system_memory_usage_{node_ip}_{timestamp}.txt"
        docker_stats_logs = f"{log_dir}/docker_stats_usage_{node_ip}_{timestamp}.txt"

        # Ensure log directory exists and is writable
        self.exec_command(node_ip, f"sudo mkdir -p {log_dir} && sudo chmod 777 {log_dir}")

        # 1) Root partition monitor
        df_cmd = f"""
        sudo tmux new-session -d -s root_usage_monitor \
        'bash -c "while true; do date >> {root_log}; df -h / >> {root_log}; echo >> {root_log}; sleep 10; done"'
        """

        # 2) Docker container memory usage monitor
        docker_cmd = f"""
        sudo tmux new-session -d -s docker_mem_monitor \
        'bash -c "while true; do date >> {docker_mem_log}; \
        docker stats --no-stream --format \\"table {{{{.Name}}}}\\t{{{{.MemUsage}}}}\\" >> {docker_mem_log}; \
        echo >> {docker_mem_log}; sleep 10; done"'
        """

        # 3) System memory usage monitor
        system_cmd = f"""
        sudo tmux new-session -d -s system_mem_monitor \
        'bash -c "while true; do date >> {system_mem_log}; free -h >> {system_mem_log}; echo >> {system_mem_log}; sleep 10; done"'
        """

        docker_stats_cmd = f"""
        sudo tmux new-session -d -s docker_stats_all \
        'bash -c "while true; do date >> {docker_stats_logs}; docker stats --no-stream >> {docker_stats_logs}; echo >> {docker_stats_logs}; sleep 10; done"'
        """

        self.exec_command(node_ip, df_cmd)
        self.exec_command(node_ip, docker_cmd)
        self.exec_command(node_ip, system_cmd)
        self.exec_command(node_ip, docker_stats_cmd)

        self.logger.info(f"Started root partition, container memory, docker stats and system memory logging on {node_ip}")
    
    def cluster_list(self, node_ip, cluster_id):
        """Sets cluster in suspended state

        Args:
            node_ip (str): Mgmt Node IP to run command on
            cluster_id (str): Cluster id to put in suspended state
        """
        cmd = f"{self.base_cmd} cluster list"
        output, _ = self.exec_command(node_ip, cmd)
        return output.strip()

    def suspend_cluster(self, node_ip, cluster_id):
        """Sets cluster in suspended state

        Args:
            node_ip (str): Mgmt Node IP to run command on
            cluster_id (str): Cluster id to put in suspended state
        """
        cmd = f"{self.base_cmd} --dev -d cluster set {cluster_id} status suspended"
        output, _ = self.exec_command(node_ip, cmd)
        return output.strip().split()
    
    def expand_cluster(self, node_ip, cluster_id):
        """Completes cluster expansion and puts cluster ina active mode

        Args:
            node_ip (str): Mgmt Node IP to run command on
            cluster_id (str): Cluster id to put in suspended state
        """
        cmd = f"{self.base_cmd} --dev -d cluster complete-expand {cluster_id}"
        output, _ = self.exec_command(node_ip, cmd)
        return output.strip().split()


    # def stop_netstat_dmesg_logging(self, node_ip):
    #     """Stop continuous netstat and dmesg logging without using watch."""
    #     # Ensure netstat is installed

    #     self.exec_command(node_ip, f"sudo tmux new-session -d -s netstat_log 'bash -c \"while true; do netstat -s | grep \\\"segments dropped\\\" >> {netstat_log}; sleep 5; done\"'")
    #     self.exec_command(node_ip, f"sudo tmux new-session -d -s dmesg_log 'bash -c \"while true; do sudo dmesg | grep -i \\\"tcp\\\" >> {dmesg_log}; sleep 5; done\"'")
    
    def make_node_primary(self, node_ip, node_id):
        make_primary_cmd = f"{self.base_cmd} --dev -d storage-node make-primary {node_id}"
        self.exec_command(node_ip, make_primary_cmd)

    def ensure_nfs_mounted(self, node, nfs_server, nfs_path, mount_point, is_local = False):
        """
        Ensures that the NFS share is mounted on the given node (or locally if is_local=True).
        If not mounted, it creates the mount point and mounts automatically.

        Args:
            node (str): Node IP or name (ignored if is_local=True)
            nfs_server (str): NFS server IP (e.g., 10.10.10.140)
            nfs_path (str): Exported NFS path (e.g., /srv/nfs_share)
            mount_point (str): Local mount directory (e.g., /mnt/nfs_share)
            is_local (bool): If True, runs commands on the host itself
        """
        check_cmd = f"mount | grep -w '{mount_point}'"
        mount_cmd = f"sudo mkdir -p {mount_point} && sudo mount -t nfs {nfs_server}:{nfs_path} {mount_point}"
        install_check_cmd = "dnf list installed nfs-utils"
        install_cmd = "sudo dnf install -y nfs-utils"

        try:
            if is_local:
                # --- local host check ---
                if subprocess.run(install_check_cmd, shell=True).returncode != 0:
                    self.logger.info("[HOST] nfs-utils not found — installing...")
                    subprocess.run(install_cmd, shell=True, check=True)
                else:
                    self.logger.info("[HOST] nfs-utils already installed.")

                result = subprocess.run(check_cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                if result.returncode != 0:
                    self.logger.info(f"[HOST] NFS not mounted — mounting {nfs_server}:{nfs_path}...")
                    subprocess.run(mount_cmd, shell=True, check=True)
                else:
                    self.logger.info(f"[HOST] NFS already mounted at {mount_point}")
            else:
                # --- remote node check ---
                pkg_check, error = self.exec_command(node, install_check_cmd)
                if pkg_check is None or pkg_check.strip() == "":
                    self.logger.info(f"[{node}] Installing nfs-utils...")
                    self.exec_command(node, install_cmd)
                else:
                    self.logger.info(f"[{node}] nfs-utils already installed.")

                result, _ = self.exec_command(node, check_cmd)
                if not result.strip():
                    self.logger.info(f"[{node}] NFS not mounted — mounting now...")
                    self.exec_command(node, mount_cmd)
                else:
                    self.logger.info(f"[{node}] NFS already mounted at {mount_point}")
        except Exception as e:
            msg = f"[{node if not is_local else 'HOST'}] Error while ensuring NFS mount: {e}"
            if is_local:
                self.logger.info(msg)
            else:
                self.logger.error(msg)
    
    
    def copy_logs_and_configs_to_nfs(self, logs_path, storage_nodes):
        """
        Copies host ./logs folder and /etc/simplyblock folders from storage nodes
        into a new run-specific folder under /mnt/nfs_share.
        """

        # --- 1) Copy host logs ---
        print(f"[HOST] Copying ./logs → {logs_path}/host-logs")
        subprocess.run(["sudo", "mkdir", "-p", f"{logs_path}/host-logs"], check=True)
        subprocess.run(["sudo", "cp", "-r", "./logs/.", f"{logs_path}/host-logs/"], check=False)

        # --- 2) Copy /etc/simplyblock from each storage node ---
        for node in storage_nodes:
            node_folder = os.path.join(logs_path, node)
            print(f"[{node}] Copying /etc/simplyblock → {node_folder}/etc-simplyblock")
            cmd = (
                f"sudo mkdir -p '{node_folder}/etc-simplyblock' && "
                f"sudo cp -r /etc/simplyblock/* '{node_folder}/etc-simplyblock/' || true"
            )
            self.exec_command(node, cmd)

        print(f"\n All logs and /etc/simplyblock configs copied to: {logs_path}\n")

    # ── COMMENTED OUT: old add_storage_pool with --sec-options JSON file ────
    # def add_storage_pool(self, node, pool_name, cluster_id,
    #                      max_rw_iops=0, max_rw_mbytes=0, max_r_mbytes=0, max_w_mbytes=0,
    #                      sec_options=None):
    #     """Adds a new storage pool using sbcli-dev CLI command (skips zero-value params).
    #
    #     sec_options: dict e.g. {"dhchap_key": True, "dhchap_ctrlr_key": True}.
    #                  Written to a temp file and passed via --sec-options.
    #                  Security is applied to all volumes created in this pool.
    #     """
    #     cmd_parts = [f"{self.base_cmd} -d pool add"]
    #
    #     # Append only non-zero QoS parameters
    #     if max_rw_iops:
    #         cmd_parts.append(f"--max-rw-iops {max_rw_iops}")
    #     if max_rw_mbytes:
    #         cmd_parts.append(f"--max-rw-mbytes {max_rw_mbytes}")
    #     if max_r_mbytes:
    #         cmd_parts.append(f"--max-r-mbytes {max_r_mbytes}")
    #     if max_w_mbytes:
    #         cmd_parts.append(f"--max-w-mbytes {max_w_mbytes}")
    #
    #     tmp_files = []
    #     if sec_options is not None:
    #         import random as _random
    #         import string as _string
    #         suffix = ''.join(_random.choices(_string.ascii_uppercase + _string.digits, k=6))
    #         p = f"/tmp/sec_pool_{suffix}.json"
    #         self.write_json_file(node, p, sec_options)
    #         self.exec_command(node, f"chmod 600 {p}", supress_logs=True)
    #         cmd_parts.append(f"--sec-options {p}")
    #         tmp_files.append(p)
    #
    #     # Append required positional arguments
    #     cmd_parts.extend([pool_name, cluster_id])
    #
    #     # Join all parts into a single command
    #     cmd = " ".join(cmd_parts)
    #
    #     output, error = self.exec_command(node=node, command=cmd)
    #
    #     for f in tmp_files:
    #         self.exec_command(node, f"rm -f {f}", supress_logs=True)
    #
    #     return output, error

    def add_storage_pool(self, node, pool_name, cluster_id,
                         max_rw_iops=0, max_rw_mbytes=0, max_r_mbytes=0, max_w_mbytes=0,
                         dhchap=False, sec_options=None):
        """Adds a new storage pool using sbcli-dev CLI command.

        dhchap: bool — if True, passes ``--dhchap`` flag to enable bidirectional
                DH-HMAC-CHAP authentication for all volumes in this pool.
        sec_options: DEPRECATED — kept for backward compat, ignored if dhchap is set.
        """
        cmd_parts = [f"{self.base_cmd} -d pool add"]

        if max_rw_iops:
            cmd_parts.append(f"--max-rw-iops {max_rw_iops}")
        if max_rw_mbytes:
            cmd_parts.append(f"--max-rw-mbytes {max_rw_mbytes}")
        if max_r_mbytes:
            cmd_parts.append(f"--max-r-mbytes {max_r_mbytes}")
        if max_w_mbytes:
            cmd_parts.append(f"--max-w-mbytes {max_w_mbytes}")

        if dhchap:
            cmd_parts.append("--dhchap")

        cmd_parts.extend([pool_name, cluster_id])
        cmd = " ".join(cmd_parts)

        output, error = self.exec_command(node=node, command=cmd)
        return output, error
    
    def list_nvme_ns_devices(self, node, ctrl_dev: str) -> list[str]:
        """
        ctrl_dev: /dev/nvme32 (NOT nvme32n1)
        returns: ['/dev/nvme32n1', '/dev/nvme32n2', ...] present on host
        """
        ctrl = get_parent_device(ctrl_dev)  # returns /dev/nvme32 if passed /dev/nvme32n1 by mistake
        # list block namespaces for this controller
        cmd = f"ls -1 {ctrl}n* 2>/dev/null | sort -V || true"
        out, _ = self.exec_command(node=node, command=f"bash -lc \"{cmd}\"", supress_logs=True)
        return [x.strip() for x in (out or "").splitlines() if x.strip()]

    # ── Security helpers ──────────────────────────────────────────────────────

    def write_json_file(self, node, path, data):
        """Serialize *data* as JSON and write it to *path* on *node*."""
        import json as _json
        json_str = _json.dumps(data).replace("'", "'\\''")
        self.exec_command(node, f"echo '{json_str}' > {path}", supress_logs=True)

    def get_client_host_nqn(self, node):
        """Generate a persistent NVMe host NQN on *node* and return it.

        Writes the NQN to /etc/nvme/hostnqn so the kernel NVMe driver
        uses the same NQN that is registered in the volume's allowed-hosts list.
        Validates by reading both ``cat /etc/nvme/hostnqn`` and
        ``nvme show-hostnqn``.
        """
        self.exec_command(node, "sudo mkdir -p /etc/nvme")
        self.exec_command(
            node, "sudo sh -c 'nvme gen-hostnqn > /etc/nvme/hostnqn'")
        nqn_cat, _ = self.exec_command(node, "cat /etc/nvme/hostnqn")
        nqn_show, _ = self.exec_command(node, "nvme show-hostnqn")
        self.logger.info(
            f"[get_client_host_nqn] cat /etc/nvme/hostnqn: {nqn_cat!r}")
        self.logger.info(
            f"[get_client_host_nqn] nvme show-hostnqn: {nqn_show!r}")
        nqn = nqn_cat.strip().split('\n')[0].strip()
        return nqn

    def get_lvol_connect_str_with_host_nqn(self, node, lvol_id, host_nqn,
                                            ctrl_loss_tmo=-1):
        """
        Run ``volume connect <id> --host-nqn <nqn> --ctrl-loss-tmo <tmo>``
        and return (list_of_connect_commands, stderr).

        Using ``ctrl_loss_tmo=-1`` means NVMe controllers never time out
        during a storage-node outage.
        """
        cmd = (f"{self.base_cmd} volume connect {lvol_id}"
               f" --host-nqn {host_nqn}"
               f" --ctrl-loss-tmo {ctrl_loss_tmo}")
        out, err = self.exec_command(node, cmd)
        self.logger.info(
            f"[get_lvol_connect_str_with_host_nqn] id={lvol_id} "
            f"host_nqn={host_nqn}: out={out!r}, err={err!r}")
        connect_lines = [
            ' '.join(line.split()) for line in out.strip().split('\n')
            if line.strip() and 'nvme connect' in line
        ]
        self.logger.info(
            f"[get_lvol_connect_str_with_host_nqn] connect_lines repr: {connect_lines!r}")
        return connect_lines, err

    # ── COMMENTED OUT: old create_sec_lvol with --allowed-hosts JSON file ──
    # def create_sec_lvol(self, node, lvol_name, size, pool,
    #                     allowed_hosts=None,
    #                     encrypt=False, key1=None, key2=None,
    #                     distr_ndcs=0, distr_npcs=0, fabric="tcp"):
    #     """
    #     Create an lvol with optional security parameters via CLI.
    #
    #     Security (DHCHAP) is configured at pool level via ``pool add --sec-options``.
    #     This method only handles volume-level options: ``--allowed-hosts``,
    #     encryption, fabric, and distribution parameters.
    #
    #     allowed_hosts: list of NQN strings
    #     distr_ndcs   : number of data chunks per stripe (0 = cluster default)
    #     distr_npcs   : number of parity chunks per stripe (0 = cluster default)
    #     fabric       : "tcp" or "rdma"
    #     Returns (stdout, stderr).
    #     """
    #     cmd = f"{self.base_cmd} -d volume add {lvol_name} {size} {pool}"
    #     if encrypt and key1 and key2:
    #         cmd += f" --encrypt --crypto-key1 {key1} --crypto-key2 {key2}"
    #     if fabric and fabric != "tcp":
    #         cmd += f" --fabric {fabric}"
    #     if distr_ndcs and distr_npcs:
    #         cmd += f" --data-chunks-per-stripe {distr_ndcs} --parity-chunks-per-stripe {distr_npcs}"
    #
    #     self.logger.info(f"[create_sec_lvol] allowed_hosts={allowed_hosts!r} "
    #                      f"encrypt={encrypt} fabric={fabric} ndcs={distr_ndcs} npcs={distr_npcs}")
    #
    #     tmp_files = []
    #     if allowed_hosts is not None:
    #         p = f"/tmp/hosts_{lvol_name}.json"
    #         self.logger.info(f"[create_sec_lvol] Writing allowed_hosts to {p} on {node}: {allowed_hosts}")
    #         self.write_json_file(node, p, allowed_hosts)
    #         self.exec_command(node, f"chmod 600 {p}", supress_logs=False)
    #         out_cat, _ = self.exec_command(node, f"cat {p}", supress_logs=False)
    #         self.logger.info(f"[create_sec_lvol] allowed_hosts file contents: {out_cat!r}")
    #         cmd += f" --allowed-hosts {p}"
    #         tmp_files.append(p)
    #
    #     self.logger.info(f"[create_sec_lvol] FULL COMMAND: {cmd}")
    #     out, err = self.exec_command(node, cmd)
    #     self.logger.info(f"[create_sec_lvol] {lvol_name}: out={out!r}, err={err!r}")
    #
    #     # Log lvol details post-creation to verify security was applied
    #     lvol_id_line = [ln.strip() for ln in out.splitlines() if ln.strip()]
    #     if lvol_id_line:
    #         # try to show the volume details for debug
    #         possible_id = lvol_id_line[-1]
    #         get_out, get_err = self.exec_command(node, f"{self.base_cmd} volume get {possible_id}", supress_logs=False)
    #         self.logger.info(f"[create_sec_lvol] volume get {possible_id}: out={get_out!r}, err={get_err!r}")
    #
    #     for f in tmp_files:
    #         self.exec_command(node, f"rm -f {f}", supress_logs=True)
    #     return out, err

    def create_sec_lvol(self, node, lvol_name, size, pool,
                        encrypt=False,
                        distr_ndcs=0, distr_npcs=0, fabric="tcp",
                        allowed_hosts=None, sec_options=None,
                        max_namespace_per_subsys=None):
        """
        Create an lvol via CLI.

        DHCHAP authentication is now configured at pool level (``pool add --dhchap``).
        Host management is pool-level (``pool add-host / remove-host``).
        This method only handles: encryption, fabric, distribution parameters.

        allowed_hosts / sec_options: DEPRECATED — kept for backward compat signature, ignored.
        Returns (stdout, stderr).
        """
        cmd = f"{self.base_cmd} -d volume add {lvol_name} {size} {pool}"
        if encrypt:
            cmd += " --encrypt"
        if fabric and fabric != "tcp":
            cmd += f" --fabric {fabric}"
        if distr_ndcs and distr_npcs:
            cmd += f" --data-chunks-per-stripe {distr_ndcs} --parity-chunks-per-stripe {distr_npcs}"
        if max_namespace_per_subsys is not None:
            cmd += f" --max-namespace-per-subsys {max_namespace_per_subsys}"

        self.logger.info(f"[create_sec_lvol] encrypt={encrypt} fabric={fabric} "
                         f"ndcs={distr_ndcs} npcs={distr_npcs}")
        self.logger.info(f"[create_sec_lvol] FULL COMMAND: {cmd}")
        out, err = self.exec_command(node, cmd)
        self.logger.info(f"[create_sec_lvol] {lvol_name}: out={out!r}, err={err!r}")

        lvol_id_line = [ln.strip() for ln in out.splitlines() if ln.strip()]
        if lvol_id_line:
            possible_id = lvol_id_line[-1]
            get_out, get_err = self.exec_command(
                node, f"{self.base_cmd} volume get {possible_id}", supress_logs=False)
            self.logger.info(
                f"[create_sec_lvol] volume get {possible_id}: out={get_out!r}, err={get_err!r}")

        return out, err

    # ── COMMENTED OUT: old volume-level host management ────────────────────
    # def add_host_to_lvol(self, node, lvol_id, host_nqn):
    #     """
    #     Run ``volume add-host <id> <nqn>``.
    #
    #     Security credentials (DHCHAP) are inherited from the pool's --sec-options
    #     configuration and are no longer specified per-host at add time.
    #     Returns (stdout, stderr).
    #     """
    #     cmd = f"{self.base_cmd} volume add-host {lvol_id} {host_nqn}"
    #     out, err = self.exec_command(node, cmd)
    #     self.logger.info(
    #         f"[add_host_to_lvol] {lvol_id} {host_nqn}: out={out!r}, err={err!r}")
    #     return out, err
    #
    # def remove_host_from_lvol(self, node, lvol_id, host_nqn):
    #     """Run ``volume remove-host <id> <nqn>`` and return (stdout, stderr)."""
    #     cmd = f"{self.base_cmd} volume remove-host {lvol_id} {host_nqn}"
    #     out, err = self.exec_command(node, cmd)
    #     self.logger.info(
    #         f"[remove_host_from_lvol] {lvol_id} {host_nqn}: out={out!r}, err={err!r}")
    #     return out, err

    def add_host_to_pool(self, node, pool_id, host_nqn):
        """Run ``pool add-host <pool_id> <nqn>`` and return (stdout, stderr).

        Registers a client NQN at pool level so it can connect to any
        DHCHAP-enabled volume in the pool.
        """
        cmd = f"{self.base_cmd} pool add-host {pool_id} {host_nqn}"
        out, err = self.exec_command(node, cmd)
        self.logger.info(
            f"[add_host_to_pool] pool={pool_id} nqn={host_nqn}: out={out!r}, err={err!r}")
        return out, err

    def remove_host_from_pool(self, node, pool_id, host_nqn):
        """Run ``pool remove-host <pool_id> <nqn>`` and return (stdout, stderr)."""
        cmd = f"{self.base_cmd} pool remove-host {pool_id} {host_nqn}"
        out, err = self.exec_command(node, cmd)
        self.logger.info(
            f"[remove_host_from_pool] pool={pool_id} nqn={host_nqn}: out={out!r}, err={err!r}")
        return out, err

    def add_host_to_lvol(self, node, lvol_id, host_nqn):
        """DEPRECATED: volume-level host management replaced by pool-level.
        Kept for backward compat — calls pool add-host would be needed instead.
        Returns (stdout, stderr).
        """
        self.logger.warning(
            f"[add_host_to_lvol] DEPRECATED — use add_host_to_pool instead. "
            f"lvol_id={lvol_id} nqn={host_nqn}")
        cmd = f"{self.base_cmd} volume add-host {lvol_id} {host_nqn}"
        out, err = self.exec_command(node, cmd)
        return out, err

    def remove_host_from_lvol(self, node, lvol_id, host_nqn):
        """DEPRECATED: volume-level host management replaced by pool-level.
        Returns (stdout, stderr).
        """
        self.logger.warning(
            f"[remove_host_from_lvol] DEPRECATED — use remove_host_from_pool instead. "
            f"lvol_id={lvol_id} nqn={host_nqn}")
        cmd = f"{self.base_cmd} volume remove-host {lvol_id} {host_nqn}"
        out, err = self.exec_command(node, cmd)
        return out, err

    def get_lvol_host_secret(self, node, lvol_id, host_nqn):
        """Run ``volume get-secret <id> <nqn>`` and return (stdout, stderr)."""
        cmd = f"{self.base_cmd} volume get-secret {lvol_id} {host_nqn}"
        out, err = self.exec_command(node, cmd)
        self.logger.info(
            f"[get_lvol_host_secret] {lvol_id} {host_nqn}: out={out!r}, err={err!r}")
        return out, err


def _compress_and_cleanup_old_dumps(log_dir, current_dump_dir, logger):
    """Compress placement/lvstore dump files and delete old compressed dumps.

    Only targets files inside ``node_dumps_*`` directories (placement dumps
    like ``distrib_*_map_*.txt`` and lvstore dumps like ``LVS_dump_*.txt``).
    Skips the *current* dump directory (just created, may still be validated).

    Called in a background thread after collect_outage_diagnostics() to keep
    NFS disk usage manageable during long stress tests.

    1. Gzip .txt files in old node_dumps_* dirs (the large placement/lvstore dumps).
    2. Delete .gz files older than 3 hours.

    Args:
        log_dir: Base NFS test log directory (docker_logs_path).
        current_dump_dir: The node_dumps_* directory just created (skip it).
        logger: Logger instance.
    """
    if not log_dir or not os.path.isdir(log_dir):
        return
    cutoff_time = time.time() - (3 * 3600)

    compressed_count = 0
    freed_bytes = 0
    deleted_count = 0
    deleted_bytes = 0

    # Find all node_dumps_* directories in the base log dir
    try:
        entries = os.listdir(log_dir)
    except OSError as exc:
        logger.warning(f"[dump-compress] cannot list {log_dir}: {exc}")
        return

    current_abs = os.path.abspath(current_dump_dir) if current_dump_dir else None

    for entry in entries:
        if not entry.startswith("node_dumps_"):
            continue
        dump_path = os.path.join(log_dir, entry)
        if not os.path.isdir(dump_path):
            continue
        # Skip the directory we just created
        if current_abs and os.path.abspath(dump_path) == current_abs:
            continue

        for root, _dirs, files in os.walk(dump_path):
            for fname in files:
                fpath = os.path.join(root, fname)

                # Phase 1: Compress .txt dump files (placement + lvstore dumps)
                if fname.endswith('.txt') and not fname.endswith('.gz'):
                    try:
                        size = os.path.getsize(fpath)
                        if size == 0:
                            continue
                        with open(fpath, 'rb') as f_in:
                            with gzip.open(fpath + '.gz', 'wb', compresslevel=6) as f_out:
                                shutil.copyfileobj(f_in, f_out)
                        os.remove(fpath)
                        compressed_count += 1
                        freed_bytes += size
                    except Exception as exc:
                        logger.warning(f"[dump-compress] compress failed {fpath}: {exc}")

                # Phase 2: Delete old compressed dumps
                elif fname.endswith('.gz'):
                    try:
                        mtime = os.path.getmtime(fpath)
                        if mtime < cutoff_time:
                            size = os.path.getsize(fpath)
                            os.remove(fpath)
                            deleted_count += 1
                            deleted_bytes += size
                    except Exception as exc:
                        logger.warning(f"[dump-compress] delete failed {fpath}: {exc}")

    if compressed_count or deleted_count:
        logger.info(
            f"[dump-compress] Compressed {compressed_count} dump files "
            f"({freed_bytes / (1024**3):.2f} GB), "
            f"deleted {deleted_count} old .gz dumps "
            f"({deleted_bytes / (1024**3):.2f} GB)"
        )

# Which pods' logs are collected into the run folder.
#
# An allowlist, not a denylist, and deliberately: a namespace sweep on these
# clusters is ~60 pods and the per-container follow streams are not free. The
# cost of that choice is that a component missing from this tuple is invisible
# in the evidence, which is exactly what happened to the pNFS metadata server
# -- run 43965211786 failed BECAUSE the MDS restarted, and shipped sixty pod
# directories without a single MDS log in them.
#
# One copy. This lived in three places, identical, and a prefix added to one
# of them would have been silently missed by the other two.
K8S_LOG_POD_PREFIXES = (
    "simplyblock-admin-control",
    "simplyblock-csi-controller",
    "simplyblock-csi-mds-proxy",      # per-node proxy to the MDS guest
    "simplyblock-csi-node",
    "simplyblock-fdb-",
    "simplyblock-manager",
    "simplyblock-mgmt-api-job",
    "simplyblock-monitoring",
    "simplyblock-operator",
    "simplyblock-pnfs-mds",           # the MDS guest itself: one per cluster,
                                      # in the data path of every pNFS volume
    "simplyblock-prometheus",
    "simplyblock-storage-node-controller",
    "simplyblock-storage-node-ds",
    "simplyblock-tasks",
    "simplyblock-webappapi",
    "snode-spdk-pod",
    "fio-",
)


class RunnerK8sLog:
    """
    RunnerLog: A utility class for managing Kubernetes pod logging and debugging.

    Methods:
        - start_logging(): Starts continuous logging for running Kubernetes pods.
        - restart_logging(): Restarts logging after an outage.
        - stop_logging(): Stops all running log sessions.
        - store_pod_descriptions(): Saves 'kubectl describe' outputs for all running pods.
        - get_running_pods(): Fetches all currently running pods in a namespace.
    """

    def __init__(self, namespace="simplyblock", log_dir="/var/logs", test_name="test_run"):
        """
        Initialize the RunnerLog class.

        Args:
            namespace (str): Kubernetes namespace.
            log_dir (str): Directory to store log files.
            test_name (str): Name of the test or session.
        """
        self.namespace = namespace
        self.log_dir = log_dir
        self.test_name = test_name
        self._monitor_thread = None
        self._monitor_stop_flag = threading.Event()
        self._pod_container_map = {}
        # Track active log files and their tmux sessions for health checking
        self._active_log_streams = {}  # key -> {"file": path, "session": name, "last_size": int}
        self._resource_monitor_thread = None
        self._resource_monitor_stop = threading.Event()
        self.logger = setup_logger(__name__)

        # Ensure log directory exists
        os.makedirs(self.log_dir, exist_ok=True)

        self._check_and_install_tmux()

    def _check_and_install_tmux(self):
        """
        Check if tmux is installed on the runner. If not, install it.
        """
        try:
            subprocess.run(["tmux", "-V"], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            print("tmux is already installed.")
        except (subprocess.CalledProcessError, FileNotFoundError):
            print("tmux is not installed. Installing now...")
            # Bounded, and it picks the package manager rather than chaining
            # on failure -- an unbounded apt-get update on a node with no repo
            # is what turned one diagnostic into an 18-minute stall per node.
            install_cmd = ("sudo timeout 60 sh -c 'for m in dnf yum apt-get; "
                           "do command -v $m >/dev/null 2>&1 && exec $m "
                           "install -y tmux; done' >/dev/null 2>&1 || true")
            subprocess.run(install_cmd, shell=True, check=True)
            print("tmux installed successfully.")

    def generate_random_string(self, length=6):
        """Generate a random string of uppercase letters and digits."""
        return ''.join(random.choices(string.ascii_uppercase + string.digits, k=length))

    def get_running_pods(self):
        """
        Fetch running pods in the specified namespace.

        Returns:
            list: A list of running pod names.
        """
        try:
            self.logger.info("getting running pods: ")
            cmd = ["kubectl", "get", "pods", "-n", self.namespace, "--no-headers", "-o", "custom-columns=:metadata.name"]
            output = subprocess.check_output(cmd, universal_newlines=True).strip()
            self.logger.info(f"getting running pods: {output}")
            return output.split("\n") if output else []
        except subprocess.CalledProcessError as e:
            print(f"Error fetching running pods: {e}")
            return []

    def start_logging(self):
        """
        Start continuous logging for all running Kubernetes pods (before outage).
        """
        self._log_pods("before_outage")

    def restart_logging(self):
        """
        Restart Kubernetes logging after an outage (after outage).
        """
        self._log_pods("after_outage")

    def _log_pods(self, outage_type):
        """
        Internal method to start logging for Kubernetes pods and all their containers.

        Args:
            outage_type (str): "before_outage" or "after_outage".
        """
        pods = self.get_running_pods()
        if not pods:
            print(f"No running pods found for logging ({outage_type}).")
            return

        for pod in pods:
            # Filter pods based on prefixes
            if not pod.startswith(K8S_LOG_POD_PREFIXES):
                continue

            # Get all containers in the pod
            container_list_cmd = ["kubectl", "get", "pod", pod, "-n", self.namespace, "-o", "jsonpath={.spec.containers[*].name}"]
            try:
                containers = subprocess.check_output(container_list_cmd, universal_newlines=True).strip().split()
            except subprocess.CalledProcessError as e:
                self.logger.info(f"Error fetching containers for pod {pod}: {e}")
                continue

            # Per-pod subdirectory
            pod_log_dir = os.path.join(self.log_dir, pod)
            os.makedirs(pod_log_dir, exist_ok=True)

            for container in containers:
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                log_file = f"{pod_log_dir}/{container}_{self.test_name}_{timestamp}_{outage_type}.log"
                session_name = f"{pod}_{container}_logs_{self.generate_random_string()}"
                container_id = self._get_container_id(pod, container)
                key = f"{pod}:{container}"

                # Kill any existing stream for this container to avoid duplicates
                existing = self._active_log_streams.get(key)
                if existing and existing.get("session"):
                    try:
                        subprocess.run(
                            ["tmux", "kill-session", "-t", existing["session"]],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                        )
                        self.logger.info(f"Killed old tmux session '{existing['session']}' for {key}")
                    except Exception:
                        pass

                self._pod_container_map[key] = container_id

                command_logs = [
                    "tmux", "new-session", "-d", "-s", session_name,
                    "bash", "-c",
                    f"kubectl logs --follow {pod} -c {container} -n {self.namespace} > {log_file} 2>&1"
                ]
                self.logger.info(" ".join(command_logs))

                subprocess.Popen(command_logs)
                self._active_log_streams[key] = {
                    "file": log_file,
                    "session": session_name,
                    "last_size": 0,
                }
                self.logger.info(f"Started logging for pod '{pod}', container '{container}' ({outage_type}), logs stored at {log_file}.")

            # Capture init container logs (one-shot, they're already completed)
            try:
                init_containers = subprocess.check_output(
                    ["kubectl", "get", "pod", pod, "-n", self.namespace,
                     "-o", "jsonpath={.spec.initContainers[*].name}"],
                    universal_newlines=True,
                ).strip().split()
            except subprocess.CalledProcessError:
                init_containers = []

            for ic in init_containers:
                if not ic:
                    continue
                ic_timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                ic_log_file = f"{pod_log_dir}/{ic}_{self.test_name}_{ic_timestamp}_init.log"
                try:
                    subprocess.run(
                        f"kubectl logs {pod} -c {ic} -n {self.namespace}"
                        f" > {ic_log_file} 2>&1",
                        shell=True, timeout=60,
                    )
                except Exception as e:
                    self.logger.warning(f"Failed to capture init container logs for {pod}:{ic}: {e}")


    def stop_logging(self):
        """Stop all Kubernetes logging processes with graceful shutdown."""
        # Send C-c to each tmux session so kubectl can flush its buffer
        try:
            result = subprocess.run(
                ["tmux", "list-sessions", "-F", "#{session_name}"],
                capture_output=True, text=True,
            )
            if result.returncode == 0:
                for session in result.stdout.splitlines():
                    session = session.strip()
                    if session:
                        subprocess.run(
                            ["tmux", "send-keys", "-t", session, "C-c", ""],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                        )
        except Exception:
            pass

        # Give kubectl processes a moment to flush and exit
        time.sleep(3)

        subprocess.run(
            ["tmux", "kill-server"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        self.logger.info("Stopped all Kubernetes logging processes.")

    def collect_final_k8s_logs(self):
        """One-shot kubectl logs for all containers — safety net at test end.

        This is the K8s equivalent of
        ``SshUtils.collect_final_docker_logs_simple()``.  It captures the
        complete final state of every container's logs independent of the
        follow-stream mechanism, so even if a tmux session crashed between
        polls those logs are not lost.
        """

        pods = self.get_running_pods()
        if not pods:
            self.logger.warning("[final-logs] No running pods found")
            return

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

        for pod in pods:
            if not pod.startswith(K8S_LOG_POD_PREFIXES):
                continue

            pod_log_dir = os.path.join(self.log_dir, pod)
            os.makedirs(pod_log_dir, exist_ok=True)

            # Discover regular containers
            try:
                containers = subprocess.check_output(
                    ["kubectl", "get", "pod", pod, "-n", self.namespace,
                     "-o", "jsonpath={.spec.containers[*].name}"],
                    universal_newlines=True,
                ).strip().split()
            except subprocess.CalledProcessError:
                containers = []

            # Discover init containers
            try:
                init_containers = subprocess.check_output(
                    ["kubectl", "get", "pod", pod, "-n", self.namespace,
                     "-o", "jsonpath={.spec.initContainers[*].name}"],
                    universal_newlines=True,
                ).strip().split()
            except subprocess.CalledProcessError:
                init_containers = []

            # Capture current logs for all containers (one-shot, no --follow)
            for container in containers:
                if not container:
                    continue
                log_file = f"{pod_log_dir}/{container}_{self.test_name}_{timestamp}_final.log"
                try:
                    subprocess.run(
                        f"kubectl logs {pod} -c {container} -n {self.namespace}"
                        f" --timestamps > {log_file} 2>&1",
                        shell=True, timeout=120,
                    )
                except Exception as exc:
                    self.logger.warning(f"[final-logs] Failed for {pod}:{container}: {exc}")

                # Also capture --previous logs if available
                prev_file = f"{pod_log_dir}/{container}_{self.test_name}_{timestamp}_final_previous.log"
                try:
                    subprocess.run(
                        f"kubectl logs --previous {pod} -c {container}"
                        f" -n {self.namespace} > {prev_file} 2>&1",
                        shell=True, timeout=120,
                    )
                    if os.path.exists(prev_file) and os.path.getsize(prev_file) == 0:
                        os.remove(prev_file)
                except Exception:
                    pass

            # Capture init container logs (one-shot, they're completed)
            for ic in init_containers:
                if not ic:
                    continue
                ic_file = f"{pod_log_dir}/{ic}_{self.test_name}_{timestamp}_init.log"
                try:
                    subprocess.run(
                        f"kubectl logs {pod} -c {ic} -n {self.namespace}"
                        f" > {ic_file} 2>&1",
                        shell=True, timeout=60,
                    )
                except Exception as exc:
                    self.logger.warning(f"[final-logs] Failed for init {pod}:{ic}: {exc}")

            # Capture pod describe
            describe_file = f"{pod_log_dir}/{pod}_{self.test_name}_{timestamp}_final_describe.log"
            try:
                with open(describe_file, "w") as f:
                    subprocess.run(
                        ["kubectl", "describe", "pod", pod, "-n", self.namespace],
                        stdout=f, stderr=subprocess.STDOUT, timeout=60,
                    )
            except Exception as exc:
                self.logger.warning(f"[final-logs] describe failed for {pod}: {exc}")

        self.logger.info(f"[final-logs] Captured final logs for {len(pods)} pods")

    def store_pod_descriptions(self):
        """
        Store 'kubectl describe' outputs for all running pods.
        """
        pods = self.get_running_pods()
        if not pods:
            print("No running pods found for descriptions.")
            return

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

        for pod in pods:
            describe_file = f"{self.log_dir}/{pod}_{self.test_name}_{timestamp}_describe.log"
            describe_command = ["kubectl", "describe", "pod", pod, "-n", self.namespace]

            with open(describe_file, "w") as f:
                subprocess.run(describe_command, stdout=f, stderr=subprocess.STDOUT)

            print(f"Stored pod description for '{pod}' at {describe_file}.")

    def _get_container_id(self, pod, container):
        try:
            cmd = [
                "kubectl", "get", "pod", pod, "-n", self.namespace,
                "-o", f"jsonpath={{.status.containerStatuses[?(@.name=='{container}')].containerID}}"
            ]
            output = subprocess.check_output(cmd, universal_newlines=True).strip()
            return output.split("//")[-1] if output else None
        except subprocess.CalledProcessError:
            return None

    def _start_log_stream(self, pod, container, suffix, key=None):
        """Start a ``kubectl logs --follow`` tmux session for a container.

        Returns the (log_file, session_name) pair and registers the stream
        in ``_active_log_streams`` for health-checking.
        """
        if key is None:
            key = f"{pod}:{container}"
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        pod_log_dir = os.path.join(self.log_dir, pod)
        os.makedirs(pod_log_dir, exist_ok=True)
        log_file = f"{pod_log_dir}/{container}_{self.test_name}_{timestamp}_{suffix}.log"
        err_file = f"{log_file}.stderr"
        session_name = f"{pod}_{container}_{suffix}_{self.generate_random_string()}"

        # stderr goes to its OWN file, never into the log.
        #
        # This used to be `> {log_file} 2>&1`, and when kubectl could not
        # start -- "failed to create fsnotify watcher: too many open files"
        # -- that message was written INTO the log file. The result was a
        # 54-byte file named exactly like a real SPDK log, sitting on the
        # share as if it were evidence. It cost two investigations: 35 of 47
        # captures in run 45994302851, and six files in 46070614145 that had
        # to be ruled out as a second node failure before the real defect
        # could be found.
        #
        # It also defeated the health check below. The stub made the file
        # grow from 0 to 54 bytes, so `current_size > last_size` was true on
        # the first poll and the stream was marked healthy -- a stream that
        # had never started. With stderr split out the log file stays at 0,
        # the stale counter advances, and the stream is restarted.
        cmd = [
            "tmux", "new-session", "-d", "-s", session_name,
            "bash", "-c",
            (f"kubectl logs --follow --tail=0 {pod} -c {container}"
             f" -n {self.namespace} > {log_file} 2> {err_file}"),
        ]
        subprocess.Popen(cmd)
        self._active_log_streams[key] = {
            "file": log_file,
            "err": err_file,
            "session": session_name,
            "last_size": 0,
            "stale_checks": 0,
            "reported_err": False,
        }
        return log_file, session_name

    def _capture_previous_logs(self, pod, container):
        """Save ``kubectl logs --previous`` for a container that just restarted.

        This captures logs from the terminated container instance that would
        otherwise be lost once the kubelet evicts them.
        """
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        pod_log_dir = os.path.join(self.log_dir, pod)
        os.makedirs(pod_log_dir, exist_ok=True)
        prev_log = f"{pod_log_dir}/{container}_{self.test_name}_{timestamp}_previous.log"
        # stderr is captured, not redirected into prev_log. The old form was
        # `> {prev_log} 2>&1`, which turned "previous terminated container
        # not found" or an fsnotify failure into a short file named like a
        # log. The size check below passed it, because an error message is
        # not empty -- so the share ended up holding stubs that read as
        # evidence. See _start_log_stream for what that cost.
        cmd = (
            f"kubectl logs --previous {pod} -c {container}"
            f" -n {self.namespace} > {prev_log}"
        )
        try:
            res = subprocess.run(cmd, shell=True, timeout=120,
                                 stderr=subprocess.PIPE, text=True)
            fsize = os.path.getsize(prev_log) if os.path.exists(prev_log) else 0
            err = " ".join((res.stderr or "").split())[:300]
            if res.returncode == 0 and fsize > 0:
                print(f"[K8s] Saved previous-container logs for {pod}:{container} ({fsize} bytes)")
            else:
                # Nothing usable. Remove it rather than leave a file that
                # looks like a capture; say why, so a missing log is a
                # reported fact and not a silent gap.
                try:
                    os.remove(prev_log)
                except OSError:
                    pass
                print(f"[K8s] No --previous logs for {pod}:{container} "
                      f"(rc={res.returncode}, {fsize}B){': ' + err if err else ''}")
        except Exception as exc:
            print(f"[K8s] Could not capture --previous logs for {pod}:{container}: {exc}")

    @staticmethod
    def _stream_stderr(stream_info, limit=300):
        """First line of a follow-stream's stderr file, or "".

        Reading this is what turns "the log is empty" into "kubectl could
        not start, and here is what it said".
        """
        path = stream_info.get("err")
        if not path or not os.path.exists(path):
            return ""
        try:
            with open(path, "r", errors="replace") as fh:
                return " ".join(fh.read(limit).split())
        except OSError:
            return ""

    def _is_tmux_session_alive(self, session_name):
        """Return True if a tmux session with *session_name* exists."""
        try:
            result = subprocess.run(
                ["tmux", "has-session", "-t", session_name],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
            return result.returncode == 0
        except Exception:
            return False

    def monitor_pod_logs(self, poll_interval=60):
        """
        Continuously monitor running pods and their containers for restarts
        **and** stale follow-streams.

        Detects two failure modes:
          1. Container restart (container ID changed) → capture ``--previous``
             logs from the old instance, then start a new follow stream.
          2. Stale follow-stream (tmux session died or log file stopped
             growing while the container is still running) → restart the
             ``kubectl logs --follow`` stream.
        """


        # Number of consecutive stale checks before restarting a stream.
        # With poll_interval=60s, 2 means the file hasn't grown for ~2 min.
        STALE_THRESHOLD = 2

        def _monitor():
            while not self._monitor_stop_flag.is_set():
                pods = self.get_running_pods()
                for pod in pods:
                    if not pod.startswith(K8S_LOG_POD_PREFIXES):
                        continue

                    cmd = ["kubectl", "get", "pod", pod, "-n", self.namespace,
                        "-o", "jsonpath={.spec.containers[*].name}"]
                    try:
                        containers = subprocess.check_output(cmd, universal_newlines=True).strip().split()
                    except subprocess.CalledProcessError:
                        continue

                    for container in containers:
                        key = f"{pod}:{container}"
                        current_id = self._get_container_id(pod, container)
                        prev_id = self._pod_container_map.get(key)

                        if not current_id:
                            continue

                        # --- Case 1: container restarted (new ID) ---
                        if current_id != prev_id:
                            self._pod_container_map[key] = current_id

                            # Capture previous container's logs before they're lost
                            if prev_id is not None:
                                self._capture_previous_logs(pod, container)

                            log_file, session_name = self._start_log_stream(
                                pod, container, "restart", key=key,
                            )
                            print(f"[K8s] Restarted log collection for {pod}:{container} "
                                  f"due to new container instance.")
                            continue

                        # --- Case 2: follow-stream health check ---
                        stream_info = self._active_log_streams.get(key)
                        if stream_info is None:
                            continue

                        # Check if the tmux session is alive and the file is growing
                        session_alive = self._is_tmux_session_alive(stream_info["session"])
                        try:
                            current_size = os.path.getsize(stream_info["file"]) if os.path.exists(stream_info["file"]) else 0
                        except OSError:
                            current_size = 0

                        if session_alive and current_size > stream_info["last_size"]:
                            # Stream is healthy
                            stream_info["last_size"] = current_size
                            stream_info["stale_checks"] = 0
                        else:
                            stream_info["stale_checks"] = stream_info.get("stale_checks", 0) + 1
                            if stream_info["stale_checks"] >= STALE_THRESHOLD:
                                reason = "tmux session dead" if not session_alive else "log file not growing"
                                # Say WHY, when kubectl told us. A stream that
                                # never started looks identical to a quiet
                                # container unless its stderr is read out.
                                detail = self._stream_stderr(stream_info)
                                if detail and not stream_info.get("reported_err"):
                                    stream_info["reported_err"] = True
                                    print(f"[K8s] follow-stream for {key} failed to "
                                          f"start: {detail}")
                                print(f"[K8s] Stale follow-stream for {key} ({reason}), restarting...")

                                # Kill old tmux session if still lingering
                                try:
                                    subprocess.run(
                                        ["tmux", "kill-session", "-t", stream_info["session"]],
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                    )
                                except Exception:
                                    pass

                                self._start_log_stream(pod, container, "restart", key=key)

                time.sleep(poll_interval)

        self._monitor_thread = threading.Thread(target=_monitor, daemon=True)
        self._monitor_thread.start()
        print("Started background K8s log monitor.")

    def stop_log_monitor(self):
        if self._monitor_thread and self._monitor_thread.is_alive():
            self._monitor_stop_flag.set()
            self._monitor_thread.join(timeout=10)
            print("K8s log monitor thread stopped.")

    def start_resource_monitor(self, poll_interval=60):
        """Start a background thread that periodically runs kubectl top pod/node.

        Appends timestamped output to ``kubectl_top_resources.log`` in the
        test's log directory every *poll_interval* seconds.  Errors (e.g.
        metrics-server not ready) are captured in the log — they never crash
        the test.
        """
        log_file = os.path.join(self.log_dir, "kubectl_top_resources.log")

        def _monitor():
            while not self._resource_monitor_stop.is_set():
                timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

                # kubectl top node
                try:
                    node_result = subprocess.run(
                        ["kubectl", "top", "node", "--no-headers"],
                        capture_output=True, text=True, timeout=30,
                    )
                    node_out = node_result.stdout.strip()
                    node_err = node_result.stderr.strip()
                except subprocess.TimeoutExpired:
                    node_out, node_err = "", "TIMEOUT"
                except Exception as exc:
                    node_out, node_err = "", str(exc)

                # kubectl top pod -A
                try:
                    pod_result = subprocess.run(
                        ["kubectl", "top", "pod", "-A", "--no-headers"],
                        capture_output=True, text=True, timeout=30,
                    )
                    pod_out = pod_result.stdout.strip()
                    pod_err = pod_result.stderr.strip()
                except subprocess.TimeoutExpired:
                    pod_out, pod_err = "", "TIMEOUT"
                except Exception as exc:
                    pod_out, pod_err = "", str(exc)

                try:
                    with open(log_file, "a") as fh:
                        fh.write(f"\n{'=' * 80}\n")
                        fh.write(f"[{timestamp}] kubectl top node\n")
                        fh.write(f"{'=' * 80}\n")
                        if node_out:
                            fh.write(node_out + "\n")
                        if node_err:
                            fh.write(f"STDERR: {node_err}\n")

                        fh.write(f"\n{'-' * 80}\n")
                        fh.write(f"[{timestamp}] kubectl top pod -A\n")
                        fh.write(f"{'-' * 80}\n")
                        if pod_out:
                            fh.write(pod_out + "\n")
                        if pod_err:
                            fh.write(f"STDERR: {pod_err}\n")
                except Exception:
                    pass  # never crash the monitor on write failure

                self._resource_monitor_stop.wait(timeout=poll_interval)

        self._resource_monitor_stop.clear()
        self._resource_monitor_thread = threading.Thread(
            target=_monitor, name="K8sResourceMonitor", daemon=True,
        )
        self._resource_monitor_thread.start()
        self.logger.info(
            f"Started K8s resource monitor (interval={poll_interval}s, "
            f"log={log_file})"
        )

    def stop_resource_monitor(self):
        """Stop the background kubectl-top resource monitor thread."""
        if self._resource_monitor_thread and self._resource_monitor_thread.is_alive():
            self._resource_monitor_stop.set()
            self._resource_monitor_thread.join(timeout=10)
            self.logger.info("K8s resource monitor thread stopped.")

def _rid(n=6):
    import random
    import string
    letters = string.ascii_uppercase
    digits = string.digits
    return random.choice(letters) + ''.join(random.choices(letters + digits, k=n-1))