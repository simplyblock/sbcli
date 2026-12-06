import contextlib
import functools
import glob
import hashlib
import json
import logging
import math
import os
import random
import re
import socket
import string
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any, NamedTuple

import urllib3
from docker.errors import APIError, DockerException, ImageNotFound, NotFound
from jinja2 import Environment, FileSystemLoader, StrictUndefined
from kubernetes import client, config
from kubernetes.client import (
    ApiException,
    V1ConfigMapVolumeSource,
    V1Container,
    V1Deployment,
    V1DeploymentSpec,
    V1EnvVar,
    V1LabelSelector,
    V1ObjectMeta,
    V1PodSpec,
    V1PodTemplateSpec,
    V1ResourceRequirements,
    V1Volume,
    V1VolumeMount,
)
from kubernetes.stream import stream
from prettytable import PrettyTable
from pydantic import Field, SecretStr
from tenacity import (
    Retrying,
    before_sleep_log,
    retry_if_exception,
    stop_after_attempt,
    wait_fixed,
)

import docker
from docker import DockerClient
from simplyblock_core import constants
from simplyblock_core.models.nvme_device import NVMeDevice
from simplyblock_web import node_utils

from ..models.mgmt_node import MgmtNode
from . import host_network
from . import pci as pci_utils
from . import shell as shell_utils
from .helpers import parse_thread_siblings_list

CONFIG_KEYS = [
    "app_thread_core",
    "jm_cpu_core",
    "poller_cpu_cores",
    "alceml_cpu_cores",
    "alceml_worker_cpu_cores",
    "distrib_cpu_cores",
    "jc_singleton_core",
]

UUID_PATTERN = re.compile(r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')
NQN_PATTERN = re.compile(
    r'nqn\.'
    r'\d{4}-\d{2}'
    r'\.'
    r'(?:[a-zA-Z0-9](?:[a-zA-Z0-9\-]{0,61}[a-zA-Z0-9])?\.)*'
    r'[a-zA-Z]{2,}'
    r'(?::[a-zA-Z0-9.\-:_]+)?'  # optional unique name
)

ALERT_RESOURCES_FILE = "alert_resources.yaml"
ALERTS_TEMPLATE_FOLDER = "simplyblock_core/scripts/alerting/"
SCRIPTS_FOLDER = "simplyblock_core/scripts/"

# Provisioning files for the cluster event log alerts (`cluster event-alerts`).
EVENT_ALERT_RULES_FILE = "event_alert_rules.yaml"
EVENT_ALERT_DATASOURCE_FILE = "datasource-events.yml"


#: An NVMe Qualified Name, as a type. Declaring a field with this rather than
#: ``str`` is what makes the format part of the model instead of a check each
#: caller has to remember; ``NQN_PATTERN`` stays for the paths that validate
#: imperatively.
NQN = Annotated[str, Field(pattern=NQN_PATTERN)]

#: A Kubernetes object name that is also a DNS label, as a Service's is.
K8S_DNS_LABEL = Annotated[str, Field(pattern=r'^[a-z]([-a-z0-9]*[a-z0-9])?$', max_length=63)]
#: A Kubernetes object name that is a DNS subdomain, as a Secret's is.
K8S_DNS_SUBDOMAIN = Annotated[str, Field(
    pattern=r'^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$', max_length=253)]


def thread_safe_cache(func):
    """``functools.cache``, but safe to use for a lazily-built process-local
    singleton under free-threaded (PEP 703) CPython.

    ``functools.cache``/``lru_cache`` do not serialize concurrent cache
    misses on that build: two threads racing an uncached call each run the
    wrapped function and get back two distinct objects, instead of one
    winning and the other reusing its result (confirmed directly, same
    interpreter: 50 threads racing a cold ``functools.cache`` each executed
    the wrapped function and got 50 distinct objects back). For a cheap,
    pure function that doesn't matter; for something that builds a
    singleton meant to be shared -- a client, a connection pool, anything
    whose whole point is "build this once" -- a concurrent miss means
    *several* get built and only one is kept, and the discarded ones (and
    whatever they opened) can outlive the call that built them. That's the
    mechanism behind SFAM-2864's second leak: concurrent callers racing a
    cold ``get_k8s_core_client()`` right after a restart, each building its
    own ``ApiClient``/``Configuration``/connection pool.

    Double-checked locking: the fast path (the common case, a populated
    cache) takes no lock at all; only a genuine miss pays for one, and only
    one caller ever runs ``func`` for a given set of arguments.
    """
    cache: dict = {}
    lock = threading.Lock()
    sentinel = object()

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        key = (args, tuple(sorted(kwargs.items())))
        result = cache.get(key, sentinel)
        if result is sentinel:
            with lock:
                result = cache.get(key, sentinel)
                if result is sentinel:
                    result = cache[key] = func(*args, **kwargs)
        return result

    wrapper.cache_clear = cache.clear  # type: ignore[attr-defined]  # mirrors functools.cache's interface
    return wrapper


def get_env_var(name, default=None, is_required=False):
    if not name:
        logger.warning("Invalid env var name %s", name)
        return False
    if name not in os.environ and is_required:
        logger.error("env value is required: %s" % name)
        raise Exception("env value is required: %s" % name)
    return os.environ.get(name, default)


def get_baseboard_sn():
    # out, _, _ = shell_utils.run_command("dmidecode -s baseboard-serial-number")
    return get_system_id()


def get_system_id():
    out, _, _ = shell_utils.run_command("dmidecode -s system-uuid")
    return out


def get_hostname():
    out, _, _ = shell_utils.run_command("hostname -s")
    return out


def get_ips():
    out, _, _ = shell_utils.run_command("hostname -I")
    return out


def get_system_cpus():
    out, _, _ = shell_utils.run_command("lscpu -p=CPU,NODE")
    return out


def get_nvme_info(dev_name):
    out, _, _ = shell_utils.run_command(f"udevadm info --query=all --name=/dev/{dev_name}")
    return out


def get_nics_data():
    logger.debug("function:get_nics_data start")
    out, err, rc = shell_utils.run_command(host_network.host_command("ip -j address show"))
    if rc != 0:
        logger.error(err)
        return []
    data = json.loads(out)

    def _get_ip4_address(list_of_addr):
        if list_of_addr:
            for data in list_of_addr:
                if data['family'] == 'inet':
                    return data['local']
        return ""

    devices = {i["ifname"]: i for i in data}
    iface_list = {}
    for nic in devices:
        device = devices[nic]
        iface = {
            'name': device['ifname'],
            'ip': _get_ip4_address(device['addr_info']),
            'status': device['operstate'],
            'net_type': device['link_type']}
        iface_list[nic] = iface
        if "altnames" in device and len(device["altnames"]) > 0:
            for altname in device["altnames"]:
                altname_info = iface
                altname_info["name"] = altname
                iface_list[altname] = altname_info
    logger.debug("function:get_nics_data end")
    return iface_list


def get_iface_ip(ifname):
    if not ifname:
        return False
    out = get_nics_data()
    if out and ifname in out:
        return out[ifname]['ip']
    return False


def print_table(data: list, title=None, unwrap_secrets: bool = False):
    if not data:
        return ""

    x = PrettyTable(field_names=data[0].keys(), max_width=70, title=title)
    x.align = 'l'
    for node_data in data:
        row = []
        for key in node_data:
            value = node_data[key]
            if isinstance(value, SecretStr):
                value = value.get_secret_value() if unwrap_secrets else str(value)
            row.append(value)
        x.add_row(row)
    return x.__str__()


_humanbytes_parameter = {
    'si': (10, 3, math.log10, ''),
    'iec': (2, 10, math.log2, 'i'),
    'jedec': (2, 10, math.log2, ''),
}


def humanbytes(size: int, mode: str = 'iec') -> str:  # show size using 1024 base
    """Return the given bytes as a human friendly including the appropriate unit."""
    if not size or size < 0:
        return '0 B'

    base, exponent, log, infix = _humanbytes_parameter[mode]

    prefixes = ['', 'k' if mode == 'si' else 'K', 'M', 'G', 'T', 'P', 'E', 'Z']
    exponent_multiplier = min(int(log(size) / exponent), len(prefixes) - 1)

    size_in_unit = size / (base ** (exponent * exponent_multiplier))
    prefix = prefixes[exponent_multiplier]

    return f"{size_in_unit:.1f} {prefix}{infix if prefix else ''}B"


def generate_string(length):
    return ''.join(random.SystemRandom().choice(
        string.ascii_letters + string.digits) for _ in range(length))


def get_docker_client(cluster_id=None):
    from simplyblock_core.db_controller import DBController
    db_controller = DBController()
    nodes = db_controller.get_mgmt_nodes(cluster_id)
    if not nodes and cluster_id:
        # Management nodes belong to the deployment, not to one cluster: only
        # the first cluster's bootstrap records one, so a cluster attached
        # later with `cluster add` has none of its own. Any of them reaches
        # the same swarm.
        nodes = db_controller.get_mgmt_nodes()
    if not nodes:
        raise RuntimeError("No mgmt nodes was found in the cluster!")

    for node in nodes:
        if node.status == MgmtNode.STATUS_ONLINE:
            try:
                return docker.DockerClient(base_url=f"tcp://{node.docker_ip_port}", version="auto")
            except Exception as e:
                logger.error(e)
                continue
    raise RuntimeError("No docker client found for this cluster")


def get_k8s_node_ip():
    from simplyblock_core.db_controller import DBController
    db_controller = DBController()
    nodes = db_controller.get_mgmt_nodes()

    if not nodes:
        logger.error("No mgmt nodes was found in the cluster!")
        return False

    for node in nodes:
        return node.mgmt_ip


def dict_agg(data, mean=False, keys=None):
    out: dict = {}
    if not keys and data:
        keys = data[0].keys()
    for d in data:
        for key in keys:
            if isinstance(d[key], int) or isinstance(d[key], float):
                if key in out:
                    out[key] += d[key]
                else:
                    out[key] = d[key]
    if out and mean:
        count = len(data)
        if count > 1:
            for key in out:
                out[key] = int(out[key] / count)
    return out


def get_weights(node_stats, cluster_stats):
    """"
    node_st = {
            "lvol": len(node.lvols),
            "cpu": cpuinfo.get_cpu_info()['count']*cpuinfo.get_cpu_info()['hz_advertised'][0],
            "r_io": 0,
            "w_io": 0,
            "r_b": 0,
            "w_b": 0}
    """

    def _normalize_w(key, v):
        if key in constants.weights:
            return round(((v * constants.weights[key]) / 100), 2)
        else:
            return v

    def _get_key_w(node_id, key):
        w = 0
        if cluster_stats[key] > 0:
            w = (cluster_stats[key] / node_stats[node_id][key]) * 10
            # if key in ["lvol", "r_io", "w_io", "r_b", "w_b"]:  # get reverse value
            #     w = (cluster_stats[key]/node_stats[node_id][key]) * 100
        return w

    out: dict = {}
    heavy_node_w = 0
    heavy_node_id = None
    for node_id in node_stats:
        out[node_id] = {}
        total = 0
        for key in cluster_stats:
            w = _get_key_w(node_id, key)
            w = _normalize_w(key, w)
            out[node_id][key] = w
            total += w
        out[node_id]['total'] = int(total)
        if total > heavy_node_w:
            heavy_node_w = total
            heavy_node_id = node_id

    if heavy_node_id:
        out[heavy_node_id]['total'] *= 5

    return out


def print_table_dict(node_stats):
    d = []
    for node_id in node_stats:
        data = {"node_id": node_id}
        data.update(node_stats[node_id])
        d.append(data)
    print(print_table(d))


def generate_rpc_user_and_pass() -> tuple[str, SecretStr]:
    def _generate_string(length):
        return ''.join(random.SystemRandom().choice(
            string.ascii_letters + string.digits) for _ in range(length))

    return _generate_string(8), SecretStr(_generate_string(16))


def parse_history_param(history_string):
    if not history_string:
        logger.error("Invalid history value")
        return False

    # process history
    results = re.search(r'^(\d+[hmd])(\d+[hmd])?$', history_string.lower())
    if not results:
        logger.error(f"Error parsing history string: {history_string}")
        logger.info("History format: xxdyyh , e.g: 1d12h, 1d, 2h, 1m")
        return False

    history_in_seconds = 0
    for s in results.groups():
        if not s:
            continue
        ind = s[-1]
        v = int(s[:-1])
        if ind == 'd':
            history_in_seconds += v * (60 * 60 * 24)
        if ind == 'h':
            history_in_seconds += v * (60 * 60)
        if ind == 'm':
            history_in_seconds += v * 60

    records_number = int(history_in_seconds / 5)
    return records_number


def process_records(records, records_count, keys=None):
    # combine records
    if not records:
        return []

    records_count = min(records_count, len(records))

    data_per_record = int(len(records) / records_count)
    new_records = []
    for i in range(records_count):
        first_index = i * data_per_record
        last_index = (i + 1) * data_per_record
        last_index = min(last_index, len(records))
        sl = records[first_index:last_index]
        rec = dict_agg(sl, mean=True, keys=keys)
        new_records.append(rec)
    return new_records


def ping_host(ip):
    logger.debug(f"Pinging ip ... {ip}")
    try:
        result = subprocess.run(
            ["ping", "-c", "2", "-W", "2", ip],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        up = result.returncode == 0
    except Exception as e:
        logger.debug(f"ping error for {ip}: {e}")
        up = False
    logger.debug(f"{ip} is {'UP' if up else 'DOWN'}")
    return up

def sum_records(records):
    if len(records) == 0:
        return False
    elif len(records) == 1:
        return records[0]
    else:
        total = records[0]
        for rec in records[1:]:
            total += rec
        return total


def lvol_tgt_bdev_name(lvol_bdev: str) -> str:
    """Return the migration-target bdev short name for a writable lvol.

    Idempotent: strips any existing migration suffix before adding one, so
    retries or back-to-back migrations (where lvol_bdev already ends in the
    suffix from a previous run) never accumulate it (e.g. 'LVOL_Xmm').
    """
    suffix = constants.LVOL_MIG_BDEV_SUFFIX
    lvol_bdev = lvol_bdev.removesuffix(suffix)
    return lvol_bdev + suffix


def _used_bdev_name_numbers(db_controller, all_lvols=None, all_snapshots=None):
    used = set()
    if not all_lvols:
        all_lvols = db_controller.get_mini_lvols()

    if not all_snapshots:
        all_snapshots = db_controller.get_snapshots()

    for lvol in all_lvols:
        used.add(lvol.vuid)

    for snap in all_snapshots:
        used.add(snap.vuid)
    return used


def get_random_vuid(all_lvols=None, all_snapshots=None):
    # Monotonic allocation via DBController.next_vuid (single shared vuid
    # sequence). The old random-pick + scan-all-lvols/snapshots/nodes dedupe was
    # O(N) per create (O(N^2) for mass create). A strictly-increasing vuid can
    # never collide with an existing bdev-name number, so no scan/dedupe is
    # needed. Args kept for call-site compatibility but no longer used.
    from simplyblock_core.db_controller import DBController
    return DBController().next_vuid()


def hexa_to_cpu_list(cpu_mask):
    # Convert the hex string to an integer
    mask_int = int(cpu_mask, 16)

    # Initialize an empty list to hold the positions of the 1s
    cpu_list = []

    # Iterate over each bit position
    position = 0
    while mask_int > 0:
        # Check if the least significant bit is 1
        if mask_int & 1:
            cpu_list.append(position)

        # Shift the mask right by 1 bit to check the next bit
        mask_int >>= 1
        position += 1

    return cpu_list


def pair_hyperthreads():
    vcpus = list(range(os.cpu_count() or 0))
    half = len(vcpus) // 2
    return {vcpus[i]: vcpus[i + half] for i in range(half)}


def calculate_core_allocations(vcpu_list, alceml_count=2):
    is_hyperthreaded = is_hyperthreading_enabled_via_siblings()
    pairs = pair_hyperthreads() if is_hyperthreaded else {}
    remaining = set(vcpu_list)
    cores = sorted(vcpu_list)
    v = len(vcpu_list)

    def reserve(vcpu, get_sibling=False):
        if vcpu in remaining:
            remaining.remove(vcpu)
            if is_hyperthreaded and vcpu in pairs and get_sibling:
                sibling = pairs[vcpu]
                if sibling in remaining:
                    remaining.remove(sibling)
                    return [vcpu, sibling]
            return [vcpu]
        return []

    def reserve_n(count):
        vcpus: list = []
        if count > 0:
            for c in sorted(remaining):
                if (count - len(vcpus)) >= 2:
                    vcpus += reserve(c, True)
                else:
                    vcpus += reserve(c)
                if len(vcpus) >= count:
                    break
        return vcpus[:count]

    def finalize(assigned):
        # Return the individual threads as separate values
        return (
            assigned.get("app_thread_core", []),
            assigned.get("jm_cpu_core", []),
            assigned.get("poller_cpu_cores", []),
            assigned.get("alceml_cpu_cores", []),
            assigned.get("alceml_worker_cpu_cores", []),
            assigned.get("distrib_cpu_cores", []),
            assigned.get("jc_singleton_core", []),
            assigned.get("lvol_poller_core", []),
            # Reserved: always empty now that the compression-thread feature
            # this slot backed is gone. Kept for shape/backport compatibility
            # with positional consumers (e.g. distribution[8] callers) elsewhere.
            assigned.get("compression_core", []),
        )

    def split_distrib_and_poller():
        """distrib/poller split the cores left after the base roles (and, on
        this path, after alceml -- see the v<22 tiers below where alceml is
        reserved first). Only used where alceml still comes first; the v>=22
        tier below reorders that and does its own split."""
        dp = int(len(remaining) / 2)
        if 17 > dp >= 12:
            poller_n = len(remaining) - 12
            distrib = reserve_n(12)
            poller = reserve_n(poller_n)
        elif dp >= 17:
            poller_n = len(remaining) - 24
            distrib = reserve_n(24)
            poller = reserve_n(poller_n)
        else:
            distrib = reserve_n(dp)
            poller = reserve_n(dp)
        if len(remaining) > 0:
            if len(poller) == 0:
                distrib = poller = reserve_n(1)
            else:
                poller = poller + reserve_n(1)
        return distrib, poller

    # Too few cores for the general formula's role co-location to make sense
    # -- every role has to double up somewhere, so these tiny counts are
    # hand-specified rather than derived.
    if v <= 1:
        only = cores[:1]
        return finalize({
            "app_thread_core": only, "jm_cpu_core": only, "jc_singleton_core": only,
            "lvol_poller_core": only, "alceml_cpu_cores": only,
            "distrib_cpu_cores": only, "poller_cpu_cores": only,
        })
    if v == 2:
        return finalize({
            "app_thread_core": cores[0:1], "jc_singleton_core": cores[0:1],
            "jm_cpu_core": cores[0:1], "lvol_poller_core": cores[0:1],
            "alceml_cpu_cores": cores[0:2], "distrib_cpu_cores": cores[1:2],
        })
    if v == 3:
        return finalize({
            "app_thread_core": cores[0:1], "jc_singleton_core": cores[0:1],
            "jm_cpu_core": cores[0:1], "alceml_cpu_cores": cores[0:1],
            "lvol_poller_core": cores[1:2], "poller_cpu_cores": cores[1:2],
            "distrib_cpu_cores": cores[2:3],
        })
    if v == 4:
        return finalize({
            "app_thread_core": cores[0:1], "jc_singleton_core": cores[0:1],
            "jm_cpu_core": cores[1:2], "alceml_cpu_cores": cores[1:2],
            "lvol_poller_core": cores[2:3], "poller_cpu_cores": cores[2:3],
            "distrib_cpu_cores": cores[3:4],
        })
    if v == 5:
        return finalize({
            "app_thread_core": cores[0:1], "jc_singleton_core": cores[0:1],
            "jm_cpu_core": cores[1:2],
            "poller_cpu_cores": cores[2:3], "lvol_poller_core": cores[2:3],
            "distrib_cpu_cores": cores[3:4], "alceml_cpu_cores": cores[4:5],
        })

    assigned = {}
    if v < 12:
        vcpu = reserve_n(4)
        assigned["app_thread_core"] = vcpu[0:1]
        assigned["jm_cpu_core"] = vcpu[1:2]
        assigned["jc_singleton_core"] = vcpu[2:3]
        assigned["alceml_cpu_cores"] = vcpu[3:4]
        assigned["distrib_cpu_cores"], assigned["poller_cpu_cores"] = split_distrib_and_poller()
    elif v < 22:
        vcpu = reserve_n(5)
        assigned["app_thread_core"] = vcpu[0:1]
        assigned["jm_cpu_core"] = vcpu[1:2]
        assigned["jc_singleton_core"] = vcpu[2:3]
        assigned["alceml_cpu_cores"] = vcpu[3:5]
        assigned["distrib_cpu_cores"], assigned["poller_cpu_cores"] = split_distrib_and_poller()
    else:
        # Reordered: distrib claims its share first, as a pure function of
        # what's left after the base roles -- no longer reduced by however
        # many devices this node happens to have. alceml then takes its real
        # device-scaled count from what's left (clipped if there genuinely
        # isn't room), and poller -- already the "whatever's left" role --
        # absorbs the true remainder.
        vcpus = reserve_n(3)
        assigned["app_thread_core"] = vcpus[0:1]
        assigned["jm_cpu_core"] = vcpus[1:2]
        assigned["jc_singleton_core"] = vcpus[2:3]

        dp = int(len(remaining) / 2)
        if 17 > dp >= 12:
            distrib_n = 12
        elif dp >= 17:
            distrib_n = 24
        else:
            distrib_n = dp
        assigned["distrib_cpu_cores"] = reserve_n(distrib_n)
        assigned["alceml_cpu_cores"] = reserve_n(min(alceml_count, len(remaining)))
        assigned["poller_cpu_cores"] = reserve_n(len(remaining))
    assigned["lvol_poller_core"] = _lvol_poller_cores(assigned)
    return finalize(assigned)


def _lvol_poller_cores(assigned):
    """The lvstore poller group runs on the nvmf poller core set.

    Both are "serve what the hosts send" work: the nvmf poll groups take the
    I/O in, the lvol poller group drives the lvstore/transfer-hub bdevs that
    complete it. Spreading the lvol pollers over the same set keeps a single
    busy core (the JC singleton, where they used to be pinned) from
    throttling every hub bdev at once. The allocation reserves no core for
    this -- lvol_poller_core is a view of poller_cpu_cores. Below 32 vCPU
    the layout is exactly what it was; at 32 and above the core the old
    layout dedicated to the lvol poller goes back to the distrib/alceml/
    poller pool, so the base roles take 3 cores at every size.

    The JC singleton core is the fallback only when the layout ended up with
    no poller core at all (a tiny host, or a device count that clipped the
    remainder to nothing): the poller group must still be created somewhere.
    """
    return list(assigned.get("poller_cpu_cores") or assigned.get("jc_singleton_core") or [])


def isolate_cores(spdk_cpu_mask):
    spdk_cores = hexa_to_cpu_list(spdk_cpu_mask)
    hyperthreading_enabled = is_hyperthreading_enabled_via_siblings()
    isolated_cores = spdk_cores
    siblings = parse_thread_siblings()
    isolated_full = set(isolated_cores)
    if hyperthreading_enabled:
        for cpu in siblings[0]:
            isolated_full.discard(cpu)
    else:
        isolated_full.discard(0)
    return isolated_full


def generate_mask(cores):
    mask = 0
    for core in cores:
        mask |= (1 << core)
    return f'0x{mask:X}'


def generate_l_cores(cores):
    """The SPDK -l argument: "<l-core index>@<physical core id>" pairs, one
    per reactor. Every role (app_thread/jm/jc_singleton/alceml/distrib/
    poller/...) is addressed by its l-core INDEX afterwards, never by the
    physical id directly -- this is the one place that pairing is made.
    """
    return ",".join(f"{i}@{core}" for i, core in enumerate(cores))


def calculate_pool_count(alceml_count, number_of_distribs, cpu_count, poller_count, max_lvol=0):
    '''
    				        Small pool count				            Large pool count
    Create JM			    						                    32					                    For each JM

    RAID                                                             32                                      2 one for raid of JM and one for raid of ditribs

    Create Alceml 									                    32					                    For each Alceml

    Create Distrib 									                    32					                    For each distrib

    First Send cluster map							                    32					                    Calculated or one time

    NVMF transport TCP 		127 * poll_groups_mask||CPUCount + 384		15 * poll_groups_mask||CPUCount + 384 	Calculated or one time

    Subsystem add NS		128 * poll_groups_mask||CPUCount		    16 * poll_groups_mask||CPUCount		    Calculated or one time

    ####Create snapshot			512						                    64					                    For each snapshot

    ####Clone lvol			    						                    32					                    For each clone

    '''
    poller_number = poller_count if poller_count else cpu_count

    # Small buffers are sized for the data in flight at the node's saturation
    # point (see the hugepage budget in constants), not off max_lvol: a fixed
    # data reserve, blobstore merge/CoW pieces, and IOBUF_SMALL_POOL_EXTRA_BYTES
    # of 8 KiB buffers for replication (its transfers and landing merges take
    # chains of 8 KiB from the small pool). Plus the buffers that sit in
    # per-thread caches and are not available to other threads: the NVMe-oF
    # poll-group cache (one poll group per core) and the bdev/accel caches
    # (threads estimated as BDEV_IO_POOL_THREADS_PER_CORE per core + 8).
    threads = constants.BDEV_IO_POOL_THREADS_PER_CORE * max(cpu_count, 1) + 8
    small_pool_count = (constants.IOBUF_SMALL_DATA_COUNT
                        + constants.IOBUF_SMALL_MERGE_COW_COUNT
                        + constants.IOBUF_SMALL_POOL_EXTRA_BYTES // constants.IOBUF_SMALL_BUFSIZE
                        + constants.NVMF_BUF_CACHE_SIZE * (max(cpu_count, 1) + 1)
                        + (constants.BDEV_IOBUF_SMALL_CACHE_SIZE + constants.ACCEL_SMALL_CACHE_SIZE) * threads)
    # Large buffers are not used in the data path: the NVMe-oF transport's
    # io_unit_size is 8 KiB (small buffers only), no exported bdev supports
    # zcopy, and every bdev caller supplies aligned buffers, so the bdev layer
    # never draws one. The pool used to be ~3800 x 132 KiB (~490 MiB of
    # hugepages per node) -- memory the heap ran short of (bed bf18
    # 2026-11-09: 5816 DMA allocation failures). A fixed reserve covers the
    # per-thread caches (bdev 16 + accel ACCEL_LARGE_CACHE_SIZE per thread)
    # and the rare bounce buffer. The previous formula is kept below for
    # reference only.
    #   (48 * (alceml + distribs + 3 + pollers) + (6 + alceml + distribs) * 32
    #    + pollers * 15 + 384 + 16 * pollers + EXTRA_LARGE_POOL_COUNT) / 3
    large_pool_count = constants.IOBUF_LARGE_POOL_BYTES // constants.IOBUF_LARGE_BUFSIZE
    # floor: room for the per-thread caches twice over (threads ~ pollers)
    min_large = (constants.BDEV_IOBUF_LARGE_CACHE_SIZE + constants.ACCEL_LARGE_CACHE_SIZE) \
        * max(poller_number, 1) * 2
    if large_pool_count < min_large:
        large_pool_count = min_large

    return int(small_pool_count), int(large_pool_count)


def calculate_bdev_io_pool_size(spdk_cpu_mask):
    """bdev_io_pool_size for a node with the given SPDK core mask.

    Room for every thread's bdev_io cache (threads estimated as
    BDEV_IO_POOL_THREADS_PER_CORE per core plus a few app threads) plus
    BDEV_IO_POOL_SIZE (the SPDK default, sized for saturation -- see
    constants), raised only if the thread caches would otherwise take more
    than half of it.
    """
    try:
        cores = int(str(spdk_cpu_mask), 16).bit_count() if spdk_cpu_mask else 0
    except ValueError:
        cores = 0
    return _bdev_io_pool_size_for_cores(cores)


def _bdev_io_pool_size_for_cores(cores):
    threads = constants.BDEV_IO_POOL_THREADS_PER_CORE * max(int(cores or 0), 1) + 8
    return int(max(constants.BDEV_IO_POOL_SIZE, 2 * constants.BDEV_IO_CACHE_SIZE * (threads + 1)))


def calculate_minimum_hp_memory(small_pool_count, large_pool_count, lvol_count, max_prov, cpu_count):
    """Hugepage memory SPDK needs on a node: its own budget
    (_hp_memory_for_node), but at least that of the reference node
    (HP_REFERENCE_CORES / HP_REFERENCE_SUBSYSTEMS), so all usual node sizes
    get one figure. max_prov is not used here (callers apply it as a floor).
    """
    ref_small, ref_large = calculate_pool_count(0, 0, constants.HP_REFERENCE_CORES,
                                                constants.HP_REFERENCE_CORES,
                                                constants.HP_REFERENCE_SUBSYSTEMS)
    return max(_hp_memory_for_node(small_pool_count, large_pool_count, lvol_count, cpu_count),
               _hp_memory_for_node(ref_small, ref_large, constants.HP_REFERENCE_SUBSYSTEMS,
                                   constants.HP_REFERENCE_CORES))


def _hp_memory_for_node(small_pool_count, large_pool_count, lvol_count, cpu_count):
    """Hugepage memory SPDK needs on a node: the explicit sum of its consumers
    (see the hugepage budget in constants), times HP_OVERHEAD_FACTOR, plus
    HP_RESERVE_BYTES.

    lvol_count is the node's max subsystems (each with CLIENT_QPAIR_COUNT IO
    qpairs + 1 admin qpair from its host); cpu_count its SPDK cores.
    """
    cpu_count = max(int(cpu_count or 0), 1)
    lvol_count = max(int(lvol_count or 0), 0)
    pools = (small_pool_count * constants.IOBUF_SMALL_BUFSIZE
             + large_pool_count * constants.IOBUF_LARGE_BUFSIZE)
    bdev_io = _bdev_io_pool_size_for_cores(cpu_count) * constants.BDEV_IO_SIZE_ESTIMATE
    peer_qpairs = constants.HP_PEER_QPAIRS_PER_CORE * cpu_count
    qpairs_in = lvol_count * (constants.CLIENT_QPAIR_COUNT + 1) + peer_qpairs
    qpairs = (qpairs_in * constants.HP_NVMF_QPAIR_BYTES
              + peer_qpairs * constants.HP_NVME_INITIATOR_QPAIR_BYTES)
    threads = constants.HP_THREAD_BYTES_BASE + constants.HP_THREAD_BYTES_PER_CORE * cpu_count
    total = (pools + bdev_io + constants.HP_DISTRIB_DATA_BUF_BYTES + constants.HP_MD_JOURNAL_BYTES
             + qpairs + constants.HP_BLOBSTORE_BYTES + threads)
    return int(total * constants.HP_OVERHEAD_FACTOR) + constants.HP_RESERVE_BYTES


HUGEPAGE_2MI_BYTES = 2 * 1024 * 1024


def hugepages_2mi_pages(huge_page_memory) -> int:
    """The 2 MiB huge pages a storage node needs: its huge-page memory (the
    figure calculate_minimum_hp_memory and the max_prov floor give), rounded up
    to whole pages and nothing more. That figure already carries its overhead
    factor and reserve.

    The host's reservation and the SPDK pod's hugepages-2Mi request are both
    this number of pages, so they cannot drift apart: the kubelet caps a
    container's huge pages at its request, and a page reserved beyond it is
    taken from the node's ordinary memory without ever being used."""
    return math.ceil(int(huge_page_memory) / HUGEPAGE_2MI_BYTES)


def hugepages_per_numa(nodes) -> dict:
    """2 MiB pages to reserve on each NUMA node for a host's node configs: the
    sum of hugepages_2mi_pages over the storage nodes on it, each rounded up on
    its own so that each SPDK pod's request fits. A node config's max_size
    raises its figure where larger."""
    pages: dict = {}
    for node_config in nodes:
        hg_memory = int(node_config["huge_page_memory"])
        if int(node_config.get("max_size") or 0) > 0:
            hg_memory = max(hg_memory, int(node_config["max_size"]))
        numa = node_config["socket"]
        pages[numa] = pages.get(numa, 0) + hugepages_2mi_pages(hg_memory)
    return pages


def sys_memory_for_capacity(raw_capacity_bytes) -> int:
    """System (non-hugepage) memory of the SPDK container for a node with this
    much raw device capacity: SYS_MEMORY_BASE_BYTES + SYS_MEMORY_PER_TIB_BYTES
    per TiB. Also the container's hard memory limit."""
    capacity = max(int(raw_capacity_bytes or 0), 0)
    return int(constants.SYS_MEMORY_BASE_BYTES
               + capacity * constants.SYS_MEMORY_PER_TIB_BYTES // (1024 ** 4))


def calculate_minimum_sys_memory(ssd_list):
    minimum_sys_memory = sys_memory_for_capacity(get_total_capacity_of_nvme_devices(ssd_list))

    logger.debug(f"Minimum system memory is {humanbytes(minimum_sys_memory)}")
    return int(minimum_sys_memory)


def calculate_spdk_memory(minimum_hp_memory, minimum_sys_memory, free_sys_memory, huge_total_memory):
    total_free_memory = free_sys_memory + huge_total_memory
    if total_free_memory < (minimum_hp_memory + minimum_sys_memory):
        logger.warning(f"Total free memory:{humanbytes(total_free_memory)}, "
                       f"Minimum huge pages memory: {humanbytes(minimum_hp_memory)}, "
                       f"Minimum system memory: {humanbytes(minimum_sys_memory)}")
        return False, 0
    spdk_mem = int(minimum_hp_memory)
    logger.debug(f"SPDK memory is {humanbytes(spdk_mem)}")
    return True, spdk_mem


def get_total_size_per_instance_type(instance_type):
    instance_storage_data = constants.INSTANCE_STORAGE_DATA
    if instance_type in instance_storage_data:
        number_of_devices = instance_storage_data[instance_type]["number_of_devices"]
        device_size = instance_storage_data[instance_type]["size_per_device_gb"]
        return True, number_of_devices, device_size

    return False, 0, 256


def validate_add_lvol_or_snap_on_node(memory_free, huge_free, max_lvol_or_snap,
                                      lvol_or_snap_size, node_capacity, node_lvol_or_snap_count):
    min_sys_memory = 2 / 4096 * lvol_or_snap_size + 1 / 4096 * node_capacity + constants.MIN_SYS_MEMORY_FOR_LVOL
    if huge_free < constants.MIN_HUGE_PAGE_MEMORY_FOR_LVOL:
        return f"No enough huge pages memory on the node, Free memory: {humanbytes(huge_free)}, " \
               f"Min Huge memory required: {humanbytes(constants.MIN_HUGE_PAGE_MEMORY_FOR_LVOL)}"
    if memory_free < min_sys_memory:
        return f"No enough system memory on the node, Free Memory: {humanbytes(memory_free)}, " \
               f"Min Sys memory required: {humanbytes(min_sys_memory)}"
    if node_lvol_or_snap_count >= max_lvol_or_snap:
        return f"You have exceeded the max number of lvol/snap {max_lvol_or_snap}"
    return ""


def get_host_arch():
    out, _, _ = shell_utils.run_command("uname -m")
    return out


def decimal_to_hex_power_of_2(decimal_number):
    power_result = 2 ** decimal_number
    hex_result = hex(power_result)
    return hex_result


def make_async_handler(target_handler):
    """Wrap ``target_handler`` for non-blocking logging: worker threads only
    enqueue a record (cheap); a single background ``QueueListener`` thread does
    the format + write. Returns a ``QueueHandler`` to attach to a logger.

    Rationale: restart recovery runs 100+ concurrent threads; with a plain
    StreamHandler every one serialized on the handler lock + stream write on
    each debug() call, starving the (GIL-bound) recreate thread's between-RPC
    work and ballooning the client-port-block window (2026-07-20). The listener
    is kept alive via the returned handler's ``_listener`` attr and stopped at
    interpreter exit.
    """
    import atexit
    import logging.handlers as _lh
    import queue as _queue
    log_queue: _queue.Queue = _queue.Queue(-1)  # unbounded; enqueue never blocks a worker
    listener = _lh.QueueListener(log_queue, target_handler, respect_handler_level=False)
    listener.start()

    def _stop_if_running() -> None:
        # TODO(drop-py3.9): delete this wrapper and register listener.stop
        # directly once Python 3.9 support is dropped. On 3.9,
        # QueueListener.stop() is not idempotent (`self._thread.join();
        # self._thread = None` with no guard), so a second call raises
        # AttributeError. Callers that need the listener drained
        # deterministically (e.g. tests) may already have called `stop()`
        # themselves before interpreter exit; only stop here if that hasn't
        # happened yet. Fixed upstream in https://github.com/python/cpython/issues/114706
        # (backported to 3.10+), where stop() guards on `if self._thread`.
        if listener._thread is not None:
            listener.stop()

    atexit.register(_stop_if_running)
    qh = _lh.QueueHandler(log_queue)
    qh._listener = listener  # type: ignore[attr-defined]  # strong ref, not GC'd
    return qh


def get_logger(name=""):
    # first configure a root logger
    # Silence external libraries that log secrets (tokens, full HTTP response
    # bodies) at DEBUG level.  Keep them at WARNING so our own DEBUG logging
    # is unaffected.
    for _ext in ("urllib3", "kubernetes.client.rest"):
        logging.getLogger(_ext).setLevel(logging.WARNING)
    logg = logging.getLogger()

    log_level = os.getenv("SIMPLYBLOCK_LOG_LEVEL")

    try:
        logg.setLevel(log_level.upper() if log_level else constants.LOG_LEVEL)
    except ValueError as e:
        logg.warning(f'Invalid SIMPLYBLOCK_LOG_LEVEL: {e!s}')
        logg.setLevel(constants.LOG_LEVEL)

    if not logg.hasHandlers():
        # Diagnostics -> stderr; machine-readable command output (CLI `print`,
        # e.g. `sn list --json`) stays on stdout. Keeping logs on stdout let
        # DEBUG lines interleave with the JSON a caller parses — and the async
        # handler below (which flushes on a background thread + at exit) makes
        # that ordering nondeterministic, so a trailing log line's bracket was
        # picked up as the payload (2026-07-21 soak: `sn list --json` parsed an
        # int list -> "'int' object is not subscriptable"). stderr is still
        # captured by docker/journald, so no log line is lost.
        #
        # Async logging: worker threads only enqueue a record (cheap); a single
        # background listener thread does the format + write. Restart recovery
        # runs 100+ concurrent threads; a plain StreamHandler serialized every
        # one on the handler lock + stream write per debug() call, starving the
        # GIL-bound recreate thread's between-RPC work and ballooning the
        # client-port-block window (2026-07-20 FD-0 reboot: block 2s -> 20s).
        # The QueueHandler removes that contention without dropping lines or
        # changing the level; falls back to the direct handler on setup error.
        logger_handler = logging.StreamHandler(stream=sys.stderr)
        logger_handler.setFormatter(logging.Formatter('%(asctime)s: %(thread)d: %(levelname)s: %(message)s'))
        try:
            logg.addHandler(make_async_handler(logger_handler))
        except Exception:
            # Safety: never lose logging if the async path can't be set up.
            logg.addHandler(logger_handler)
        # gelf_handler = GELFTCPHandler('0.0.0.0', constants.GELF_PORT)
        # logg.addHandler(gelf_handler)

    if name:
        logg = logging.getLogger(f"root.{name}")
        logg.propagate = True

    return logg


def _parse_unit(unit: str, mode: str = 'si/iec', strict: bool = True) -> tuple[int, int]:
    """Parse the given unit, returning the associated base and exponent

    Mode can be either 'si/iec' to parse decimal (SI) and binary (IEC) units, or
    'jedec' for binary only units. If `strict`, parsing will be case-sensitive and
    expect the 'B' suffix.
    """
    regexes = {
        'si/iec': r'^((?P<prefix>[kKMGTPEZ])(?P<binary>i)?)?' + ('B$' if strict else 'B?$'),
        'jedec': r'^(?P<prefix>[KMGTPEZ])?' + ('B$' if strict else 'B?$'),
    }

    m = re.match(regexes[mode], unit, flags=re.IGNORECASE if not strict else 0)
    if m is None:
        raise ValueError("Invalid unit")

    binary = (mode == 'jedec') or (m.group('binary') is not None)
    prefix = m.group('prefix') or ''

    if strict and (binary and (prefix == 'k')) or ((not binary) and (prefix == 'K')):
        raise ValueError("Invalid unit")

    exponent_multipliers = ['', 'K', 'M', 'G', 'T', 'P', 'E', 'Z']
    return (
        2 if binary else 10,
        (10 if binary else 3) * exponent_multipliers.index(prefix.upper())
    )


def parse_size(size: str | int, mode: str = 'si/iec', assume_unit: str = '', strict: bool = False) -> int:
    """Parse the given data size

    If passed and not explicitly given, 'assume_unit' will be assumed.
    Mode can be either 'si/iec' to parse decimal (SI) and binary (IEC) units, or
    'jedec' for binary only units. If `strict`, parsing will be case-sensitive and
    expect the 'B' suffix.
    """
    try:
        if isinstance(size, int):
            size_in_unit = size
            unit = assume_unit
        else:
            m = re.match(r'^(?P<size_in_unit>\d+) ?(?P<unit>\w+)?$', size.strip())
            if m is None:
                raise ValueError(f"Invalid size: {size}")

            size_in_unit = int(m.group('size_in_unit'))
            unit = m.group('unit') if m.group('unit') else assume_unit

        base, exponent = _parse_unit(unit, mode, strict=strict)
        return size_in_unit * (base ** exponent)
    except ValueError:
        return -1


def get_total_cpu_cores(mapping: str) -> int:
    """Return the total number of CPU cores defined in a mapping string.

    The mapping string should consist of comma-separated items in the form
    "index@core", e.g. "0@6,1@7,2@8,3@9".

    Args:
        mapping: A string representing core index-to-ID mappings.

    Returns:
        The total count of cores parsed from the mapping string.
    """
    if not mapping:
        return 0

    # Split by commas and count the number of valid items
    items = [pair for pair in mapping.split(",") if "@" in pair]
    return len(items)


def convert_size(size: int | str, unit: str, round_up: bool = False) -> int:
    """Convert the given number of bytes to target unit

    Accepts both decimal (kB, MB, ...) and binary (KiB, MiB, ...) units.
    Note that the result will be cast to int, i.e. rounded down.
    """
    if isinstance(size, str):
        size = int(size)

    base, exponent = _parse_unit(unit, 'si/iec')
    raw = size / (base ** exponent)
    return math.ceil(raw) if round_up else int(raw)


def first_six_chars(s: str) -> str:
    """
    Returns the first six characters of a given string.
    If the string is shorter than six characters, returns the entire string.
    """
    return s[:6]


class StorageMcoNames(NamedTuple):
    """The OpenShift objects the CPU-topology job writes for one cluster."""
    pool: str
    machine_config: str
    kubelet_config: str
    kubelet_label: str
    master_kubelet_config: str
    # Matches the master KubeletConfig of any cluster, this one's included.
    master_kubelet_config_pattern: str
    # On the pool: how many workers the pool they came from let go at once.
    inherited_limit_annotation: str
    # On the pool: the share of its machines, in percent, that the pool they
    # came from let go at once. Kept beside the number, never resolved into it:
    # a percentage is a share of the pool it is stated on.
    inherited_percent_annotation: str


def storage_mco_names(cluster_id: str) -> StorageMcoNames:
    """Names of a cluster's storage MachineConfigPool and the objects that give
    it its settings.

    The CPU-topology job creates them from these names, which the agent hands
    to its template, and the agent's convergence gate and the pool's
    maxUnavailable reads them back, so the names are spelled here only.
    """
    short_id = first_six_chars(cluster_id)
    return StorageMcoNames(
        pool=f"storage-{short_id}",
        machine_config=f"storage-mc-{short_id}",
        kubelet_config=f"storage-kubelet-{short_id}",
        kubelet_label=f"storage-cpumanager-{short_id}",
        master_kubelet_config=f"storage-kubelet-{short_id}-master",
        master_kubelet_config_pattern="^storage-kubelet-.*-master$",
        inherited_limit_annotation="storage.simplyblock.io/inherited-max-unavailable",
        inherited_percent_annotation="storage.simplyblock.io/inherited-max-unavailable-percent",
    )


def lvstore_cluster_size(flex_geometry: bool, ndcs: int, page_size: int) -> int:
    """The lvstore cluster size of a cluster, in bytes; also its raid0 strip.

    Without flex geometry it is one full stripe of user data: a page per data
    chunk (1+x: 2 MiB, 2+x: 4 MiB, 4+x: 8 MiB off the 2 MiB page), so a
    one-cluster allocation writes whole stripes. With flex geometry it is
    constants.FLEX_GEOMETRY_LVS_CLUSTER_SIZE (8 MiB) whatever the scheme.
    ``ndcs`` 0 (unset) counts as one page.
    """
    from simplyblock_core import constants
    if flex_geometry:
        return constants.FLEX_GEOMETRY_LVS_CLUSTER_SIZE
    return page_size * max(int(ndcs or 0), 1)


def nearest_upper_power_of_2(n):
    # Check if n is already a power of 2
    if (n & (n - 1)) == 0:
        return n
    # Otherwise, return the nearest upper power of 2
    return 1 << n.bit_length()


def strfdelta(tdelta):
    return strfdelta_seconds(int(tdelta.total_seconds()))


def strfdelta_seconds(remainder: int) -> str:
    possible_fields = ('W', 'D', 'H', 'M', 'S')
    constants = {'W': 604800, 'D': 86400, 'H': 3600, 'M': 60, 'S': 1}
    values = {}
    out = ""
    for field in possible_fields:
        if field in constants:
            values[field], remainder = divmod(remainder, constants[field])
            if values[field] > 0:
                out += f"{values[field]}{field.lower()} "

    return out.strip()




logger = get_logger(__name__)


def _get_cluster_port_config(cluster_id):
    """Get port configuration from the cluster object, falling back to constants."""
    from simplyblock_core.db_controller import DBController
    db_controller = DBController()
    cluster = db_controller.get_cluster_by_id(cluster_id)
    if cluster:
        return (
            cluster.nvmf_base_port or constants.NVMF_BASE_PORT,
            cluster.rpc_base_port or constants.RPC_BASE_PORT,
            cluster.snode_api_port or constants.SNODE_API_PORT,
        )
    return constants.NVMF_BASE_PORT, constants.RPC_BASE_PORT, constants.SNODE_API_PORT


def get_node_nvmf_ports(cluster_id):
    """NVMe-oF ports persisted on the cluster's node records (lvol, hublvol,
    device, rpc, per-lvstore)."""
    from simplyblock_core.db_controller import DBController
    db_controller = DBController()
    used_ports = set()
    for node in db_controller.get_storage_nodes_by_cluster_id(cluster_id):
        if node.lvol_subsys_port > 0:
            used_ports.add(node.lvol_subsys_port)
        if node.nvmf_port > 0:
            used_ports.add(node.nvmf_port)
        if node.hublvol and node.hublvol.nvmf_port > 0:
            used_ports.add(node.hublvol.nvmf_port)
        if node.rpc_port > 0:
            used_ports.add(node.rpc_port)
        # Collect per-lvstore ports
        for ports in (node.lvstore_ports or {}).values():
            if isinstance(ports, dict):
                for p in ports.values():
                    if isinstance(p, int) and p > 0:
                        used_ports.add(p)
    return used_ports


def get_nvmf_base_port(cluster_id):
    """Base of the unified NVMe-oF port pool for the cluster."""
    nvmf_base, _, _ = _get_cluster_port_config(cluster_id)
    return nvmf_base


def _get_active_port_reservations(cluster_id):
    """Ports reserved by in-flight node adds that have not yet persisted their
    node record. Stale (abandoned) reservations are ignored by TTL.

    Best-effort hardening: the durable record of a port in use is the node
    record itself, so if the reservation read fails we fall back to node-only
    ports rather than break allocation."""
    import time as _time

    from simplyblock_core.db_controller import DBController
    from simplyblock_core.models.cluster import PortReservation
    db_controller = DBController()
    reserved = set()
    now = int(_time.time())
    try:
        for res in PortReservation().read_from_db(db_controller.kv_store, id=cluster_id):
            if res.cluster_id != cluster_id:
                continue
            if res.expired(now):
                continue
            reserved.add(res.port)
    except Exception:
        return set()
    return reserved


def _get_all_nvmf_ports(cluster_id):
    """Collect all NVMe-oF ports in use across the cluster (lvol, hublvol,
    device), including ports reserved by in-flight node adds whose node record
    isn't persisted yet — so neither a concurrent node add nor an lvstore/lvol
    allocation reuses a port a node-add is mid-flight on."""
    return get_node_nvmf_ports(cluster_id) | _get_active_port_reservations(cluster_id)


def get_next_nvmf_port(cluster_id):
    """Allocate the next free NVMe-oF port from the unified pool."""
    nvmf_base, _, _ = _get_cluster_port_config(cluster_id)
    used_ports = _get_all_nvmf_ports(cluster_id)
    next_port = nvmf_base
    while next_port in used_ports:
        next_port += 1
    return next_port


def get_next_port(cluster_id):
    return get_next_nvmf_port(cluster_id)


def get_next_lvstore_ports(cluster_id):
    """Allocate two consecutive NVMe-oF ports for a new lvstore (lvol_subsys + hublvol)."""
    nvmf_base, _, _ = _get_cluster_port_config(cluster_id)
    used_ports = _get_all_nvmf_ports(cluster_id)
    ports: list[int] = []
    next_port = nvmf_base
    while len(ports) < 2:
        if next_port not in used_ports:
            ports.append(next_port)
            used_ports.add(next_port)
        next_port += 1
    return ports[0], ports[1]


def get_next_dev_port(cluster_id):
    return get_next_nvmf_port(cluster_id)


def generate_realtime_variables_file(isolated_cores, realtime_variables_file_path="/etc/tuned/realtime-variables.conf"):
    """
    Generate or update the realtime-variables.conf file.
    Args:
        isolated_cores (set): set of isolated cores to write.
        file_path (str): Path to the file.
    """
    # Ensure the directory exists
    core_list = ",".join(map(str, isolated_cores))
    tuned_dir = "/etc/tuned/realtime"
    os.makedirs(tuned_dir, exist_ok=True)

    # Create tuned.conf
    tuned_conf_content = f"""[main]
include=latency-performance
[bootloader]
cmdline_add=isolcpus={core_list} nohz_full={core_list} rcu_nocbs={core_list}
"""

    tuned_conf_path = f"{tuned_dir}/tuned.conf"
    with open(tuned_conf_path, "w") as f:
        f.write(tuned_conf_content)
    content = f"isolated_cores={core_list}\n"
    try:
        subprocess.run(
            ["sudo", "tee", realtime_variables_file_path],
            input=content.encode("utf-8"),
            stdout=subprocess.DEVNULL,  # Suppress standard output
            stderr=subprocess.PIPE,  # Capture standard error
            check=True  # Raise an error if command fails
        )
        logger.info(f"Successfully wrote to {realtime_variables_file_path}")
    except subprocess.CalledProcessError as e:
        logger.error(f"Error writing to file: {e}")


def run_tuned():
    try:
        subprocess.run(
            ["sudo", "tuned-adm", "profile", "realtime"],
            check=True
        )
        logger.info("Successfully run the tuned adm profile")
    except subprocess.CalledProcessError:
        logger.warning("Error running the tuned adm profile")


def run_grubby(core_list):
    isolated_cores = ",".join(map(str, core_list))
    core_args = f"isolcpus={isolated_cores} nohz_full={isolated_cores} rcu_nocbs={isolated_cores}"

    try:
        subprocess.run(
            ["sudo", "grubby", "--update-kernel=All", f"--args={core_args}"],
            check=True
        )
        logger.info("Successfully run the grubby command")
    except subprocess.CalledProcessError:
        logger.warning("Error running the grubby command")


def parse_thread_siblings():
    """Parse the thread siblings from the sysfs topology."""
    siblings = {}
    for cpu in os.listdir("/sys/devices/system/cpu/"):
        if cpu.startswith("cpu") and cpu[3:].isdigit():
            cpu_id = int(cpu[3:])
            try:
                with open(f"/sys/devices/system/cpu/{cpu}/topology/thread_siblings_list") as f:
                    siblings[cpu_id] = parse_thread_siblings_list(f.read().strip())
            except FileNotFoundError:
                siblings[cpu_id] = [cpu_id]  # No siblings for this CPU
    return siblings


def is_hyperthreading_enabled_via_siblings():
    """
    Check if hyperthreading is enabled based on thread_siblings_list.
    """
    siblings = parse_thread_siblings()
    for sibling_list in siblings.values():
        if len(sibling_list) > 1:
            return True
    return False


def load_core_distribution_from_file(file_path, number_of_cores):
    """Load core distribution from the configuration file or use default."""
    # Check if the file exists
    if not os.path.exists(file_path):
        logger.warning("Configuration file not found. Using default values.")
        return None  # Indicate that defaults should be used

    # Attempt to read the file
    try:
        with open(file_path, "r") as configfile:
            config = {}
            for line in configfile:
                if line.strip() and not line.startswith("#"):  # Skip comments and empty lines
                    key, value = line.split("=", 1)
                    key = key.strip()
                    value = value.strip()
                    if key in CONFIG_KEYS:
                        entry = [int(core) for core in value.split(",")] if value else None
                        config[key] = entry
                        if entry is not None and any(core > number_of_cores for core in entry):
                            raise ValueError(f"Invalid distribution, the index of the core {value}: "
                                             f"must be in range of number of cores {number_of_cores}")

            # Validate all keys are present
            if not all(key in config and config[key] is not None for key in CONFIG_KEYS):
                logger.warning("Incomplete configuration provided. Using default values.")
                return None  # Indicate that defaults should be used

            return config
    except Exception as e:
        logger.warning(f"Error reading configuration file: {e}, Using default values.")
        return None  # Indicate that defaults should be used


def store_config_file(data_config, file_path, create_read_only_file=False):
    # Ensure the directory exists
    subprocess.run(
        ["sudo", "mkdir", "-p", os.path.dirname(file_path)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        check=True)

    cores_config_json = json.dumps(data_config, indent=4)

    # Write the dictionary to the JSON file
    try:
        subprocess.run(
            ["sudo", "tee", file_path],
            input=cores_config_json.encode("utf-8"),
            stdout=subprocess.DEVNULL,  # Suppress standard output
            stderr=subprocess.PIPE,  # Capture standard error
            check=True  # Raise an error if command fails
        )
        logger.info(f"JSON file successfully written to {file_path}")
        # Write to read-only file
        if create_read_only_file:
            subprocess.run(
                ["sudo", "tee", f"{file_path}_read_only"],
                input=cores_config_json.encode("utf-8"),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                check=True
            )
            subprocess.run(["sudo", "chmod", "444", f"{file_path}_read_only"], check=True)

    except subprocess.CalledProcessError as e:
        logger.error(f"Error writing to file: {e}")


def load_config(file_path):
    # Load and parse a JSON config file
    with open(file_path, 'r') as f:
        config = json.load(f)
    return config


def init_sentry_sdk(name=None):
    # import sentry_sdk
    # params = {
    #     "dsn": constants.SENTRY_SDK_DNS,
    #     # Set traces_sample_rate to 1.0 to capture 100%
    #     # of transactions for tracing.
    #     "traces_sample_rate": 1.0,
    #     # Add request headers and IP for users,
    #     # see https://docs.sentry.io/platforms/python/data-management/data-collected/ for more info
    #     "send_default_pii": True,
    # }
    # if name:
    #     params["server_name"] = name
    # sentry_sdk.init(**params)
    # # from sentry_sdk import set_level
    # # set_level("critical")

    return True


def get_numa_cores():
    cores_by_numa: dict = {}
    try:
        output = get_system_cpus()
        for line in output.splitlines():
            if line.startswith("#"):
                continue
            cpu_id, node_id = line.strip().split(',')
            node_id = int(node_id)
            cpu_id = int(cpu_id)
            cores_by_numa.setdefault(node_id, []).append(cpu_id)
    except Exception:
        cores_by_numa[0] = list(range(os.cpu_count() or 0))
    return cores_by_numa


def generate_hex_string(length):
    def _generate_string(length):
        return ''.join(random.SystemRandom().choice(
            string.ascii_letters + string.digits) for _ in range(length))

    return _generate_string(length).encode('utf-8').hex()


def generate_psk_key(bits=256):
    """Generate a random TLS-PSK in hex format for NVMe-oF TLS 1.3."""
    import secrets
    return secrets.token_hex(bits // 8)


def generate_dhchap_key(length=32, hash_id=1):
    """Generate a random DH-HMAC-CHAP key in NVMe TP8018 format.

    Format: DHHC-1:<hash_id>:<base64(key + crc32)>:
    hash_id: 00=none, 01=SHA-256, 02=SHA-384, 03=SHA-512
    The key bytes are followed by a 4-byte CRC32 checksum (little-endian).
    """
    import base64
    import secrets
    import struct
    import zlib
    key_bytes = secrets.token_bytes(length)
    crc = zlib.crc32(key_bytes) & 0xFFFFFFFF
    key_with_crc = key_bytes + struct.pack('<I', crc)
    key_b64 = base64.b64encode(key_with_crc).decode()
    return f"DHHC-1:{hash_id:02d}:{key_b64}:"


def validate_tls_config(config):
    """Validate the TLS JSON config for bdev_nvme_set_options.

    Returns (True, None) on success or (False, error_message) on failure.
    """
    from simplyblock_core import constants
    params = config.get("params", config)

    digests = params.get("dhchap_digests", [])
    for d in digests:
        if d.lower().replace("-", "") not in constants.VALID_DHCHAP_DIGESTS:
            return False, f"Invalid dhchap digest: {d}. Valid: {constants.VALID_DHCHAP_DIGESTS}"

    groups = params.get("dhchap_dhgroups", [])
    for g in groups:
        if g.lower() not in constants.VALID_DHCHAP_DHGROUPS:
            return False, f"Invalid dhchap dhgroup: {g}. Valid: {constants.VALID_DHCHAP_DHGROUPS}"

    return True, None


def validate_sec_options(sec_options):
    """Validate security options dict for host access control.

    Returns (True, None) on success or (False, error_message) on failure.
    """
    valid_keys = {"dhchap_key", "dhchap_ctrlr_key", "psk"}
    for k in sec_options:
        if k not in valid_keys:
            return False, f"Invalid sec_option key: {k}. Valid: {valid_keys}"

    if "dhchap_ctrlr_key" in sec_options and "dhchap_key" not in sec_options:
        return False, "dhchap_ctrlr_key requires dhchap_key to also be specified"

    return True, None


def alceml_fallback_overhead_bytes(cluster, device_size_bytes):
    """Bytes of capacity charged as initial utilization when alceml runs in
    cv_fallback_method on a device. Per 2 MiB extent the layout shrinks from
    510 to 504 data blocks (1 extended-md block + 5 filler), so we lose 6
    blocks per page. Returns 0 when inline_checksum is off, when device size
    is unknown, or when the device runs in md-on-device mode (caller must
    have already filtered for md_supported=False).
    """
    if not getattr(cluster, 'inline_checksum', False):
        return 0
    if not device_size_bytes or device_size_bytes <= 0:
        return 0
    blk_size = cluster.blk_size or 4096
    page_size = cluster.page_size_in_blocks or (2 * 1024 * 1024)
    pages = device_size_bytes // page_size
    return int(pages * 6 * blk_size)


def alceml_checksum_params(cluster, nvme_device):
    """Pick the inline-checksum method and tunables for bdev_alceml_create.

    Returns (method, cache_size, cache_eviction_threshold). method:
      0 = off (cluster.inline_checksum False)
      1 = md-on-device (cv_md_method, no read/write amplification)
      2 = fallback (cv_fallback_method, extra md page per 2 MiB extent)
    cache_size and cache_eviction_threshold default to 0 so the data plane
    keeps its built-in defaults (2000 entries, 90% eviction trigger).
    """
    if not getattr(cluster, 'inline_checksum', False):
        return 0, 0, 0
    if getattr(nvme_device, 'md_supported', False):
        return 1, 0, 0
    return 2, 0, 0


def nvme_namespace_serial(nvme_driver_data: dict, id_device_by_nqn: bool = False) -> str:
    """The serial a device record carries for an NVMe namespace bdev, from the
    bdev's ``driver_specific.nvme[0]`` block.

    It is the controller's serial, except on a node that identifies devices by
    NQN, where it is the PCI address joined with the namespace id. The device
    inventory records it, and every later check of "is the drive SPDK holds
    under this name the one the record describes" compares against it, so
    both have to derive it the same way.
    """
    serial_number = nvme_driver_data['ctrlr_data']['serial_number']
    if id_device_by_nqn:
        if "ns_data" in nvme_driver_data:
            # SPDK reports the namespace id as a number.
            serial_number = nvme_driver_data['pci_address'] + str(nvme_driver_data['ns_data']['id'])
        else:
            logger.error(f"No subsystem nqn found for device: {nvme_driver_data['pci_address']}")
    return serial_number


def addNvmeDevices(rpc_client, snode, devs):
    devices = []
    ret = rpc_client.bdev_nvme_controller_list()
    ctr_map = {}
    try:
        if ret:
            ctr_map = {i["ctrlrs"][0]['trid']['traddr']: i["name"] for i in ret}
    except Exception:
        pass

    next_physical_label = snode.physical_label
    for pcie in devs:

        if pcie in ctr_map:
            nvme_controller = ctr_map[pcie]
            nvme_bdevs = []
            # Node-add cold path: full dump is fine, the node carries no lvols yet.
            bdevs = rpc_client.bdev_list()
            for bdev in bdevs:
                # <ctrl>n...: nvme_61 must not pick up nvme_611's bdevs.
                if bdev['name'].startswith(f"{nvme_controller}n"):
                    nvme_bdevs.append(bdev['name'])
        else:
            pci_st = str(pcie).replace("0", "").replace(":", "").replace(".", "")
            nvme_controller = "nvme_%s" % pci_st
            nvme_bdevs = rpc_client.bdev_nvme_controller_attach(nvme_controller, pcie)

        for nvme_bdev in nvme_bdevs:
            rpc_client.bdev_examine(nvme_bdev)
            rpc_client.bdev_wait_for_examine()

            nvme_dict = rpc_client.bdev_get(nvme_bdev)
            nvme_driver_data = nvme_dict['driver_specific']['nvme'][0]
            model_number = nvme_driver_data['ctrlr_data']['model_number']
            total_size = nvme_dict['block_size'] * nvme_dict['num_blocks']

            # Skip zero-size NVMe namespaces. On AWS i3en the underlying
            # physical SSD is reused across tenants; AWS scrubs the data
            # but does NOT reset NVMe namespace structure. Drives drawn
            # from the pool can therefore arrive with leftover empty
            # namespaces from a previous tenant who used `nvme create-ns`.
            # Treating those as devices fans the per-device init loop out
            # to dozens of phantom slots, exhausts /dev/nbd<N>
            # (default nbds_max=16) in `_create_device_partitions`, and
            # fails add-node with -ENOENT on nbd_start_disk for
            # bdevs that genuinely exist on SPDK but have no usable LBA
            # range. Observed 2026-04-27 on a node where AWS handed us
            # a drive with 83 namespaces (1 real, 82 zero-size).
            if total_size == 0:
                logger.info(
                    "Skipping zero-size NVMe namespace %s (PCI %s, NSID %s)",
                    nvme_bdev,
                    nvme_driver_data.get('pci_address'),
                    nvme_driver_data.get('ns_data', {}).get('id'),
                )
                continue

            serial_number = nvme_namespace_serial(nvme_driver_data, snode.id_device_by_nqn)

            # SPDK exposes per-namespace metadata size as a top-level uint32 in bdev_get_bdevs JSON
            # (lib/bdev/bdev_rpc.c writes "md_size" via spdk_bdev_get_md_size). >=8 means alceml can run
            # in cv_md_method on this device; 0 means it must run in cv_fallback_method.
            md_size = int(nvme_dict.get('md_size', 0) or 0)
            md_supported = md_size >= 8

            devices.append(
                NVMeDevice({
                    'uuid': str(uuid.uuid4()),
                    'device_name': nvme_dict['name'],
                    'size': total_size,
                    'physical_label': next_physical_label,
                    'pcie_address': nvme_driver_data['pci_address'],
                    'model_id': model_number,
                    'serial_number': serial_number,
                    'nvme_bdev': nvme_bdev,
                    'nvme_controller': nvme_controller,
                    'node_id': snode.get_id(),
                    'cluster_id': snode.cluster_id,
                    'status': NVMeDevice.STATUS_ONLINE,
                    'md_size': md_size,
                    'md_supported': md_supported,
                }))
    return devices


def aio_bdev_name_for_serial(serial: str) -> str:
    """Stable AIO bdev name derived from the device's serial identity — the
    lblk analogue of the PCI-derived nvme controller name. Survives kernel
    device renames across reboots. Whenever sanitization loses information
    (special chars replaced, or truncation), a short hash of the ORIGINAL
    serial is appended so distinct serials can never collide."""
    sanitized = re.sub(r"[^A-Za-z0-9_]", "_", serial)
    if sanitized != serial or len(sanitized) > 40:
        digest = hashlib.sha1(serial.encode()).hexdigest()[:6]
        sanitized = f"{sanitized[:40]}_{digest}"
    return f"aio_{sanitized}"


def _unsafe_live_device_reason(dev):
    """Safety checks that must hold for ANY live device before SPDK is told
    to open it as storage — whether it was selected at add-node time
    (`filter_eligible_block_devices`) or re-resolved at restart
    (`resolve_lblk_entries`). A name/partuuid fallback match can land on a
    device that merely shares a slot with the configured one on a
    different host (e.g. a restart onto new hardware); without this check
    it would be handed straight to `bdev_aio_create` with no re-validation,
    including the possibility of landing on the host's own mounted root
    disk."""
    if dev.get("mounted_in_subtree"):
        return "mounted (busy)"
    if dev.get("holders"):
        return f"held by {dev['holders']} (busy)"
    if dev.get("is_root_disk"):
        return "backs the root filesystem"
    return None


def resolve_lblk_entries(configured_entries, host_devices, *, name_fallback=True):
    """Match the node's configured lblk devices against the live host
    inventory, SERIAL-FIRST: kernel names shift across reboots, so the stored
    name is only a fallback for devices without a resolvable serial. Partition
    entries additionally resolve by PARTUUID — it survives a parent-disk
    serial change (e.g. a hypervisor re-exposing the volume) while the
    derived partition serial would not. Returns ``(resolved, missing)``
    where resolved entries carry the CURRENT name/path/by-id/serial — the
    live serial wins whenever one is reported, even when the match itself
    was made by name/partuuid, so a device that only *looks* like the
    configured one (same slot, genuinely different hardware — e.g. this
    node restarted on a brand-new host) is truthfully reported as having a
    new identity instead of silently inheriting the old serial. Callers
    rely on that to tell "same device, renamed" from "different device,
    coincidentally in the same slot": only the former is safe to treat as
    already-initialized storage.

    A match that resolves to a live device failing `_unsafe_live_device_reason`
    (mounted, held, or backing the root filesystem) is demoted to `missing`
    rather than returned as resolved — a fallback match by name/partuuid
    must clear the same safety bar `filter_eligible_block_devices` enforces
    at add-node time, not just "something is attached at that name now".

    ``name_fallback=False`` (multi-attach clusters): an entry with a serial is
    matched by serial or partuuid only. An array LUN keeps its identity; when
    it is absent the node is fenced from it or it is detached, and its old
    kernel name may now be another disk of the host: on the FTT1 bed, after a
    hard reset of a node fenced from its LUN, the LUN's name nvme2n1 was the
    node's journal volume, which the restart took up as a data device.

    The name never takes a device that is another entry's. The kernel hands
    the name of a drive that is gone to the next one that appears: on the
    Talos lab (2026-12-02) a node had two of its four drives out, one came
    back and was given the name recorded for the other, and that drive's
    entries were matched to it by name. Its partitions were in the result
    twice, the second ``bdev_examine`` answered "File exists", and the node
    could not be restarted. So a live device that an entry identifies by its
    path, serial or partuuid is that entry's alone, and so is one a name has
    already been matched to. Nor is one device returned for two entries that
    both identify it (one by its serial, another by its partuuid): the first
    keeps it and the other is missing."""
    by_path = _index_by_selector(host_devices)
    # A path of a multipath map shares the map's serial; the map is the device.
    by_serial = {d["serial"]: d for d in host_devices if not d.get("multipath_map")}
    by_name = {d["name"]: d for d in host_devices}
    by_partuuid = {d["partuuid"].lower(): d for d in host_devices
                   if d.get("partuuid")}

    def _by_identity(entry):
        """The live device the entry identifies, and by what."""
        path = entry.get("path")
        if path:
            # A caller-selected path is the device's whole identity: a path
            # that no longer answers is a missing device, not an invitation
            # to fall back to serial/partuuid/name and guess at a different
            # one that happens to still be there.
            return by_path.get(path), "path"
        live = by_serial.get(entry.get("serial"))
        if live is None and entry.get("partuuid"):
            return by_partuuid.get(entry["partuuid"].lower()), "partuuid"
        return live, "serial"

    # What the entries identify is settled before any name is tried: the
    # entry a name would rob may come later in the list.
    taken = {id(live) for live, _ in map(_by_identity, configured_entries) if live is not None}
    resolved, missing = [], []
    returned: set = set()
    for entry in configured_entries:
        path = entry.get("path")
        live, matched_by = _by_identity(entry)
        if live is not None and id(live) in returned:
            logger.warning(
                f"Configured block device {entry.get('name')} (serial "
                f"{entry.get('serial')}) is matched by {matched_by} to "
                f"{live.get('name')}, which an earlier entry already is; it is "
                f"not used twice")
            missing.append(entry)
            continue
        if live is None and not path and (name_fallback or not entry.get("serial")):
            named = by_name.get(entry.get("name"))
            if named is not None and id(named) in taken:
                logger.warning(
                    f"Configured block device {entry.get('name')} (serial "
                    f"{entry.get('serial')}) is not on the host, and its name is now "
                    f"that of a device another entry is matched to (serial "
                    f"{named.get('serial')}); it is not matched by name")
            elif named is not None:
                live, matched_by = named, "name"
                taken.add(id(named))
        if live is None:
            missing.append(entry)
            continue
        returned.add(id(live))
        unsafe_reason = _unsafe_live_device_reason(live)
        if unsafe_reason:
            logger.warning(
                f"Configured block device {entry.get('name')} (serial "
                f"{entry.get('serial')}) matched live device {live.get('name')} "
                f"by {matched_by}, but it is {unsafe_reason}; refusing to "
                f"reuse it as storage")
            missing.append(entry)
            continue
        resolved_entry = {
            "name": live["name"],
            "current_path": live["device_path"],
            "serial": live.get("serial") or entry.get("serial"),
            "by_id": path or live.get("by_id_path") or entry.get("by_id", ""),
            "size": int(live.get("size") or entry.get("size") or 0),
            "numa": int(live.get("numa_node", entry.get("numa", -1))),
            "model": live.get("model", ""),
            "has_partitions": bool(live.get("has_partitions")),
        }
        if path:
            resolved_entry["path"] = path
        if live.get("wwn"):
            # LUN identity of a multi-attach (array LUN) device.
            resolved_entry["wwn"] = live["wwn"]
        if entry.get("type") == "part" or live.get("type") == "part":
            resolved_entry["type"] = "part"
            resolved_entry["partuuid"] = live.get("partuuid") or entry.get("partuuid", "")
        if entry.get("journal"):
            resolved_entry["journal"] = True
        if entry.get("journal_raid"):
            resolved_entry["journal_raid"] = True
        # A LUN the cluster's array plugin created (multi-attach): its
        # identity at the array, for multi_attach.mark_lun_devices.
        for key in ("lun_wwn", "array_lun_id"):
            if entry.get(key):
                resolved_entry[key] = entry[key]
        # Block-size inputs for a new device's AIO bdev (choose_aio_block_size).
        # An agent that predates them sends none; the chooser copes.
        for key in ("logical_block_size", "physical_block_size", "start_bytes"):
            if live.get(key) is not None:
                resolved_entry[key] = live[key]
        # The block size this device was formatted with, kept on the config
        # entry as a second copy of NVMeDevice.aio_block_size. Only for the
        # very same device: a different device in the same slot is new.
        if entry.get("aio_block_size") and resolved_entry["serial"] == entry.get("serial"):
            resolved_entry["aio_block_size"] = int(entry["aio_block_size"])
        # I/O engine inputs: the kernel name and lsblk type (an agent that
        # predates them sends neither; a /dev/mapper/ or /dev/dm- path still
        # shows a device-mapper node), the engine the rule gives, and the
        # engine recorded on the config entry for the very same device.
        if live.get("kname"):
            resolved_entry["kname"] = live["kname"]
        if live.get("type"):
            resolved_entry["dev_type"] = live["type"]
        resolved_entry["io_engine"] = lblk_io_engine_for(resolved_entry)
        if (entry.get("lblk_io_engine") in constants.LBLK_IO_ENGINES
                and resolved_entry["serial"] == entry.get("serial")):
            resolved_entry["lblk_io_engine"] = entry["lblk_io_engine"]
        resolved.append(resolved_entry)
    return resolved, missing


def choose_aio_block_size(entry) -> int:
    """Block size for the AIO bdev of a NEW lblk device (inventory or
    resolved entry): AIO_DEFAULT_BLOCK_SIZE (4096) whenever the device allows
    it, the device's logical block size otherwise. 4096 is possible when it is
    a multiple of the logical block size, the device size is a multiple of it,
    and, for a partition whose start is known, the start is 4096-aligned.

    An agent that predates ``logical_block_size`` does not send it. 4096 is
    still chosen then when the size allows it: every logical block size up to
    4096 divides it, so SPDK accepts it, and addAioDevices retries a new
    device without a block size if SPDK refuses (logical block size above
    4096). When 4096 is not possible, 0 (SPDK picks the logical block size) is
    returned instead of a guessed 512, which SPDK would refuse on a 4Kn
    device. Never used for a device that already has a record: that one keeps
    the block size it was formatted with (recorded_aio_block_size)."""
    target = constants.AIO_DEFAULT_BLOCK_SIZE
    try:
        logical = int(entry.get("logical_block_size") or 0)
    except (TypeError, ValueError):
        logical = 0
    fallback = max(0, logical)
    if logical > target or (logical > 0 and target % logical):
        return fallback
    size = int(entry.get("size") or 0)
    if size <= 0 or size % target:
        return fallback
    start = entry.get("start_bytes")
    if start is not None and int(start) % target:
        return fallback
    return target


def recorded_aio_block_size(snode, serial):
    """The block size the AIO bdev of the device with this serial was created
    with, from what the control plane recorded about it: its NVMeDevice
    record, the node's journal device record, and the node's ``lblk_devices``
    config entry (a plain dict, which a control-plane service that predates
    NVMeDevice.aio_block_size keeps intact on a read-modify-write of the
    node, while it drops the unknown model field).

    Returns the recorded size, 0 for a device recorded before block sizes were
    (legacy: create without a block size, as it was formatted), or None when
    nothing is recorded: a new device, which gets choose_aio_block_size."""
    known = False
    sizes = []
    devices = getattr(snode, "nvme_devices", None)
    for dev in devices if isinstance(devices, list) else []:
        if getattr(dev, "serial_number", None) == serial:
            known = True
            sizes.append(int(getattr(dev, "aio_block_size", 0) or 0))
    jm = getattr(snode, "jm_device", None)
    if jm is not None:
        data = getattr(jm, "device_data_dict", None)
        data = data if isinstance(data, dict) else {}
        if data.get("serial_number") == serial or getattr(jm, "serial_number", None) == serial:
            known = True
            sizes.append(int(data.get("aio_block_size") or 0))
            sizes.append(int(getattr(jm, "aio_block_size", 0) or 0))
    entries = getattr(snode, "lblk_devices", None)
    for entry in entries if isinstance(entries, list) else []:
        if isinstance(entry, dict) and entry.get("serial") == serial:
            sizes.append(int(entry.get("aio_block_size") or 0))
    recorded = next((s for s in sizes if s > 0), 0)
    if recorded:
        conflicting = sorted({s for s in sizes if s > 0 and s != recorded})
        if conflicting:
            logger.warning(f"Device {serial}: conflicting recorded AIO block sizes "
                           f"{[recorded] + conflicting}; using {recorded}")
        return recorded
    return 0 if known else None


def remember_aio_block_size(snode, serial, block_size):
    """Store the block size of a device's AIO bdev on the node's
    ``lblk_devices`` entry, next to NVMeDevice.aio_block_size (see
    recorded_aio_block_size). 0 (legacy) is never written."""
    entries = getattr(snode, "lblk_devices", None)
    if not block_size or not isinstance(entries, list):
        return
    for entry in entries:
        if isinstance(entry, dict) and entry.get("serial") == serial:
            entry["aio_block_size"] = int(block_size)


def check_aio_block_size(name, bdev, block_size):
    """Raise when the AIO bdev does not have the expected (non-zero) block
    size. A bdev that reports no block size is not checked."""
    if not block_size or not isinstance(bdev, dict):
        return
    actual = bdev.get("block_size")
    if isinstance(actual, int) and actual != block_size:
        raise Exception(f"AIO bdev {name} has block size {actual}, expected "
                        f"{block_size}; refusing to use it as storage")


_DM_PATH_PREFIXES = ("/dev/dm-", "/dev/mapper/")
_DM_BY_ID_PREFIXES = ("dm-name-", "dm-uuid-")


def _is_dm_path(path) -> bool:
    """A device path that names a device-mapper node: /dev/dm-N,
    /dev/mapper/<map>, or a /dev/disk/by-id/dm-name-* / dm-uuid-* link."""
    if not isinstance(path, str) or not path:
        return False
    if path.startswith(_DM_PATH_PREFIXES):
        return True
    return (path.startswith("/dev/disk/by-id/")
            and path.rsplit("/", 1)[-1].startswith(_DM_BY_ID_PREFIXES))


def lblk_io_engine_for(dev) -> str:
    """The I/O engine the rule gives a block device (inventory dict,
    resolved entry, or a dict of paths): "uring" for a device-mapper node,
    "aio" for everything else (see constants.LBLK_IO_ENGINE_URING).

    A device-mapper node is one whose kernel name starts with "dm-" (this
    includes a partition kpartx mapped from a multipath map), whose lsblk
    TYPE is one of LBLK_DM_TYPES, or, for an agent that predates ``kname``
    and the type, whose path is /dev/dm-*, /dev/mapper/* or a by-id
    dm-name-* / dm-uuid-* link. Whole disks, sd*/nvme* partitions and md
    arrays stay on aio: md honours RWF_NOWAIT (EAGAIN is retried by SPDK)."""
    if not isinstance(dev, dict):
        return constants.LBLK_IO_ENGINE_AIO
    for key in ("kname", "name"):
        if str(dev.get(key) or "").startswith("dm-"):
            return constants.LBLK_IO_ENGINE_URING
    for key in ("dev_type", "type"):
        if dev.get(key) in constants.LBLK_DM_TYPES:
            return constants.LBLK_IO_ENGINE_URING
    for key in ("path", "filename", "device_path", "current_path", "by_id", "by_id_path"):
        if _is_dm_path(dev.get(key)):
            return constants.LBLK_IO_ENGINE_URING
    return constants.LBLK_IO_ENGINE_AIO


def recorded_lblk_io_engine(snode, serial):
    """The I/O engine recorded for the device with this serial: its
    NVMeDevice record, the node's journal device record and the node's
    ``lblk_devices`` entry (see recorded_aio_block_size for why all three).
    "uring" when any of them says so (a device is never moved back from
    uring implicitly), "aio" when it is recorded otherwise, None when nothing
    is recorded."""
    engines = []
    devices = getattr(snode, "nvme_devices", None)
    for dev in devices if isinstance(devices, list) else []:
        if getattr(dev, "serial_number", None) == serial:
            engines.append(getattr(dev, "lblk_io_engine", None))
    jm = getattr(snode, "jm_device", None)
    if jm is not None:
        data = getattr(jm, "device_data_dict", None)
        data = data if isinstance(data, dict) else {}
        if data.get("serial_number") == serial or getattr(jm, "serial_number", None) == serial:
            engines.append(data.get("lblk_io_engine"))
            engines.append(getattr(jm, "lblk_io_engine", None))
    entries = getattr(snode, "lblk_devices", None)
    for entry in entries if isinstance(entries, list) else []:
        if isinstance(entry, dict) and entry.get("serial") == serial:
            engines.append(entry.get("lblk_io_engine"))
    engines = [e for e in engines if e in constants.LBLK_IO_ENGINES]
    if constants.LBLK_IO_ENGINE_URING in engines:
        return constants.LBLK_IO_ENGINE_URING
    return constants.LBLK_IO_ENGINE_AIO if engines else None


def choose_lblk_io_engine(recorded, derived, what="") -> str:
    """The engine to create a device's base bdev with, from the recorded
    engine (None: nothing recorded) and the one the rule gives now
    (lblk_io_engine_for). The engine does not change the on-disk format, so
    it may be re-derived; the recorded one is kept, except that the rule's
    uring wins over a recorded aio: bdev_aio cannot serve a device-mapper
    node at all (e.g. a device recorded before the engine existed)."""
    if derived == constants.LBLK_IO_ENGINE_URING:
        if recorded == constants.LBLK_IO_ENGINE_AIO:
            logger.warning(f"{what}: recorded I/O engine is aio, but the device is a "
                           f"device-mapper node, which bdev_aio cannot serve; using uring")
        return constants.LBLK_IO_ENGINE_URING
    if recorded == constants.LBLK_IO_ENGINE_URING:
        return constants.LBLK_IO_ENGINE_URING
    return constants.LBLK_IO_ENGINE_AIO


def lblk_io_engine_of_device(snode, dev, live=None, filename=None) -> str:
    """The engine for (re-)creating the base bdev of an existing lblk device
    record ``dev``: its recorded engine (the record itself, the journal
    record, the node's config entry), with the rule applied to the live
    inventory dict ``live`` (if any), the ``filename`` the bdev is opened on
    and the stored paths."""
    serial = getattr(dev, "serial_number", None)
    engines = [recorded_lblk_io_engine(snode, serial), getattr(dev, "lblk_io_engine", None)]
    engines = [e for e in engines if e in constants.LBLK_IO_ENGINES]
    recorded = None
    if engines:
        recorded = (constants.LBLK_IO_ENGINE_URING
                    if constants.LBLK_IO_ENGINE_URING in engines
                    else constants.LBLK_IO_ENGINE_AIO)
    probe = {"device_path": getattr(dev, "device_path", "") or "",
             "by_id_path": getattr(dev, "by_id_path", "") or ""}
    if isinstance(live, dict):
        probe.update(live)
    probe["filename"] = filename or ""
    return choose_lblk_io_engine(recorded, lblk_io_engine_for(probe),
                                 what=f"Device {serial}")


def remember_lblk_io_engine(snode, serial, io_engine):
    """Store a device's I/O engine on the node's ``lblk_devices`` entry, next
    to NVMeDevice.lblk_io_engine (see recorded_lblk_io_engine)."""
    entries = getattr(snode, "lblk_devices", None)
    if io_engine not in constants.LBLK_IO_ENGINES or not isinstance(entries, list):
        return
    for entry in entries:
        if isinstance(entry, dict) and entry.get("serial") == serial:
            entry["lblk_io_engine"] = io_engine


def bdev_io_engine(bdev):
    """The engine of a live bdev (a bdev_get result) by its driver-specific
    info: "aio", "uring", or None when it does not say."""
    driver = bdev.get("driver_specific") if isinstance(bdev, dict) else None
    if isinstance(driver, dict):
        for engine in (constants.LBLK_IO_ENGINE_URING, constants.LBLK_IO_ENGINE_AIO):
            if engine in driver:
                return engine
    return None


def _lblk_bdev_rpc(rpc_client, io_engine, op):
    """The bdev_aio_<op> or bdev_uring_<op> method of ``rpc_client``."""
    if io_engine == constants.LBLK_IO_ENGINE_URING:
        return getattr(rpc_client, f"bdev_uring_{op}"), f"bdev_uring_{op}"
    return getattr(rpc_client, f"bdev_aio_{op}"), f"bdev_aio_{op}"


def delete_lblk_bdev(rpc_client, name, io_engine=constants.LBLK_IO_ENGINE_AIO):
    """bdev_aio_delete or bdev_uring_delete, by the device's I/O engine."""
    delete, _ = _lblk_bdev_rpc(rpc_client, io_engine, "delete")
    return delete(name)


def rescan_lblk_bdev(rpc_client, name, io_engine=constants.LBLK_IO_ENGINE_AIO):
    """bdev_aio_rescan or bdev_uring_rescan (re-read the size of the block
    device), by the device's I/O engine."""
    rescan, _ = _lblk_bdev_rpc(rpc_client, io_engine, "rescan")
    return rescan(name)


def create_aio_bdev(rpc_client, name, filename, block_size=0, new_device=False,
                    verify=True, io_engine=constants.LBLK_IO_ENGINE_AIO):
    """Create the base bdev of an lblk device: bdev_aio_create, or for
    ``io_engine`` "uring" bdev_uring_create (same arguments, same block-size
    rules), with ``block_size`` (0: none, SPDK uses the logical block size),
    then (``verify``) check that the bdev has that block size; a caller that
    reads the bdev anyway passes verify=False and runs check_aio_block_size
    itself. Returns the block size requested. Raises when the bdev cannot be
    created or its block size differs from the one requested: building
    alceml over a bdev of another block size would make the device's data
    unreadable. Only for a ``new_device`` (nothing formatted on it yet) a
    refused block size is retried without one."""
    create, rpc_name = _lblk_bdev_rpc(rpc_client, io_engine, "create")
    if block_size:
        ret = create(name, filename, block_size=block_size)
        if not ret and new_device:
            logger.warning(f"{rpc_name} {name} ({filename}) with block size "
                           f"{block_size} failed on {rpc_client.host}; retrying with "
                           f"the device's logical block size")
            block_size = 0
            ret = create(name, filename)
    else:
        ret = create(name, filename)
    if not ret:
        raise Exception(f"{rpc_name} failed for {name} ({filename}) on {rpc_client.host}")
    if verify:
        check_aio_block_size(name, rpc_client.bdev_get(name), block_size)
    return block_size


def addAioDevices(rpc_client, snode, blk_entries):
    """lblk-mode sibling of addNvmeDevices: create one SPDK AIO bdev per
    resolved block device and model it as an NVMeDevice with
    bdev_type="aio". Idempotent — an already-present bdev (restart path) is
    reused. Everything above the base bdev (alceml, PT, subsystems) is
    built by the same code as for nvme devices."""
    devices = []
    next_physical_label = snode.physical_label
    for entry in blk_entries:
        bdev_name = aio_bdev_name_for_serial(entry["serial"])
        # A device the cluster knows is re-created with the block size it was
        # formatted with (0: legacy, none); only a new one gets the default.
        recorded = recorded_aio_block_size(snode, entry["serial"])
        if recorded is None and entry.get("aio_block_size"):
            recorded = int(entry["aio_block_size"])
        # The I/O engine: the recorded one, unless the rule says uring (a
        # device-mapper node, which bdev_aio cannot serve).
        recorded_engine = recorded_lblk_io_engine(snode, entry["serial"])
        if recorded_engine is None and entry.get("lblk_io_engine") in constants.LBLK_IO_ENGINES:
            recorded_engine = entry["lblk_io_engine"]
        io_engine = choose_lblk_io_engine(
            recorded_engine, entry.get("io_engine") or lblk_io_engine_for(entry),
            what=f"Block device {entry.get('name')} ({bdev_name})")
        ret = rpc_client.bdev_get(bdev_name)
        if not ret:
            # A path the caller selected the device by is opened as given.
            # Otherwise prefer the by-id path as the filename so a udev rename
            # between resolution and create cannot swap devices under us.
            filename = entry.get("path") or entry.get("by_id") or entry["current_path"]
            if recorded is None:
                expected = create_aio_bdev(rpc_client, bdev_name, filename,
                                           choose_aio_block_size(entry),
                                           new_device=True, verify=False,
                                           io_engine=io_engine)
            else:
                expected = create_aio_bdev(rpc_client, bdev_name, filename,
                                           recorded, verify=False,
                                           io_engine=io_engine)
        else:
            expected = recorded
            # A bdev that is still there is used as it is; record its engine.
            live_engine = bdev_io_engine(ret)
            if live_engine and live_engine != io_engine:
                logger.warning(f"Base bdev {bdev_name} exists as a {live_engine} bdev, "
                               f"expected {io_engine}; using it as it is")
                io_engine = live_engine
        rpc_client.bdev_examine(bdev_name)
        rpc_client.bdev_wait_for_examine()

        bdev = rpc_client.bdev_get(bdev_name)
        if not bdev:
            raise Exception(f"AIO bdev {bdev_name} not found after create on {rpc_client.host}")
        check_aio_block_size(bdev_name, bdev, expected)
        total_size = bdev['block_size'] * bdev['num_blocks']
        if total_size == 0:
            logger.warning(f"Skipping zero-size block device {entry['name']} ({bdev_name})")
            continue
        # A new device is formatted at the block size its bdev has now.
        aio_block_size = int(bdev['block_size']) if recorded is None else recorded
        remember_aio_block_size(snode, entry["serial"], aio_block_size)
        remember_lblk_io_engine(snode, entry["serial"], io_engine)

        # Queue-depth sampling feeds the control-plane hung-IO watchdog
        # (AIO has no bdev_nvme-style timeout/action_on_timeout).
        try:
            rpc_client.bdev_set_qd_sampling_period(
                bdev_name, constants.AIO_QD_SAMPLING_PERIOD_US)
        except Exception as e:
            logger.warning(f"qd-sampling enable failed on {bdev_name}: {e}")

        devices.append(
            NVMeDevice({
                'uuid': str(uuid.uuid4()),
                'device_name': entry["name"],
                'size': total_size,
                'physical_label': next_physical_label,
                'pcie_address': "",
                'model_id': entry.get("model", ""),
                'serial_number': entry["serial"],
                'nvme_bdev': bdev_name,
                'nvme_controller': "",
                'bdev_type': "aio",
                'aio_block_size': aio_block_size,
                'lblk_io_engine': io_engine,
                'device_path': entry["current_path"],
                'by_id_path': entry.get("path") or entry.get("by_id", ""),
                'node_id': snode.get_id(),
                'cluster_id': snode.cluster_id,
                'status': NVMeDevice.STATUS_ONLINE
            }))
    return devices


def get_random_snapshot_vuid(all_lvols=None, all_snapshots=None):
    # Monotonic allocation via DBController.next_vuid — shares the single vuid
    # sequence with lvols/clones (one numeric space, so no cross-collision).
    # Replaces the old random-pick + scan-all-snapshots dedupe (O(N) per create).
    # Args kept for call-site compatibility but no longer used.
    from simplyblock_core.db_controller import DBController
    return DBController().next_vuid()


def pull_docker_image_with_retry(client: docker.DockerClient, image_name, retries=3, delay=5):
    """
    Pulls a Docker image with retries in case of failure.

    Args:
        client (docker.DockerClient): The Docker client instance.
        image_name (str): The name of the Docker image to pull.
        retries (int): Number of retry attempts. Defaults to 3.
        delay (int): Delay between retries in seconds. Defaults to 5.

    Returns:
        docker.models.images.Image: The pulled Docker image.

    Raises:
        DockerException: If all retry attempts fail.
    """
    for attempt in range(1, retries + 1):
        try:
            print(f"Attempt {attempt}: Pulling image '{image_name}'...")
            image = client.images.pull(image_name)
            print(f"Image '{image_name}' pulled successfully.")
            return image
        except (APIError, DockerException, ImageNotFound) as e:
            print(f"Error pulling image (attempt {attempt}): {e}")
            if attempt < retries:
                time.sleep(delay)
            else:
                print("All retries failed.")
                raise


def next_free_hublvol_port(cluster_id):
    return get_next_nvmf_port(cluster_id)


def validate_sockets(sockets_to_use, cores_by_numa):
    for sock in sockets_to_use:
        if sock not in cores_by_numa:
            print(f"Error: Socket {sock} not in system sockets {cores_by_numa}")


def detect_nics():
    nics = {}
    net_path = "/sys/class/net"
    for nic in os.listdir(net_path):
        if nic.startswith("lo"):
            continue
        numa_node_path = os.path.join(net_path, nic, "device/numa_node")
        try:
            with open(numa_node_path, "r") as f:
                numa_node = int(f.read().strip())
        except Exception:
            numa_node = -1
        nics[nic] = numa_node
    return nics


def get_nvme_pci_devices():
    try:
        # Step 1: Get all NVMe devices that mounted or have partitions
        lsblk_output = subprocess.check_output(
            ["lsblk", "-dn", "-o", "NAME,MOUNTPOINT"],
            text=True
        )
        blocked_devices = []
        for line in lsblk_output.strip().splitlines():
            name = line.strip().split()
            partitions = subprocess.check_output(
                ["lsblk", "-n", f"/dev/{name[0]}"],
                text=True
            ).strip().splitlines()

            if len(name) > 1 or len(partitions) > 1:
                blocked_devices.append(name[0])

        # Step 3: Map NVMe devices to PCI addresses
        pci_addresses = []
        lspci_output = subprocess.check_output(
            "lspci -Dnn | grep '0108'",
            shell=True,
            text=True
        )
        pci_addresses = [line.split()[0] for line in lspci_output.strip().splitlines()]
        return pci_addresses, blocked_devices

    except subprocess.CalledProcessError:
        logger.warning("No NVMe devices with class 0108 found.")
        return [], []


def detect_nvmes(pci_allowed, pci_blocked, device_model, size_range, nvme_names):
    pci_addresses, blocked_devices = get_nvme_pci_devices()
    ssd_pci_set = set(pci_addresses)
    claim_devices_to_nvme()

    # Normalize SSD PCI addresses and user PCI list
    if pci_allowed:
        user_pci_set = {
            addr if len(addr.split(":")[0]) == 4 else f"0000:{addr}"
            for addr in pci_allowed
        }

        # Check for unmatched addresses
        unmatched = user_pci_set - ssd_pci_set
        if unmatched:
            logger.warning(f"Invalid PCI addresses: {', '.join(unmatched)}")
            pci_addresses = user_pci_set & ssd_pci_set
        else:
            pci_addresses = list(user_pci_set)
        for pci in pci_addresses:
            pci_utils.ensure_driver(pci, 'nvme', override=True)
        logger.debug(f"Found nvme devices are {pci_addresses}")
    elif device_model or size_range:
        pci_addresses = query_nvme_ssd_by_model_and_size(device_model, size_range)
        logger.debug(f"Found nvme devices are {pci_addresses}")
        pci_allowed = pci_addresses
    elif nvme_names:
        pci_addresses = query_nvme_ssd_by_namespace_names(nvme_names)
        pci_allowed = pci_addresses
    elif pci_blocked:
        user_pci_set = {
            addr if len(addr.split(":")[0]) == 4 else f"0000:{addr}"
            for addr in pci_blocked
        }
        rest = ssd_pci_set - user_pci_set
        pci_addresses = list(rest)

    for pci in pci_addresses:
        pci_utils.ensure_driver(pci, 'nvme')
    nvme_base_path = '/sys/class/nvme/'
    nvme_devices = [dev for dev in os.listdir(nvme_base_path) if dev.startswith('nvme')]
    nvmes = {}
    for dev in nvme_devices:
        try:
            dev_name = os.path.basename(dev)
            pattern = re.compile(rf"^{re.escape(dev_name)}n\d+$")
            device_symlink = os.path.join(nvme_base_path, dev)

            # Resolve the real path to get the actual device path
            real_path = os.path.realpath(device_symlink)

            # Read the PCI address from the 'address' file
            address_file = os.path.join(real_path, 'address')
            with open(address_file, 'r') as f:
                pci_address = f.read().strip()
            if any(pattern.match(block_device) for block_device in blocked_devices):
                if pci_address not in pci_allowed:
                    logger.debug(f"device {dev_name} is busy.. skipping")
                    continue
                logger.warning(f"PCI {pci_address} passed as allowed PCI, even it has partitions.. Formatting it now")
            # Read the NUMA node information
            numa_node_file = os.path.join(real_path, 'numa_node')
            with open(numa_node_file, 'r') as f:
                numa_node = f.read().strip()
            if pci_address not in pci_addresses:
                continue
            nvmes[dev_name] = {"pci_address": pci_address, "numa_node": numa_node}
        except Exception:
            continue
    return nvmes


def device_selectors(dev) -> set:
    """Every spelling one block device may be selected by.

    The persistent /dev/disk links, and only those. They are built from what the
    device reports about itself and they follow it: on the lab workers the disk
    the kernel calls sdb is the one the hypervisor calls drive-scsi0 and sda is
    drive-scsi2, so a host that probes its controllers in another order hands
    each kernel name to another disk while the links stay put.

    The kernel name (``sdb``) and the kernel path (``/dev/sdb``) are not here.
    They name a position in one boot's enumeration order, and a selection is not
    resolved once: ``sn_config_file`` is discarded and written whole on every
    configure, so nothing carries a resolution forward and the selector is read
    again at every node restart. A kernel name in it means the identity of a disk
    in a deployment is whichever disk the kernel enumerated into that position
    this time, which is the defect persistent names exist to close rather than a
    convenience to keep beside them.

    Every link the device answers to is a selector, not only the preferred one.
    The side that records a device and the side that looks it up again run
    different code on different machines, and a lookup matched against one
    side's ranking would miss a device present under another of its own names.
    ``by_id_path`` is included beside ``by_id_paths`` so an inventory taken
    before the second existed still resolves.
    """
    selectors = set(dev.get("by_id_paths") or [])
    selectors.add(dev.get("by_id_path", ""))
    selectors.discard("")
    return selectors


def _refuse_impersistent_names(names, devices, flag) -> None:
    """Refuse a selector that is a kernel name, saying what to use instead.

    The message carries the persistent names the device does answer to, so the
    correction is a copy rather than a trip to ``ls -l /dev/disk/by-id``, and
    names ``--blk-serials`` for a device udev published no link for: that device
    has no persistent name to offer and its serial is the only identity it has.
    """
    impersistent = {}
    for dev in devices:
        for kernel in (dev.get("name", ""), dev.get("device_path", "")):
            if kernel and kernel in names:
                impersistent[kernel] = sorted(device_selectors(dev))
    if not impersistent:
        return

    parts = []
    for kernel, persistent in sorted(impersistent.items()):
        if persistent:
            parts.append(f"{kernel} (use {' or '.join(persistent)})")
        else:
            parts.append(f"{kernel} (udev published no persistent name for it; "
                         f"select it with --blk-serials instead)")
    raise ValueError(
        f"{flag} takes a persistent /dev/disk name, and these are kernel names: "
        f"{', '.join(parts)}. A kernel name is a position in this boot's "
        f"enumeration order, and the selection is resolved again at every node "
        f"restart, so it names another disk after a reboot that probes the "
        f"controllers in another order")


def _index_by_selector(devices) -> dict:
    """Devices indexed by every spelling each one answers to."""
    return {selector: dev for dev in devices for selector in device_selectors(dev)}


def _unique_devices(devices) -> list:
    """The devices given, in order, with a device named twice kept once.

    A selection may name one device by two of its spellings -- its kernel name
    and one of its links -- and taking it twice would fail the duplicate-serial
    check below with a message about identity rather than about the selection.
    """
    seen, out = set(), []
    for dev in devices:
        if id(dev) in seen:
            continue
        seen.add(id(dev))
        out.append(dev)
    return out


def filter_eligible_block_devices(devices, include_names=None, exclude_names=None,
                                  include_serials=None, force_format=False):
    """Eligibility filter for the lblk cluster mode (pure — unit-testable).

    ``devices`` is the list produced by node_utils.get_block_devices_info().
    Both whole disks and partitions are eligible storage units. Common
    requirements: not a special device (LBLK_EXCLUDED_NAME_PREFIXES), no
    mountpoint anywhere in the subtree (a partition must be unmounted — not
    busy — to be used), no holders (LVM/md/dm-crypt), does not back the root
    filesystem, not read-only, non-zero size. A whole disk must additionally
    be unpartitioned unless ``force_format`` (the actual wipe happens at
    add-node); a partition only needs to be idle — its siblings may be in
    use by the OS or other software.

    Selection is one of: ``include_names`` (explicitly requested devices must
    exist AND be eligible — a busy requested device is a hard error),
    ``exclude_names`` (all eligible minus these), ``include_serials``
    (matched against the serial/WWN identity). Without a selection, every
    eligible whole disk is taken (partitions are never auto-selected — they
    must be requested explicitly by name or serial).

    The two name channels take a persistent /dev/disk name and refuse a kernel
    name or kernel path, because the selection is re-resolved at every node
    restart and a kernel name does not survive one. ``device_selectors`` is
    where that set is built and says why the kernel spellings are gone.

    Returns ``(eligible_devices, rejected)`` where rejected is a list of
    ``(device_dict, reason)``. Raises ValueError on a requested-but-
    ineligible name/serial, on duplicate serials among the selection, or on
    a selection containing both a disk and one of its own partitions.
    """
    include_names = set(include_names or [])
    exclude_names = set(exclude_names or [])
    include_serials = set(include_serials or [])

    def _ineligible_reason(dev):
        if dev.get("type") not in ("disk", "part"):
            return "not a disk or partition"
        if dev["name"].startswith(constants.LBLK_EXCLUDED_NAME_PREFIXES):
            return "special device type"
        unsafe_reason = _unsafe_live_device_reason(dev)
        if unsafe_reason:
            return unsafe_reason
        if dev.get("ro"):
            return "read-only"
        if not dev.get("size"):
            return "zero size"
        if dev.get("type") == "disk" and dev.get("has_partitions") and not force_format:
            return "partitioned (pass --force to format at add-node)"
        return None

    eligible, rejected = [], []
    for dev in devices:
        reason = _ineligible_reason(dev)
        if reason:
            rejected.append((dev, reason))
        else:
            eligible.append(dev)

    _refuse_impersistent_names(include_names, devices, "--blk-names")
    _refuse_impersistent_names(exclude_names, devices, "--blk-names-exclude")

    by_selector = _index_by_selector(eligible)
    rejected_by_selector = {
        selector: reason
        for dev, reason in rejected
        for selector in device_selectors(dev)
    }
    if include_names:
        missing = sorted(include_names - set(by_selector))
        if missing:
            details = {n: rejected_by_selector.get(n, "not present") for n in missing}
            raise ValueError(f"requested block devices are not eligible: {details}")
        selected = _unique_devices(by_selector[n] for n in sorted(include_names))
    elif include_serials:
        by_serial = {d["serial"]: d for d in eligible}
        missing_serials = include_serials - set(by_serial)
        if missing_serials:
            raise ValueError(
                f"no eligible block device found for serial(s): {sorted(missing_serials)}")
        selected = [by_serial[s] for s in sorted(include_serials)]
    else:
        # Auto-selection takes whole disks only: silently absorbing idle
        # partitions of otherwise-used disks would be a data-loss trap.
        selected = [d for d in eligible
                    if not (device_selectors(d) & exclude_names)
                    and d.get("type") == "disk"]

    serials = [d["serial"] for d in selected]
    dupes = {s for s in serials if serials.count(s) > 1}
    if dupes:
        raise ValueError(
            f"duplicate serial number(s) among selected block devices: {sorted(dupes)}; "
            f"device identity requires unique serials per node")

    # A whole disk selected for format and one of its own partitions selected
    # as a unit cannot coexist — the disk wipe would destroy the partition.
    selected_disk_names = {d["name"] for d in selected if d.get("type") == "disk"}
    conflicting = sorted(d["name"] for d in selected
                         if d.get("type") == "part"
                         and d.get("parent_name") in selected_disk_names)
    if conflicting:
        raise ValueError(
            f"selection contains partition(s) {conflicting} of a disk that is "
            f"itself selected; select either the whole disk or its partitions")
    return selected, rejected


def _journal_split_disks(devices):
    """``{disk_name: (jm_part, data_part)}`` for every whole disk of the
    inventory that a previous configure laid out with
    node_utils.partition_disk_for_journal."""
    found = {}
    for dev in devices:
        if dev.get("type") == "disk" and dev.get("has_partitions"):
            pair = node_utils.journal_split_partitions(dev["name"], devices)
            if pair:
                found[dev["name"]] = pair
    return found


def _paired_entries(jm_dev, data_dev):
    """Config entries of a journal partition and its data partition. The
    journal entry names its data partner (``_pair``), which keeps the two on
    the same storage node when the devices are dealt to the nodes of a host;
    generate_configs removes the marker before the config is written."""
    for part in (jm_dev, data_dev):
        unsafe = _unsafe_live_device_reason(part)
        if unsafe:
            raise ValueError(f"simplyblock partition {part['name']} is {unsafe}")
    jm_entry, data_entry = _journal_and_data_entries(
        jm_dev, data_dev, journal_raid=node_utils.is_journal_raid_member(jm_dev["name"]))
    jm_entry["_pair"] = data_entry["name"]
    return jm_entry, data_entry


def _journal_and_data_entries(jm_dev, data_dev, journal_raid=False):
    """Config entries of the journal and the data partition of one split.

    The journal entry is flagged ``journal``, and ``journal_raid`` when it is
    a member of the node's journal raid rather than the whole journal. It
    names the data partition that shares the device with it
    (``data_serial``): the two are lost together, which is how the loss of a
    data device is traced to the journal raid member that went with it."""
    jm_entry = _lblk_entry_from_inventory(jm_dev)
    jm_entry["journal"] = True
    if journal_raid:
        jm_entry["journal_raid"] = True
    data_entry = _lblk_entry_from_inventory(data_dev)
    jm_entry["data_serial"] = data_entry["serial"]
    return jm_entry, data_entry


def lblk_journal_raid_member_bdev(lblk_entries, data_serial) -> str:
    """AIO bdev name of the journal raid member that shares its device with
    the data device of serial ``data_serial``, or "" when there is none."""
    for entry in lblk_entries or []:
        if (entry.get("journal_raid") and entry.get("serial")
                and data_serial and entry.get("data_serial") == data_serial):
            return aio_bdev_name_for_serial(entry["serial"])
    return ""


def _refuse_mixed_or_shared_drive_selection(selected, split_disks, devices, known_serials=(),
                                            journal_device=False):
    """Refuse a selection that names whole disks and partitions together, or
    two partitions of one drive.

    - Whole disks and partitions are two ways to hand storage over, and a host
      uses one of them: a selection of both is one nobody reviewed as a whole.
      The exception is a dedicated journal device (``journal_device``): it is
      a whole disk, also beside partitions. That each node gets exactly one
      is checked when the devices are dealt (lblk_node_journal_layout).
    - Two partitions of one drive are lost together, but everything that
      places data and builds the journal mirror counts each device as a
      failure unit of its own. The journal and the data partition of an
      earlier split (split_partition_for_journal) are the one partition that
      was selected, and count as one.

    A selection made of the devices an existing node configuration of this
    host already carries (``known_serials``) is not refused: a configure runs
    again at every start of a storage node pod, and a node added before these
    rules keeps the devices it has."""
    known = set(known_serials or ())

    def _is_known(dev):
        parts = split_disks.get(dev["name"]) or (dev,)
        return any(s in known for part in parts
                   for s in (part.get("serial"), part.get("legacy_serial")) if s)

    if selected and all(_is_known(dev) for dev in selected):
        return
    disks = sorted(d["name"] for d in selected if d.get("type") == "disk")
    parts = [d for d in selected if d.get("type") == "part"]
    if disks and parts and not journal_device:
        raise ValueError(
            f"selection names whole disks {disks} and partitions "
            f"{sorted(d['name'] for d in parts)}; a host hands over whole disks or "
            f"partitions, never both (but for the one journal disk of "
            f"--lblk-journal-device)")
    by_drive: dict = {}
    for part in parts:
        pair = node_utils.split_partition_partner(part, devices)
        unit = pair[0]["name"] if pair else part["name"]
        by_drive.setdefault(part.get("parent_name", ""), set()).add(unit)
    shared = {drive: sorted(units) for drive, units in by_drive.items()
              if drive and len(units) > 1}
    if shared:
        raise ValueError(
            f"selection names more than one partition of the same drive: {shared}; "
            f"the partitions of a drive are lost together, select one per drive")


def detect_lblk_devices(include_names=None, exclude_names=None,
                        include_serials=None, force_format=False,
                        min_units=constants.LBLK_MIN_DEVICES_PER_NODE,
                        known_serials=None, journal_device=False):
    """Local-host block-device detection for `sn configure --lblk`.
    Returns ``{name: config_entry}`` where config_entry is the shape stored
    in the node config file's ``lblk_devices`` list.

    A configure runs again on every start of a storage node pod, so the
    selection may name devices that an earlier configure already split into
    a journal and a data partition:

    - A whole disk laid out by partition_disk_for_journal carries the two
      partitions and is no longer an unpartitioned disk. It is offered to the
      selection as the whole disk it was, and is replaced by its two
      partitions in the result.
    - A partition split by split_partition_for_journal is now the journal
      partition (it kept its number and PARTUUID); its data partition is
      added next to it.

    The two partitions of a split are returned next to each other, at the
    position the device had in the selection, with the journal flagged, so a
    re-configure deals the same devices to the same nodes as the first one.

    ``min_units`` is the number of selected units below which the selection
    is refused. A caller that splits devices into journal and data
    partitions afterwards passes 1 and checks the result itself.

    A selection of whole disks together with partitions, or of two partitions
    of one drive, is refused, unless it is the one an existing node of this
    host runs on (``known_serials``, see
    _refuse_mixed_or_shared_drive_selection). With ``journal_device`` whole
    disks may be named beside partitions: the dedicated journal devices."""
    devices = node_utils.get_block_devices_info()
    split_disks = _journal_split_disks(devices)
    # A partition that was selected and split (split_partition_for_journal)
    # leaves, on a drive that carries nothing else, exactly what a split whole
    # disk leaves: a simplyblock journal and data partition. The selection
    # tells the two apart. One that names the partition gets the partition
    # (which kept its PARTUUID, as the journal partition) and its partner
    # below; only a drive nobody named a partition of is the whole disk it
    # was. Read the other way, the named partition was hidden with its drive
    # and the configure of every later pod start failed "not present".
    named = set(include_names or [])
    named_serials = set(include_serials or [])
    split_disks = {
        disk: pair for disk, pair in split_disks.items()
        if not any((device_selectors(part) & named)
                   or ({part.get("serial"), part.get("legacy_serial")} & named_serials)
                   for part in pair)}
    taken: set = set()
    for jm_part, data_part in split_disks.values():
        taken.update((jm_part["name"], data_part["name"]))
    # A split disk is offered as the whole disk it was, without its
    # partitions: it is exactly what the selection asked for, and neither its
    # partitions nor (with --force) the disk itself may be taken separately.
    offered = []
    for dev in devices:
        if dev.get("name") in taken:
            continue
        if dev.get("name") in split_disks:
            dev = dict(dev, has_partitions=False)
        offered.append(dev)
    selected, rejected = filter_eligible_block_devices(
        offered, include_names=include_names, exclude_names=exclude_names,
        include_serials=include_serials, force_format=force_format)
    for dev, reason in rejected:
        logger.debug(f"block device {dev['name']} skipped: {reason}")
    _refuse_mixed_or_shared_drive_selection(selected, split_disks, devices, known_serials,
                                            journal_device=journal_device)
    requested = set(include_names or [])
    result = {}
    for dev in selected:
        if dev["name"] in split_disks:
            jm_part, data_part = split_disks[dev["name"]]
            logger.info(f"block device {dev['name']} already carries a journal and a data "
                        f"partition; using {jm_part['name']} and {data_part['name']}")
            jm_entry, data_entry = _paired_entries(jm_part, data_part)
            result[jm_entry["name"]] = jm_entry
            result[data_entry["name"]] = data_entry
            continue
        if dev.get("type") == "part":
            pair = node_utils.split_partition_partner(dev, devices)
            if pair:
                if pair[0]["name"] in result:
                    continue  # both partitions of the split were selected
                logger.info(f"partition {dev['name']} was split into journal "
                            f"{pair[0]['name']} and data {pair[1]['name']} before; "
                            f"using both")
                jm_entry, data_entry = _paired_entries(*pair)
                result[jm_entry["name"]] = jm_entry
                result[data_entry["name"]] = data_entry
                continue
        if dev.get("serial_synthetic"):
            logger.warning(
                f"block device {dev['name']} has no hardware serial/WWN; using "
                f"synthetic identity {dev['serial']} (stable across reboots "
                f"only while size and by-id path are unchanged)")
        entry = {
            "name": dev["name"],
            "serial": dev["serial"],
            "by_id": dev.get("by_id_path", ""),
            "size": int(dev["size"]),
            "numa": int(dev.get("numa_node", -1)),
        }
        # The stable path the caller selected the device by is its identity
        # from here on: add-node and every restart look it up by that path
        # alone, and the AIO bdev is opened on it (resolve_lblk_entries).
        given = sorted(requested & device_selectors(dev))
        if given:
            entry["path"] = given[0]
        if dev.get("type") == "part":
            entry["type"] = "part"
            entry["partuuid"] = dev.get("partuuid", "")
            entry["parent_serial"] = dev.get("parent_serial", "")
            if dev.get("legacy_serial"):
                entry["legacy_serial"] = dev["legacy_serial"]
        result[dev["name"]] = entry
    if len(result) < min_units:
        raise ValueError(
            f"lblk mode requires at least {min_units} "
            f"partitions or SSDs per node; only {len(result)} eligible unit(s) "
            f"selected: {sorted(result)}")
    return result


def lblk_device_units(lblk_entries) -> dict:
    """``{unit_key: [entry names]}`` in selection order: the devices that are
    dealt to the storage nodes of a host as one. The journal and the data
    partition of a split are one unit, every other device is its own."""
    units: dict = {}
    partners = {e["_pair"] for e in lblk_entries.values() if e.get("_pair")}
    for name, entry in lblk_entries.items():
        if name in partners:
            continue
        units[name] = [name] + ([entry["_pair"]] if entry.get("_pair") else [])
    return units


def _lblk_entry_from_inventory(dev) -> dict:
    """Config-entry shape (detect_lblk_devices) from an inventory dict."""
    entry = {
        "name": dev["name"],
        "serial": dev["serial"],
        "by_id": dev.get("by_id_path", ""),
        "size": int(dev["size"]),
        "numa": int(dev.get("numa_node", -1)),
    }
    if dev.get("type") == "part":
        entry["type"] = "part"
        entry["partuuid"] = dev.get("partuuid", "")
        entry["parent_serial"] = dev.get("parent_serial", "")
        if dev.get("legacy_serial"):
            entry["legacy_serial"] = dev["legacy_serial"]
    return entry


def split_lblk_journal_partition(lblk_entries, jm_percent=3):
    """Carve the journal for a partition-backed lblk node.

    When the selection contains partitions, the SMALLEST selected partition is
    split in two: a journal partition and a data partition covering the
    remainder. The journal is sized at ``jm_percent`` of the node's total
    selected capacity, floored at LBLK_JM_MIN_SIZE and capped at
    LBLK_JM_SPLIT_MAX_FRACTION of the partition being split.

    Whole-disk-only selections are returned unchanged (split_lblk_journal_disk
    handles them). Idempotent: a selection already carrying a journal-flagged
    entry is returned unchanged.

    Runs on the storage node during `sn configure`. Returns the updated
    ``{name: entry}`` dict with the journal entry flagged ``journal: True``,
    in place of the partition that was split.
    """
    partitions = {n: e for n, e in lblk_entries.items() if e.get("type") == "part"}
    if not partitions:
        return lblk_entries
    if any(e.get("journal") for e in lblk_entries.values()):
        return lblk_entries

    target_name = min(partitions, key=lambda n: partitions[n]["size"])
    target = partitions[target_name]
    total_size = sum(e["size"] for e in lblk_entries.values())
    jm_bytes = max(total_size * int(jm_percent) // 100, constants.LBLK_JM_MIN_SIZE)
    max_jm = int(target["size"] * constants.LBLK_JM_SPLIT_MAX_FRACTION)
    if jm_bytes > max_jm:
        raise ValueError(
            f"journal needs {jm_bytes} bytes ({jm_percent}% of {total_size}, "
            f"min {constants.LBLK_JM_MIN_SIZE}) but the smallest selected "
            f"partition {target_name} ({target['size']} bytes) may contribute "
            f"at most {max_jm}; provide a larger partition")

    logger.info(f"Splitting partition {target_name} into a {jm_bytes}-byte "
                f"journal partition and a data partition")
    jm_dev, data_dev = node_utils.split_partition_for_journal(target_name, jm_bytes)
    return _replace_with_pair(lblk_entries, target_name, jm_dev, data_dev)


def _replace_with_pair(lblk_entries, target_name, jm_dev, data_dev, journal_raid=False):
    """``lblk_entries`` with the entry ``target_name`` replaced, at its
    position, by the journal and the data partition it was split into."""
    jm_entry, data_entry = _journal_and_data_entries(jm_dev, data_dev, journal_raid=journal_raid)
    result = {}
    for name, entry in lblk_entries.items():
        if name == target_name:
            result[jm_entry["name"]] = jm_entry
            result[data_entry["name"]] = data_entry
        else:
            result[name] = entry
    return result


def split_lblk_journal_disk(lblk_entries, jm_percent=3):
    """Carve the journal from a whole disk of the selection.

    The smallest selected disk is partitioned into a journal partition and a
    data partition covering the remainder. The journal is sized at
    ``jm_percent`` of the node's total selected capacity, floored at
    LBLK_JM_MIN_SIZE and capped at LBLK_JM_SPLIT_MAX_FRACTION of the disk.

    The journal stays on that disk for the life of the node: disks selected
    later do not receive a share of it.

    Runs on the storage node during `sn configure`. Returns the updated
    ``{name: entry}`` dict with the journal entry flagged ``journal: True``,
    in place of the disk that was partitioned.
    """
    target_name = min(lblk_entries, key=lambda n: lblk_entries[n]["size"])
    target = lblk_entries[target_name]
    total_size = sum(e["size"] for e in lblk_entries.values())
    jm_bytes = max(total_size * int(jm_percent) // 100, constants.LBLK_JM_MIN_SIZE)
    max_jm = int(target["size"] * constants.LBLK_JM_SPLIT_MAX_FRACTION)
    if jm_bytes > max_jm:
        raise ValueError(
            f"journal needs {jm_bytes} bytes ({jm_percent}% of {total_size}, "
            f"min {constants.LBLK_JM_MIN_SIZE}) but the smallest selected "
            f"disk {target_name} ({target['size']} bytes) may contribute "
            f"at most {max_jm}; provide a larger disk")

    logger.info(f"Partitioning disk {target_name} into a {jm_bytes}-byte "
                f"journal partition and a data partition")
    jm_dev, data_dev = node_utils.partition_disk_for_journal(target_name, jm_bytes)
    return _replace_with_pair(lblk_entries, target_name, jm_dev, data_dev)


_MIB = 1024 * 1024


def lblk_journal_raid_member_size(unit_sizes, jm_percent=3) -> int:
    """Size of each journal raid member of a node whose devices have
    ``unit_sizes``, in bytes, a whole number of MiB.

    Every device gives a journal partition of the same size: ``jm_percent``
    of the smallest device, floored at LBLK_JM_MIN_SIZE, and never more than
    LBLK_JM_SPLIT_MAX_FRACTION of that device. The size depends on no other
    device and not on their number, so a device that joins the node later is
    split to the same size and none of the existing partitions has to change.
    The journal the node can use is that size times the devices of the
    smallest raid0 leg (jm_raid.usable_members): mirrored, about half of what
    the devices give. Pure."""
    sizes = [int(s) for s in unit_sizes]
    smallest = min(sizes)
    member = max(smallest * int(jm_percent) // 100, constants.LBLK_JM_MIN_SIZE)
    member = -(-member // _MIB) * _MIB
    max_member = int(smallest * constants.LBLK_JM_SPLIT_MAX_FRACTION)
    if member > max_member:
        raise ValueError(
            f"each device gives a journal partition of {member} bytes ({jm_percent}% of "
            f"the smallest of the node's {len(sizes)} devices, min "
            f"{constants.LBLK_JM_MIN_SIZE}), but that device ({smallest} bytes) may "
            f"contribute at most {max_member}; provide larger devices")
    return member


def split_lblk_journal_raid(lblk_entries, member_bytes, names=None):
    """Give the devices ``names`` of a node (all of them by default) a journal
    raid member each: every one is split into a journal partition of
    ``member_bytes`` and a data partition covering the remainder, a partition
    within its own bounds and a whole disk with a new partition table.

    The node's journal is the RAID 0+1 over those equal members
    (simplyblock_core/jm_raid.py), so it survives the loss of a device and
    its writes are spread over all of them.

    Runs on the storage node during `sn configure`. Returns the updated
    ``{name: entry}`` dict, each split device replaced at its position by its
    journal entry (flagged ``journal`` and ``journal_raid``) and its data
    entry. A device that fails to split raises ValueError and leaves the ones
    before it split; a configure that runs again recognises those
    (detect_lblk_devices) and lblk_node_journal_layout splits the rest to the
    same size."""
    result = dict(lblk_entries)
    for name in list(names if names is not None else lblk_entries):
        entry = result[name]
        if entry.get("type") == "part":
            logger.info(f"Splitting partition {name} into a {member_bytes}-byte "
                        f"journal raid member and a data partition")
            jm_dev, data_dev = node_utils.split_partition_for_journal(
                name, member_bytes, journal_name=node_utils.SB_JOURNAL_RAID_PARTITION_NAME)
        else:
            logger.info(f"Partitioning disk {name} into a {member_bytes}-byte "
                        f"journal raid member and a data partition")
            jm_dev, data_dev = node_utils.partition_disk_for_journal(
                name, member_bytes, journal_name=node_utils.SB_JOURNAL_RAID_PARTITION_NAME)
        result = _replace_with_pair(result, name, jm_dev, data_dev, journal_raid=True)
    return result


def previous_lblk_dedicated_journal_serials(config_paths=None) -> set:
    """Serials of the whole disks that an existing node configuration of this
    host runs with a dedicated journal device.

    Such a node keeps the journal on the smallest of its disks, chosen at
    add-node, and its config carries whole disks only and no journal-flagged
    entry. After the first add-node every one of those disks holds data, so
    none of them may ever be partitioned for a journal split, whatever the
    default layout of a later configure is. The configuration is read from
    the node config file and its read-only copy, which a configure discards
    and rewrites; the caller reads them before the discard."""
    serials: set = set()
    for entries in _previous_lblk_node_entries(config_paths):
        if any(e.get("journal") or e.get("type") == "part" for e in entries):
            continue
        serials.update(e["serial"] for e in entries if e.get("serial"))
    return serials


def previous_lblk_serials(config_paths=None) -> set:
    """Every serial the lblk devices of an existing node configuration of this
    host answer to (lblk_device_serials). Read before the configure discards
    the configuration, like previous_lblk_dedicated_journal_serials."""
    serials: set = set()
    for entries in _previous_lblk_node_entries(config_paths):
        serials |= lblk_device_serials(entries)
    return serials


def _lblk_known_serials_file() -> str:
    """Beside the node configuration, wherever that is."""
    return f"{constants.NODES_CONFIG_FILE}_lblk_known"


def remembered_lblk_serials(path=None, config_paths=None) -> set:
    """Every serial an lblk device of this host has answered to in a node
    configuration: those of the configuration there is now
    (previous_lblk_serials) and those recorded by earlier configures
    (remember_lblk_serials).

    The node configuration alone does not say it. A configure discards it
    before it generates the new one, so that a run that fails leaves no
    earlier deployment's file behind, and a run that fails writes nothing: the
    configure after it would find no device it knows, and hold a node that was
    added before the selection rules to rules it cannot meet, at every pod
    start from then on."""
    serials = previous_lblk_serials(config_paths)
    try:
        with open(path or _lblk_known_serials_file()) as handle:
            stored = json.load(handle)
    except (OSError, ValueError):
        stored = []
    if isinstance(stored, list):
        serials.update(s for s in stored if isinstance(s, str))
    return serials


def remember_lblk_serials(serials, path=None) -> None:
    """Record ``serials`` for remembered_lblk_serials. The file is replaced
    whole, through a rename, so a reader never finds half of it."""
    path = path or _lblk_known_serials_file()
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    scratch = f"{path}.tmp"
    with open(scratch, "w") as handle:
        json.dump(sorted(serials), handle)
    os.replace(scratch, path)


def _previous_lblk_node_entries(config_paths=None):
    """The ``lblk_devices`` list of every node in the node config file and
    its read-only copy that has one. A file that is missing or unreadable
    carries no node."""
    paths = config_paths or (constants.NODES_CONFIG_FILE,
                             f"{constants.NODES_CONFIG_FILE}_read_only")
    found = []
    for path in paths:
        try:
            with open(path) as handle:
                config = json.load(handle)
        except (OSError, ValueError):
            continue
        for node in (config or {}).get("nodes", []) or []:
            entries = node.get("lblk_devices") or []
            if entries:
                found.append(entries)
    return found


def lblk_journal_only_layout(lblk_entries, socket=0):
    """``sn configure --lblk-journal-only``: the node's one selected disk or
    partition becomes its journal, flagged, and is used whole (a disk is
    never partitioned). The node then has no local data device: on a
    multi-attach cluster whose array plugin creates each node's data LUN at
    add-node, that LUN is its data device. Raises ValueError unless exactly
    one disk or partition is selected."""
    if len(lblk_entries) != 1:
        raise ValueError(
            f"--lblk-journal-only needs exactly one disk or partition for the node on socket "
            f"{socket}; selected: {sorted(lblk_entries)}")
    name, entry = next(iter(lblk_entries.items()))
    return {name: dict(entry, journal=True)}


def lblk_node_journal_layout(lblk_entries, jm_percent=3, journal_device=False,
                             keep_serials=()):
    """Give one storage node's devices their journal.

    The default is a journal partition carved from the node's own devices:

    - A node of two or more devices, partitions and whole disks alike, carves
      it from all of them: every device gets a journal partition of the same
      size, and the journal is the RAID 0+1 over those members
      (split_lblk_journal_raid). Each one is ``jm_percent`` of the smallest
      device: see lblk_journal_raid_member_size.
    - A node whose devices already carry such members (an earlier split,
      reused by detect_lblk_devices) keeps them. A device of it without one
      -- a split that failed half way, a device added to the selection -- is
      split to the size of the existing members.
    - A node of a single device has nothing to mirror to: its partition
      (split_lblk_journal_partition) or disk (split_lblk_journal_disk) is
      split into the node's one journal partition and a data partition.
    - A node that already has a single journal partition keeps it, whatever
      the number of its devices. That is the layout of every node configured
      before the journal raid, whose other devices hold data from their first
      block on.

    A node of whole disks keeps a dedicated journal device instead -- the
    smallest disk, chosen at add-node -- when that was asked for
    (``journal_device``), when one of its disks belongs to an existing node
    that runs that layout (``keep_serials``), or when one of its disks
    carries simplyblock data or cannot be read. A node of partitions that was
    asked for one takes it from the one whole disk selected beside them
    (_journal_disk_beside_partitions). A disk is never partitioned
    when it might hold data: a configure runs again at every start of a
    storage node pod, and the data of an existing node starts at the first
    block of its disks, invisible to blkid.

    Returns the updated ``{name: entry}`` dict of the node."""
    if not lblk_entries:
        return lblk_entries
    journal = {n: e for n, e in lblk_entries.items() if e.get("journal")}
    members = {n: e for n, e in journal.items() if e.get("journal_raid")}
    if journal and not members:
        return lblk_entries
    if members:
        if len(members) != len(journal):
            raise ValueError(
                f"devices {sorted(journal)} mix journal raid members with a single "
                f"journal partition; they do not belong to one node")
        paired = {e.get("data_serial") for e in members.values()}
        unsplit = [n for n, e in lblk_entries.items()
                   if n not in members and e.get("serial") not in paired]
        if not unsplit:
            return lblk_entries
        in_use = sorted(n for n in unsplit
                        if node_utils.simplyblock_data_signature(n) is not False)
        if in_use:
            raise ValueError(
                f"devices {in_use} carry simplyblock data or cannot be read, but have no "
                f"journal raid member like the node's other devices {sorted(members)}; "
                f"they are not split")
        member_bytes = min(e["size"] for e in members.values())
        logger.info(f"devices {unsplit} join a node whose devices carry journal raid "
                    f"members of {member_bytes} bytes; splitting them to match")
        return split_lblk_journal_raid(lblk_entries, member_bytes, names=unsplit)

    mirrored = len(lblk_entries) >= 2
    partitions = {n: e for n, e in lblk_entries.items() if e.get("type") == "part"}
    if partitions and journal_device:
        return _journal_disk_beside_partitions(lblk_entries, partitions)
    if partitions:
        for name, entry in lblk_entries.items():
            if not (mirrored or entry.get("type") == "part"):
                continue
            if node_utils.simplyblock_data_signature(name) is not False:
                raise ValueError(
                    f"device {name} carries simplyblock data or cannot be read, but "
                    f"is not a journal or data partition of a previous split; it is not "
                    f"split")
        if mirrored:
            return split_lblk_journal_raid(lblk_entries, lblk_journal_raid_member_size(
                [e["size"] for e in lblk_entries.values()], jm_percent=jm_percent))
        return split_lblk_journal_partition(lblk_entries, jm_percent=jm_percent)
    if journal_device:
        logger.info(f"devices {sorted(lblk_entries)}: dedicated journal device requested")
        return lblk_entries
    kept = sorted(n for n, e in lblk_entries.items() if e.get("serial") in set(keep_serials))
    if kept:
        logger.info(f"devices {kept} belong to an existing node with a dedicated journal "
                    f"device; keeping that layout")
        return lblk_entries
    in_use = sorted(n for n in lblk_entries
                    if node_utils.simplyblock_data_signature(n) is not False)
    if in_use:
        logger.warning(
            f"devices {in_use} carry simplyblock data or cannot be read; no disk is "
            f"partitioned and the node keeps a dedicated journal device. To reuse "
            f"such a disk for a new node, clear its first MiB (blkdiscard or dd) "
            f"before the configure")
        return lblk_entries
    if mirrored:
        return split_lblk_journal_raid(lblk_entries, lblk_journal_raid_member_size(
            [e["size"] for e in lblk_entries.values()], jm_percent=jm_percent))
    return split_lblk_journal_disk(lblk_entries, jm_percent=jm_percent)


def _journal_disk_beside_partitions(lblk_entries, partitions):
    """The devices of a node of partitions with a dedicated journal device:
    the one whole disk selected beside the partitions, flagged ``journal``
    and used whole. No partition is split and none carries the journal.

    A dedicated journal device is a device of its own, so that the journal is
    not lost with a drive that also holds data; a partition is not one. The
    disk is the only whole disk a selection of partitions may name
    (_refuse_mixed_or_shared_drive_selection), and it must not be larger than
    the smallest partition: the journal needs a fraction of the capacity, and
    a larger disk beside the partitions is a data disk named by mistake.
    Raises ValueError otherwise."""
    disks = sorted(n for n in lblk_entries if n not in partitions)
    if len(disks) != 1:
        raise ValueError(
            f"a dedicated journal device beside partitions is one whole disk; the node's "
            f"devices {sorted(lblk_entries)} name {len(disks)} whole disk(s) {disks}. Select "
            f"one whole disk for the journal next to the partitions, or leave out "
            f"--lblk-journal-device to carve the journal from the partitions")
    disk = disks[0]
    smallest = min(partitions, key=lambda n: partitions[n]["size"])
    if lblk_entries[disk]["size"] > partitions[smallest]["size"]:
        raise ValueError(
            f"the journal disk {disk} ({lblk_entries[disk]['size']} bytes) is larger than "
            f"the partition {smallest} ({partitions[smallest]['size']} bytes); the dedicated "
            f"journal device is the smallest device of the node")
    logger.info(f"devices {sorted(lblk_entries)}: whole disk {disk} is the dedicated journal "
                f"device beside the partitions")
    return {name: dict(entry, journal=True) if name == disk else entry
            for name, entry in lblk_entries.items()}


def node_config_device_count(node) -> int:
    """Number of storage devices a node-config entry carries — ssd_pcis for
    nvme mode, lblk_devices for lblk mode. The members of an lblk journal
    raid count as the one journal device they form. A node configured with
    --lblk-array-only carries none: its array plugin creates its journal LUN
    and data LUN at add-node, so it counts those two."""
    if node.get("lblk_array_only"):
        return 2
    lblk = node.get("lblk_devices") or []
    members = sum(1 for e in lblk if e.get("journal_raid"))
    if members:
        return len(lblk) - members + 1
    return len(lblk) or len(node.get("ssd_pcis") or [])


def lblk_device_serials(lblk_devices) -> set[str]:
    """Serials of an lblk device list — the stable identity of an lblk node
    slot's device set. Device NAMES can move across reboots, serials cannot
    (detect_lblk_devices synthesises one when the hardware has none), so
    serials are what identifies a slot to anything that has to find it again:
    persist_node_config's matcher, add-node's ownership classification.

    Takes the list itself, so it serves both a node-config entry's
    ``lblk_devices`` and a StorageNode record's.

    A partition counts under every id it is known by (utils/lblk_identity.py),
    because the two sides of a comparison may hold different ones: a node that
    recorded a partition under a made-up id sends that id, while the node
    config the agent rewrote carries the PARTUUID-based serial. So an entry
    also counts under the made-up id it had (``legacy_serial``), and under
    the PARTUUID-based serial that its recorded disk serial and PARTUUID give
    -- the only id left in common once a reboot renamed the partition and
    changed the made-up id the agent computes.
    """
    serials = set()
    for entry in lblk_devices or []:
        if entry.get("serial"):
            serials.add(entry["serial"])
        if entry.get("legacy_serial"):
            serials.add(entry["legacy_serial"])
        if entry.get("type") == "part" and entry.get("parent_serial") and entry.get("partuuid"):
            serials.add(f"{entry['parent_serial']}-part-{entry['partuuid'].lower()}")
    return serials


def node_config_min_sys_memory(node, extra_capacity=0) -> int:
    """Minimum system memory for a node-config entry: sys_memory_for_capacity
    of its total device capacity. lblk entries carry their sizes; nvme entries
    carry ssd_capacity, measured by generate_configs before it unbound the
    devices, since nvme-cli no longer sees them afterwards. An entry written
    before that field existed goes through nvme-cli. ``extra_capacity``
    (lblk only): the LUNs an array plugin creates for the node at add-node."""
    lblk = node.get("lblk_devices") or []
    if lblk or node.get("lblk_array_only"):
        capacity = sum(int(e.get("size") or 0) for e in lblk) + int(extra_capacity or 0)
    elif node.get("ssd_capacity"):
        capacity = int(node["ssd_capacity"])
    else:
        return calculate_minimum_sys_memory(node.get("ssd_pcis") or [])
    total = sys_memory_for_capacity(capacity)
    logger.debug(f"Minimum system memory is {humanbytes(total)}")
    return int(total)


def get_total_capacity_of_nvme_devices(pci_lst):
    """Raw capacity of the kernel-visible NVMe devices among pci_lst, from
    `nvme list -v`: summed over all of them, each PCI address once. The
    namespace is listed under the controller or, in newer nvme-cli, under the
    subsystem. Devices already bound to SPDK are not visible (0)."""
    try:
        data = json.loads(get_nvme_list_verbose())
    except (ValueError, TypeError):
        logger.warning("Cannot read the NVMe device list; capacity unknown")
        return 0
    wanted = set(pci_lst or [])
    seen: set = set()
    total_capacity = 0
    for device_entry in data.get('Devices', []) or []:
        for subsystem in device_entry.get('Subsystems', []) or []:
            for controller in subsystem.get('Controllers', []) or []:
                address = controller.get("Address")
                if address not in wanted or address in seen:
                    continue
                namespaces = controller.get("Namespaces") or subsystem.get("Namespaces") or []
                if namespaces:
                    seen.add(address)
                    total_capacity += int(namespaces[0].get("PhysicalSize") or 0)

    return int(total_capacity)


def wait_for_nvme_capacities(pcis, timeout=30, interval=1) -> dict:
    """Raw capacity of each kernel-visible NVMe controller in pcis, waiting
    for their namespaces under one shared deadline. A controller just bound to
    nvme (detect_nvmes takes back devices a previous deployment left on
    vfio/uio) is listed before the kernel's asynchronous scan has found its
    namespaces, and reads 0 until then. A controller whose namespace did not
    appear within timeout seconds maps to 0."""
    deadline = time.monotonic() + timeout
    capacities = {pci: 0 for pci in pcis}
    while True:
        for pci in [p for p, c in capacities.items() if not c]:
            capacities[pci] = get_total_capacity_of_nvme_devices([pci])
        if all(capacities.values()) or time.monotonic() >= deadline:
            return capacities
        time.sleep(interval)


def nvme_capacity_from_node_info(nvme_devices, pci_lst) -> int:
    """Raw capacity of the devices among pci_lst in a node agent's info
    `nvme_devices` (address, size), each address once."""
    wanted = set(pci_lst or [])
    sizes = {}
    for dev in nvme_devices or []:
        address = dev.get("address") if isinstance(dev, dict) else None
        if address in wanted:
            sizes[address] = max(int(dev.get("size") or 0), 0)
    return sum(sizes.values())


def vcpu_requirement_met(total_cores, vcpu_count):
    """Whether a node with ``total_cores`` can serve a cluster asking for
    ``vcpu_count`` SPDK cores.

    The node must have at least one core beyond the SPDK budget, so the system
    is not left competing for the last one. A node that cannot meet this is
    refused by add_node / restart_storage_node rather than silently running
    SPDK on fewer cores than the cluster asked for. 0 means "no cluster
    requirement", which every node meets.
    """
    if not vcpu_count:
        return True
    return int(total_cores or 0) >= int(vcpu_count) + 1


def calculate_unisolated_cores(cores, vcpu_count=0):
    """How many of ``cores`` stay with the system rather than going to SPDK.

    ``vcpu_count`` is an ABSOLUTE number of SPDK cores, replacing the old
    cores-percentage. A percentage silently meant different things on different
    hardware -- 40% of 8 cores and 40% of 96 are not comparable budgets -- while
    a count is what an operator can actually reason about and what the cluster
    now stores.

    One core is always kept for the system, so a caller asking for every core
    gets total-1. Callers that must not silently under-provision check the node
    against the cluster's count first (add_node / restart_storage_node refuse a
    node with fewer than count+1 cores); this function only lays out what is
    physically there.
    """
    total = len(cores)
    if vcpu_count:
        spdk_cores = min(vcpu_count, max(1, total - 1))
        return max(1, total - spdk_cores)
    if total <= 10:
        return 2
    if total <= 20:
        return 3
    if total <= 28:
        return 4
    n = math.ceil(total * 0.15)
    return n


def get_core_indexes(core_to_index, list_of_cores):
    return [core_to_index[core] for core in list_of_cores if core in core_to_index]


def build_unisolated_stride(
        all_cores: list[int],
        num_unisolated: int,
        client_qpair_count: int,
        pool_stride: int = 2,
) -> list[int]:
    """
    Build a list of 'unisolated' CPUs by picking from per-qpair pools.

    Pools are contiguous slices of all_cores:
      total=30, q=3 -> [0..9], [10..19], [20..29]

    Selection:
      round-robin across pools, and within each pool advance by pool_stride
      e.g. stride=2 -> 0,2,4,... then 10,12,14,... then 20,22,24,...

    If hyper_thread=True, append sibling right after each selected core,
    where sibling is defined by *index pairing* across halves of the sorted list:
      sibling(cores[i]) = cores[i + half] if i < half else cores[i - half]
    """
    hyper_thread = is_hyperthreading_enabled_via_siblings()

    if num_unisolated <= 0:
        return []
    if client_qpair_count <= 0:
        raise ValueError("client_qpair_count must be > 0")
    if pool_stride <= 0:
        raise ValueError("pool_stride must be > 0")

    cores = sorted(all_cores)
    total = len(cores)
    if total == 0:
        return []

    core_set = set(cores)

    half = 0
    if hyper_thread:
        if total % 2 != 0:
            raise ValueError(f"hyper_thread=True but total logical CPUs ({total}) is not even")
        half = total // 2

    # If you REQUIRE strict pairing (cpu+sibling always together), uncomment:
    # if hyper_thread and (num_unisolated % 2 != 0):
    #     raise ValueError("num_unisolated must be even when hyper_thread=True")

    core_to_idx = {c: i for i, c in enumerate(cores)}

    def sibling_by_index(cpu: int) -> int:
        """Return sibling based on index pairing across halves."""
        i = core_to_idx[cpu]
        sib_i = i + half if i < half else i - half
        return cores[sib_i]

    out: list[int] = []
    used = set()

    def add_cpu(cpu: int) -> bool:
        """Add cpu if valid and still need more; return True if added."""
        if cpu in core_set and cpu not in used and len(out) < num_unisolated:
            out.append(cpu)
            used.add(cpu)
            return True
        return False

    # Build pools
    pool_size = math.ceil(total / client_qpair_count)
    pools = [cores[i * pool_size: min((i + 1) * pool_size, total)] for i in range(client_qpair_count)]
    pools = [p for p in pools if p]  # drop empties

    # Per-pool index (within each pool)
    idx = [0] * len(pools)

    while len(out) < num_unisolated:
        progress = False

        # Round-robin across pools
        for pi, pool in enumerate(pools):
            if len(out) >= num_unisolated:
                break

            # Find next candidate in this pool using stride, skipping already-used entries
            j = idx[pi]
            while j < len(pool) and pool[j] in used:
                j += pool_stride
            if j >= len(pool):
                continue

            cpu = pool[j]
            idx[pi] = j + pool_stride

            added = add_cpu(cpu)
            progress = progress or added

            # Only add sibling if we actually added cpu
            if hyper_thread and added and len(out) < num_unisolated:
                add_cpu(sibling_by_index(cpu))

        if progress:
            continue

        # Fallback: fill any remaining from whatever is unused
        for cpu in cores:
            if len(out) >= num_unisolated:
                break
            if cpu in used:
                continue

            added = add_cpu(cpu)
            if hyper_thread and added and len(out) < num_unisolated:
                add_cpu(sibling_by_index(cpu))

        break

    return out[:num_unisolated]

def generate_core_allocation(cores_by_numa, sockets_to_use, nodes_per_socket, vcpu_count=0):
    """Lay out isolated (SPDK) and unisolated (system) cores per NUMA node.

    ``vcpu_count`` is the absolute SPDK core budget for the whole host. It is
    split as evenly as possible across the sockets actually in use, so the
    number an operator sets on the cluster is the number of cores SPDK gets on
    the node, not per socket.
    """
    node_distribution: dict = {}
    usable_sockets = [s for s in sockets_to_use if s in cores_by_numa]
    per_socket_budget: dict = {}
    if vcpu_count and usable_sockets:
        base, remainder = divmod(vcpu_count, len(usable_sockets))
        for index, socket in enumerate(usable_sockets):
            per_socket_budget[socket] = base + (1 if index < remainder else 0)
    # Iterate over each NUMA node
    for numa_node in sockets_to_use:
        if numa_node not in cores_by_numa:
            continue
        all_cores = sorted(cores_by_numa[numa_node])
        num_unisolated = calculate_unisolated_cores(
            all_cores, per_socket_budget.get(numa_node, 0))
        unisolated = build_unisolated_stride(all_cores, num_unisolated, constants.CLIENT_QPAIR_COUNT)

        available_cores = [c for c in all_cores if c not in unisolated]
        q1 = len(available_cores) // 4

        node_distribution[numa_node] = []

        if nodes_per_socket == 1:
            # If there's only one node, assign all available cores to it
            node_cores = available_cores
            l_cores = generate_l_cores(node_cores)
            core_to_index = {core: idx for idx, core in enumerate(node_cores)}
            node_distribution[numa_node].append({
                "cpu_mask": hex(sum([1 << c for c in node_cores])),
                "isolated": node_cores,
                "l-cores": l_cores,
                "distribution": calculate_core_allocations(node_cores),
                "core_to_index": core_to_index
            })
        else:
            # Distribute cores equally between the nodes
            node_0_cores = available_cores[0:q1] + available_cores[2 * q1:3 * q1]
            node_1_cores = available_cores[q1:2 * q1] + available_cores[3 * q1:4 * q1]
            if len(available_cores) % 4 >= 2:
                node_0_cores.append(available_cores[4 * q1])
                node_1_cores.append(available_cores[4 * q1 + 1])

            # Ensure the number of isolated cores is the same for both nodes
            min_isolated_cores = min(len(node_0_cores), len(node_1_cores))

            # Generate l-cores for node 0
            l_cores_0 = generate_l_cores(node_0_cores[:min_isolated_cores])
            core_to_index = {core: idx for idx, core in enumerate(node_0_cores)}
            isolated_cores = node_0_cores[:min_isolated_cores]
            node_distribution[numa_node].append({
                "cpu_mask": hex(sum([1 << c for c in node_0_cores[:min_isolated_cores]])),
                "isolated": isolated_cores,
                "l-cores": l_cores_0,
                "distribution": calculate_core_allocations(isolated_cores),
                "core_to_index": core_to_index
            })

            # Generate l-cores for node 1
            l_cores_1 = generate_l_cores(node_1_cores[:min_isolated_cores])
            core_to_index = {core: idx for idx, core in enumerate(node_1_cores)}
            isolated_cores = node_1_cores[:min_isolated_cores]
            node_distribution[numa_node].append({
                "cpu_mask": hex(sum([1 << c for c in node_1_cores[:min_isolated_cores]])),
                "isolated": isolated_cores,
                "l-cores": l_cores_1,
                "distribution": calculate_core_allocations(isolated_cores),
                "core_to_index": core_to_index
            })

    return node_distribution


def regenerate_config(new_config, old_config, force=False):
    if len(old_config.get("nodes")) != len(new_config.get("nodes")):
        logger.error("The number of node in old config not equal to the number of node in updated config")
        return False
    all_nics = detect_nics()
    for i in range(len(old_config.get("nodes"))):
        validate_node_config(new_config.get("nodes")[i])
        if old_config["nodes"][i]["socket"] != new_config["nodes"][i]["socket"]:
            logger.error("The socket is changed, please rerun sbcli configure without upgrade firstly")
            return False
        number_of_alcemls = node_config_device_count(new_config["nodes"][i])
        if (old_config["nodes"][i]["cpu_mask"] != new_config["nodes"][i]["cpu_mask"] or
                node_config_device_count(old_config["nodes"][i]) != number_of_alcemls or force):
            try:
                isolated_cores = hexa_to_cpu_list(new_config["nodes"][i]["cpu_mask"])
            except ValueError:
                logger.error(f"The updated cpu mask is incorrect {new_config['nodes'][i]['cpu_mask']}")
                return False
            old_config["nodes"][i]["number_of_alcemls"] = number_of_alcemls
            old_config["nodes"][i]["cpu_mask"] = new_config["nodes"][i]["cpu_mask"]
            old_config["nodes"][i]["l-cores"] = generate_l_cores(isolated_cores)
            old_config["nodes"][i]["isolated"] = isolated_cores
            distribution = calculate_core_allocations(isolated_cores, number_of_alcemls + 1)
            core_to_index = {core: idx for idx, core in enumerate(isolated_cores)}
            old_config["nodes"][i]["distribution"] = {
                "app_thread_core": get_core_indexes(core_to_index, distribution[0]),
                "jm_cpu_core": get_core_indexes(core_to_index, distribution[1]),
                "poller_cpu_cores": get_core_indexes(core_to_index, distribution[2]),
                "alceml_cpu_cores": get_core_indexes(core_to_index, distribution[3]),
                "alceml_worker_cpu_cores": get_core_indexes(core_to_index, distribution[4]),
                "distrib_cpu_cores": get_core_indexes(core_to_index, distribution[5]),
                "jc_singleton_core": get_core_indexes(core_to_index, distribution[6]),
                "lvol_poller_core": get_core_indexes(core_to_index, distribution[7]),
                "compression_core": get_core_indexes(core_to_index, distribution[8])}

        isolated_cores = old_config["nodes"][i]["isolated"]
        number_of_distribs = 2
        number_of_distribs_cores = len(old_config["nodes"][i]["distribution"]["distrib_cpu_cores"])
        number_of_poller_cores = len(old_config["nodes"][i]["distribution"]["poller_cpu_cores"])
        if 12 >= number_of_distribs_cores > 2:
            number_of_distribs = number_of_distribs_cores
        elif number_of_distribs_cores > 12:
            number_of_distribs = 12
        old_config["nodes"][i]["number_of_distribs"] = number_of_distribs
        # ssd_capacity was measured for one device set; an edited set drops it
        # rather than carry a figure for devices the node no longer has.
        if set(old_config["nodes"][i]["ssd_pcis"]) != set(new_config["nodes"][i]["ssd_pcis"]):
            old_config["nodes"][i].pop("ssd_capacity", None)
        old_config["nodes"][i]["ssd_pcis"] = new_config["nodes"][i]["ssd_pcis"]
        if new_config["nodes"][i].get("lblk_devices") is not None:
            old_config["nodes"][i]["lblk_devices"] = new_config["nodes"][i]["lblk_devices"]
        if "lblk_array_only" in new_config["nodes"][i]:
            old_config["nodes"][i]["lblk_array_only"] = new_config["nodes"][i]["lblk_array_only"]
        old_config["nodes"][i]["nic_ports"] = new_config["nodes"][i]["nic_ports"]
        for nic in old_config["nodes"][i]["nic_ports"]:
            if nic not in all_nics:
                logger.error(f"The nic {nic} is not a member of system nics {all_nics}")
                return False

        small_pool_count, large_pool_count = calculate_pool_count(number_of_alcemls + 1, 2 * number_of_distribs,
                                                                  len(isolated_cores),
                                                                  number_of_poller_cores or len(
                                                                      isolated_cores),
                                                                  old_config["nodes"][i]["max_lvol"])
        minimum_hp_memory = calculate_minimum_hp_memory(small_pool_count, large_pool_count,
                                                        old_config["nodes"][i]["max_lvol"],
                                                        old_config["nodes"][i]["max_size"], len(isolated_cores))
        old_config["nodes"][i]["small_pool_count"] = small_pool_count
        old_config["nodes"][i]["large_pool_count"] = large_pool_count
        old_config["nodes"][i]["huge_page_memory"] = minimum_hp_memory
        minimum_sys_memory = node_config_min_sys_memory(old_config["nodes"][i])
        old_config["nodes"][i]["sys_memory"] = minimum_sys_memory

    memory_details = node_utils.get_memory_details()
    free_memory = memory_details.get("free")
    huge_total = memory_details.get("huge_total")
    total_free_memory = free_memory + huge_total
    total_required_memory = 0
    all_isolated_cores = set()
    for node in old_config["nodes"]:
        if node_config_device_count(node) == 0:
            logger.error(f"There are no enough SSD devices on numa node {node['socket']}")
            return False
        total_required_memory += node["huge_page_memory"] + node["sys_memory"]
        node_cores_set = set(node["isolated"])
        all_isolated_cores.update(node_cores_set)
    if total_free_memory < total_required_memory:
        # Same call as generate_configs' own check (this is generate_configs'
        # own tail call, when invoked from sn configure -- before the node
        # belongs to any cluster, so max_lvol/cpu_count here are still the
        # worst case, not what the cluster will actually ask for). Warn
        # rather than refuse for the same reason: add_node recalculates this
        # against the real numbers and is where a genuine shortfall belongs.
        logger.warning(
            f"Free memory {total_free_memory} is less than the worst-case required "
            f"memory {total_required_memory}; this is provisional and will be "
            f"recalculated against the cluster's real settings when the node is added")
    old_config["isolated_cores"] = list(all_isolated_cores)
    old_config["host_cpu_mask"] = generate_mask(all_isolated_cores)
    return old_config


def generate_configs(max_lvol, max_prov, sockets_to_use, nodes_per_socket, pci_allowed, pci_blocked,
                     vcpu_count=0, force=False, device_model="", size_range="", nvme_names=None,
                     lblk_selection=None, jm_percent=3, inline_checksum=False):
    system_info = {}
    nodes_config: dict = {"nodes": []}

    cores_by_numa = get_numa_cores()
    validate_sockets(sockets_to_use, cores_by_numa)
    logger.debug(f"Cores by numa {cores_by_numa}")
    nics = detect_nics()
    lblk_mode = lblk_selection is not None
    lblk_entries: dict = {}
    array_only = bool(lblk_mode and lblk_selection.get("array_only"))
    if array_only:
        # sn configure --lblk-array-only: no local device at all. The array
        # plugin creates the node's journal LUN and data LUN at add-node.
        lblk_units: dict = {}
        lblk_keep_serials: set = set()
        nvmes: dict = {}
    elif lblk_mode:
        # lblk cluster mode: eligible Linux block devices instead of NVMe
        # PCIe controllers. No driver unbind, no formatting here (--force
        # only marks partitioned disks eligible; the wipe happens at
        # add-node). Reuse the NVMe NUMA-distribution scaffolding by
        # presenting the same {name: {"numa_node": ...}} shape.
        try:
            lblk_entries = detect_lblk_devices(
                include_names=lblk_selection.get("names"),
                exclude_names=lblk_selection.get("names_exclude"),
                include_serials=lblk_selection.get("serials"),
                force_format=force, min_units=1,
                journal_device=bool(lblk_selection.get("journal_device")),
                known_serials=(remembered_lblk_serials()
                               if lblk_selection.get("known_serials") is None
                               else lblk_selection["known_serials"]))
        except ValueError as e:
            logger.error(str(e))
            return False, False
        # The journal is given per node, after the devices are dealt to the
        # nodes (lblk_node_journal_layout), so a node's journal and data stay
        # on that node. Until then the two partitions of an earlier split
        # travel as one unit.
        lblk_units = lblk_device_units(lblk_entries)
        lblk_keep_serials = lblk_selection.get("keep_serials")
        if lblk_keep_serials is None:
            lblk_keep_serials = previous_lblk_dedicated_journal_serials()
        nvmes = {key: {"pci_address": "", "numa_node": lblk_entries[key]["numa"]}
                 for key in lblk_units}
        if not nvmes:
            logger.error("No eligible Linux block devices found on this system "
                         "(devices must be unmounted, unheld, unpartitioned whole disks)")
            return False, False
    else:
        nvmes = detect_nvmes(pci_allowed, pci_blocked, device_model, size_range, nvme_names)
        if not nvmes:
            logger.error(
                "There are no enough SSD devices on system, you may run 'sbctl sn clean-devices', to clean devices stored in /etc/simplyblock/sn_config_file")
            return False, False
    if force and not lblk_mode:
        nvme_devices = " ".join([f"/dev/{d}n1" for d in nvmes.keys()])
        logger.warning(f"Formating Nvme devices {nvme_devices}")
        answer = input("Type YES/Y to continue: ").strip().lower()
        if answer not in ("yes", "y"):
            logger.warning("Aborted by user.")
            exit(1)
        logger.info("OK, continuing formating...")
        for nvme_device in nvmes.keys():
            nvme_device_path = f"/dev/{nvme_device}n1"
            clean_partitions(nvme_device_path)
            nvme_json_string = get_idns(nvme_device_path)
            lbaf_id = None
            md_lbaf = False
            if inline_checksum:
                # Prefer an LBAF with metadata so alceml can run in cv_md_method on this drive.
                lbaf_id = find_md_lbaf_id(nvme_json_string, target_ds=12, min_ms=8)
                if lbaf_id is None:
                    logger.warning(
                        f"--enable-inline-checksum: device {nvme_device_path} exposes no 4K LBAF with >=8B metadata; "
                        f"formatting plain 4K. alceml will run in fallback mode on this drive."
                    )
                else:
                    md_lbaf = True
                    logger.info(f"Formatting {nvme_device_path} with md-capable LBAF index {lbaf_id}")
            if lbaf_id is None:
                lbaf_id = find_lbaf_id(nvme_json_string, 0, 12)
            # When switching to an md-capable LBAF, the namespace SectorSize stays 4096,
            # so the in-list 4K early-out would skip the reformat. Force it.
            format_nvme_device(nvme_device_path, lbaf_id, force_reformat=md_lbaf)

    for nid in sockets_to_use:
        if nid in cores_by_numa:
            system_info[nid] = {
                "cores": cores_by_numa[nid],
                "nics": [],
                "nvmes": []
            }

    for nic, numa in nics.items():
        if numa in sockets_to_use:
            system_info[numa]["nics"].append(nic)
        else:
            system_info.setdefault(numa, {"cores": [], "nics": [], "nvmes": []})["nics"].append(nic)

    if not lblk_mode:
        # nvme-cli sees a device only while the kernel driver holds it, so
        # every capacity is read before the first unbind. A node whose
        # capacity misses a controller would get an SPDK memory limit too low
        # for its devices, so an unmeasured controller fails configure.
        capacities = wait_for_nvme_capacities([val["pci_address"] for val in nvmes.values()])
        unmeasured = sorted(pci for pci, capacity in capacities.items() if not capacity)
        if unmeasured:
            logger.error(f"No namespace of the NVMe devices {unmeasured} appeared; their capacity is unknown")
            return False, False
        for val in nvmes.values():
            val["capacity"] = capacities[val["pci_address"]]

    for nvme, val in nvmes.items():
        pci = val["pci_address"]
        numa = int(val["numa_node"])
        if not lblk_mode:
            # lblk keeps the kernel driver — the AIO bdev needs the block
            # device usable by the kernel, the exact opposite of DPDK claim.
            pci_utils.unbind_driver(pci)
        dev_ref = pci if not lblk_mode else nvme
        if numa in sockets_to_use:
            system_info[numa]["nvmes"].append(dev_ref)
        else:
            system_info.setdefault(numa, {"cores": [], "nics": [], "nvmes": []})["nvmes"].append(dev_ref)

    nvme_by_numa: dict = {nid: [] for nid in sockets_to_use}
    nvme_numa_neg1 = []
    for nvme_name, val in nvmes.items():
        numa = int(val["numa_node"])
        if numa in sockets_to_use:
            nvme_by_numa[numa].append(nvme_name)
        elif int(numa) == -1:
            nvme_numa_neg1.append(nvme_name)

    total_nodes = nodes_per_socket * len(sockets_to_use)
    all_nvmes_per_node: list = [[] for _ in range(total_nodes)]
    all_nvmes = []
    for devs in nvme_by_numa.values():
        all_nvmes.extend(devs)
    all_nvmes.extend(nvme_numa_neg1)

    for i, nvme_name in enumerate(all_nvmes):
        all_nvmes_per_node[i % total_nodes].append(nvme_name)

    all_nvmes_neg1_per_node: list = [[] for _ in range(total_nodes)]
    for i, nvme_name in enumerate(nvme_numa_neg1):
        all_nvmes_neg1_per_node[i % total_nodes].append(nvme_name)

    node_cores = generate_core_allocation(cores_by_numa, sockets_to_use, nodes_per_socket, vcpu_count)

    all_nodes = []
    node_index = 0
    for nid in sockets_to_use:
        nvme_list = nvme_by_numa[nid]
        logger.debug(f"NVME devices list {nvme_list}")
        nvme_per_core_group: list = [[] for _ in range(nodes_per_socket)]
        for i, nvme in enumerate(nvme_list):
            nvme_per_core_group[i % nodes_per_socket].append(nvme)

        for idx, core_group in enumerate(node_cores.get(nid, [])):
            node_info = {
                "socket": nid,
                "cpu_mask": core_group["cpu_mask"],
                "isolated": core_group["isolated"],
                "l-cores": generate_l_cores(core_group["isolated"]),
                "number_of_alcemls": 0,
                "distribution": {
                    "app_thread_core": get_core_indexes(core_group["core_to_index"], core_group["distribution"][0]),
                    "jm_cpu_core": get_core_indexes(core_group["core_to_index"], core_group["distribution"][1]),
                    "poller_cpu_cores": get_core_indexes(core_group["core_to_index"], core_group["distribution"][2]),
                    "alceml_cpu_cores": get_core_indexes(core_group["core_to_index"], core_group["distribution"][3]),
                    # "alceml_worker_cpu_cores": get_core_indexes(core_group["core_to_index"],
                    #                                            core_group["distribution"][4]),
                    "distrib_cpu_cores": get_core_indexes(core_group["core_to_index"], core_group["distribution"][5]),
                    "jc_singleton_core": get_core_indexes(core_group["core_to_index"], core_group["distribution"][6]),
                    "lvol_poller_core": get_core_indexes(core_group["core_to_index"], core_group["distribution"][7]),
                    "compression_core": get_core_indexes(core_group["core_to_index"], core_group["distribution"][8])
                },
                "ssd_pcis": [],
                "nic_ports": system_info[nid]["nics"]
            }
            number_of_distribs = 2
            number_of_distribs_cores = len(node_info["distribution"]["distrib_cpu_cores"])

            number_of_poller_cores = len(node_info["distribution"]["poller_cpu_cores"])
            if number_of_distribs_cores > 2:
                number_of_distribs = number_of_distribs_cores
            node_info["number_of_distribs"] = number_of_distribs

            nvme_neg1_list = all_nvmes_neg1_per_node[node_index]
            if array_only:
                node_info["lblk_devices"] = []
                node_info["lblk_array_only"] = True
            elif lblk_mode:
                node_entries = {}
                for unit in list(nvme_neg1_list) + list(nvme_per_core_group[idx]):
                    for dev_name in lblk_units[unit]:
                        entry = dict(lblk_entries[dev_name])
                        entry.pop("_pair", None)
                        node_entries[dev_name] = entry
                try:
                    if lblk_selection.get("journal_only"):
                        node_entries = lblk_journal_only_layout(node_entries, nid)
                    else:
                        node_entries = lblk_node_journal_layout(
                            node_entries, jm_percent=jm_percent,
                            journal_device=bool(lblk_selection.get("journal_device")),
                            keep_serials=lblk_keep_serials)
                    if (node_entries and not lblk_selection.get("journal_only")
                            and len(node_entries) < constants.LBLK_MIN_DEVICES_PER_NODE):
                        raise ValueError(
                            f"lblk mode requires at least {constants.LBLK_MIN_DEVICES_PER_NODE} "
                            f"partitions or SSDs per node; only {len(node_entries)} unit(s) "
                            f"for the node on socket {nid}: {sorted(node_entries)}")
                except ValueError as e:
                    logger.error(str(e))
                    return False, False
                node_info["lblk_devices"] = list(node_entries.values())
            else:
                for nvme_name in nvme_neg1_list:
                    node_info["ssd_pcis"].append(nvmes[nvme_name]["pci_address"])
                for nvme_name in nvme_per_core_group[idx]:
                    node_info["ssd_pcis"].append(nvmes[nvme_name]["pci_address"])
                node_info["ssd_capacity"] = sum(
                    nvmes[nvme_name]["capacity"]
                    for nvme_name in list(nvme_neg1_list) + list(nvme_per_core_group[idx]))
            number_of_alcemls = node_config_device_count(node_info)
            node_info["number_of_alcemls"] = number_of_alcemls
            small_pool_count, large_pool_count = calculate_pool_count(number_of_alcemls, 2 * number_of_distribs,
                                                                      len(core_group["isolated"]),
                                                                      number_of_poller_cores or len(
                                                                          core_group["isolated"]),
                                                                      max_lvol)
            minimum_hp_memory = calculate_minimum_hp_memory(small_pool_count, large_pool_count, max_lvol,
                                                            max_prov, len(core_group["isolated"]))
            node_info["small_pool_count"] = small_pool_count
            node_info["large_pool_count"] = large_pool_count
            node_info["max_lvol"] = max_lvol
            node_info["max_size"] = max_prov
            node_info["huge_page_memory"] = max(minimum_hp_memory, max_prov)
            minimum_sys_memory = node_config_min_sys_memory(node_info)
            node_info["sys_memory"] = minimum_sys_memory
            all_nodes.append(node_info)
            node_index += 1
    memory_details = node_utils.get_memory_details()
    free_memory = memory_details.get("free")
    huge_total = memory_details.get("huge_total")
    total_free_memory = free_memory + huge_total
    total_required_memory = 0
    all_isolated_cores = set()
    for node in all_nodes:
        if node_config_device_count(node) == 0:
            logger.error(f"There are no enough SSD devices on numa node {node['socket']}")
            return False, False
        total_required_memory += node["huge_page_memory"] + node["sys_memory"]
        node_cores_set = set(node["isolated"])
        all_isolated_cores.update(node_cores_set)
    if total_free_memory < total_required_memory:
        # This runs before the node belongs to any cluster, so huge_page_memory
        # above was sized for the worst case -- max_lvol=MAX_SUBSYSTEMS_PER_NODE
        # and the default core-count heuristic, not whatever this cluster will
        # actually ask for. Failing sn configure on that worst-case number would
        # reject hosts that are perfectly fine for the cluster's real
        # max_subsys/vcpu-count. add_node recomputes this against the real
        # numbers and is where a genuine shortfall belongs; warn here instead.
        logger.warning(
            f"Free memory {total_free_memory} is less than the worst-case required "
            f"memory {total_required_memory} (sized for the product's max subsystem "
            f"count); this is provisional and will be recalculated against the "
            f"cluster's real settings when the node is added")
    nodes_config["nodes"] = all_nodes
    nodes_config["isolated_cores"] = list(all_isolated_cores)
    nodes_config["host_cpu_mask"] = generate_mask(all_isolated_cores)
    final_config = regenerate_config(nodes_config, nodes_config, True)
    return final_config, system_info


def get_nvme_name_from_pci(pci_address):
    # Search for the PCI address in the sysfs tree for NVMe devices
    path = f"/sys/bus/pci/devices/{pci_address}/nvme/nvme*"
    matches = glob.glob(path)

    if matches:
        # returns 'nvme0'
        return os.path.basename(matches[0])
    return None


def get_nvme_namespace_from_pci(pci_address):
    """Returns the actual namespace block device name (e.g. 'nvme6n2') for a PCI address,
    by looking up the real namespace entry under the controller in sysfs."""
    ctrl_path = f"/sys/bus/pci/devices/{pci_address}/nvme/nvme*"
    ctrl_matches = glob.glob(ctrl_path)
    if not ctrl_matches:
        return None
    ctrl_name = os.path.basename(ctrl_matches[0])  # e.g. 'nvme7'
    ns_path = f"/sys/bus/pci/devices/{pci_address}/nvme/{ctrl_name}/nvme*n*"
    ns_matches = glob.glob(ns_path)
    if ns_matches:
        ns_name = os.path.basename(ns_matches[0])  # e.g. 'nvme6n2'
        logger.debug(f"[get_nvme_namespace_from_pci] pci={pci_address} -> "
                     f"controller={ctrl_name}, namespace={ns_name} (sysfs lookup)")
        return ns_name
    fallback = f"{ctrl_name}n1"
    logger.debug(f"[get_nvme_namespace_from_pci] pci={pci_address} -> "
                 f"controller={ctrl_name}, namespace={fallback} (fallback)")
    return fallback


def format_device_with_4k(pci_device):
    try:
        nvme_namespace = get_nvme_namespace_from_pci(pci_device)
        nvme_device_path = f"/dev/{nvme_namespace}"
        clean_partitions(nvme_device_path)
        nvme_json_string = get_idns(nvme_device_path)
        lbaf_id = find_lbaf_id(nvme_json_string, 0, 12)
        format_nvme_device(nvme_device_path, lbaf_id)
    except Exception as e:
        logger.error(f"Failed to format device with 4K {e}")


_HUGEPAGES_BASELINE_DIR = "/var/run/simplyblock"


def _hugepages_state_dir(state_dir: str | None) -> str:
    """The directory the huge-page records live in: the caller's, or the
    module's default read when called, not when the helpers were defined, so a
    test that patches ``_HUGEPAGES_BASELINE_DIR`` reaches them."""
    return state_dir if state_dir is not None else _HUGEPAGES_BASELINE_DIR


def _get_user_hugepages_baseline(node, current_hugepages, state_dir: str | None = None):
    """Return the per-NUMA user hugepage baseline, persisted across calls within a boot.

    On first call for a given NUMA node (no baseline file), the current allocatable
    hugepage count is the user's reservation — simplyblock hasn't touched it yet.
    That value is written to {state_dir}/hugepages_baseline_node{N}.
    On subsequent calls the file is read directly. With the default directory,
    /var/run/simplyblock is cleared on reboot (host tmpfs / Docker/K8s hostPath
    volume) so the baseline is always fresh after a reboot -- right where a reboot
    zeroes the pool. A host whose pool survives a reboot (Talos re-applies its
    machine config) keeps its files in a directory that survives too, or the
    next boot would count simplyblock's own pages as the user's.
    """
    state_dir = _hugepages_state_dir(state_dir)
    baseline_file = os.path.join(state_dir, f"hugepages_baseline_node{node}")

    if os.path.exists(baseline_file):
        try:
            with open(baseline_file) as f:
                val = int(f.read().strip())
            logger.debug(f"Node {node}: hugepage baseline from cache: {val}")
            return val
        except Exception as e:
            logger.warning(f"Node {node}: could not read baseline file {baseline_file}: {e}")

    # First call this boot — current value is the pre-simplyblock baseline.
    try:
        os.makedirs(state_dir, exist_ok=True)
        with open(baseline_file, "w") as f:
            f.write(str(current_hugepages))
        logger.info(f"Node {node}: saved hugepage baseline: {current_hugepages} -> {baseline_file}")
    except Exception as e:
        logger.warning(f"Node {node}: could not save hugepage baseline to {baseline_file}: {e}")

    return current_hugepages


def _get_sb_hugepages_allocation(node, state_dir: str | None = None):
    """Return the simplyblock hugepage allocation stored from the previous deploy, or None."""
    state_dir = _hugepages_state_dir(state_dir)
    sb_file = os.path.join(state_dir, f"hugepages_sb_node{node}")
    if os.path.exists(sb_file):
        try:
            with open(sb_file) as f:
                val = int(f.read().strip())
            logger.debug(f"Node {node}: previous simplyblock hugepage allocation from cache: {val}")
            return val
        except Exception as e:
            logger.warning(f"Node {node}: could not read sb allocation file {sb_file}: {e}")
    return None


def save_sb_hugepages_allocation(node, hugepages_total, state_dir: str | None = None) -> bool:
    """Record the pool total simplyblock last set on NUMA ``node`` (the user's
    pages plus its own), which is what the next call of
    user_hugepages_baseline measures the user's later changes against."""
    state_dir = _hugepages_state_dir(state_dir)
    sb_file = os.path.join(state_dir, f"hugepages_sb_node{node}")
    try:
        os.makedirs(state_dir, exist_ok=True)
        with open(sb_file, "w") as f:
            f.write(str(hugepages_total))
        return True
    except Exception as e:
        logger.warning(f"Node {node}: could not save sb allocation to {sb_file}: {e}")
        return False


def _save_user_hugepages_baseline(node, baseline, state_dir: str | None = None):
    state_dir = _hugepages_state_dir(state_dir)
    baseline_file = os.path.join(state_dir, f"hugepages_baseline_node{node}")
    try:
        os.makedirs(state_dir, exist_ok=True)
        with open(baseline_file, "w") as f:
            f.write(str(baseline))
        logger.debug(f"Node {node}: saved updated hugepage baseline: {baseline} -> {baseline_file}")
    except Exception as e:
        logger.warning(f"Node {node}: could not save hugepage baseline to {baseline_file}: {e}")


def _nr_hugepages_path(node, page_size_kb=2048):
    return f"/sys/devices/system/node/node{node}/hugepages/hugepages-{page_size_kb}kB/nr_hugepages"


def _read_nr_hugepages(node, page_size_kb=2048) -> int:
    with open(_nr_hugepages_path(node, page_size_kb), "r") as f:
        return int(f.read().strip())


def _write_nr_hugepages(node, hugepages, page_size_kb=2048) -> None:
    cmd = f"echo {int(hugepages)} | sudo tee {_nr_hugepages_path(node, page_size_kb)}"
    subprocess.run(cmd, shell=True, check=True)


class HugePagesNotReleasedError(Exception):
    """The huge pages simplyblock set on this host could not all be given back."""


def release_hugepages() -> dict[int, int]:
    """Give back the huge pages simplyblock added on this host and remove its
    records of them: the inverse of set_hugepages_if_needed, for a host whose
    last storage node has left.

    Nothing else ever did either: the pages stayed allocated and the records
    stayed in /var/run/simplyblock until the next reboot. The baseline in them
    is captured once and only grows, because a count below simplyblock's last
    total is read as a reset, not as the host lowering its own reservation. A
    host that reserved pages when the first deployment came and none later
    kept the old baseline under every deployment after it (2026-11-13: 5922
    pages recorded on hosts that had reserved none for four days, so a
    deployment needing 3584 asked for 9728, on 19.7 GiB of RAM). Removing the
    records with the last storage node makes each deployment capture the
    baseline again, as a reboot does.

    Per NUMA node with a record of an allocation, the count goes back to the
    recorded baseline, plus whatever was added on top of simplyblock's total
    since, which is the host's by the rule set_hugepages_if_needed applies. It
    is never raised. The records of a NUMA node are removed only once its
    count is down: pages still in use stay, and so do the records that say
    whose they are.

    Returns the count now set per NUMA node released. Raises
    HugePagesNotReleasedError naming the NUMA nodes that kept pages or records.
    """
    recorded = set()
    for name in os.listdir(_HUGEPAGES_BASELINE_DIR) if os.path.isdir(_HUGEPAGES_BASELINE_DIR) else []:
        match = re.fullmatch(r"hugepages_(?:sb|baseline)_node(\d+)", name)
        if match:
            recorded.add(int(match.group(1)))

    released: dict[int, int] = {}
    kept: list[str] = []
    for node in sorted(recorded):
        baseline_file = os.path.join(_HUGEPAGES_BASELINE_DIR, f"hugepages_baseline_node{node}")
        sb_file = os.path.join(_HUGEPAGES_BASELINE_DIR, f"hugepages_sb_node{node}")
        prev_sb = _get_sb_hugepages_allocation(node)
        try:
            current = _read_nr_hugepages(node)
            if prev_sb is None:
                # A baseline alone: captured, and nothing ever allocated on it.
                target = current
            else:
                with open(baseline_file) as f:
                    baseline = max(int(f.read().strip()), 0)
                target = min(baseline + max(current - prev_sb, 0), current)
            if current != target:
                _write_nr_hugepages(node, target)
                current = _read_nr_hugepages(node)
            if current > target:
                kept.append(f"NUMA {node}: {current - target} huge page(s) still in use")
                continue
            for record in (sb_file, baseline_file):
                # A record that is not there is a record already removed.
                with contextlib.suppress(FileNotFoundError):
                    os.remove(record)
            released[node] = current
            logger.info(f"Node {node}: huge pages released, {current} left to the host")
        except (OSError, ValueError, subprocess.CalledProcessError) as e:
            kept.append(f"NUMA {node}: {e}")
    if kept:
        raise HugePagesNotReleasedError("; ".join(kept))
    return released


def user_hugepages_baseline(node, current_hugepages, state_dir: str | None = None):
    """The 2 MiB pages on NUMA ``node`` that are the user's, not simplyblock's,
    given the ``current_hugepages`` the host carries right now: what the host
    had the first time simplyblock saw it, plus whatever the user added on top
    of the total simplyblock last set (see save_sb_hugepages_allocation).
    Never negative. The state lives in ``state_dir``, one file per NUMA node
    for the baseline and one for the last total, and is updated here when the
    user's share grows.

    This is the one place the arithmetic lives: the sysfs writer below and the
    Talos machine-config patch both add simplyblock's pages on top of what it
    returns, so a host shared with another huge-page consumer keeps that
    consumer's pages in either case."""
    state_dir = _hugepages_state_dir(state_dir)
    user_baseline = _get_user_hugepages_baseline(node, current_hugepages, state_dir)
    prev_sb = _get_sb_hugepages_allocation(node, state_dir)

    if prev_sb is not None:
        # prev_sb is the adjusted total last written to the kernel, so the
        # delta from that value captures manual user changes since the last
        # deploy (rounding overhead is not mistaken for user additions).
        user_delta = current_hugepages - prev_sb
        if user_delta > 0:
            # nr_hugepages grew beyond what we last set — the user added
            # hugepages. Absorb it into the baseline so it persists across
            # every future restart, not just the next one.
            current_user = user_baseline + user_delta
            _save_user_hugepages_baseline(node, current_user, state_dir)
            logger.info(f"Node {node}: user hugepage baseline updated {user_baseline} -> {current_user} (delta={user_delta:+d})")
        else:
            # user_delta <= 0: nr_hugepages is at or BELOW what we last
            # wrote. This is almost always a reset (a reboot zeroes the
            # runtime allocation while the persisted prev_sb survives), NOT
            # a deliberate user removal. Treating it as a removal drove the
            # user baseline negative and produced a negative nr_hugepages
            # write that failed with "Invalid argument", looping forever
            # (observed 2026-07-07: baseline 0 -> -7168 -> -14336 -> ...).
            # Keep the established user baseline and simply re-apply.
            current_user = user_baseline
            if user_delta < 0:
                logger.info(f"Node {node}: nr_hugepages ({current_hugepages}) below last-set ({prev_sb}); "
                            f"treating as reset, keeping user baseline {user_baseline}")
    else:
        # First deploy: use the captured pre-deploy baseline
        current_user = user_baseline

    # Never a negative value: the baseline is clamped to >= 0.
    return max(current_user, 0)


def set_hugepages_if_needed(node, hugepages_needed, page_size_kb=2048, claimed_by_others=None):
    """Set hugepages for a specific NUMA node, adjusting up or down based on previous allocation.

    ``claimed_by_others`` is the 2 MiB pages other workloads are known to use,
    where something accounts for them: on Kubernetes, the hugepages-2Mi the
    node's pods request (a pod can use no more). The host's share is then
    exactly that many pages, and a pool that already holds them beside
    simplyblock's is left as it is -- grown only by the shortfall, never
    shrunk. A claim above the recorded baseline raises the baseline, so
    release_hugepages leaves those pages to the host. Without it the whole
    pool the host carried before simplyblock is the host's, and simplyblock's
    pages go on top."""
    hugepage_path = _nr_hugepages_path(node, page_size_kb)

    try:
        with open(hugepage_path, "r") as f:
            current_hugepages = int(f.read().strip())

        current_user = user_hugepages_baseline(node, current_hugepages)
        if claimed_by_others is not None:
            if claimed_by_others > current_user:
                _save_user_hugepages_baseline(node, claimed_by_others)
                logger.info(f"Node {node}: user hugepage baseline raised {current_user} -> {claimed_by_others} "
                            f"to the pages other pods request")
            current_user = claimed_by_others

        if claimed_by_others is not None and current_hugepages >= current_user + hugepages_needed:
            required = current_hugepages
        else:
            # The final total can never drop below what simplyblock itself needs.
            required = adjust_hugepages(current_user + hugepages_needed)
            required = max(required, hugepages_needed)
        logger.debug(f"Node {node}: setting to {required} (user={current_user} + simplyblock={hugepages_needed})")

        if current_hugepages != required:
            _write_nr_hugepages(node, required)
            logger.debug(f"Node {node}: hugepages updated to {required}.")
            # The kernel allocates what it can and reports no error. A short
            # pool leaves the storage pod Pending on huge pages or on memory,
            # with nothing saying why, so the two numbers that explain it are
            # logged here.
            allocated = _read_nr_hugepages(node, page_size_kb)
            if allocated < required:
                cause = "The host has too little free or unfragmented memory on this NUMA node."
                if current_user > 0:
                    cause = (f"If the host reserved fewer than {current_user} itself, the record in "
                             f"{_HUGEPAGES_BASELINE_DIR}/hugepages_baseline_node{node} is left over from an "
                             f"earlier deployment: write the host's own count there and apply again.")
                logger.error(
                    f"Node {node}: asked for {required} huge pages ({current_user} recorded as the host's own "
                    f"+ {hugepages_needed} for simplyblock) and the kernel allocated {allocated}. {cause}")
        else:
            logger.debug(f"Node {node}: already has {current_hugepages} hugepages == required {required}, no change needed.")

        # Store the adjusted total (what was actually written to the kernel) so
        # the next deploy computes user_delta = current - prev_total correctly.
        if not save_sb_hugepages_allocation(node, required):
            logger.error(f"Node {node}: failed to persist hugepage allocation — delta tracking will be incorrect on next restart")

    except FileNotFoundError:
        logger.error(f"Node {node}: Hugepage path not found. Is hugepage support enabled?")
    except PermissionError:
        logger.error(f"Node {node}: Permission denied. Run the script as root.")
    except Exception as e:
        logger.error(f"Node {node}: Error occurred: {e}")


def adjust_hugepages(hugepages: int) -> int:
    """Adjust hugepages to the next multiple of 500 and add a small extra based on leading digits."""
    remainder = hugepages % 500
    hugepages = hugepages + (500 - remainder)

    str_val = str(hugepages)
    decimal_val = float(str_val[0] + '.' + str_val[1])
    add_val = int(decimal_val * 24)
    return hugepages + add_val


def validate_node_config(node):
    required_top_fields = [
        "socket", "cpu_mask", "isolated", "l-cores", "number_of_alcemls",
        "distribution", "ssd_pcis", "nic_ports", "number_of_distribs",
        "small_pool_count", "large_pool_count", "max_lvol", "max_size",
        "huge_page_memory", "sys_memory"
    ]

    required_distribution_fields = [
        "app_thread_core", "jm_cpu_core", "poller_cpu_cores",
        "alceml_cpu_cores", "distrib_cpu_cores", "jc_singleton_core"
    ]

    # Check top-level fields
    for field in required_top_fields:
        if field not in node:
            logger.error(f"Missing required top-level field '{field}' in node: {node.get('socket')}")
            return False

    # Check distribution subfields
    distribution = node["distribution"]
    for field in required_distribution_fields:
        if field not in distribution:
            logger.error(f"Missing required distribution field '{field}' in node: {node.get('socket')}")
            return False

    # Exactly one device source: PCIe SSDs (nvme mode) or Linux block
    # devices (lblk mode). Both empty, or both populated, is a broken config.
    lblk_devices = node.get("lblk_devices") or []
    if node.get("lblk_array_only"):
        # sn configure --lblk-array-only: no local device; the array plugin
        # creates the node's journal and data LUNs at add-node.
        if node["ssd_pcis"] or lblk_devices:
            logger.error(f"A node configured with --lblk-array-only carries no devices, "
                         f"node {node.get('socket')} does")
            return False
    elif bool(node["ssd_pcis"]) == bool(lblk_devices):
        logger.error(
            f"Node config must carry exactly one non-empty device list of "
            f"'ssd_pcis' / 'lblk_devices' in node: {node.get('socket')}")
        return False

    # Check ssd_pcis fields
    for ssd in node["ssd_pcis"]:
        if not is_valid_pci_address(ssd):
            logger.error(f"Missing required SSD field '{ssd}' in node: {node.get('socket')}")
            return False

    # Check lblk_devices entries (manually editable — validate shape).
    for entry in lblk_devices:
        if not isinstance(entry, dict) or not entry.get("name") or not entry.get("serial"):
            logger.error(f"lblk_devices entry missing 'name'/'serial' in node: {node.get('socket')}")
            return False
        if not isinstance(entry.get("size"), int) or entry["size"] <= 0:
            logger.error(f"lblk_devices entry '{entry.get('name')}' needs a positive integer "
                         f"'size' in node: {node.get('socket')}")
            return False
    if lblk_devices:
        # sn configure --lblk-journal-only: the node's one entry is its flagged
        # journal disk; its data device is the array LUN added at add-node,
        # where the minimum is checked again with that LUN counted.
        journal_only = len(lblk_devices) == 1 and bool(lblk_devices[0].get("journal"))
        if len(lblk_devices) < constants.LBLK_MIN_DEVICES_PER_NODE and not journal_only:
            logger.error(
                f"lblk mode requires at least {constants.LBLK_MIN_DEVICES_PER_NODE} "
                f"partitions or SSDs per node; node {node.get('socket')} carries "
                f"{len(lblk_devices)}")
            return False
        # One journal partition, or the members of one journal raid.
        journal_entries = [e.get("name") for e in lblk_devices if e.get("journal")]
        raid_members = [e.get("name") for e in lblk_devices if e.get("journal_raid")]
        if len(journal_entries) > 1 and raid_members != journal_entries:
            logger.error(
                f"lblk_devices carries more than one journal-flagged entry "
                f"{journal_entries} that is not a journal raid member "
                f"('journal_raid') in node: {node.get('socket')}")
            return False
        if len(raid_members) == 1:
            logger.error(
                f"lblk_devices carries a single journal raid member {raid_members} "
                f"in node: {node.get('socket')}; a journal raid needs at least two")
            return False

    if not node["isolated"]:
        logger.error(f"'isolated' list is empty in node: {node.get('socket')}")
        return False

    if not node["l-cores"]:
        logger.error(f"'l-cores' string is empty in node: {node.get('socket')}")
        return False
    return True


def is_valid_pci_address(address):
    pattern = r'^[0-9a-fA-F]{4}:[0-9a-fA-F]{2}:[0-9a-fA-F]{2}\.[0-7]$'
    return re.fullmatch(pattern, address) is not None


def get_system_cores():
    """Reads the available system cores from /sys/devices/system/cpu."""
    cpu_dir = "/sys/devices/system/cpu/"
    cores = []
    for entry in os.listdir(cpu_dir):
        if entry.startswith("cpu") and entry[3:].isdigit():
            cores.append(int(entry[3:]))
    return set(cores)


def validate_config(config, upgrade=False):
    if "nodes" not in config:
        logger.error("Missing 'nodes' in config")
        return False
    all_isolated_cores: set = set()
    for node in config["nodes"]:
        required_keys = [
            "socket", "cpu_mask", "isolated", "l-cores", "distribution",
            "ssd_pcis", "nic_ports", "number_of_distribs",
            "small_pool_count", "large_pool_count", "max_lvol",
            "max_size", "huge_page_memory", "sys_memory"
        ]
        for key in required_keys:
            if key not in node:
                logger.error(f"Missing key '{key}' in node config")
                return False
        if upgrade:
            continue
        # Validate that cpu_mask includes isolated cores
        cpu_mask_value = int(node["cpu_mask"], 16)
        for core in node["isolated"]:
            if not (cpu_mask_value & (1 << core)):
                logger.error(f"Core {core} from 'isolated' is not included in 'cpu_mask' {node['cpu_mask']}")
                return False

        # Validate l-cores syntax
        l_cores_pairs = node["l-cores"].split(",")
        core_to_index = {}
        index_to_core = {}
        for pair in l_cores_pairs:
            if "@" not in pair:
                logger.error(f"Invalid l-cores format in node {node['socket']}: '{pair}'")
                return False
            index_str, core_str = pair.split("@")
            if not index_str.isdigit() or not core_str.isdigit():
                logger.error(f"Invalid l-cores entry in node {node['socket']}: '{pair}'")
                return False
            core = int(core_str)
            index = int(index_str)
            if core in core_to_index:
                logger.error(f"Duplicate core {core} in l-cores for node {node['socket']}")
                return False
            core_to_index[core] = index
            index_to_core[index] = core

        # Check that all cores in 'isolated' are also in l-cores
        for core in node["isolated"]:
            if core not in core_to_index:
                logger.error(f"Core {core} in 'isolated' not present in 'l-cores' for node {node['socket']}")
                return False

        # Validate distribution cores
        distribution = node["distribution"]
        for key, cores in distribution.items():
            if not isinstance(cores, list):
                logger.error(f"Distribution key '{key}' must be a list")
                return False
            for core in cores:
                if core not in index_to_core:
                    logger.error(f"Core {core} in distribution '{key}' not found in l-cores for node {node['socket']}")
                    return False
        system_cores = get_system_cores()
        # Check isolated cores are subset of system cores
        for core in node["isolated"]:
            if core not in system_cores:
                raise ValueError(f"Core {core} in node {node['socket']} is not a valid system core")

        # Check no core is used in more than one node
        node_cores_set = set(node["isolated"])
        if all_isolated_cores.intersection(node_cores_set):
            logger.error(
                f"Duplicate isolated cores found between nodes: {all_isolated_cores.intersection(node_cores_set)}")
            return False
        all_isolated_cores.update(node_cores_set)
    if upgrade:
        return True
    return all_isolated_cores


# The kubernetes python client carries no documented thread-safety guarantee for concurrent calls
# on one client instance -- asked directly upstream (kubernetes-client/python#1000), maintainers
# neither confirmed nor denied it. It also has at least one known concurrency bug of its own:
# every generated model's __init__ defaults to building a *fresh* Configuration() when none is
# passed, and response deserialization (ApiClient.__deserialize_model) never passes one -- so a
# single list call against a namespace with real pod counts can construct thousands of them
# (kubernetes-client/python#2284, no fix released as of this client's pinned version). Each one
# touches the process-global logging lock (Configuration.debug's setter calls
# logger.setLevel()), and under concurrent callers that contention alone drove the storage-node
# agent to OOM (SFAM-2864 follow-up) -- confirmed live: a thread dump taken mid-OOM had every
# stuck thread parked in Configuration.__init__. Patching that one occurrence and leaving the
# next concurrency bug in an unaudited library to be found the same way is a losing game, so
# every call into a client built here is serialized instead, through _serialize_calls.
_K8S_CLIENT_LOCK = threading.Lock()


def _serialize_calls(k8s_client):
    """Wrap every method call on ``k8s_client`` so at most one is ever in flight at a time.

    Non-callable attribute access passes straight through. See the comment above
    get_k8s_apps_client for why calls into this library are serialized at all rather than
    patching individual concurrency bugs as they surface.
    """
    class _Serialized:
        def __getattr__(self, name):
            attr = getattr(k8s_client, name)
            if not callable(attr):
                return attr

            @functools.wraps(attr)
            def locked(*args, **kwargs):
                with _K8S_CLIENT_LOCK:
                    return attr(*args, **kwargs)
            return locked

    return _Serialized()


# Cached as a process-local singleton: an uncached accessor built a fresh ApiClient (new
# urllib3.PoolManager, new TLS connection to the apiserver) on every call, which OOMKilled the
# storage-node agent under concurrent polling (SFAM-2864). Caching is safe because
# load_incluster_config() sets refresh_api_key_hook, which the generated client re-runs before
# every authenticated request and which re-reads the token file on its own once it goes stale --
# the cached client's credentials don't go stale just because the client object is long-lived.
#
# thread_safe_cache, not functools.cache: concurrent callers racing a cold cache right after a
# restart (the monitor, task runners, and on multi-attach clusters the watchdog, all probing the
# same freshly-restarted agent within the same few hundred milliseconds) hit the same mechanism
# this caching was meant to fix in the first place -- see thread_safe_cache's docstring.
@thread_safe_cache
def get_k8s_apps_client():
    config.load_incluster_config()
    return _serialize_calls(client.AppsV1Api())


@thread_safe_cache
def get_k8s_core_client():
    config.load_incluster_config()
    return _serialize_calls(client.CoreV1Api())


def all_pods_ready(k8s_core_v1, statefulset_name, namespace, expected_replicas):
    ready_pods = 0
    pods = k8s_core_v1.list_namespaced_pod(
        namespace=namespace,
        label_selector="app=simplyblock-mongo-svc"
    ).items

    for pod in pods:
        statuses = pod.status.container_statuses or []
        for status in statuses:
            if status.name == "mongod" and status.ready:
                ready_pods += 1

    return ready_pods == expected_replicas


@thread_safe_cache
def get_k8s_batch_client():
    config.load_incluster_config()
    return _serialize_calls(client.BatchV1Api())


@thread_safe_cache
def get_k8s_custom_objects_client():
    config.load_incluster_config()
    return _serialize_calls(client.CustomObjectsApi())


def get_storage_node_api_log_type(mgmt_ip, name):
    try:
        node_docker = docker.DockerClient(base_url=f"tcp://{mgmt_ip}:2375", version="auto", timeout=60 * 5)
        container = node_docker.containers.get(name)
        log_config = container.attrs["HostConfig"]["LogConfig"]
        if log_config and log_config["Type"]:
            return log_config["Type"]
    except (docker.errors.NotFound, docker.errors.DockerException, Exception):
        pass


def remove_container(client: docker.DockerClient, name, graceful_timeout=3):
    try:
        container = client.containers.get(name)
        if graceful_timeout:
            container.stop(timeout=graceful_timeout)
        container.remove(force=(not graceful_timeout))
    except NotFound:
        pass
    except APIError as e:
        if e.status_code != 409:
            raise


def _alerts_template_folder() -> str:
    return os.path.join(_top_dir(), ALERTS_TEMPLATE_FOLDER)


def _scripts_folder() -> str:
    return os.path.join(_top_dir(), SCRIPTS_FOLDER)


def _top_dir() -> str:
    return os.path.dirname(os.path.dirname(os.path.dirname(os.path.realpath(__file__))))


def render_legacy_alerting(contact_point: str | None, grafana_endpoint: str) -> str:
    """Render the single-contact-point alerting config kept for --contact-point.

    `contact_point` is optional at every layer above (the CLI flag defaults to
    None, and clusters created without it carry None/"" in the DB), so an absent
    value has to fall through to the placeholder branch rather than reach the
    regex matchers.
    """
    env = Environment(loader=FileSystemLoader(_alerts_template_folder()), trim_blocks=True, lstrip_blocks=True)
    template = env.get_template(f'{ALERT_RESOURCES_FILE}.legacy.j2')

    slack_pattern = re.compile(r"https://hooks\.slack\.com/services/\S+")
    email_pattern = re.compile(r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$")

    if contact_point and slack_pattern.match(contact_point):
        alert_type = "slack"
    elif contact_point and email_pattern.match(contact_point):
        alert_type = "email"
    else:
        alert_type = "slack"
        contact_point = 'https://hooks.slack.com/services/'

    return template.render({
        'CONTACT_POINT': contact_point,
        'GRAFANA_ENDPOINT': grafana_endpoint,
        'ALERT_TYPE': alert_type,
    })


def render_configfile_alerting(alert_config: dict[str, Any]) -> str:
    """Render the multi-receiver alerting config from an alerting config file."""
    env = Environment(loader=FileSystemLoader(_alerts_template_folder()), trim_blocks=True, lstrip_blocks=True)
    template = env.get_template(f'{ALERT_RESOURCES_FILE}.j2')

    return template.render(alert_config)


def render_event_alert_configs(settings: dict[str, Any],
                               clusters: Iterable[tuple[str, str]]) -> dict[str, str]:
    """Render the Grafana provisioning files for the cluster event log alerts.

    Returns {filename: content} for both files, always, so that disabling the
    alerts overwrites what enabling them wrote. A cluster missing either its id
    or its secret is skipped: the API checks that the two agree, so a
    half-configured data source fails every evaluation with a 401. Both uids
    are derived from the cluster id so the two files agree on them and a re-run
    updates the same objects instead of adding a second set.

    StrictUndefined because a missing value would reach Grafana as empty YAML,
    which it answers by refusing to start.
    """
    entries = []
    if settings.get('enabled'):
        for cluster_id, secret in clusters:
            if not cluster_id or not secret:
                continue
            digest = hashlib.sha256(cluster_id.encode('utf-8')).hexdigest()
            entries.append({'id': cluster_id, 'secret': secret,
                            'ds_uid': f'sbev-{digest[:12]}', 'uid_prefix': digest[:8]})

    values = {
        'EVENT_ALERTS': settings,
        'EVENT_ALERT_CLUSTERS': entries,
        'CONTROL_PLANE_ADDR': constants.MONITORING_CONTROL_PLANE_ADDR,
    }

    rendered = {}
    for folder, filename in ((_alerts_template_folder(), EVENT_ALERT_RULES_FILE),
                             (_scripts_folder(), EVENT_ALERT_DATASOURCE_FILE)):
        env = Environment(loader=FileSystemLoader(folder), trim_blocks=True, lstrip_blocks=True,
                          undefined=StrictUndefined)
        rendered[filename] = env.get_template(f'{filename}.j2').render(values)

    return rendered


def render_and_deploy_alerting_configs(alert_config: dict[str, Any] | None, contact_point: str | None,
                                       grafana_endpoint, cluster_uuid, cluster_secret):
    top_dir = _top_dir()
    alerts_template_folder = _alerts_template_folder()

    if alert_config:
        rendered = render_configfile_alerting(alert_config)
    else:
        rendered = render_legacy_alerting(contact_point, grafana_endpoint)

    destination_file_path = os.path.join(alerts_template_folder, ALERT_RESOURCES_FILE)
    with tempfile.TemporaryDirectory() as temp_dir:
        temp_file_path = os.path.join(temp_dir, ALERT_RESOURCES_FILE)
        with open(temp_file_path, 'w') as file:
            file.write(rendered)

        subprocess.check_call(['sudo', '-v'])  # sudo -v checks if the current user has sudo permissions
        subprocess.check_call(['sudo', 'mv', temp_file_path, destination_file_path])
    print(f"File moved to {destination_file_path} successfully.")

    scripts_folder = os.path.join(top_dir, "simplyblock_core/scripts/")
    prometheus_file = "prometheus.yml"
    env = Environment(loader=FileSystemLoader(scripts_folder), trim_blocks=True, lstrip_blocks=True)
    template = env.get_template(f'{prometheus_file}.j2')
    values = {
        'CLUSTER_ID': cluster_uuid,
        'CLUSTER_SECRET': cluster_secret}

    with tempfile.TemporaryDirectory() as temp_dir:
        file_path = os.path.join(temp_dir, prometheus_file)
        with open(file_path, 'w') as file:
            file.write(template.render(values))

        prometheus_file_path = os.path.join(scripts_folder, prometheus_file)
        subprocess.check_call(['sudo', 'mv', file_path, prometheus_file_path])
        print(f"File moved to {prometheus_file_path} successfully.")


# hostPath mount of the host's /etc/modules-load.d inside the k8s storage-node
# agent (see storage-node.yaml in the CSI chart). Writing to the container's
# own /etc/modules-load.d is a silent no-op there: the file lands in the
# ephemeral container layer, the host's systemd-modules-load never sees it,
# and modules are gone after the next node reboot — which wedged node-adds
# resuming after the CPU-topology reboot (2026-07-06, bind_device_to_spdk 500).
HOST_MODULES_LOAD_DIR = "/host/etc/modules-load.d"
LOCAL_MODULES_LOAD_DIR = "/etc/modules-load.d"


class KernelModuleNotPersistedError(OSError):
    """A kernel module is loaded, and the file that would load it again after
    a reboot could not be written."""


def load_kernel_module(module) -> None:
    """
    Loads a kernel module using modprobe and ensures it is persistent across
    reboots by creating a module file in modules-load.d/<module>.conf — on the
    HOST when running inside the k8s agent (via the HOST_MODULES_LOAD_DIR
    hostPath mount), otherwise locally.

    Raises ``subprocess.CalledProcessError`` when modprobe does not load the
    module (built into the kernel, or not on the host), ``OSError`` when
    modprobe cannot be run at all, and ``KernelModuleNotPersistedError``, an
    ``OSError`` too, when the module is loaded and its file cannot be written.
    """
    subprocess.check_call(["modprobe", module])
    logger.info(f"{module} module loaded successfully.")

    # Ensure persistence across reboots
    target_dir = Path(HOST_MODULES_LOAD_DIR)
    on_host = target_dir.is_dir()
    try:
        if not on_host:
            target_dir = Path(LOCAL_MODULES_LOAD_DIR)
            target_dir.mkdir(parents=True, exist_ok=True)
        path = target_dir / f"{module}.conf"
        path.write_text(f"{module}\n")
    except OSError as e:
        raise KernelModuleNotPersistedError(f"could not write {module}.conf in {target_dir}: {e}") from e
    if on_host or not os.environ.get("KUBERNETES_SERVICE_HOST"):
        logger.info(f"Created persistent module config: {path}")
    else:
        logger.info(f"{module} is loaded now and not after a reboot of the host: {HOST_MODULES_LOAD_DIR} is not "
                    f"mounted, so {path} is written in this container, where the host does not read it.")


def load_spdk_pci_drivers() -> None:
    """Loads the userspace PCI drivers SPDK takes an NVMe device through.

    The kernel loads neither at boot. On Kubernetes the node agent's init
    container calls this on every start, whether or not the host's
    configuration is generated again: a host that reboots keeps its
    configuration and loses its modules. Elsewhere it runs with
    `sn configure`. lblk hosts do not need them, their devices stay on the
    kernel driver.

    A module that does not load, or loads and is not kept for the next boot,
    is logged as the one or the other and the next one is tried: the caller
    goes on either way, and the bind is what reports a host that cannot take a
    device.
    """
    for module in ("vfio_pci", "uio_pci_generic"):
        try:
            load_kernel_module(module)
        except KernelModuleNotPersistedError as e:
            logger.warning(f"{module} module is loaded, but will not be after a reboot: {e}")
        except (OSError, subprocess.CalledProcessError) as e:
            logger.warning(f"Failed to load {module} module: {e}")


def load_kube_config_with_fallback():
    """Try local kubeconfig first, then fall back to in-cluster config."""
    try:
        config.load_incluster_config()
    except Exception:
        config.load_kube_config()


def set_storage_mcp_max_unavailable(cluster_id: str, max_unavailable: int) -> bool:
    """Set spec.maxUnavailable on the cluster's storage MachineConfigPool.

    This controls how many storage nodes MCO reboots at once for a
    MachineConfig / KubeletConfig rollout (the CPU-topology apply). It is
    flipped between two phases:

      * During initial node-add (cluster not yet active, nodes carry no data):
        a WIDE value (= the parallel-add count) so the first-time topology
        reboots happen in one wave instead of a serialized, one-at-a-time
        queue — a node added early is otherwise stuck behind every other
        node's reboot before its own.
      * After cluster activation (nodes now serve IO): NARROWED to the
        cluster's fault tolerance, so any later rollout never reboots more
        storage nodes at once than the data plane can absorb.

    The value never exceeds what the pool inherited. The CPU-topology job
    records, on the pool, how many workers the pool they came from let go at
    once, when that pool stated a limit. Every value written here is narrowed
    to it, so deploying the storage does not lift a limit the workers were
    already under. A pool that inherited nothing takes the value as asked.

    A pool with no record at all is one an earlier version created. The job
    writes the record on every pool it creates, empty when the hosts were
    under no limit, so its absence says that nobody looked. Such a pool is
    never widened: it keeps the number it states, or one worker at a time
    when it states none, and takes a value only when that is narrower.

    A limit stated as a percentage is recorded as one, apart from the number.
    On a MachineConfigPool a percentage is a share of that pool's machines, so
    here it is a share of the storage pool's, worked out now, when the pool
    has them: rounded down as OpenShift rounds it, and one at the least.
    Machines that cannot be counted are none, which is one worker at a time.

    The pool is read for that limit before it is written, and a pool that
    cannot be read is not written: without the limit a value could lift it,
    and nothing else keeps to it. The pool then stays as the Job created it,
    which was under the limit. The read is tried a few times first, because
    activation happens once and a refusal that passes should not leave the
    pool at its bring-up width.

    OpenShift-only: MachineConfigPool is an OCP CRD, so this is a no-op on k3s
    or when CPU topology was never applied (pool absent). Never raises — this
    is rollout pacing, not business logic, and must not crash activation or
    node-add. Returns True on success, False otherwise.
    """
    # maxUnavailable=0 wedges the pool (MCO can never take a node), so floor
    # at 1. The MCP name mirrors the CPU-topology job template
    # (storage-<first-6-of-cluster-id>).
    value = max(int(max_unavailable), 1)
    names = storage_mco_names(cluster_id)
    mcp_name = names.pool
    try:
        load_kube_config_with_fallback()
        api = client.CustomObjectsApi()
        pool = None
        for attempt in Retrying(
                stop=stop_after_attempt(4), wait=wait_fixed(3), reraise=True,
                retry=retry_if_exception(_kube_read_may_pass),
                before_sleep=before_sleep_log(logger, logging.WARNING)):
            with attempt:
                pool = api.get_cluster_custom_object(
                    group="machineconfiguration.openshift.io",
                    version="v1",
                    plural="machineconfigpools",
                    name=mcp_name,
                )
        annotations = ((pool or {}).get("metadata") or {}).get("annotations") or {}
        if (names.inherited_limit_annotation not in annotations
                and names.inherited_percent_annotation not in annotations):
            stated = ((pool or {}).get("spec") or {}).get("maxUnavailable")
            if not isinstance(stated, int) or isinstance(stated, bool) or stated < 1:
                stated = 1
            if stated < value:
                logger.info(f"MachineConfigPool {mcp_name} carries no record of the limit its "
                            f"hosts were under; keeping it at {stated} and not widening to {value}")
                value = stated
        inherited = str(annotations.get(names.inherited_limit_annotation) or "")
        if inherited.isdigit() and 1 <= int(inherited) < value:
            logger.info(f"MachineConfigPool {mcp_name} inherited maxUnavailable={inherited}; "
                        f"narrowing {value} to it")
            value = int(inherited)
        percent = str(annotations.get(names.inherited_percent_annotation) or "")
        if percent.isdigit():
            machines = ((pool or {}).get("status") or {}).get("machineCount")
            if not isinstance(machines, int) or isinstance(machines, bool):
                machines = 0
            share = max(int(percent) * machines // 100, 1)
            if share < value:
                logger.info(f"MachineConfigPool {mcp_name} inherited maxUnavailable={percent}%, "
                            f"{share} of its {machines} machine(s); narrowing {value} to it")
                value = share
        api.patch_cluster_custom_object(
            group="machineconfiguration.openshift.io",
            version="v1",
            plural="machineconfigpools",
            name=mcp_name,
            body={"spec": {"maxUnavailable": value}},
        )
        logger.info(f"Set MachineConfigPool {mcp_name} maxUnavailable={value}")
        return True
    except ApiException as e:
        if e.status == 404:
            logger.info(f"MachineConfigPool {mcp_name} not found "
                        f"(non-OpenShift or CPU topology not applied); "
                        f"skipping maxUnavailable update")
        else:
            logger.warning(f"Failed to set maxUnavailable on MCP {mcp_name}: "
                           f"{e.reason} {e.body}")
        return False
    except Exception as e:
        logger.warning(f"Failed to set maxUnavailable on MCP {mcp_name}: {e}")
        return False


def get_max_parallel_node_adds_from_cr(cr_name, cr_namespace, cr_plural="storageclusters"):
    """Read spec.storageNodes.maxParallelNodeAdds from the StorageCluster CR.

    This is the operator-facing knob for how many storage nodes are added — and
    thus rebooted for the first-time CPU-topology apply — in parallel. We use it
    to seed the storage MCP's initial maxUnavailable so those reboots roll in
    one wave instead of a serialized, one-at-a-time queue (cluster_activate
    later narrows the pool to the cluster's fault tolerance).

    The knob moved twice in the operator's CRD redesign: off the retired
    StorageNodeSet and onto StorageCluster, and from the top of the spec into the
    storageNodes block. Both spellings are read, newest first, so a control plane
    talking to either generation of operator finds it; reading only the old one
    returned None everywhere and serialized every node reboot of a fresh cluster.

    Read directly from the CR rather than via an operator-injected env, so it
    works without any operator/deployment change. Returns None when the CR
    reference is missing, the field is unset, or on any error, so callers fall
    back to constants.NODE_ADD_MAX_PARALLEL. Never raises.
    """
    if not cr_name or not cr_namespace:
        return None
    try:
        load_kube_config_with_fallback()
        api = client.CustomObjectsApi()
        cr = api.get_namespaced_custom_object(
            group=constants.CR_GROUP,
            version=constants.CR_VERSION,
            namespace=cr_namespace,
            plural=cr_plural or "storageclusters",
            name=cr_name,
        )
        spec = cr.get("spec") or {}
        value = (spec.get("storageNodes") or {}).get("maxParallelNodeAdds")
        if value is None:
            value = spec.get("maxParallelNodeAdds")
        if value is None:
            return None
        return max(int(value), 1)
    except ApiException as e:
        if e.status == 404:
            logger.info(f"StorageCluster {cr_name} not found in {cr_namespace} "
                        f"(non-OpenShift or CR absent); using default parallel-add")
        else:
            logger.warning(f"Failed to read maxParallelNodeAdds from CR "
                           f"{cr_name}: {e.reason} {e.body}")
        return None
    except Exception as e:
        logger.warning(f"Failed to read maxParallelNodeAdds from CR {cr_name}: {e}")
        return None


class WorkerRestartCapUnreadableError(Exception):
    """spec.maxConcurrentWorkerRestarts could not be read, or is not a number.

    Not the same as a cap nobody stated: the owner may have stated any number,
    and the caller must not go on as if there were none.
    """


def _kube_read_may_pass(error: BaseException) -> bool:
    """Whether a read of the API that failed is worth making again. A refusal
    for who is asking, and an object that is not there, stay as they are."""
    return not (isinstance(error, ApiException) and error.status in (401, 403, 404))


def get_max_concurrent_worker_restarts_from_cr(cr_name, cr_namespace, cr_plural="storageclusters"):
    """Read spec.maxConcurrentWorkerRestarts from the StorageCluster CR.

    It is the cap the cluster's owner puts on how many workers restart at once,
    for the sake of whatever else runs on them, and it is counted in workers.

    Returns None only where there is known to be no cap: the cluster has no
    CR, the CR does not exist, or it states none. A CR that cannot be read, or
    a cap that is not a number, raises WorkerRestartCapUnreadableError: read as
    "no cap" it would let the caller size the pool by the storage's own limit
    on a cluster whose owner asked for less. The read is tried a few times
    first, like the pool read it feeds: it happens once, at the end of an
    activation, and a refusal that passes should not cost the cluster its cap.
    """
    if not cr_name or not cr_namespace:
        return None
    try:
        load_kube_config_with_fallback()
        api = client.CustomObjectsApi()
        cr = None
        for attempt in Retrying(
                stop=stop_after_attempt(4), wait=wait_fixed(3), reraise=True,
                retry=retry_if_exception(_kube_read_may_pass),
                before_sleep=before_sleep_log(logger, logging.WARNING)):
            with attempt:
                cr = api.get_namespaced_custom_object(
                    group=constants.CR_GROUP,
                    version=constants.CR_VERSION,
                    namespace=cr_namespace,
                    plural=cr_plural or "storageclusters",
                    name=cr_name,
                )
        value = ((cr or {}).get("spec") or {}).get("maxConcurrentWorkerRestarts")
        if value is None:
            return None
        return max(int(value), 1)
    except ApiException as e:
        if e.status == 404:
            return None
        raise WorkerRestartCapUnreadableError(
            f"maxConcurrentWorkerRestarts of CR {cr_name} could not be read: {e.status} {e.reason}") from e
    except (config.ConfigException, urllib3.exceptions.HTTPError, OSError) as e:
        raise WorkerRestartCapUnreadableError(
            f"maxConcurrentWorkerRestarts of CR {cr_name} could not be read: {e}") from e
    except (AttributeError, TypeError, ValueError) as e:
        raise WorkerRestartCapUnreadableError(
            f"maxConcurrentWorkerRestarts of CR {cr_name} is not a number: {e}") from e


def patch_cr_status(
        *,
        group: str,
        version: str,
        plural: str,
        namespace: str,
        name: str,
        status_patch: dict,
):
    """
    Patch the status subresource of a Custom Resource.

    status_patch example:
        {"<KEY>": "<VALUE", "<KEY>": <VALUE>}
    """

    load_kube_config_with_fallback()

    api = client.CustomObjectsApi()

    body = {
        "status": status_patch
    }

    try:
        api.patch_namespaced_custom_object_status(
            group=group,
            version=version,
            namespace=namespace,
            plural=plural,
            name=name,
            body=body,
        )
    except ApiException as e:
        logger.error(
            f"Failed to patch status for {name}: {e.reason} {e.body}"
        )


def patch_cr_node_status(
        *,
        group: str,
        version: str,
        plural: str,
        namespace: str,
        name: str,
        node_uuid: str,
        node_mgmt_ip: str,
        updates: dict[str, Any] | None = None,
        remove: bool = False,
) -> bool:
    """
    Patch status.nodes[*] fields for a specific node identified by UUID.

    Operations:
      - Update a node (by uuid or mgmtIp)
      - Remove a node (by uuid or mgmtIp)

    updates example:
        {"health": "true"}
        {"status": "offline"}
        {"capacity": {"sizeUsed": 1234}}

    Returns True on success, False on failure. Never raises: this mirrors
    state into the CR for observability and must not crash business logic
    (an unhandled raise here killed cluster_activate mid-flight, leaving the
    cluster wedged in in_activation).
    """
    load_kube_config_with_fallback()
    api = client.CustomObjectsApi()

    # status.nodes is replaced wholesale by several concurrent writers (node
    # registration, monitor health patches, port events), so a read can
    # transiently miss a node that a concurrent writer is about to (re)add,
    # and a blind write can silently drop a concurrent update. Retry with
    # optimistic locking instead of failing hard.
    attempts = 5
    for attempt in range(attempts):
        if attempt:
            time.sleep(2)

        try:
            cr = api.get_namespaced_custom_object(
                group=group,
                version=version,
                namespace=namespace,
                plural=plural,
                name=name,
            )
        except ApiException as e:
            logger.error(
                f"Failed to read CR {name}: {e.reason} {e.body}"
            )
            return False

        status_nodes = cr.get("status", {}).get("nodes", [])
        found = False
        new_status_nodes = []

        for node in status_nodes:
            match = (
                    node.get("uuid") == node_uuid or
                    node.get("mgmtIp") == node_mgmt_ip
            )

            if match:
                found = True

                if remove:
                    continue

                if updates:
                    node.update(updates)

            new_status_nodes.append(node)

        if not found:
            if remove:
                # Node already absent from status — nothing to do.
                return True
            # Node not (yet) in status.nodes[] — most commonly the operator
            # hasn't synced this node into the CR yet (node_add in_creation
            # phase), which the retry loop below cannot fix: nothing here
            # controls the operator's reconciliation timing, and this call
            # sits on a synchronous hot path (set_node_status ->
            # snode_status_change on every status transition), so retrying
            # for several seconds would only add latency to the exact case
            # this is meant to make cheap. Skip immediately rather than
            # failing the caller — an earlier version raised/returned falsy
            # here and crashed/aborted node_add / cluster_activate
            # mid-flight. This is best-effort CR mirroring (not authoritative
            # state), so a skipped patch here self-heals on this node's next
            # status-change event.
            logger.warning(
                f"patch_cr_node_status: node not yet in status.nodes for {namespace}/{name} "
                f"(uuid={node_uuid}, mgmtIp={node_mgmt_ip}), skipping"
            )
            return True

        try:
            api.patch_namespaced_custom_object_status(
                group=group,
                version=version,
                namespace=namespace,
                plural=plural,
                name=name,
                body={
                    # resourceVersion makes this a compare-and-swap: if
                    # another writer replaced status.nodes since our read,
                    # the API returns 409 and we retry on fresh data instead
                    # of clobbering their update.
                    "metadata": {"resourceVersion": cr["metadata"]["resourceVersion"]},
                    "status": {
                        "nodes": new_status_nodes
                    }
                },
            )
            return True
        except ApiException as e:
            if e.status == 409:
                # Lost-update conflict — retry on fresh data.
                continue
            logger.error(
                f"Failed to patch node for {name}: {e.reason} {e.body}"
            )
            return False

    # Only reachable via persistent 409 lost-update conflicts on the patch
    # call — the not-found case now returns from inside the loop above and
    # never falls through to here.
    logger.error(
        f"Failed to patch CR {name} after {attempts} attempts: persistent "
        f"write conflicts (uuid={node_uuid}, mgmtIp={node_mgmt_ip})"
    )
    return False


def patch_cr_lvol_status(
        *,
        group: str,
        version: str,
        plural: str,
        namespace: str,
        name: str,
        lvol_uuid: str | None = None,
        updates: dict[str, Any] | None = None,
        remove: bool = False,
        add: dict[str, Any] | None = None,
):
    """
    Patch status.lvols[*] for an LVOL CustomResource.

    Operations:
      - Update an existing LVOL (by uuid)
      - Remove an LVOL (by uuid)
      - Add a new LVOL entry

    Parameters:
      lvol_uuid:
        UUID of the lvol entry to update or remove

      updates:
        Dict of fields to update on the matched lvol
        Example:
          {"status": "offline", "health": False}

      remove:
        If True, remove the lvol identified by lvol_uuid

      add:
        Full lvol dict to append to status.lvols
    """

    load_kube_config_with_fallback()
    api = client.CustomObjectsApi()

    now = datetime.now(UTC).isoformat()

    try:
        cr = api.get_namespaced_custom_object(
            group=group,
            version=version,
            namespace=namespace,
            plural=plural,
            name=name,
        )

        status = cr.get("status", {})
        lvols = status.get("lvols", []) or []

        changed = False

        # ---- ADD ----
        if add is not None:
            add = dict(add)
            add.setdefault("createDt", now)
            add["updateDt"] = now
            lvols.append(add)
            changed = True

        # ---- UPDATE / REMOVE ----
        if lvol_uuid:
            found = False
            new_lvols = []

            for lvol in lvols:
                if lvol.get("uuid") == lvol_uuid:
                    found = True

                    if remove:
                        changed = True
                        continue

                    if updates:
                        updated_lvol = dict(lvol)
                        updated_lvol.update(updates)
                        updated_lvol["updateDt"] = now
                        new_lvols.append(updated_lvol)
                        changed = True
                        continue

                new_lvols.append(lvol)

            if not found:
                if remove:
                    logger.warning(
                        "Skipping LVOL removal from CR status because LVOL was not found",
                        extra={
                            "cr_name": name,
                            "namespace": namespace,
                            "lvol_uuid": lvol_uuid,
                        },
                    )
                    return

                if updates:
                    logger.warning(
                        "Skipping LVOL status update because LVOL was not found",
                        extra={
                            "cr_name": name,
                            "namespace": namespace,
                            "lvol_uuid": lvol_uuid,
                            "updates": updates,
                        },
                    )
                    return

            lvols = new_lvols

        if not changed:
            return

        body = {
            "status": {
                "lvols": lvols
            }
        }

        api.patch_namespaced_custom_object_status(
            group=group,
            version=version,
            namespace=namespace,
            plural=plural,
            name=name,
            body=body,
        )

    except ApiException as e:
        logger.error(
            f"Failed to patch lvol status for {name}: {e.reason} {e.body}"
        )

def get_node_name_by_ip(target_ip: str) -> str:
    load_kube_config_with_fallback()
    v1 = client.CoreV1Api()
    nodes = v1.list_node().items

    for node in nodes:
        for addr in node.status.addresses:
            if addr.type == "InternalIP" and addr.address == target_ip:
                return node.metadata.name

    raise ValueError(f"No node found with IP address: {target_ip}")


def label_node_as_mgmt_plane(node_name: str):
    load_kube_config_with_fallback()
    v1 = client.CoreV1Api()

    try:
        node = v1.read_node(name=node_name)

        labels = node.metadata.labels or {}
        labels["simplyblock.io/role"] = "mgmt-plane"

        body = {
            "metadata": {
                "labels": labels
            }
        }

        v1.patch_node(name=node_name, body=body)

    except ApiException as e:
        raise RuntimeError(f"Failed to label node '{node_name}': {e.reason} - {e.body}")


def get_mgmt_ip(node_info: Any, iface_names: str | list[str], networks=None,
                pod_network: bool = False) -> tuple[str, str] | None:
    """The worker's address and the interface it is on. With attached ``networks`` or
    on the ``pod_network`` the agent runs in the pod network and cannot see the host's
    interfaces, so it reports the host's address itself (``host_ip``, set by the
    DaemonSet) and no interface."""
    if isinstance(node_info, (bytes, bytearray)):
        try:
            node_info = json.loads(node_info.decode("utf-8"))
        except Exception:
            return None

    if networks or pod_network:
        host_ip = node_info.get("host_ip")
        return (host_ip, "") if host_ip else None

    if isinstance(iface_names, str):
        iface_names = [iface_names]

    for iface in iface_names:
        iface_info = node_info.get("network_interface", {}).get(iface, {})
        ip = iface_info.get("ip")
        if ip:
            return ip, iface

    return None


def get_fdb_cluster_string(configmap_name: str, namespace: str) -> SecretStr:
    load_kube_config_with_fallback()
    v1 = client.CoreV1Api()

    try:
        cm = v1.read_namespaced_config_map(configmap_name, namespace)
        cluster_file = cm.data.get("cluster-file") if cm.data else None
        if cluster_file:
            logger.info("fdb cluster connection string retrieved")
            return SecretStr(cluster_file)
        else:
            raise ValueError("cluster-file not found in ConfigMap")
    except client.exceptions.ApiException as e:
        raise ValueError(f"Failed to read ConfigMap: {e}")


def build_graylog_patch(cluster_secret: str) -> dict:
    graylog_env_patch = [
        {
            "name": "GRAYLOG_MONGODB_URI",
            "value": (
                f"mongodb://admin:{cluster_secret}"
                "@simplyblock-mongo-svc:27017/graylog"
                "?replicaSet=rs0"
            )
        }
    ]

    graylog_patch = {
        "spec": {
            "template": {
                "spec": {
                    "containers": [
                        {
                            "name": "graylog",
                            "env": graylog_env_patch
                        }
                    ]
                }
            }
        }
    }
    return graylog_patch


PROMETHEUS_CONFIGMAP = "simplyblock-prometheus-config"


def replace_secret_token(text: str, old: str, new: str) -> tuple[str, int]:
    """Replace every occurrence of ``old`` that stands as a whole token.

    A token is bounded by whitespace, a colon or a quote, which is how a secret
    sits in the monitoring configs (``password: '<s>'``, ``credentials: <s>``,
    ``"Bearer <s>"``), so the quoting around it is left as it was. Returns the
    new text and the number of replacements; zero means the text does not
    carry ``old``.
    """
    if not old:
        return text, 0
    pattern = re.compile(rf"(?<![^\s:'\"]){re.escape(old)}(?![^\s'\"])")
    return pattern.subn(lambda _: new, text)


def rotate_prometheus_configmap_secret(old_secret: str, new_secret: str) -> bool:
    """Swap ``old_secret`` for ``new_secret`` in the Prometheus ConfigMap.

    Keyed on the old value rather than on field names, so only the scrape jobs
    that authenticate as this cluster change, whichever cluster the ConfigMap
    was last pointed at. Returns whether the ConfigMap carried the old secret;
    raises ``kubernetes.client.exceptions.ApiException`` when it cannot be read
    or patched.
    """
    load_kube_config_with_fallback()
    v1 = client.CoreV1Api()
    cm = v1.read_namespaced_config_map(name=PROMETHEUS_CONFIGMAP, namespace=constants.K8S_NAMESPACE)
    rotated, count = replace_secret_token((cm.data or {}).get("prometheus.yml", ""), old_secret, new_secret)
    if not count:
        return False
    v1.patch_namespaced_config_map(
        name=PROMETHEUS_CONFIGMAP, namespace=constants.K8S_NAMESPACE,
        body={"data": {"prometheus.yml": rotated}})
    logger.info(f"Rotated the cluster secret in the {PROMETHEUS_CONFIGMAP} ConfigMap")
    return True


def patch_prometheus_configmap(username: str, password: str):
    load_kube_config_with_fallback()
    v1 = client.CoreV1Api()

    try:
        cm = v1.read_namespaced_config_map(
            name="simplyblock-prometheus-config",
            namespace=constants.K8S_NAMESPACE
        )
    except client.exceptions.ApiException as e:
        logger.error(f"Failed to read ConfigMap: {e}")
        return False

    try:
        prometheus_yml = cm.data.get("prometheus.yml", "")
        if not prometheus_yml:
            logger.error("prometheus.yml key not found in ConfigMap.")
            return False

        try:
            prometheus_yml = re.sub(r"username:.*", f"username: '{username}'", prometheus_yml)
            prometheus_yml = re.sub(r"password:.*", f"password: '{password}'", prometheus_yml)
            # The v2 exporter authenticates with a bearer token rather than
            # basic auth, so the secret also has to reach `authorization:
            # credentials:`. A no-op until the chart's ConfigMap declares the
            # v2 job — without it that job would scrape with an empty token.
            prometheus_yml = re.sub(r"credentials:.*", f"credentials: '{password}'", prometheus_yml)
        except re.error as e:
            logger.error(f"Regex error while patching Prometheus YAML: {e}")
            return False

        patch_body = {
            "data": {
                "prometheus.yml": prometheus_yml
            }
        }

        v1.patch_namespaced_config_map(
            name="simplyblock-prometheus-config",
            namespace=constants.K8S_NAMESPACE,
            body=patch_body
        )

        logger.info("Patched simplyblock-prometheus-config ConfigMap with new credentials.")
        return True

    except client.exceptions.ApiException as e:
        logger.error(f"Failed to patch ConfigMap: {e}")
        return False

    except Exception as e:
        logger.error(f"Unexpected error while patching ConfigMap: {e}")
        return False


def create_docker_service(cluster_docker: DockerClient, service_name: str, command: list[str], service_image: str):
    logger.info(f"Creating service: {service_name}")
    cluster_docker.services.create(
        image=service_image,
        command=list(command),
        name=service_name,
        mounts=["/etc/foundationdb:/etc/foundationdb"],
        env=["SIMPLYBLOCK_LOG_LEVEL=DEBUG"],
        networks=["host"],
        constraints=["node.role == manager"],
        labels={
            "com.docker.stack.image": service_image,
            "com.docker.stack.namespace": "app"}
    )


def create_k8s_service(namespace: str, deployment_name: str,
                       container_name: str, command: list[str], container_image: str):
    logger.info(f"Creating deployment: {deployment_name} in namespace {namespace}")
    load_kube_config_with_fallback()
    apps_v1 = client.AppsV1Api()

    env_list = [
        V1EnvVar(
            name="SIMPLYBLOCK_LOG_LEVEL",
            value_from={"config_map_key_ref": {"name": "simplyblock-config", "key": "LOG_LEVEL"}}
        )
    ]

    volume_mounts = [
        V1VolumeMount(
            name="fdb-cluster-file",
            mount_path="/etc/foundationdb/fdb.cluster",
            sub_path="fdb.cluster"
        )
    ]

    volumes = [
        V1Volume(
            name="fdb-cluster-file",
            config_map=V1ConfigMapVolumeSource(
                name="simplyblock-fdb-cluster-config",
                items=[{"key": "cluster-file", "path": "fdb.cluster"}]
            )
        )
    ]

    container = V1Container(
        name=container_name,
        image=container_image,
        command=list(command),
        env=env_list,
        volume_mounts=volume_mounts,
        resources=V1ResourceRequirements(
            requests={"cpu": "200m", "memory": "256Mi"},
            limits={"cpu": "400m", "memory": "1Gi"}
        )
    )

    pod_spec = V1PodSpec(
        containers=[container],
        volumes=volumes,
        host_network=True,
        dns_policy="ClusterFirstWithHostNet"
    )

    pod_template = V1PodTemplateSpec(
        metadata=V1ObjectMeta(labels={"app": deployment_name}),
        spec=pod_spec
    )

    deployment_spec = V1DeploymentSpec(
        replicas=1,
        selector=V1LabelSelector(match_labels={"app": deployment_name}),
        template=pod_template
    )

    deployment = V1Deployment(
        api_version="apps/v1",
        kind="Deployment",
        metadata=V1ObjectMeta(name=deployment_name, namespace=namespace),
        spec=deployment_spec
    )

    apps_v1.create_namespaced_deployment(namespace=namespace, body=deployment)
    logger.info(f"Deployment {deployment_name} created successfully.")


def clean_partitions(nvme_device: str):
    command = ['wipefs', '-a', nvme_device]
    print(" ".join(command))
    try:
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            check=True  # Raise a CalledProcessError if the exit code is non-zero
        )
        return result.stdout

    except subprocess.CalledProcessError as e:
        # Handle errors (e.g., nvme not found, permission denied, or other command failures)
        return (f"Error executing command: {' '.join(command)}\n"
                f"Return Code: {e.returncode}\n"
                f"Standard Error:\n{e.stderr}")
    except FileNotFoundError:
        return "Error: The 'nvme' command was not found. Is 'nvme-cli' installed?"


def find_lbaf_id(json_data: str, target_ms: int, target_ds: int) -> int:
    try:
        data = json.loads(json_data)
    except json.JSONDecodeError:
        print("Error: Invalid JSON format provided.")
        return 0

    lbafs_list: list[dict[str, int]] = data.get('lbafs', [])

    # LBAF IDs are 1-based, so we use enumerate starting from 1
    for index, lbaf in enumerate(lbafs_list, start=0):
        if lbaf.get('ms') == target_ms and lbaf.get('ds') == target_ds:
            return index

    return 0


def find_md_lbaf_id(json_data: str, target_ds: int = 12, min_ms: int = 8):
    """Return the LBAF index for a format with data-size==target_ds (log2, 12=4K)
    and metadata-size>=min_ms. Among matches, prefer the smallest ms to avoid
    wasting space on 64B-md formats. Returns None if no such LBAF exists.
    """
    try:
        data = json.loads(json_data)
    except (json.JSONDecodeError, TypeError):
        return None
    candidates = []
    for index, lbaf in enumerate(data.get('lbafs', [])):
        ms = lbaf.get('ms', 0)
        if lbaf.get('ds') == target_ds and ms >= min_ms:
            candidates.append((ms, index))
    if not candidates:
        return None
    candidates.sort()
    return candidates[0][1]


def get_idns(nvme_device: str):
    command = ['nvme', 'id-ns', nvme_device, '--output-format', 'json']
    try:
        # Run the command
        # capture_output=True captures stdout and stderr.
        # text=True decodes the output as text (using default encoding, typically UTF-8).
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            check=True  # Raise a CalledProcessError if the exit code is non-zero
        )

        # Return the captured standard output
        return result.stdout

    except subprocess.CalledProcessError as e:
        # Handle errors (e.g., nvme not found, permission denied, or other command failures)
        return (f"Error executing command: {' '.join(command)}\n"
                f"Return Code: {e.returncode}\n"
                f"Standard Error:\n{e.stderr}")
    except FileNotFoundError:
        return "Error: The 'nvme' command was not found. Is 'nvme-cli' installed?"


def is_namespace_4k_from_nvme_list(device_path: str) -> bool:
    """
    Returns True if nvme list JSON shows SectorSize == 4096 for the given DevicePath
    (e.g. '/dev/nvme3n1'). Handles both the old flat format and the new nested format
    (Devices -> Subsystems -> Controllers -> Namespaces) from newer nvme-cli versions.
    """
    try:
        out = subprocess.check_output(["nvme", "list", "-v", "--output-format", "json"], text=True)
        data = json.loads(out)
        # Strip /dev/ prefix for matching against NameSpace field (e.g. 'nvme6n2')
        ns_name = os.path.basename(device_path)

        for host in data.get("Devices", []):
            # New nested format: Devices[].Subsystems[].Controllers[].Namespaces[]
            for subsystem in host.get("Subsystems", []):
                for controller in subsystem.get("Controllers", []):
                    for ns in controller.get("Namespaces", []):
                        if ns.get("NameSpace") == ns_name:
                            sector_size = int(ns.get("SectorSize", 0))
                            logger.debug(f"[is_namespace_4k] using new nested format, "
                                         f"device={device_path}, SectorSize={sector_size}")
                            return sector_size == 4096
                # Also check subsystem-level namespaces
                for ns in subsystem.get("Namespaces", []):
                    if ns.get("NameSpace") == ns_name:
                        sector_size = int(ns.get("SectorSize", 0))
                        logger.debug(f"[is_namespace_4k] using new nested format (subsystem level), "
                                     f"device={device_path}, SectorSize={sector_size}")
                        return sector_size == 4096
            # Old flat format: Devices[].DevicePath / SectorSize
            if host.get("DevicePath") == device_path:
                sector_size = int(host.get("SectorSize", 0))
                logger.debug(f"[is_namespace_4k] using old flat format, "
                             f"device={device_path}, SectorSize={sector_size}")
                return sector_size == 4096

        return False

    except subprocess.CalledProcessError:
        print("Error: nvme list failed")
        return False
    except (ValueError, json.JSONDecodeError) as e:
        print(f"Error parsing nvme list output: {e}")
        return False


def format_nvme_device(nvme_device: str, lbaf_id: int, force_reformat: bool = False):
    # The 4K early-out only checks SectorSize, not metadata size, so it would
    # silently skip a reformat needed to switch a 4K-no-md namespace to 4K-with-md.
    # Callers that need a specific LBAF (e.g. md-capable) pass force_reformat=True.
    if not force_reformat and is_namespace_4k_from_nvme_list(nvme_device):
        logger.debug(f"Device {nvme_device} already formatted with 4K...skipping")
        return
    command = ['nvme', 'format', nvme_device, f"--lbaf={lbaf_id}", '--force']
    logger.debug(f"[format_nvme_device] running command: {' '.join(command)}")
    try:
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            check=True  # Raise a CalledProcessError if the exit code is non-zero
        )

        return result.stdout

    except subprocess.CalledProcessError as e:
        # Handle errors (e.g., nvme not found, permission denied, or other command failures)
        return (f"Error executing command: {' '.join(command)}\n"
                f"Return Code: {e.returncode}\n"
                f"Standard Error:\n{e.stderr}")
    except FileNotFoundError:
        return "Error: The 'nvme' command was not found. Is 'nvme-cli' installed?"


def get_nvme_list_verbose() -> str:
    """
    Executes the 'nvme list -v' command and returns the output.

    Returns:
        str: The standard output of the command, or an error message
             if the command fails.
    """
    command = ['nvme', 'list', '-v', '--output-format', 'json']

    try:
        # Run the command
        # capture_output=True captures stdout and stderr.
        # text=True decodes the output as text (using default encoding, typically UTF-8).
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            check=True  # Raise a CalledProcessError if the exit code is non-zero
        )

        # Return the captured standard output
        return result.stdout

    except subprocess.CalledProcessError as e:
        # Handle errors (e.g., nvme not found, permission denied, or other command failures)
        return (f"Error executing command: {' '.join(command)}\n"
                f"Return Code: {e.returncode}\n"
                f"Standard Error:\n{e.stderr}")
    except FileNotFoundError:
        return "Error: The 'nvme' command was not found. Is 'nvme-cli' installed?"


def query_nvme_ssd_by_model_and_size(model: str, size_range: str) -> list:
    if not model and not size_range:
        print("No model or size range specified.")
        return []

    size_from = 0
    size_to = 0
    if size_range:
        try:
            range_split = size_range.split('-')
            if len(range_split) == 1:
                size_from = parse_size(range_split[0])
            elif len(range_split) == 2:
                size_from = parse_size(range_split[0])
                size_to = parse_size(range_split[1])
            else:
                raise ValueError("Invalid size range")
        except Exception as e:
            print(e)
            return []

    json_string = get_nvme_list_verbose()
    data = json.loads(json_string)

    pci_lst = []
    for device_entry in data.get('Devices', []):
        for subsystem in device_entry.get('Subsystems', []):
            for controller in subsystem.get('Controllers', []):
                model_number = controller.get("ModelNumber")
                if model and model_number != model:
                    continue
                address = controller.get("Address")
                if len(controller.get("Namespaces")) > 0:
                    size = controller.get("Namespaces")[0].get("PhysicalSize")
                    if not size_range or (size > size_from and (size_to == 0 or size < size_to)):
                        pci_lst.append(address)
    return pci_lst


def query_nvme_ssd_by_namespace_names(nvme_names: Iterable[str]) -> list[str]:
    """
    Match NVMe devices by namespace names (e.g. nvme0n1, nvme1n1) using nvme list -v JSON output.
    Returns a de-duplicated list of PCI addresses (e.g. 0000:00:03.0).
    """
    nvme_names = list(nvme_names or [])
    if not nvme_names:
        print("No NVMe device names specified.")
        return []

    wanted = set(nvme_names)

    json_string = get_nvme_list_verbose()  # should return the JSON string shown in your example
    data = json.loads(json_string)

    out: list[str] = []
    seen = set()

    for dev in data.get("Devices", []):
        for subsys in dev.get("Subsystems", []):
            for ctrl in subsys.get("Controllers", []):
                addr = ctrl.get("Address")
                for ns in ctrl.get("Namespaces", []) or []:
                    ns_name = ns.get("NameSpace")  # <-- exact key in your JSON
                    if ns_name in wanted and addr and addr not in seen:
                        seen.add(addr)
                        out.append(addr)
                        break

    return out


def claim_devices_to_nvme(config_path=""):
    config_path = config_path or constants.NODES_CONFIG_FILE
    nvme_devices_list = []
    try:
        with open(config_path) as f:
            cfg = json.load(f)
        nvme_devices_list = [
            pci
            for node in cfg.get("nodes", [])
            for pci in node.get("ssd_pcis", [])
        ]
        for pci in nvme_devices_list:
            pci_utils.ensure_driver(pci, 'nvme')
    except Exception as e:
        print(f"An unexpected error occurred: {e}")
    return nvme_devices_list


def clean_devices(config_path, format, force, format_4k=False):
    nvme_devices_list = claim_devices_to_nvme(config_path)
    try:
        json_string = get_nvme_list_verbose()
        data = json.loads(json_string)
        controllers_list = []

        # The structure is Devices[0] -> Subsystems[] -> Controllers[]
        nvme_devices = ""
        for device_entry in data.get('Devices', []):
            for subsystem in device_entry.get('Subsystems', []):
                for controller in subsystem.get('Controllers', []):
                    # 3. Pull out the desired fields
                    if len(controller.get("Namespaces")) > 0 and controller.get("Address") in nvme_devices_list:
                        controllers_list.append({
                            "NVMe_Controller": controller.get("Controller"),
                            "PCI_Address": controller.get("Address"),
                            "NAMESPACE": controller.get("Namespaces")[0].get("NameSpace")
                        })
                        nvme_devices += f"/dev/{controller.get('Namespaces')[0].get('NameSpace')} "
        if format:
            logger.warning(f"Formating Nvme devices {nvme_devices}")
            if not force:
                answer = input("Type YES/Y to continue: ").strip().lower()
                if answer not in ("yes", "y"):
                    logger.warning("Aborted by user.")
                    exit(1)

            for mapping in controllers_list:
                if mapping['PCI_Address'] in nvme_devices_list:
                    nvme_device_path = f"/dev/{mapping['NAMESPACE']}"
                    clean_partitions(nvme_device_path)
                    if format_4k:
                        format_device_with_4k(mapping['PCI_Address'])

    except json.JSONDecodeError as e:
        logger.error(f"Error decoding JSON: {e}")

def create_rpc_socket_mount():
    try:

        logger.info("create RPC socket mount")
        mount_point = "/mnt/ramdisk"
        size = "1G"
        fstab_entry = f"tmpfs {mount_point} tmpfs size={size},mode=1777,noatime 0 0\n"

        # Create the mount point if it doesn't exist
        os.makedirs(mount_point, exist_ok=True)

        # Add to /etc/fstab if not already present
        with open("/etc/fstab", "r+") as fstab:
            lines = fstab.readlines()
            if not any(mount_point in line for line in lines):
                fstab.write(fstab_entry)
                print(f"Added fstab entry for {mount_point}")
            else:
                print(f"fstab entry for {mount_point} already exists")

        # Mount the RAM disk immediately
        subprocess.run(["mount", mount_point], check=True)

        # Verify
        subprocess.run(["df", "-h", mount_point])
    except Exception as e:
        logger.error(e)


def get_kms_cont(dev_ip):
    node_docker = docker.DockerClient(base_url=f"tcp://{dev_ip}", version="auto")
    for container in node_docker.containers.list():
        if container.name.startswith("kms_kms_server"): # type: ignore[union-attr]
            return container


def configure_kms_on_docker(cluster, dev_ip):
    container = get_kms_cont(f"{dev_ip}:2375")
    if container:
        environment = [
            "VAULT_ADDR=http://127.0.0.1:8200",
            "VAULT_SKIP_VERIFY=true"]
        res = container.exec_run(
            cmd="vault operator init -key-shares=1 -key-threshold=1 -format=json",
            environment=environment
        )
        out = res.output.decode("utf-8")
        logger.debug(out)
        try:
            config_data = json.loads(out)
            with open('/etc/simplyblock/kms/data/init.json', 'w') as outfile:
                outfile.write(json.dumps(config_data, indent=2))
        except Exception as e:
            logger.error(e)
            return

        with open("/etc/simplyblock/kms/data/init.json", "r") as f:
            init_file = json.loads(f.read())
            logger.debug("vault operator unseal")
            res = container.exec_run(
                cmd=f"vault operator unseal {init_file['unseal_keys_b64'][0]}",
                environment=environment)
            out = res.output.decode("utf-8")
            logger.debug(res.exit_code)
            logger.debug(out)
            if res.exit_code == 0:
                cluster.kms_unseal_key = init_file['unseal_keys_b64'][0]
            logger.debug("vault login")
            res = container.exec_run(
                cmd=f"vault login {init_file['root_token']}",
                environment=environment)
            out = res.output.decode("utf-8")
            logger.debug(out)
            if res.exit_code == 0:
                cluster.kms_root_token = init_file['root_token']
            logger.debug("vault enable v1 kv")
            res = container.exec_run(
                cmd=f"vault secrets enable -path={cluster.uuid} -version=1 kv",
                environment=environment)
            out = res.output.decode("utf-8")
            logger.debug(out)
            logger.debug("vault enable v1 transit")
            res = container.exec_run(
                cmd="vault secrets enable transit",
                environment=environment)
            out = res.output.decode("utf-8")
            logger.debug(out)


def run_cmd_on_kms_pod(pod_name, namespace, command):
    load_kube_config_with_fallback()
    v1 = client.CoreV1Api()
    try:
        resp = stream(v1.connect_get_namespaced_pod_exec,
                      name=pod_name,
                      namespace=namespace,
                      command=command,
                      stderr=True, stdin=False,
                      stdout=True, tty=False)
        return resp
    except Exception as e:
        logger.error(f"Error executing command on KMS pod: {e}")
        return None

def configure_kms_on_k8s(cluster):
    load_kube_config_with_fallback()
    v1 = client.CoreV1Api()

    try:
        pod_name_prefix = "simplyblock-kms"
        pod_name = None
        pods = v1.list_namespaced_pod(namespace=constants.K8S_NAMESPACE, label_selector=f"app={pod_name_prefix}").items
        for pod in pods:
            if pod.metadata.name.startswith(pod_name_prefix):
                pod_name = pod.metadata.name
                break

        if not pod_name:
            logger.error("No KMS pod found")
            return

        exec_command = ['/bin/sh', '-c', 'vault operator init -key-shares=1 -key-threshold=1 -format=json']
        resp = run_cmd_on_kms_pod(pod_name, constants.K8S_NAMESPACE, exec_command)
        logger.debug(resp)

        init_file = json.loads(resp.replace("\'", "\""))
        kms_unseal_key = init_file['unseal_keys_b64'][0]
        kms_root_token = init_file['root_token']

        exec_command = ['/bin/sh', '-c', f'vault operator unseal {kms_unseal_key}']
        resp = run_cmd_on_kms_pod(pod_name, constants.K8S_NAMESPACE, exec_command)
        logger.debug(resp)
        if resp:
            cluster.kms_unseal_key = kms_unseal_key

        exec_command = ['/bin/sh', '-c', f'vault login {kms_root_token}']
        resp = run_cmd_on_kms_pod(pod_name, constants.K8S_NAMESPACE, exec_command)
        logger.debug(resp)
        if resp:
            cluster.kms_root_token = kms_root_token

        exec_command = ['/bin/sh', '-c', f'vault secrets enable -path={cluster.uuid} -version=1 kv']
        resp = run_cmd_on_kms_pod(pod_name, constants.K8S_NAMESPACE, exec_command)
        logger.debug(resp)
        exec_command = ['/bin/sh', '-c', 'vault secrets enable transit']
        resp = run_cmd_on_kms_pod(pod_name, constants.K8S_NAMESPACE, exec_command)
        logger.debug(resp)

        with open('/var/simplyblock/kms/data/init.json', 'w') as outfile:
            outfile.write(resp)


    except Exception as e:
        logger.error(f"Error configuring KMS on Kubernetes: {e}")


def calculate_hp_only(max_lvol, number_of_devices, sockets_to_use, nodes_per_socket, vcpu_count=0):
    """The 2 MiB huge pages the host needs for the storage nodes it would be
    configured with: hugepages_2mi_pages per storage node, the same figure
    apply_config reserves."""
    hp_pages = 0
    cores_by_numa = get_numa_cores()
    node_cores = generate_core_allocation(cores_by_numa, sockets_to_use, nodes_per_socket, vcpu_count)
    node_index = 0
    number_of_alcemls = number_of_devices//(nodes_per_socket * len(sockets_to_use))
    if number_of_alcemls < 2:
        number_of_alcemls = 2
    for nid in sockets_to_use:
        for idx, core_group in enumerate(node_cores.get(nid, [])):
            distribution = calculate_core_allocations(core_group["isolated"], number_of_alcemls + 1)
            number_of_distribs = 2
            number_of_distribs_cores = len(distribution[5])

            number_of_poller_cores = len(distribution[2])
            if 12 >= number_of_distribs_cores > 2:
                number_of_distribs = number_of_distribs_cores
            elif number_of_poller_cores > 12:
                number_of_distribs = 12
            small_pool_count, large_pool_count = calculate_pool_count(number_of_alcemls +1, 2 * number_of_distribs,
                                                                      len(core_group["isolated"]),
                                                                      number_of_poller_cores or len(
                                                                          core_group["isolated"]),
                                                                      max_lvol)
            hp_pages += hugepages_2mi_pages(calculate_minimum_hp_memory(
                small_pool_count, large_pool_count, max_lvol, 0, len(core_group["isolated"])))

            node_index += 1
    return hp_pages

def recalculate_cores_distribution(cores, number_of_alcemls):
    distribution = calculate_core_allocations(cores, number_of_alcemls)
    core_to_index = {core: idx for idx, core in enumerate(cores)}
    return {
        "app_thread_core": get_core_indexes(core_to_index, distribution[0]),
        "jm_cpu_core": get_core_indexes(core_to_index, distribution[1]),
        "poller_cpu_cores": get_core_indexes(core_to_index, distribution[2]),
        "alceml_cpu_cores": get_core_indexes(core_to_index, distribution[3]),
        "alceml_worker_cpu_cores": get_core_indexes(core_to_index, distribution[4]),
        "distrib_cpu_cores": get_core_indexes(core_to_index, distribution[5]),
        "jc_singleton_core": get_core_indexes(core_to_index, distribution[6]),
        "lvol_poller_core": get_core_indexes(core_to_index, distribution[7]),
        "compression_core": get_core_indexes(core_to_index, distribution[8])}


def _take_sibling_aware(cores_remaining, count, siblings):
    """Pull up to `count` cores out of the `cores_remaining` set, preferring
    to grab a real hyperthread sibling alongside whenever at least 2 more
    are still needed -- mirrors calculate_core_allocations' own reserve_n,
    but driven by real sysfs sibling data instead of pair_hyperthreads()'
    os.cpu_count()-wide guess, since here the pool is already scoped to one
    node's own fresh core list."""
    chosen: list[int] = []
    for core in sorted(cores_remaining):
        if len(chosen) >= count:
            break
        if core not in cores_remaining:
            continue  # already claimed as someone else's sibling this pass
        if count - len(chosen) >= 2:
            sibling = next((s for s in siblings.get(core, [core]) if s != core), None)
            if sibling is not None and sibling in cores_remaining:
                cores_remaining.discard(core)
                cores_remaining.discard(sibling)
                chosen += [core, sibling]
                continue
        cores_remaining.discard(core)
        chosen.append(core)
    return chosen[:count]


def reassign_l_cores_for_restart(cores, distrib_indices, poller_indices, alceml_indices):
    """Rebuild the l-core index -> physical-core mapping at restart, when the
    OS/k8s CPU manager may have handed back a different (same-count) cpuset
    than the node was added with.

    Every role's INDEX SET -- hence its core count, and any sharing between
    roles that already point at the same index -- was decided once, at add
    time, and must not change here (see _restart_storage_node_impl); this
    only chooses which of the fresh physical cores fills which index.
    Unlike a plain numeric sort, it tries to keep each sibling-sensitive
    role's own cores mutual hyperthread pairs -- using the real sysfs
    topology (parse_thread_siblings), not calculate_core_allocations'
    machine-wide pair_hyperthreads() guess -- so distrib/poller/alceml, in
    that priority order, get first claim on intact sibling pairs from
    whatever the fresh cpuset actually contains. Falls back to unpaired
    singles when pairs run out rather than failing: a restart must not
    block on an imperfect cpuset.

    Returns the physical-core list to pass to generate_l_cores(), ordered by
    index (result[i] is the physical core for l-core index i).
    """
    n = len(cores)
    remaining = set(cores)
    siblings = parse_thread_siblings()
    placement: list[int | None] = [None] * n

    for role, indices in (("distrib", distrib_indices), ("poller", poller_indices),
                         ("alceml", alceml_indices)):
        if not indices:
            continue
        picked = _take_sibling_aware(remaining, len(indices), siblings)
        if len(picked) < len(indices):
            logger.warning(
                "restart core placement: only found %d/%d core(s) for %s "
                "in the fresh cpuset; the rest will be unpaired",
                len(picked), len(indices), role)
        for idx, core in zip(sorted(indices), picked):
            placement[idx] = core

    leftover_indices = [i for i in range(n) if placement[i] is None]
    for idx, core in zip(leftover_indices, sorted(remaining)):
        placement[idx] = core

    return placement


def resolve_address(host_port: str) -> str:
    """Resolves an host:port string to its IP address

    Resilient to IPv4, IPv6, hostnames, and an optional port suffix.
    """

    default_port = 1234
    # Check for bracketed IPv6: [::1] or [::1]:8080
    if host_port.startswith("["):
        bracket_end = host_port.index("]")
        host = host_port[1:bracket_end]
        rest = host_port[bracket_end + 1:]
        port = int(rest[1:]) if rest.startswith(":") else default_port
    # Plain IPv4 or hostname: 1.2.3.4, 1.2.3.4:8080, example.com, example.com:8080
    elif ":" in host_port:
        host, port_str = host_port.rsplit(":", 1)
        port = int(port_str)
    else:
        host = host_port
        port = default_port

    results = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    ip = results[0][4][0]
    if not isinstance(ip, str):
        raise ValueError(f"Invalid return value {ip}")
    return ip


class _SecretAwareEncoder(json.JSONEncoder):
    def __init__(self, *args, unwrap_secrets: bool = False, **kwargs):
        self.unwrap_secrets = unwrap_secrets
        super().__init__(*args, **kwargs)

    def default(self, obj):
        if isinstance(obj, SecretStr):
            return obj.get_secret_value() if self.unwrap_secrets else str(obj)
        return super().default(obj)


def dump_json(data, unwrap_secrets: bool = False, **kwargs):
    return json.dumps(data, cls=_SecretAwareEncoder, unwrap_secrets=unwrap_secrets, **kwargs)


def query_yes_no(question, default="yes")-> bool:
    """Ask a yes/no question via raw_input() and return their answer.

    "question" is a string that is presented to the user.
    "default" is the presumed answer if the user just hits <Enter>.
            It must be "yes" (the default), "no" or None (meaning
            an answer is required of the user).

    The "answer" return value is True for "yes" or False for "no".
    """
    valid = {"yes": True, "y": True, "ye": True, "no": False, "n": False}
    if default is None:
        prompt = " [y/n] "
    elif default == "yes":
        prompt = " [Y/n] "
    elif default == "no":
        prompt = " [y/N] "
    else:
        raise ValueError("invalid default answer: '%s'" % default)

    while True:
        sys.stdout.write(question + prompt)
        choice = str(input()).lower()
        if default is not None and choice == "":
            return valid[default]
        elif choice in valid:
            return valid[choice]
        else:
            sys.stdout.write("Please respond with 'yes' or 'no' " "(or 'y' or 'n').\n")
