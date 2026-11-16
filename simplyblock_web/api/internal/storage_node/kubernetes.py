import hashlib
import json
import logging
import os
import threading
import time
import traceback
from typing import Annotated

import urllib3
import yaml
from flask_openapi3 import APIBlueprint
from jinja2 import Environment, PackageLoader
from kubernetes.client import ApiException, V1DeleteOptions
from kubernetes.utils import parse_quantity
from pydantic import BaseModel, Field
from tenacity import (
    RetryError,
    Retrying,
    before_sleep_log,
    retry_if_exception_type,
    retry_if_result,
    stop_after_attempt,
    wait_fixed,
)

from simplyblock_core import constants
from simplyblock_core import utils as core_utils
from simplyblock_core.settings import Settings
from simplyblock_core.storage_network import NetworkAttachment
from simplyblock_core.utils import lblk_identity
from simplyblock_core.utils import shell as shell_utils
from simplyblock_web import node_utils, node_utils_k8s, utils
from simplyblock_web.api.internal.storage_node import network_attachments, pod_service
from simplyblock_web.node_utils_k8s import namespace_id_file

from .._node_info import get_static_node_info
from . import docker as snode_ops

logger = logging.getLogger(__name__)
logger.setLevel(constants.LOG_LEVEL)
api = APIBlueprint("snode", __name__, url_prefix="/snode")

# The newest spdk_process_start for each SPDK pod of this host, by (cluster, rpc
# port). A start request can run for a long time before it creates its pod: it
# waits for the host to converge on its MachineConfigPool, which is a reboot.
# Its caller gives up long before that and asks again, so two requests for one
# pod wait side by side and both reach the create. The earlier one has nobody
# left to answer and carries credentials its caller has thrown away, so it must
# not create the pod, and must not replace the one the later request created.
#
# Process-local on purpose. Only this host's agent starts this host's SPDK
# pods, and it is one process: a second process means the agent was restarted,
# which ended every request the first one was serving.
_start_requests_lock = threading.Lock()
_start_requests: dict[tuple[str, int], int] = {}


def _claim_spdk_start(cluster_id, rpc_port) -> int:
    """Register a start request as the newest for its pod and return its ticket."""
    key = (str(cluster_id), int(rpc_port))
    with _start_requests_lock:
        ticket = _start_requests.get(key, 0) + 1
        _start_requests[key] = ticket
        return ticket


def _spdk_start_superseded(cluster_id, rpc_port, ticket) -> bool:
    """Whether a later start request for the same pod has arrived since."""
    with _start_requests_lock:
        return _start_requests.get((str(cluster_id), int(rpc_port))) != ticket

cluster_id_file = "/etc/foundationdb/sbcli_cluster_id"

TOP_DIR = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))

# The label the OpenShift master pool selects on. MCO keeps a node carrying it
# in the master pool even when a custom pool selects it too ("defaulting to
# master"), so the storage pool's settings reach such a node only through the
# master pool. The CPU-topology job reads the same label.
MASTER_POOL_LABEL = "node-role.kubernetes.io/master"


def _mco_pool_name(node_labels, cluster_id):
    """The MachineConfigPool whose render this node runs once its CPU-topology
    settings have landed."""
    if MASTER_POOL_LABEL in (node_labels or {}):
        return "master"
    return core_utils.storage_mco_names(cluster_id).pool


def _pool_kubelet_config_name(pool_name, cluster_id):
    """The KubeletConfig the CPU-topology job gives this pool its settings with.

    The masters get one of their own that selects the master pool from the
    start: MCO evaluates a KubeletConfig when it is created or its spec
    changes, never when a pool's labels change.
    """
    names = core_utils.storage_mco_names(cluster_id)
    return names.master_kubelet_config if pool_name == "master" else names.kubelet_config


def _cfg_hash(name):
    return name.rsplit("-", 1)[-1] if name else None


def _kubelet_configs_owned_by(machine_configs, kubelet_config_name):
    """Names of the MachineConfigs MCO generated from this KubeletConfig.

    MCO names a generated kubelet config after its pool and a suffix only, so a
    rerun's KubeletConfig can take the very name a previous cluster's carried;
    the owner reference is what tells them apart.
    """
    return {
        mc["metadata"]["name"]
        for mc in machine_configs
        if any(ref.get("kind") == "KubeletConfig" and ref.get("name") == kubelet_config_name
               for ref in mc["metadata"].get("ownerReferences") or [])
    }


def _pool_kubelet_configs(co, pool_name, mcp, kubelet_config_name):
    """The generated kubelet configs in the pool's target render that this
    KubeletConfig owns.

    The candidates are named in the render's sources, 99-<pool>-generated-kubelet
    with an optional suffix, so only those are read: listing every
    MachineConfig, rendered payloads included, on each poll is far more than
    the gate needs. One deleted between the two reads is skipped.
    """
    configuration = (mcp.get("spec", {}) or {}).get("configuration", {}) or {}
    prefix = f"99-{pool_name}-generated-kubelet"
    machine_configs = []
    for source in configuration.get("source", []) or []:
        name = source.get("name", "")
        if not name.startswith(prefix):
            continue
        try:
            machine_configs.append(co.get_cluster_custom_object(
                group="machineconfiguration.openshift.io", version="v1", plural="machineconfigs", name=name))
        except ApiException as e:
            if e.status != 404:
                raise
    return _kubelet_configs_owned_by(machine_configs, kubelet_config_name)


def _converged_on_pool(pool_name, mcp, node_annotations, unschedulable, kubelet_configs):
    """Whether the node runs its pool's render with the CPU-topology settings,
    and MCO is done with it.

    A storage pool's node has converged when MCO has nothing left to do to it
    and what it runs is a render of its pool. MCO has nothing left when the
    node is uncordoned, its state is Done, and its desired render is the one it
    runs: a node MCO has just picked for an update still says Done for a moment
    with the new render already desired, and SPDK started then is drained
    seconds later.

    A render of its pool is any render named after the pool, or one with the
    hash of the pool's spec or status render. The pool object names only two
    renders, and neither is the test of an individual node. Its status keeps
    naming the render the rollout started from until the last node has
    updated, so a node that has already updated matches the spec, a node
    waiting for its turn matches the status, and a node updated to a render
    the spec has since moved on from matches neither while still running a
    render of this pool. A gate on the status alone held the SPDK pod of every
    updated node until the whole pool had finished, while the rollout itself
    waited for those nodes' storage to come back (OpenShift 4.20 to 4.22,
    2026-11-30: the first worker of six never restarted).

    The hash, not the full name, is what is compared with the pool's two
    renders, so a node under a previous cluster's pool with byte-identical
    config passes without a pool migration or reboot. A host that has only
    just been joined runs its previous pool's render, which is neither, and
    waits.

    What this does not establish is that the render carries the kubelet's CPU
    settings: the pool lists the sources of its spec and status renders only,
    and a storage pool's first render can pre-date its KubeletConfig. The job
    waits for the spec render to carry the settings before it joins a host, but
    only for five minutes, and then joins it anyway; and a host that was away
    while its pool moved on is Done on a render of the pool nobody can vouch
    for. So the gate that calls this also asks the node's kubelet what it runs
    with (_kubelet_pins_cpus), which is the question itself and not a name.

    The master pool is shared with the control plane and rolls one master at a
    time. Its status names the old render until every master has rebooted, and
    a master that has not rebooted yet matches it, so the target is the spec's
    render, and that render must carry one of `kubelet_configs`, the generated
    configs of the job's KubeletConfig. A master gate without them is an
    error, not a render that has not arrived yet: that would wait out the
    whole gate.
    """
    if pool_name == "master" and kubelet_configs is None:
        raise ValueError("the master pool's gate needs the generated kubelet configs to look for")
    if unschedulable:
        return False
    annotations = node_annotations or {}
    if annotations.get("machineconfiguration.openshift.io/state") != "Done":
        return False
    spec_render = (mcp.get("spec", {}) or {}).get("configuration", {}) or {}
    status_render = (mcp.get("status", {}) or {}).get("configuration", {}) or {}
    current_name = annotations.get("machineconfiguration.openshift.io/currentConfig") or ""
    current = _cfg_hash(current_name)
    if not current:
        return False
    # In either pool: a node MCO has picked says Done for a moment with the
    # next render already desired. A node that reports no desired render at all
    # gives nothing to compare, and is judged on what it runs.
    desired = _cfg_hash(annotations.get("machineconfiguration.openshift.io/desiredConfig"))
    if desired and desired != current:
        return False
    if pool_name == "master":
        sources = {s.get("name", "") for s in spec_render.get("source", []) or []}
        if not sources & set(kubelet_configs):
            return False
        return current == _cfg_hash(spec_render.get("name"))
    if current_name.startswith(f"rendered-{pool_name}-"):
        return True
    return current in {_cfg_hash(name) for name in (status_render.get("name"), spec_render.get("name")) if name}


# What the KubeletConfig of oc_storage_cpu_topology.yaml.j2 gives a kubelet and
# SPDK's pinning needs. Not _KUBELET_TOPOLOGY: that is what the Talos patch
# sets, with topologyManagerScope "pod", and OpenShift's kubelet keeps the
# default scope. The reserved CPU set is left out on purpose: on the master
# pool it is whatever the KubeletConfig already there reserves, which the job
# checks where it can say so.
_OPENSHIFT_KUBELET_TOPOLOGY = {
    "cpuManagerPolicy": "static",
    "topologyManagerPolicy": "single-numa-node",
}


def _kubelet_pins_cpus(cfg):
    """Whether the kubelet configuration ``cfg`` (see _read_kubelet_config)
    runs with the CPU-topology settings an OpenShift node gets from its pool."""
    return all(str(cfg.get(k, "")) == v for k, v in _OPENSHIFT_KUBELET_TOPOLOGY.items())


def _wait_converged_on_pool(co, core_v1, node_name, cluster_id, wait=None, attempts=240):
    """Wait for the node to run its pool's render with the CPU-topology
    settings; False when it does not within the attempts, ~40 minutes at the
    default 10 s, since reboots queue under the pool's maxUnavailable.

    Running a render of the pool is read from MCO's annotations
    (_converged_on_pool), and the settings from the kubelet itself: a render of
    the pool can pre-date the pool's KubeletConfig. A kubelet that cannot be
    asked (no ``nodes/proxy get``, or an answer that is not its configuration)
    does not hold the node: the annotations are then all there is.

    A pool that does not exist leaves nothing to gate on, which should not
    happen once the job ensures membership; the wait then degrades to the node
    being uncordoned rather than hang.
    """
    mcp_name = _mco_pool_name(core_v1.read_node(node_name).metadata.labels, cluster_id)
    kubelet_config_name = _pool_kubelet_config_name(mcp_name, cluster_id)

    def converged():
        try:
            mcp = co.get_cluster_custom_object(
                group="machineconfiguration.openshift.io", version="v1",
                plural="machineconfigpools", name=mcp_name)
        except ApiException as e:
            if e.status != 404:
                raise
            logger.warning(f"MCP '{mcp_name}' not found; cannot gate on "
                           f"topology rollout — proceeding once uncordoned")
            return not core_v1.read_node(node_name).spec.unschedulable
        kubelet_configs = (_pool_kubelet_configs(co, mcp_name, mcp, kubelet_config_name)
                           if mcp_name == "master" else None)
        node_obj = core_v1.read_node(node_name)
        ann = node_obj.metadata.annotations or {}
        cur = ann.get("machineconfiguration.openshift.io/currentConfig")
        if _converged_on_pool(mcp_name, mcp, ann, node_obj.spec.unschedulable, kubelet_configs):
            kubelet = _read_kubelet_config(core_v1, node_name)
            if kubelet is not None and not _kubelet_pins_cpus(kubelet):
                running = {k: kubelet.get(k) for k in _OPENSHIFT_KUBELET_TOPOLOGY}
                logger.info(f"Node '{node_name}' runs a render of MCP '{mcp_name}' (cur={cur}) whose kubelet "
                            f"does not have the CPU-topology settings yet (kubelet={running}, "
                            f"want={_OPENSHIFT_KUBELET_TOPOLOGY}) — waiting for the render that carries them")
                return False
            logger.info(f"Node '{node_name}' carries MCP '{mcp_name}' config "
                        f"(hash {_cfg_hash(cur)}), reboot done — starting SPDK")
            return True
        target = {side: ((mcp.get(side, {}) or {}).get("configuration", {}) or {}).get("name")
                  for side in ("spec", "status")}
        logger.info(f"Waiting for '{node_name}' to converge on MCP '{mcp_name}' "
                    f"(cur={cur} target={target} "
                    f"state={ann.get('machineconfiguration.openshift.io/state')} "
                    f"cordoned={node_obj.spec.unschedulable})")
        return False

    # Only a False result is retried: an API error other than the pool's 404
    # propagates, as it did from the hand-written loop this replaces.
    retrying = Retrying(stop=stop_after_attempt(attempts), wait=wait or wait_fixed(10),
                        retry=retry_if_result(lambda done: not done))
    try:
        return retrying(converged)
    except RetryError:
        return False


def set_namespace(namespace):
    if not os.path.exists(namespace_id_file):
        try:
            os.makedirs(os.path.dirname(namespace_id_file), exist_ok=True)
        except Exception:
            return False
    with open(namespace_id_file, "w+") as f:
        f.write(namespace)
    return True


@api.get('/scan_devices', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'object',
        'required': ['nvme_devices', 'nvme_pcie_list', 'spdk_devices', 'spdk_pcie_list'],
        'properties': {
            'nvme_devices': {'type': 'array', 'items': {'type': 'string'}},
            'nvme_pcie_list': {'type': 'array', 'items': {'type': 'string'}},
            'spdk_devices': {'type': 'array', 'items': {'type': 'string'}},
            'spdk_pcie_list': {'type': 'array', 'items': {'type': 'string'}},
        },
    })}}},
})
def scan_devices():
    out = {
        "nvme_devices": node_utils.get_nvme_devices(),
        "nvme_pcie_list": node_utils.get_nvme_pcie_list(),
        "spdk_devices": node_utils.get_spdk_devices(),
        "spdk_pcie_list": node_utils.get_spdk_pcie_list(),
    }
    return utils.get_response(out)


def get_cluster_id():
    out, _, _ = shell_utils.run_command(f"cat {cluster_id_file}")
    return out


def set_cluster_id(cluster_id):
    out, _, _ = shell_utils.run_command(f"echo {cluster_id} > {cluster_id_file}")
    return out


def delete_cluster_id():
    out, _, _ = shell_utils.run_command(f"rm -f {cluster_id_file}")
    return out


def get_nodes_config():
    file_path = constants.NODES_CONFIG_FILE
    try:
        # Open and read the JSON file
        with open(file_path, "r") as file:
            nodes_config = json.load(file)

        # Open and read the read_only JSON file
        with open(f"{file_path}_read_only", "r") as file:
            read_only_nodes_config = json.load(file)
        if nodes_config != read_only_nodes_config:
            logger.error("The nodes config has been changed, "
                         "Please run sbcli sn configure-upgrade before adding the storage node")
            return {}
        for i in range(len(nodes_config.get("nodes"))):
            if not core_utils.validate_node_config(nodes_config.get("nodes")[i]):
                return {}
        return nodes_config

    except FileNotFoundError:
        logger.error(f"The file '{file_path}' does not exist.")
        return {}
    except json.JSONDecodeError as e:
        logger.error(f"Error decoding JSON: {e}")
        return {}


def reported_hostname(command_hostname: str) -> str:
    """The name the control plane knows this worker by.

    With the agent in the pod network, `hostname -s` answers the pod's name. The
    DaemonSet hands the worker's name over as HOSTNAME and the worker's address as
    HOST_IP, and the latter is what says the agent is off the host network."""
    if os.environ.get("HOST_IP") and os.environ.get("HOSTNAME"):
        return os.environ["HOSTNAME"].split(".")[0]
    return command_hostname


@api.get('/info', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'object',
        'additionalProperties': True,
    })}}},
})
def get_info():
    node_info = get_static_node_info()
    return utils.get_response({
        "cluster_id": get_cluster_id(),

        "hostname": reported_hostname(node_info["hostname"]),
        "system_id": node_info["system_id"],

        "cpu_count": node_info["cpu_info"]['count'],
        "cpu_hz": node_info["cpu_info"]['hz_advertised'][0] if 'hz_advertised' in node_info["cpu_info"] else 1,
        # Per-NUMA-node core ids, keyed by socket id as a string (JSON has no
        # int keys). Read-only topology -- add_node uses it to resize a
        # node's isolated-core set to the cluster's spdk_vcpu_count; nothing
        # here is persisted.
        "cpu_topology": {str(k): v for k, v in core_utils.get_numa_cores().items()},

        "memory": node_utils.get_memory(),
        "hugepages": node_utils.get_huge_memory(),
        "memory_details": node_utils.get_memory_details(),

        "nvme_devices": node_utils.get_nvme_devices(),
        "nvme_pcie_list": node_utils.get_nvme_pcie_list(),

        "spdk_devices": node_utils.get_spdk_devices(),
        "spdk_pcie_list": node_utils.get_spdk_pcie_list(),

        "network_interface": core_utils.get_nics_data(),
        # Set by the DaemonSet: the agent's own interfaces may not be the host's.
        "host_ip": os.environ.get("HOST_IP", ""),

        "cloud_instance": node_info["cloud_info"],
        # SAN initiators (IQN, FC WWPNs, NVMe host NQN, SDC GUID): how a storage
        # array knows this host (simplyblock_core.array.san).
        "san_initiators": node_utils.get_san_initiators(),
        "nodes_config": get_nodes_config(),
    })


class _BlockDevicesQuery(BaseModel):
    # "partuuid": a partition whose PARTUUID lsblk does not print is reported
    # under its PARTUUID-based serial, with the id it used to have as
    # legacy_serial. A control plane that predates this sends nothing and gets
    # such a partition under that former id, the only one it knows it by.
    partition_serials: str = "legacy"


@api.get('/blockdevices', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'array',
        'items': {'type': 'object', 'additionalProperties': True},
    })}}},
})
def get_blockdevices(query: _BlockDevicesQuery):
    """Whole-disk inventory for the lblk cluster mode (eligibility fields,
    serial/WWN identity, by-id path, NUMA)."""
    devices = node_utils.get_block_devices_info()
    if query.partition_serials != "partuuid":
        devices = lblk_identity.with_legacy_partition_serials(devices)
    return utils.get_response(devices)


class _WipeBlockDeviceParams(BaseModel):
    device_name: str


@api.post('/wipe_block_device', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'boolean'
    })}}},
})
def wipe_block_device(body: _WipeBlockDeviceParams):
    """--force-format for lblk add-node: wipe partition/FS signatures from a
    whole disk. Refuses busy devices (mounts/holders/root disk)."""
    ok, reason = node_utils.wipe_block_device_signatures(body.device_name)
    if not ok:
        return utils.get_response(None, reason)
    return utils.get_response(True)


class _LunInfoParams(BaseModel):
    wwn: str


@api.post('/lun_info', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'array',
        'items': {'type': 'object', 'additionalProperties': True},
    })}}},
})
def lun_info(body: _LunInfoParams):
    """Multi-attach array LUN mode: the local disks carrying LUN ``wwn``, with
    whether block 0 holds the alceml signature. Read-only."""
    return utils.get_response(node_utils.find_lun_devices(body.wwn))


class _RescanBlockDeviceParams(BaseModel):
    device_path: str


@api.post('/rescan_block_device', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'object',
        'required': ['device', 'size', 'rescanned'],
        'properties': {
            'device': {'type': 'string'},
            'size': {'type': 'integer'},
            'rescanned': {'type': 'array', 'items': {'type': 'string'}},
        },
    })}}},
})
def rescan_block_device(body: _RescanBlockDeviceParams):
    """Re-read the size of a whole-disk block device (a grown LUN) and
    return the size in bytes the kernel reports afterwards."""
    try:
        return utils.get_response(node_utils.rescan_block_device(body.device_path))
    except (ValueError, OSError) as e:
        return utils.get_response(None, str(e))


@api.post('/scan_new_luns', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'object',
        'properties': {'scanned': {'type': 'array', 'items': {'type': 'string'}}},
    })}}},
})
def scan_new_luns():
    """Look for LUNs / namespaces a storage array newly presented to this
    host (SCSI host scan, NVMe namespace rescan). Existing devices are not
    touched."""
    try:
        return utils.get_response(node_utils.scan_for_new_luns())
    except OSError as e:
        return utils.get_response(None, str(e))


class _DeviceSmartQuery(BaseModel):
    device_path: str


@api.get('/device_smart', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'object',
        'required': ['supported', 'source', 'device_path', 'data', 'reason'],
        'properties': {
            'supported': {'type': 'boolean'},
            'source': {'type': 'string', 'enum': ['nvme-cli', 'smartctl', '']},
            'device_path': {'type': 'string'},
            'data': {'type': 'object', 'nullable': True, 'additionalProperties': True},
            'reason': {'type': 'string'},
        },
    })}}},
})
def device_smart(query: _DeviceSmartQuery):
    """Raw health log of a kernel block device (lblk / AIO devices), read
    with nvme-cli or smartctl; `supported: false` when it has none."""
    try:
        return utils.get_response(node_utils.read_device_smart(query.device_path))
    except ValueError as e:
        return utils.get_response(None, str(e))


@api.post('/join_swarm', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'boolean'
    })}}},
})
def join_swarm():
    return utils.get_response(True)


@api.get('/leave_swarm', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'boolean'
    })}}},
})
def leave_swarm():
    return utils.get_response(True)


class _GPTPartitionsParams(BaseModel):
    nbd_device: str = Field('/dev/nbd0')
    jm_percent: int = Field(3, ge=0, le=100)
    num_partitions: int = Field(0, ge=0)


@api.post('/make_gpt_partitions', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'boolean'
    })}}},
})
def make_gpt_partitions_for_nbd(body: _GPTPartitionsParams):
    cmd_list = [
        f"parted -fs {body.nbd_device} mklabel gpt",
        f"parted -f {body.nbd_device} mkpart journal \"0%\" \"{body.jm_percent}%\""
    ]
    sg_cmd_list = [
        f"sgdisk -t 1:6527994e-2c5a-4eec-9613-8f5944074e8b {body.nbd_device}",
    ]
    perc_per_partition = int((100 - body.jm_percent) / body.num_partitions)
    for i in range(body.num_partitions):
        st = body.jm_percent + (i * perc_per_partition)
        en = st + perc_per_partition
        cmd_list.append(f"parted -f {body.nbd_device} mkpart part{(i+1)} \"{st}%\" \"{en}%\"")
        sg_cmd_list.append(f"sgdisk -t {(i+2)}:6527994e-2c5a-4eec-9613-8f5944074e8b {body.nbd_device}")

    for cmd in cmd_list+sg_cmd_list:
        logger.debug(cmd)
        out, err, ret_code = shell_utils.run_command(cmd)
        logger.debug(out)
        logger.debug(ret_code)
        if ret_code != 0:
            logger.error(err)
            return utils.get_response(False, f"Error running cmd: {cmd}, returncode: {ret_code}, output: {out}, err: {err}")
        time.sleep(1)

    return utils.get_response(True)


api.post('/delete_dev_gpt_partitions')(snode_ops.delete_gpt_partitions_for_dev)


# How long a stale Job of a previous spdk_process_start attempt may take to
# disappear after its deletion was requested.
_STALE_JOB_GONE_TIMEOUT_S = 120

# How long a preparation Job stays after it finished. A Job that succeeds is
# deleted by the start that waited for it. One that fails is left for its pod
# log, and was left for good where no start followed it: a week is long enough
# to read why it failed.
_FINISHED_JOB_TTL_S = 7 * 24 * 3600

# The name prefixes of the Jobs spdk_process_start runs on a node. The Talos
# ones are in _TALOS_STEPS.
_PREPARATION_JOB_PREFIXES = (
    "snode-spdk-job-",
    "snode-spdk-ubuntu-extra-",
    "snode-spdk-core-isolate-",
    "snode-spdk-enable-cpu-topology-",
)


def _create_preparation_job(batch_v1, namespace: str, job_yaml: dict):
    """Create a node-preparation Job that Kubernetes removes some time after it
    finished, unless its template states a time of its own."""
    job_yaml['spec'].setdefault('ttlSecondsAfterFinished', _FINISHED_JOB_TTL_S)
    return batch_v1.create_namespaced_job(namespace=namespace, body=job_yaml)


def _delete_jobs_under_other_names(batch_v1, namespace: str, node_name: str, names_in_use):
    """Delete the preparation Jobs of this node that this start will not find
    by name.

    A start replaces the Job it finds under the name it is about to use
    (_create_job_replacing_stale). A Job under any other name was never found:
    one named before the names were per node, and the one of the other CPU
    preparation after that setting changed. Finished, it stayed for good;
    still running, it went on beside the new one on the same node.

    A Job is this node's when its pods are pinned to it, which is how every
    preparation Job is placed. The names from before were shared by the nodes
    of a zone, so the name alone does not say whose a Job is.
    """
    prefixes = _PREPARATION_JOB_PREFIXES + tuple(prefix for prefix, _ in _TALOS_STEPS.values())
    for job in batch_v1.list_namespaced_job(namespace=namespace).items:
        name = job.metadata.name
        selector = job.spec.template.spec.node_selector or {}
        if name in names_in_use or not name.startswith(prefixes) \
                or selector.get("kubernetes.io/hostname") != node_name:
            continue
        try:
            batch_v1.delete_namespaced_job(
                name=name, namespace=namespace,
                body=V1DeleteOptions(propagation_policy='Foreground', grace_period_seconds=0))
        except ApiException as e:
            # Gone since the listing: another start, or its time to live.
            if e.status != 404:
                raise
            continue
        logger.info(f"Deleted job '{name}' left on '{node_name}' under a name no longer used")


def _create_job_replacing_stale(batch_v1, namespace: str, job_yaml: dict):
    """Create a node-preparation Job, replacing one of the same name that a
    previous attempt left behind.

    A Job of a failed attempt is not deleted on the failure path, and the
    node-add task retries spdk_process_start: without this, every retry fails
    at create with 409 AlreadyExists and the node is never added. A Foreground
    delete is asynchronous, so the Job is waited for until it is gone before
    the new one is created.
    """
    name = job_yaml['metadata']['name']
    try:
        batch_v1.delete_namespaced_job(
            name=name,
            namespace=namespace,
            body=V1DeleteOptions(propagation_policy='Foreground', grace_period_seconds=0)
        )
        logger.info(f"Deleted stale job '{name}' left from a previous attempt")
    except ApiException as e:
        if e.status != 404:
            raise
    else:
        deadline = time.monotonic() + _STALE_JOB_GONE_TIMEOUT_S
        while True:
            try:
                batch_v1.read_namespaced_job(name=name, namespace=namespace)
            except ApiException as e:
                if e.status == 404:
                    break
                raise
            if time.monotonic() > deadline:
                raise RuntimeError(f"stale job '{name}' was not gone {_STALE_JOB_GONE_TIMEOUT_S}s after its deletion")
            time.sleep(1)
    return _create_preparation_job(batch_v1, namespace, job_yaml)


def _env_flag(name):
    """A boolean the operator sets on the node agent's DaemonSet as the string
    'true'/'false' (OPENSHIFT_CLUSTER, TALOS_CLUSTER, ...). Unset is False."""
    return os.environ.get(name, "").strip().lower() == "true"


def _talos_host(node_name):
    """Whether this worker runs Talos Linux.

    Read off the Node object, where the kubelet publishes the host's
    os-release (``status.nodeInfo.osImage``, e.g. ``Talos (v1.12.7)``): the
    fact is the host's own, so nothing has to be told and nothing can be
    told wrongly. The discovery run derives ``environment: Talos`` from the
    same source. ``TALOS_CLUSTER=true|false`` overrides it -- for a Talos
    derivative whose osImage says something else, or to force the managed
    path -- and is otherwise not needed. Unreadable Node object: not Talos,
    with a warning, which is the managed path this code always took.
    """
    override = os.environ.get("TALOS_CLUSTER", "").strip().lower()
    if override in ("true", "false"):
        return override == "true"
    try:
        node = core_utils.get_k8s_core_client().read_node(node_name)
        os_image = (node.status.node_info.os_image or "")
    except Exception as e:
        logger.warning("Cannot read Node '%s' to detect the host OS (%s); assuming it is not Talos", node_name, e)
        return False
    return os_image.strip().lower().startswith("talos")


_TALOS_MACHINE_CONFIG_MODES = ("managed", "preprovisioned")


def _talos_machine_config_managed():
    """Whether this node may patch a Talos worker's machine config through
    the Talos API.

    ``TALOS_MACHINE_CONFIG`` is ``managed`` or ``preprovisioned``; the
    operator sets it from the StorageCluster's
    ``storageNodes.talosMachineConfig``. ``preprovisioned`` is the default,
    and what an unknown value falls back to with a warning, because the mode
    that touches nothing is the safe one: the huge-page pool and the
    kubelet's CPU topology are then the operator's to put in the machine
    config, and the node only checks them and fails the add with the patch
    to apply. ``managed`` is the talosctl Jobs, which need the os:admin
    credentials Secret in the namespace.
    """
    mode = (os.environ.get("TALOS_MACHINE_CONFIG") or constants.TALOS_MACHINE_CONFIG).strip().lower()
    if mode not in _TALOS_MACHINE_CONFIG_MODES:
        logger.warning("TALOS_MACHINE_CONFIG=%r is not one of %s; treating the machine config as pre-provisioned",
                       mode, "/".join(_TALOS_MACHINE_CONFIG_MODES))
        return False
    return mode == "managed"


_TALOS_MANAGED_HINT = ("or set storageNodes.talosMachineConfig: Managed on the StorageCluster to let the node "
                       "apply it through the Talos API")


def _machine_config_patch_text(patch):
    """A machine-config patch as the YAML an operator applies with
    ``talosctl -n <node ip> patch mc -p @patch.yaml``, for a refusal that
    names what to apply."""
    return yaml.safe_dump(patch, sort_keys=False, default_flow_style=False).strip()


# The kubelet keys the CPU-topology Job writes on a vanilla host
# (storage_cpu_topology.yaml.j2); on Talos they go into the machine config.
_KUBELET_TOPOLOGY = {
    "cpuManagerPolicy": "static",
    "topologyManagerPolicy": "single-numa-node",
    "topologyManagerScope": "pod",
}


def _talos_kubelet_patch(reserved_system_cpus):
    """The strategic-merge machine-config patch that gives the kubelet the
    CPU topology settings. machine.kubelet.extraConfig is merged into the
    kubelet configuration Talos renders; the change is applied without a
    reboot and Talos restarts the kubelet itself."""
    cfg = dict(_KUBELET_TOPOLOGY, reservedSystemCPUs=str(reserved_system_cpus))
    return {"machine": {"kubelet": {"extraConfig": cfg}}}


def _read_kubelet_config(k8s_core_v1, node_name):
    """The kubelet's live configuration on ``node_name`` -- the
    'kubeletconfig' object of ``/api/v1/nodes/<node>/proxy/configz`` -- or
    None when it cannot be read (the storage-node role needs ``nodes/proxy
    get``)."""
    try:
        # Not preloaded: the client's 'str' deserialization of this call is
        # str(bytes), i.e. "b'{...}'", which is not JSON. Read the body.
        resp = k8s_core_v1.connect_get_node_proxy_with_path(node_name, "configz", _preload_content=False)
        raw = resp.data if hasattr(resp, "data") else resp
    except ApiException as e:
        logger.warning("Cannot read the kubelet configuration of '%s' (HTTP %s)", node_name, e.status)
        return None
    try:
        if isinstance(raw, bytes):
            raw = raw.decode()
        cfg = (json.loads(raw) if isinstance(raw, str) else raw).get("kubeletconfig", {})
    except (ValueError, AttributeError):
        logger.warning("Unexpected kubelet configz payload from '%s'", node_name)
        return None
    return cfg if isinstance(cfg, dict) else None


def _kubelet_topology_configured(cfg, reserved_system_cpus):
    """Whether the kubelet configuration ``cfg`` (see _read_kubelet_config)
    already carries the CPU topology settings with this reserved set. This
    is what makes the step idempotent: Talos restarts the kubelet on every
    machine-config change, and a restart per SPDK restart would be a
    regression, so the patch is only sent when the kubelet does not have
    the settings yet -- or has them with another reserved set, which the
    operator may change on the StorageCluster."""
    want = dict(_KUBELET_TOPOLOGY, reservedSystemCPUs=str(reserved_system_cpus))
    return all(str(cfg.get(k, "")) == v for k, v in want.items())


def _strict_cpu_reservation(cfg, node_name):
    """The message to refuse the node with when its kubelet runs the static
    policy with the strict-cpu-reservation option, else None. The kubelet
    runs normal pods on the reserved CPUs too, which is what the reserved
    set is sized against; that option keeps them off, so the host's other
    pods would be squeezed onto the CPUs SPDK is about to take
    exclusively."""
    options = cfg.get("cpuManagerPolicyOptions") or {}
    if str(options.get("strict-cpu-reservation", "")).strip().lower() == "true":
        return (f"the kubelet on '{node_name}' runs with cpuManagerPolicyOptions strict-cpu-reservation, "
                f"which keeps every other pod off the reserved CPUs; with the SPDK cores the only "
                f"non-reserved CPUs nothing else could run there -- turn the option off")
    return None


def _wait_for_node_ready(k8s_core_v1, node_name):
    """Block until the Node reports Ready again (the kubelet restarted), or
    return the message to fail with."""
    deadline = time.monotonic() + _TALOS_HUGEPAGE_WAIT_S
    while True:
        node = k8s_core_v1.read_node(node_name)
        ready = next((c.status for c in (node.status.conditions or []) if c.type == "Ready"), None)
        if ready == "True":
            return None
        if time.monotonic() >= deadline:
            return f"node '{node_name}' did not report Ready after its kubelet restart"
        time.sleep(_TALOS_HUGEPAGE_POLL_S)


def _configure_talos_kubelet_topology(node_name, namespace, values, reserved_system_cpus):
    """Give the kubelet on a Talos worker the CPU topology settings the
    vanilla CPU-topology Job writes, through the Talos API, and return None
    -- or the message to fail the add with. Skipped when the kubelet
    already runs with them (a plain node restart touches nothing) and,
    with a warning, when its configuration cannot be read at all: without
    that check every restart would restart the kubelet."""
    k8s_core_v1 = core_utils.get_k8s_core_client()
    cfg = _read_kubelet_config(k8s_core_v1, node_name)
    if cfg is None:
        logger.warning("Not configuring the kubelet CPU topology on Talos node '%s': its configuration cannot be "
                       "verified (grant the storage-node role nodes/proxy get)", node_name)
        return None
    refusal = _strict_cpu_reservation(cfg, node_name)
    if refusal:
        return refusal
    if _kubelet_topology_configured(cfg, reserved_system_cpus):
        logger.info("Kubelet on '%s' already runs with the CPU topology settings; nothing to apply", node_name)
        return None
    if not _talos_machine_config_managed():
        return (f"the kubelet on Talos node '{node_name}' does not run with the CPU topology settings "
                f"(cpuManagerPolicy static, reservedSystemCPUs {reserved_system_cpus}) and the machine config is "
                f"pre-provisioned (TALOS_MACHINE_CONFIG=preprovisioned). Save the YAML below as patch.yaml and apply it "
                f"to the worker with 'talosctl -n <node ip> patch mc -p @patch.yaml' -- Talos restarts the kubelet itself; a kubelet "
                f"that ran under another policy first needs /var/lib/kubelet/cpu_manager_state removed, see "
                f"docs/talos.md -- {_TALOS_MANAGED_HINT}:\n"
                f"{_machine_config_patch_text(_talos_kubelet_patch(reserved_system_cpus))}")
    api_access_name = os.environ.get("TALOS_API_SECRET") or constants.TALOS_API_SECRET
    missing = _talos_api_access_missing(k8s_core_v1, namespace, api_access_name)
    if missing:
        return missing
    job_values = dict(values,
                      TALOSCTL_IMAGE=os.environ.get("TALOSCTL_IMAGE") or constants.TALOSCTL_IMAGE,
                      TALOS_API_SECRET=api_access_name,
                      TALOS_PATCH=json.dumps(_talos_kubelet_patch(reserved_system_cpus), separators=(',', ':')))
    # The kubelet refuses to start over a CPU-manager checkpoint written
    # under another policy ("configured policy differs from state checkpoint
    # policy") or one whose assignments overlap the new reserved set; the
    # vanilla Job removes the file before restarting the kubelet, and Talos
    # has no shell to do that from, so a hostPath Job removes it here. Safe
    # while SPDK is down (spdk_process_start removed its pod above): the
    # kubelet rebuilds the state from the pods it finds at start.
    logger.info("Removing the kubelet's CPU-manager checkpoint on Talos node '%s' before the config patch", node_name)
    err = _run_talos_job("kubelet-state", node_name, namespace, job_values)
    if err:
        return err
    logger.info("Configuring the kubelet CPU topology on Talos node '%s' through the Talos API "
                "(cpuManagerPolicy=static, reservedSystemCPUs=%s)", node_name, reserved_system_cpus)
    err = _run_talos_job("kubelet-config", node_name, namespace, job_values)
    if err:
        return err
    time.sleep(_TALOS_HUGEPAGE_POLL_S)  # Talos restarts the kubelet a moment after accepting the patch
    err = _wait_for_node_ready(k8s_core_v1, node_name)
    if err:
        return err
    cfg = _read_kubelet_config(k8s_core_v1, node_name)
    if cfg is not None and not _kubelet_topology_configured(cfg, reserved_system_cpus):
        return (f"the kubelet on '{node_name}' came back without the CPU topology settings after the "
                f"machine config patch")
    return None


def _hugepage_shortfall(host_hugetlb_bytes, required_mib):
    """The message to fail the add with when the host carries fewer huge
    pages than the SPDK pod is about to request, or None when it carries
    enough.

    Used where the node may not write the pages itself (a Talos host with a
    pre-provisioned machine config) to decide whether the add can go ahead.
    Without it the pod would sit Pending on 'Insufficient hugepages-2Mi'
    with nothing naming the number. The managed flow sizes per NUMA node
    instead (_talos_managed_pool). ``host_hugetlb_bytes`` is Hugetlb from /proc/meminfo:
    the pool across every page size and NUMA node, so this is a lower bound
    -- it can only pass a pod that at least fits the host as a whole.
    """
    available_mib = int(host_hugetlb_bytes) // (1024 * 1024)
    if available_mib >= required_mib:
        return None
    pages_2mi = -(-required_mib // 2)  # ceil
    return (f"host provides {available_mib} MiB of huge pages but the SPDK pod requests "
            f"{required_mib} MiB (hugepages-2Mi), i.e. at least {pages_2mi} 2 MiB pages")


def _hugepages_per_numa(nodes):
    """2 MiB pages to reserve on each NUMA node for this host's node configs
    (core_utils.hugepages_per_numa), the sizing the init Job's apply_config
    writes, so a Talos host (reserved through the Talos API) and any other
    (written to sysfs) end up with the same pool. Each storage node gets
    exactly the pages its SPDK pod requests (_spdk_hugepages_mib)."""
    return core_utils.hugepages_per_numa(nodes)


def _spdk_hugepages_mib(spdk_mem):
    """The SPDK pod's hugepages-2Mi request in MiB: the storage node's pages
    (core_utils.hugepages_2mi_pages) times 2 MiB, which is what the host
    reserves for it. The kubelet caps the container's huge pages at this
    request, so any page reserved beyond it would go unused."""
    return core_utils.hugepages_2mi_pages(spdk_mem) * 2


_STORAGE_POD_LABEL = ("role", "simplyblock-storage-node")


def _pod_hugepages_bytes(pod):
    """The hugepages-2Mi a pod requests, in bytes, the way the scheduler counts
    it. Native sidecars (init containers with restartPolicy Always) run from
    their start to the pod's end, so they add to the app containers and to
    every init container after them; any other init container claims only
    while it runs, before the app containers start."""
    def requested(container):
        resources = container.resources
        if resources is None:
            return 0
        # Kubernetes requires a huge-page request to equal its limit, and
        # defaults the request to the limit when only the limit is given.
        quantity = (resources.requests or {}).get('hugepages-2Mi') or (resources.limits or {}).get('hugepages-2Mi')
        return parse_quantity(quantity) if quantity else 0

    spec = pod.spec
    sidecars = 0
    init_peak = 0
    for container in spec.init_containers or []:
        if container.restart_policy == "Always":
            sidecars += requested(container)
            init_peak = max(init_peak, sidecars)
        else:
            init_peak = max(init_peak, sidecars + requested(container))
    return max(sum(requested(c) for c in spec.containers or []) + sidecars, init_peak)


def _hugepages_claimed_by_other_pods(node_name):
    """The 2 MiB pages the pods on ``node_name`` request, simplyblock's own
    storage pods left out, or None when Kubernetes cannot say.

    The kubelet sets every container's hugetlb limit to its request, so no pod
    uses more than this: whatever else the host's pool holds is unused, and
    simplyblock may count on it. The storage pods are left out because their
    pages are the ones apply_config is sizing. A pod that has finished holds
    nothing."""
    if not node_name:
        return None
    key, value = _STORAGE_POD_LABEL
    try:
        pods = core_utils.get_k8s_core_client().list_pod_for_all_namespaces(
            field_selector=f"spec.nodeName={node_name}").items
        claimed = sum(_pod_hugepages_bytes(pod) for pod in pods
                      if (pod.status is None or pod.status.phase not in ("Succeeded", "Failed"))
                      and (pod.metadata.labels or {}).get(key) != value)
    except Exception as e:
        logger.warning("Cannot count the huge pages the pods on '%s' request (%s): the huge pages the host "
                       "carries are kept as its own", node_name, e)
        return None
    pages = int(-(-claimed // (2 * 1024 * 1024)))  # ceil
    logger.info("Pods on '%s' other than simplyblock's request %d huge pages", node_name, pages)
    return pages


def _talos_sysfs_patch(pages_per_numa):
    """The strategic-merge machine-config patch that reserves the pages.

    machine.sysfs keys are dotted paths under /sys (Talos swaps dots for
    slashes), so this is the same per-NUMA nr_hugepages file sysfs mode
    writes, only applied by Talos. A merge patch adds to the sysfs map
    rather than replacing it, so whatever else the operator keeps there
    (cpufreq governors, ...) survives -- and it is the format Talos accepts
    on a multi-document machine config, where a JSON 6902 patch is refused
    ("JSON6902 patches are not supported for multi-document machine
    configuration", Talos v1.12.7). machine.sysfs is deprecated on
    recent Talos in favour of a SysfsConfig document but still honoured,
    and it is what every supported Talos minor understands."""
    return {"machine": {"sysfs": {
        f"devices.system.node.node{numa}.hugepages.hugepages-2048kB.nr_hugepages": str(pages)
        for numa, pages in sorted(pages_per_numa.items())
    }}}


_K8S_QUANTITY_MIB = {'Ki': 1 / 1024, 'Mi': 1, 'Gi': 1024, 'Ti': 1024 * 1024}


def _quantity_to_mib(quantity):
    """A Kubernetes resource quantity ('13Gi', '12800Mi', '0', bytes) in MiB."""
    q = str(quantity or '0').strip()
    for suffix, factor in _K8S_QUANTITY_MIB.items():
        if q.endswith(suffix):
            return int(float(q[:-len(suffix)]) * factor)
    return int(float(q)) // (1024 * 1024)


def _job_name(prefix, node_name):
    """The name of a node's own Job: the prefix and the node name, within the
    63 characters of the job-name label the Job controller puts on its pods.

    A name that does not fit keeps the start of the node name and ends in a
    digest of all of it. A cut alone loses whichever end it drops, and node
    names differ at either: generated ones at the end, fully qualified ones at
    the start, where the end is the zone and the domain that every node of a
    zone shares. Nodes that share a Job name share the Job, and each start
    deletes the Job it finds under its name as a stale one."""
    name = prefix + node_name
    if len(name) <= 63:
        return name
    digest = hashlib.sha256(node_name.encode()).hexdigest()[:8]
    kept = node_name[:63 - len(prefix) - len(digest) - 1].rstrip("-.")
    return f"{prefix}{kept}-{digest}"


_TALOS_JOB_TIMEOUT_S = 300
_TALOS_HUGEPAGE_WAIT_S = 240
_TALOS_HUGEPAGE_POLL_S = 5

# Where the managed Talos flow keeps the user's huge-page baseline per NUMA
# node (see _talos_managed_pool). The agent's /etc/simplyblock is the host's
# /var/simplyblock, on the partition Talos keeps across reboots, and it has to
# be: the machine config re-applies the whole pool after a reboot, so a
# baseline kept on a tmpfs (where the sysfs writer keeps its own, rightly --
# a reboot zeroes its pool) would count simplyblock's pages as the user's on
# every boot and the pool would grow by one allocation per reboot.
_TALOS_HUGEPAGES_STATE_DIR = os.path.dirname(constants.NODES_CONFIG_FILE)


def _talos_nr_hugepages(numa):
    """The 2 MiB pages NUMA node ``numa`` of the host carries right now, read
    from the host's sysfs (the agent mounts it at /sys). Raises OSError when
    the file cannot be read, which on a NUMA node the node config names is a
    host the add must not guess about."""
    path = f"/sys/devices/system/node/node{numa}/hugepages/hugepages-2048kB/nr_hugepages"
    with open(path) as f:
        return int(f.read().strip())


def _talos_managed_pool(pages_per_numa):
    """Per NUMA node of ``pages_per_numa`` (simplyblock's own sizing, see
    _hugepages_per_numa): the pages the host carries now, the user's share of
    them, and the total the machine config has to hold -- the user's share
    plus simplyblock's pages -- as ``{numa: (current, user, target)}``.

    The user's share is what the sysfs writer on other hosts calls the
    baseline (core_utils.user_hugepages_baseline): what the host carried the
    first time simplyblock saw it, plus any later manual increase. Without
    it the patch would set the pool to simplyblock's number and a host
    shared with another huge-page consumer would lose that consumer's pages
    -- or, when that consumer's pages already covered the SPDK pod, be left
    with a pool two workloads then fight over."""
    pool = {}
    for numa, sb_pages in sorted(pages_per_numa.items()):
        current = _talos_nr_hugepages(numa)
        user = core_utils.user_hugepages_baseline(numa, current, _TALOS_HUGEPAGES_STATE_DIR)
        pool[numa] = (current, user, user + sb_pages)
    return pool


def _talos_pool_shortfall(pool):
    """The NUMA nodes of a _talos_managed_pool whose host count is below
    the target, as 'NUMA node N carries X 2 MiB pages, short of Y' phrases,
    or an empty list when every node holds its target."""
    return [f"NUMA node {numa} carries {current} 2 MiB pages, short of {target}"
            for numa, (current, _, target) in sorted(pool.items()) if current < target]


def _save_talos_pool(pool):
    """Record, per NUMA node, the total the host holds once the managed flow
    is done with it, which the next run measures the user's changes against
    (core_utils.save_sb_hugepages_allocation). The pool is never shrunk --
    a node config sized down leaves its surplus in place rather than
    reclaiming pages another consumer may have started using -- so the
    recorded total is the larger of the target and what the host carries,
    or the surplus would read as the user's pages on the next run and be
    added to on top."""
    for numa, (current, _, target) in pool.items():
        if not core_utils.save_sb_hugepages_allocation(numa, max(current, target), _TALOS_HUGEPAGES_STATE_DIR):
            logger.error("NUMA node %s: the huge-page total could not be recorded; the next run will "
                         "read simplyblock's pages as the user's", numa)


def _wait_for_talos_pool(pool):
    """Block until every NUMA node of ``pool`` carries its target, or return
    the message to fail with. Talos writes the kernel parameter
    asynchronously after the machine config patch is accepted, so the pool
    appears some seconds after the patch Job completes."""
    deadline = time.monotonic() + _TALOS_HUGEPAGE_WAIT_S
    while True:
        short = _talos_pool_shortfall(
            {numa: (_talos_nr_hugepages(numa), user, target) for numa, (_, user, target) in pool.items()})
        if not short:
            return None
        if time.monotonic() >= deadline:
            return f"after applying the machine config patch, {'; '.join(short)}"
        time.sleep(_TALOS_HUGEPAGE_POLL_S)


def _talos_api_access_missing(k8s_core_v1, namespace, name):
    """None when the Talos API access Secret is there (or cannot be
    checked), else the message to fail with. Checked up front because a
    missing Secret otherwise leaves the Job's pod in ContainerCreating for
    the whole Job timeout with a FailedMount event nobody reads.

    The message names the knob, not the configured value: the value is
    only the Secret's name, but it comes out of TALOS_API_SECRET, and a
    name-based scanner (CodeQL) reads anything logged from there as the
    secret itself."""
    try:
        k8s_core_v1.read_namespaced_secret(name, namespace)
    except ApiException as e:
        if e.status == 404:
            return (f"Talos API access Secret not found in namespace '{namespace}' (its name is the "
                    f"TALOS_API_SECRET setting, default 'talos-api-access-talos-secrets'): enable Talos API "
                    f"access from Kubernetes for this namespace with the os:admin role and create a "
                    f"talos.dev/v1alpha1 ServiceAccount of that name with roles [os:admin] (see docs/talos.md)")
        logger.warning("Cannot check for the Talos API access Secret (HTTP %s); letting the Job tell", e.status)
    return None


def _kubelet_hugepages_mib(k8s_core_v1, node_name):
    """What the kubelet on ``node_name`` advertises as hugepages-2Mi capacity,
    in MiB. The kubelet reads it at start, so it lags the host until the
    kubelet is restarted."""
    node = k8s_core_v1.read_node(node_name)
    return _quantity_to_mib((node.status.capacity or {}).get('hugepages-2Mi'))


def _wait_for_kubelet_hugepages(k8s_core_v1, node_name, required_mib):
    """Block until the kubelet's capacity covers the pod's request, or return
    the message to fail with."""
    deadline = time.monotonic() + _TALOS_HUGEPAGE_WAIT_S
    while True:
        kubelet_mib = _kubelet_hugepages_mib(k8s_core_v1, node_name)
        if kubelet_mib >= required_mib:
            return None
        if time.monotonic() >= deadline:
            return (f"the kubelet on '{node_name}' still reports {kubelet_mib} MiB of hugepages-2Mi "
                    f"capacity against the SPDK pod's {required_mib} MiB after its restart")
        time.sleep(_TALOS_HUGEPAGE_POLL_S)


def _job_pod_logs(k8s_core_v1, namespace, job_name):
    """The log of the Job's pod(s), for the agent log: the Job is deleted once
    it has run, and what talosctl said is the only record of what happened
    on the Talos side."""
    try:
        pods = k8s_core_v1.list_namespaced_pod(namespace, label_selector=f"job-name={job_name}")
        return " | ".join(
            k8s_core_v1.read_namespaced_pod_log(pod.metadata.name, namespace).strip().replace("\n", " / ")
            for pod in (pods.items or []))
    except ApiException as e:
        return f"<pod log unavailable: HTTP {e.status}>"


# The Jobs of the Talos flow: step -> (Job name prefix, template). All but the
# checkpoint removal are talosctl against the node's own apid.
_TALOS_STEPS = {
    "patch": ("snode-talos-hugepages-", "storage_talos_hugepages_job.yaml.j2"),
    "kubelet": ("snode-talos-kubelet-", "storage_talos_hugepages_job.yaml.j2"),
    "kubelet-config": ("snode-talos-kubelet-config-", "storage_talos_hugepages_job.yaml.j2"),
    "kubelet-state": ("snode-talos-kubelet-state-", "storage_kubelet_state_reset_job.yaml.j2"),
}


def _run_talos_job(step, node_name, namespace, job_values):
    """Run one step of the Talos flow (_TALOS_STEPS) as a Job on the node and
    wait for it; return None, or the message to fail the add with. The Job
    is deleted on success (its pod log is copied into the agent log first)
    and left in place on failure, where its pod log says why talosctl failed
    (role not allowed, apid unreachable, patch rejected)."""
    prefix, template_name = _TALOS_STEPS[step]
    values = dict(job_values, TALOS_STEP=step, TALOS_JOBNAME=_job_name(prefix, node_name))
    env = Environment(loader=PackageLoader('simplyblock_web', 'templates'), trim_blocks=True, lstrip_blocks=True)
    job_yaml = yaml.safe_load(env.get_template(template_name).render(values))
    batch_v1 = core_utils.get_k8s_batch_client()
    k8s_core_v1 = core_utils.get_k8s_core_client()
    job_resp = _create_job_replacing_stale(batch_v1, namespace, job_yaml)
    job_name = job_resp.metadata.name
    logger.info("Job created: '%s' in namespace '%s'", job_name, namespace)
    try:
        node_utils_k8s.wait_for_job_completion(job_name, namespace, timeout=_TALOS_JOB_TIMEOUT_S)
    except (RuntimeError, TimeoutError) as e:
        return (f"Talos {step} Job on '{node_name}' did not succeed: {e}; "
                f"see the pod log of Job '{job_name}'")
    logger.info("Job '%s' completed; talosctl said: %s", job_name, _job_pod_logs(k8s_core_v1, namespace, job_name))
    try:
        batch_v1.delete_namespaced_job(
            name=job_name, namespace=namespace,
            body=V1DeleteOptions(propagation_policy='Foreground', grace_period_seconds=0))
    except ApiException as e:
        if e.status != 404:
            raise
    return None


def _configured_pages_per_numa():
    """The per-NUMA page counts this host's node configs call for, or None
    with the message to fail the add with when there are none yet."""
    nodes = core_utils.load_config(constants.NODES_CONFIG_FILE).get("nodes") or []
    if not nodes:
        return None, "Please run sbcli sn configure before adding the storage node"
    return _hugepages_per_numa(nodes), None


def _preprovisioned_hugepage_refusal(required_mib, node_name, host_short):
    """The message that fails the add when the machine config is
    pre-provisioned and the pool is short: the node may not apply anything,
    so it names what to apply. A host pool that covers the pod while the
    kubelet advertises less is the kubelet having started before the pool
    existed (Talos writes machine.sysfs after boot, racing the kubelet),
    which one kubelet restart fixes."""
    if not host_short:
        return (f"Talos node '{node_name}': the host's huge-page pool covers the SPDK pod's {required_mib} MiB but "
                f"the kubelet advertises less, so it started before the pool existed. Restart it with "
                f"'talosctl -n <node ip> service kubelet restart' {_TALOS_MANAGED_HINT}")
    pages_per_numa, err = _configured_pages_per_numa()
    if err:
        return err
    shortfall = _hugepage_shortfall(node_utils.get_huge_memory(), required_mib)
    return (f"Talos node '{node_name}': {shortfall}, and the machine config is pre-provisioned "
            f"(TALOS_MACHINE_CONFIG=preprovisioned). Save the YAML below as patch.yaml and apply it to the worker with "
            f"'talosctl -n <node ip> patch mc -p @patch.yaml', then restart its kubelet with "
            f"'talosctl -n <node ip> service kubelet restart' so it advertises the pool, {_TALOS_MANAGED_HINT}:\n"
            f"{_machine_config_patch_text(_talos_sysfs_patch(pages_per_numa))}")


def _provision_talos_hugepages(required_mib, node_name, namespace, values):
    """Make a Talos worker's huge-page pool cover the SPDK pod about to be
    created, through the Talos API, and return None -- or the message to
    fail the add with.

    Talos has no host shell and no writable sysfs for us, so the init Job's
    nr_hugepages write is replaced by talosctl run as Jobs against the
    node's own apid, in two steps with a wait between them:

    1. If the host's pool is short: patch the per-NUMA counts into
       machine.sysfs (applied live, no reboot) and wait until the pool shows
       in /proc/meminfo -- Talos writes the kernel parameter asynchronously.
    2. If the kubelet's capacity is short: restart the kubelet and wait until
       it advertises the pool. The kubelet reads huge-page capacity at start,
       which is why the two steps are not one Job: a restart that races the
       write boots the kubelet seeing zero (worker-1, 2026-10-16), and the
       pod then never schedules.

    Each step is skipped when its half already holds, so a plain node
    restart with the pool in place touches nothing -- in particular, no
    kubelet restart. With the machine config pre-provisioned (the default,
    see _talos_machine_config_managed) nothing is ever applied: a short
    pool fails the add with the patch to apply.

    The two modes size the host differently. Pre-provisioned verifies the
    pool as a whole: it is the operator's, and it only has to cover the SPDK
    pod. Managed owns its part of the pool and adds it on top of the user's
    (_talos_managed_pool), per NUMA node: the host is short whenever a NUMA
    node carries less than the user's pages plus simplyblock's, so a pool
    another consumer reserved is never taken for the SPDK pod, and never
    overwritten by the patch either.
    """
    k8s_core_v1 = core_utils.get_k8s_core_client()
    kubelet_short = _kubelet_hugepages_mib(k8s_core_v1, node_name) < required_mib
    if not _talos_machine_config_managed():
        host_short = _hugepage_shortfall(node_utils.get_huge_memory(), required_mib) is not None
        if not host_short and not kubelet_short:
            logger.info("Huge-page pool on '%s' already covers the SPDK pod's %s MiB; nothing to apply",
                        node_name, required_mib)
            return None
        return _preprovisioned_hugepage_refusal(required_mib, node_name, host_short)

    pages_per_numa, err = _configured_pages_per_numa()
    if err:
        return err
    try:
        pool = _talos_managed_pool(pages_per_numa)
    except OSError as e:
        return f"Talos node '{node_name}': cannot read the host's huge-page pool: {e}"
    host_short = bool(_talos_pool_shortfall(pool))
    if not host_short and not kubelet_short:
        logger.info("Huge-page pool on '%s' already holds the user's pages plus simplyblock's per NUMA node "
                    "(%s) and the kubelet advertises it; nothing to apply",
                    node_name, {numa: f"{current} = {user} + {target - user}" for numa, (current, user, target) in pool.items()})
        _save_talos_pool(pool)
        return None

    api_access_name = os.environ.get("TALOS_API_SECRET") or constants.TALOS_API_SECRET
    missing = _talos_api_access_missing(k8s_core_v1, namespace, api_access_name)
    if missing:
        return missing
    job_values = dict(values,
                      TALOSCTL_IMAGE=os.environ.get("TALOSCTL_IMAGE") or constants.TALOSCTL_IMAGE,
                      TALOS_API_SECRET=api_access_name)

    if host_short:
        targets = {numa: target for numa, (_, _, target) in pool.items()}
        logger.info("Reserving huge pages on Talos node '%s' through the Talos API, per NUMA node: %s "
                    "(2 MiB pages, the user's own pages kept on top: %s)",
                    node_name, targets, {numa: user for numa, (_, user, _) in pool.items()})
        job_values["TALOS_PATCH"] = json.dumps(_talos_sysfs_patch(targets), separators=(',', ':'))
        err = _run_talos_job("patch", node_name, namespace, job_values)
        if err:
            return err
        err = _wait_for_talos_pool(pool)
        if err:
            return err
    _save_talos_pool(pool)

    # Either the pool was just grown, so the kubelet booted before it existed,
    # or the pool was there and only the kubelet's capacity was short: the
    # kubelet restarts in both cases.
    logger.info("Restarting the kubelet on Talos node '%s' so it advertises the huge-page pool", node_name)
    err = _run_talos_job("kubelet", node_name, namespace, job_values)
    if err:
        return err
    return _wait_for_kubelet_hugepages(k8s_core_v1, node_name, required_mib)


class SPDKParams(BaseModel):
    server_ip: str = Field(pattern=utils.IP_PATTERN)
    rpc_port: int = Field(ge=1, lt=65536)
    rpc_username: str
    rpc_password: str
    ssd_pcie: list[str] = Field([])
    l_cores: str
    namespace: str | None
    total_mem: int | str = Field('')
    spdk_mem: int = Field(core_utils.parse_size('64GiB'))
    system_mem: int = Field(core_utils.parse_size('4GiB'))
    fdb_connection: str = Field('')
    spdk_image: str = Field(constants.SIMPLY_BLOCK_SPDK_ULTRA_IMAGE)
    spdk_proxy_image: str | None = Field(constants.SIMPLY_BLOCK_DOCKER_IMAGE)
    cluster_ip: str = Field(pattern=utils.IP_PATTERN)
    cluster_mode: str
    socket: int | None = Field(None, ge=0)
    cluster_id: str
    mcp_max_unavailable: int | None = Field(None)
    # The Secret the SPDK proxy serves and connects with: the cluster's
    # recorded one, or the constant name from a control plane that sends none.
    spdk_proxy_tls_secret: core_utils.K8S_DNS_SUBDOMAIN = constants.K8S_SPDK_PROXY_TLS_SECRET
    # The networks the SPDK pod attaches to. With any, the pod leaves the host network.
    networks: Annotated[list[NetworkAttachment], Field(default_factory=list)]
    # The pod serves on the pod network itself, fronted by a Service, with no attachment.
    pod_network: bool = False
    # The ports the Service forwards at start: the node's known ports, which a restart
    # has and a first add lacks. The RPC port is always forwarded.
    published_ports: Annotated[list[Annotated[int, Field(ge=1, lt=65536)]], Field(default_factory=list)]


class ServicePublishParams(BaseModel):
    rpc_port: Annotated[int, Field(ge=1, lt=65536)]
    cluster_id: str
    ports: list[Annotated[int, Field(ge=1, lt=65536)]]


@api.post('/spdk_service_publish', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'string'
    })}}},
})
def spdk_service_publish(body: ServicePublishParams):
    """Set the ports a pod-network node's Service forwards; answers its cluster address."""
    try:
        address = pod_service.ensure(core_utils.get_k8s_core_client(), node_utils_k8s.get_namespace(),
                                     body.rpc_port, body.cluster_id, body.ports)
    except ApiException as e:
        return utils.get_response(False, f"Service for port {body.rpc_port} not published: {e.reason}")
    return utils.get_response(address)


@api.get('/spdk_service_delete', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'boolean'
    })}}},
})
def spdk_service_delete(query: utils.RPCPortParams):
    """Remove a pod-network node's Service. Only a node's removal does this: the
    address is lost with it, and a restarted pod keeps it only while it exists."""
    if not query.cluster_id:
        return utils.get_response(False, "param required: cluster_id")
    try:
        pod_service.delete(core_utils.get_k8s_core_client(), node_utils_k8s.get_namespace(),
                           query.rpc_port, query.cluster_id)
    except ApiException as e:
        return utils.get_response(False, f"Service for port {query.rpc_port} not deleted: {e.reason}")
    return utils.get_response(True)


@api.post('/spdk_process_start', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'boolean'
    })}}},
})
def spdk_process_start(body: SPDKParams):
    settings = Settings()
    ssd_pcie_params = " ".join(" -A " + addr for addr in body.ssd_pcie) if body.ssd_pcie else "none"
    ssd_pcie_list = " ".join(body.ssd_pcie)

    namespace = node_utils_k8s.get_namespace()
    if body.namespace is not None:
        namespace = body.namespace
        set_namespace(namespace)

    total_mem_mib = core_utils.convert_size(core_utils.parse_size(body.total_mem), 'MB') if body.total_mem else ""

    first_six_cluster_id = core_utils.first_six_chars(body.cluster_id)
    start_ticket = _claim_spdk_start(body.cluster_id, body.rpc_port)
    try:
        spdk_pod_exists = _is_pod_present(body.rpc_port, first_six_cluster_id)
    except SPDKPodLookupError as e:
        # Whether an SPDK pod of this node already runs is not known, and
        # starting a second one beside it is what the removal below prevents.
        return utils.get_response(False, f"SPDK not started: {e}")
    if spdk_pod_exists:
        logger.info("SPDK pod found, removing...")
        removed, err = _remove_spdk_pod(body.rpc_port, body.cluster_id)
        if not removed:
            # Starting anyway would fail at the create with a conflict on the
            # name, after the preparation jobs and a reboot.
            return utils.get_response(False, err)

    node_name = os.environ.get("HOSTNAME", "")
    node_prepration_job_name = _job_name("snode-spdk-job-", node_name)
    node_prepration_ubuntu_name = _job_name("snode-spdk-ubuntu-extra-", node_name)
    core_isolate = os.environ.get("CORE_ISOLATION", False)
    if isinstance(core_isolate, str):
       core_isolate = core_isolate.strip().lower() in ("true")

    ubuntu_host = os.environ.get("UBUNTU_HOST", False)
    if isinstance(ubuntu_host, str):
       ubuntu_host = ubuntu_host.strip().lower() in ("true")

    openshift = os.environ.get("OPENSHIFT_CLUSTER", False)
    if isinstance(openshift, str):
       openshift = openshift.strip().lower() in ("true")

    # Talos is detected from what the kubelet reports about its host (see
    # _talos_host), with TALOS_CLUSTER as an override. On Talos the host is
    # immutable and has no shell, so nothing here touches it directly -- no
    # nr_hugepages write, no nsenter kubelet restart, no grubby/KubeletConfig
    # Job. Huge pages are reserved and the kubelet's CPU topology configured
    # through the Talos API instead (talosctl Jobs patching the machine
    # config); see _provision_talos_hugepages and
    # _configure_talos_kubelet_topology.
    talos = _talos_host(node_name)

    cpu_topology_enabled = os.environ.get("CPU_TOPOLOGY_ENABLED", False)
    if isinstance(cpu_topology_enabled, str):
       cpu_topology_enabled = cpu_topology_enabled.strip().lower() in ("true")
    skip_kubelet_configuration = os.environ.get("SKIP_KUBELET_CONFIGURATION", False)
    if isinstance(skip_kubelet_configuration, str):
       skip_kubelet_configuration = skip_kubelet_configuration.strip().lower() in ("true")
    # The kubelet's reserved CPUs are the operator's choice (RESERVED_SYSTEM_CPUS,
    # from the StorageCluster), not derived from the SPDK core layout. Deriving
    # them as "everything but the SPDK cores" would put the SPDK pod on exactly
    # its planned cores, but the kubelet also sizes the node's allocatable CPU
    # as capacity minus that list, so the SPDK pod (its cores plus the proxy)
    # and every other pod's request would have to fit into the SPDK core count
    # -- worker-4 went from 22 to 4 allocatable and the pod sat Pending on
    # "Insufficient cpu" (lab, 2026-10-21). Which cores the pod gets is the
    # kubelet's pick from the non-reserved set; the restart path follows it.
    reserved_system_cpus = (os.environ.get("RESERVED_SYSTEM_CPUS") or "").strip() or "0,1"
    # Initial storage-MCP maxUnavailable when it's first created for CPU-topology
    # apply = the configured parallel-add count, so the first-time,
    # pre-activation reboots roll in one wave instead of a one-at-a-time queue.
    # Source order: the value the control plane read from the StorageCluster CR
    # (spec.storageNodes.maxParallelNodeAdds) and passed in; then the
    # MAX_PARALLEL_NODE_ADDS
    # env (if an operator injects it); then constants.NODE_ADD_MAX_PARALLEL.
    # cluster_activate later narrows the pool to the cluster's fault tolerance.
    mcp_max_unavailable = (
        body.mcp_max_unavailable
        or os.environ.get("MAX_PARALLEL_NODE_ADDS")
        or str(constants.NODE_ADD_MAX_PARALLEL)
    )
    openshift_mcp = os.environ.get("OPENSHIFT_MCP")

    node_prepration_core_name = _job_name(
        "snode-spdk-enable-cpu-topology-" if cpu_topology_enabled else "snode-spdk-core-isolate-", node_name)
    logger.debug(f"deploying k8s job to prepare worker: {node_name}")

    try:
        env = Environment(loader=PackageLoader('simplyblock_web', 'templates'), trim_blocks=True, lstrip_blocks=True)
        values = {
            'SPDK_IMAGE': body.spdk_image,
            "L_CORES": body.l_cores,
            "CORES": core_utils.get_total_cpu_cores(body.l_cores),
            'SPDK_MEM': core_utils.convert_size(body.spdk_mem, 'MiB'),
            'MEM_MEGA': _spdk_hugepages_mib(body.spdk_mem),
            # the SPDK container's hard memory limit (request = limit), never
            # below the base
            'MEM2_MEGA': (core_utils.convert_size(max(body.system_mem or 0, constants.SYS_MEMORY_BASE_BYTES),
                                                  'MiB', round_up=True) // 2) * 2,
            'SERVER_IP': network_attachments.server_ip(body.networks, body.pod_network) or body.server_ip,
            'RPC_PORT': body.rpc_port,
            'RPC_USERNAME': body.rpc_username,
            'RPC_PASSWORD': body.rpc_password,
            'HOSTNAME': node_name,
            'JOBNAME': node_prepration_job_name,
            'UBUNTU_JOBNAME': node_prepration_ubuntu_name,
            'CORE_JOBNAME': node_prepration_core_name,
            'NAMESPACE': namespace,
            'FDB_CONNECTION': body.fdb_connection,
            'SIMPLYBLOCK_DOCKER_IMAGE': body.spdk_proxy_image,
            'GRAYLOG_SERVER_IP': body.cluster_ip,
            'MODE': body.cluster_mode,
            'CLUSTER_ID': first_six_cluster_id,
            # The names of the objects the CPU-topology job writes, spelled once.
            'STORAGE_MCO': core_utils.storage_mco_names(body.cluster_id)._asdict(),
            'SSD_PCIE': ssd_pcie_params,
            'PCI_ALLOWED': ssd_pcie_list,
            'TOTAL_HP': total_mem_mib,
            'NSOCKET': body.socket,
            'CPU_TOPOLOGY_ENABLED': cpu_topology_enabled,
            'TALOS_CLUSTER': talos,
            'RESERVED_SYSTEM_CPUS': reserved_system_cpus,
            'MCP_MAX_UNAVAILABLE': mcp_max_unavailable,
            'OPENSHIFT_MCP': openshift_mcp,
            'TLS_SERVE': settings.tls_serve,
            'TLS_CONNECT': settings.tls_connect,
            'TLS_CLIENT_AUTH': settings.model_dump()["tls_client_auth"],
            'TLS_PROVIDER': settings.tls_provider,
            'SPDK_PROXY_TLS_SECRET': body.spdk_proxy_tls_secret,
            # The operator sets POD_IP when the agent is off the host network, whatever the
            # SPDK pod's network; the preparation job (host network) then calls it there.
            'AGENT_IP': os.environ.get("POD_IP", ""),
            'NETWORKS': network_attachments.annotation(body.networks),
            'POD_NETWORK': body.pod_network,
            'FULL_CLUSTER_ID': body.cluster_id,
            'DEVICE_RESOURCES': network_attachments.device_resources(body.networks),
        }

        _delete_jobs_under_other_names(
            core_utils.get_k8s_batch_client(), namespace, node_name,
            {node_prepration_job_name, node_prepration_ubuntu_name, node_prepration_core_name}
            | {_job_name(prefix, node_name) for prefix, _ in _TALOS_STEPS.values()})

        if talos:
            err = _provision_talos_hugepages(values['MEM_MEGA'], node_name, namespace, values)
            if err:
                logger.error(err)
                return utils.get_response(False, err)

        if ubuntu_host:
            ubuntu_template = env.get_template('ubuntu_kernel_extra.yaml.j2')
            ubuntu_yaml = yaml.safe_load(ubuntu_template.render(values))
            batch_v1 = core_utils.get_k8s_batch_client()
            ubuntu_resp = _create_job_replacing_stale(batch_v1, namespace, ubuntu_yaml)
            msg = f"Job created: '{ubuntu_resp.metadata.name}' in namespace '{namespace}"
            logger.info(msg)

            node_utils_k8s.wait_for_job_completion(ubuntu_resp.metadata.name, namespace)
            logger.info(f"Job '{ubuntu_resp.metadata.name}' completed successfully")

            batch_v1.delete_namespaced_job(
                name=ubuntu_resp.metadata.name,
                namespace=namespace,
                body=V1DeleteOptions(
                    propagation_policy='Foreground',
                    grace_period_seconds=0
                )
            )
            logger.info(f"Job deleted: '{ubuntu_resp.metadata.name}' in namespace '{namespace}")


        job_template = env.get_template('storage_init_job.yaml.j2')
        job_yaml = yaml.safe_load(job_template.render(values))
        batch_v1 = core_utils.get_k8s_batch_client()
        job_resp = _create_job_replacing_stale(batch_v1, namespace, job_yaml)
        msg = f"Job created: '{job_resp.metadata.name}' in namespace '{namespace}"
        logger.info(msg)

        node_utils_k8s.wait_for_job_completion(job_resp.metadata.name, namespace)
        logger.info(f"Job '{job_resp.metadata.name}' completed successfully")

        try:
            batch_v1.delete_namespaced_job(
                name=job_resp.metadata.name,
                namespace=namespace,
                body=V1DeleteOptions(
                    propagation_policy='Foreground',
                    grace_period_seconds=0
                )
            )
            logger.info(f"Job deleted: '{job_resp.metadata.name}' in namespace '{namespace}")
        except ApiException as e:
            if e.status != 404:
                raise
            logger.info(f"Job '{job_resp.metadata.name}' already gone, skipping delete")
        wants_host_config = (cpu_topology_enabled and not skip_kubelet_configuration) or (core_isolate and not cpu_topology_enabled)
        if wants_host_config and talos:
            # Both Jobs nsenter into the host (kubelet config, grubby), which
            # Talos has not. The kubelet half goes through the Talos API
            # instead; the kernel-argument half (core isolation) would need
            # machine.install.extraKernelArgs and an upgrade/reboot cycle,
            # which is not done here.
            if cpu_topology_enabled and not skip_kubelet_configuration:
                err = _configure_talos_kubelet_topology(node_name, namespace, values, reserved_system_cpus)
                if err:
                    logger.error(err)
                    return utils.get_response(False, err)
            if core_isolate and not cpu_topology_enabled:
                logger.warning("Talos node '%s': core isolation (isolcpus) is not applied; set the kernel "
                               "arguments in the machine config (machine.install.extraKernelArgs)", node_name)
        elif wants_host_config:
            if cpu_topology_enabled and not skip_kubelet_configuration:
                cfg = _read_kubelet_config(core_utils.get_k8s_core_client(), node_name)
                refusal = _strict_cpu_reservation(cfg, node_name) if cfg is not None else None
                if refusal:
                    logger.error(refusal)
                    return utils.get_response(False, refusal)
                if not openshift:
                    template_name = 'storage_cpu_topology.yaml.j2'
                else:
                    template_name = 'oc_storage_cpu_topology.yaml.j2'
            elif core_isolate:
                if not openshift:
                    template_name = 'storage_core_isolation.yaml.j2'
                else:
                    template_name = 'oc_storage_core_isolation.yaml.j2'
            batch_v1 = core_utils.get_k8s_batch_client()
            try:
                batch_v1.read_namespaced_job(
                    name=node_prepration_core_name,
                    namespace=namespace
                )
                logger.info(f"Existing Job '{node_prepration_core_name}' found — deleting it first...")

                batch_v1.delete_namespaced_job(
                    name=node_prepration_core_name,
                    namespace=namespace,
                    body=V1DeleteOptions(
                        propagation_policy='Foreground',
                        grace_period_seconds=0
                    )
                )

                node_utils_k8s.wait_for_job_deletion(node_prepration_core_name, namespace)

                logger.info(f"Old Job '{node_prepration_core_name}' fully deleted.")

            except ApiException as e:
                if e.status == 404:
                    logger.info(f"No pre-existing Job '{node_prepration_core_name}' found. Proceeding.")
                else:
                    raise
            core_template = env.get_template(template_name)
            core_yaml = yaml.safe_load(core_template.render(values))
            batch_v1 = core_utils.get_k8s_batch_client()
            core_resp = _create_preparation_job(batch_v1, namespace, core_yaml)
            msg = f"Job created: '{core_resp.metadata.name}' in namespace '{namespace}"
            logger.info(msg)
            # The OpenShift CPU-topology Job's first-time path waits up to 5 min
            # for the pool to render, sleeps 15 min for the MCO reboot, and after
            # the reboot waits up to 6 min for the NUMA plugin, plus stale-pool
            # retries and pod scheduling: ~35 min at 3 s per poll, above the
            # default 24 min, which would time out a Job about to succeed and
            # delete it.
            node_utils_k8s.wait_for_job_completion(core_resp.metadata.name, namespace, timeout=700)
            logger.info(f"Job '{core_resp.metadata.name}' completed successfully")
            batch_v1.delete_namespaced_job(
                name=core_resp.metadata.name,
                namespace=namespace,
                body=V1DeleteOptions(
                    propagation_policy='Foreground',
                    grace_period_seconds=0
                )
            )
            logger.info(f"Job deleted: '{core_resp.metadata.name}' in namespace '{namespace}")

        k8s_core_v1 = core_utils.get_k8s_core_client()
        if cpu_topology_enabled and not skip_kubelet_configuration and openshift:
            # Gate SPDK on the CPU-topology reboot ACTUALLY landing on this node.
            # The topology Job completing is not proof of that: MCO cordons/reboots
            # asynchronously (queued by the MCP maxUnavailable), so when the Job
            # returns the node often isn't even cordoned yet. Starting SPDK then
            # brings it up before cpuManagerPolicy=static is in effect (unpinned),
            # only to be killed by the reboot moments later.
            #
            # The pool gated on is the one MCO keeps the node in: a master stays
            # in the master pool, which the job gives the storage KubeletConfig.
            co = core_utils.get_k8s_custom_objects_client()
            if not _wait_converged_on_pool(co, k8s_core_v1, node_name, body.cluster_id):
                mcp_name = _mco_pool_name(k8s_core_v1.read_node(node_name).metadata.labels, body.cluster_id)
                return utils.get_response(
                    False, f"Node '{node_name}' did not converge on MCP '{mcp_name}' config in time")
        else:
            # Non-topology / non-OpenShift: keep the original uncordon wait.
            for attempt in range(56):
                node_obj = k8s_core_v1.read_node(node_name)
                if not node_obj.spec.unschedulable:
                    break
                if attempt == 55:
                    return utils.get_response(False, f"Node '{node_name}' remained cordoned after 6 minutes")
                logger.info(f"Node '{node_name}' is cordoned, waiting for uncordon... attempt {attempt + 1}/36")
                time.sleep(10)

        service_ip = ""
        if body.pod_network:
            # Before the pod: the Service's address is what the pod reports, and it
            # has to exist for the control plane to reach the proxy at all.
            service_ip = pod_service.ensure(k8s_core_v1, namespace, body.rpc_port, body.cluster_id,
                                            body.published_ports)

        env = Environment(loader=PackageLoader('simplyblock_web', 'templates'), trim_blocks=True, lstrip_blocks=True)
        template = env.get_template('storage_deploy_spdk.yaml.j2')
        docs = yaml.safe_load_all(template.render(values))
        # The preparation above can take as long as a reboot, so what was true
        # at the top is checked again here, where the pod is created.
        if _spdk_start_superseded(body.cluster_id, body.rpc_port, start_ticket):
            msg = (f"{constants.SPDK_START_SUPERSEDED}: a later request to start the SPDK pod on port "
                   f"{body.rpc_port} arrived while this one was preparing the host")
            logger.warning(msg)
            return utils.get_response(False, msg)
        if _is_pod_present(body.rpc_port, first_six_cluster_id):
            logger.info("SPDK pod appeared while the host was prepared, removing...")
            removed, err = _remove_spdk_pod(body.rpc_port, body.cluster_id)
            if not removed:
                return utils.get_response(False, err)
        for dep in docs:
            logger.debug(dep)
            pod_name = k8s_core_v1.create_namespaced_pod(body=dep, namespace=namespace).metadata.name
            msg = f"Pod created: '{pod_name}' in namespace '{namespace}'"
            logger.info(msg)
        if body.networks or body.pod_network:
            report = network_attachments.wait_for_report(
                lambda: k8s_core_v1.read_namespaced_pod(pod_name, namespace), body.networks)
            if service_ip:
                report["service_ip"] = service_ip
            return utils.get_response({"message": msg, **report})
    except Exception:
        return utils.get_response(False, f"Pod failed:\n{traceback.format_exc()}")

    return utils.get_response(msg)


@api.get('/spdk_process_kill', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'boolean'
    })}}},
})
def spdk_process_kill(query: utils.RPCPortParams):
    if not query.cluster_id:
        return utils.get_response(False, "param required: cluster_id")
    removed, err = _remove_spdk_pod(query.rpc_port, query.cluster_id)
    if not removed:
        return utils.get_response(False, err)
    return utils.get_response(True)


def _remove_spdk_pod(rpc_port, cluster_id) -> tuple[bool, str]:
    """Delete the SPDK pod on ``rpc_port`` and wait for it to be gone.

    Returns ``(True, "")`` once no pod of that name is left, and
    ``(False, reason)`` when the delete failed or the pod was still there when
    the wait ran out. A pod that is still terminating holds its name and the
    host's huge pages, so the caller must not go on as if it were gone."""
    k8s_core_v1 = core_utils.get_k8s_core_client()
    namespace = node_utils_k8s.get_namespace()

    first_six_cluster_id = core_utils.first_six_chars(cluster_id)
    pod_name = f"snode-spdk-pod-{rpc_port}-{first_six_cluster_id}"
    try:
        k8s_core_v1.delete_namespaced_pod(pod_name, namespace)
    except ApiException as e:
        if e.status != 404:
            # A genuine delete failure (not "already gone") must be reported
            # to the caller — add_node()'s stale-record cleanup only drops
            # its DB record once this call confirms the pod is dead; treating
            # a swallowed failure as success orphans the pod (it keeps
            # holding the host's CPU/hugepages/memory, silently starving
            # every later add-node attempt on that host — worker-3,
            # 2026-07-28).
            logger.error(f"Failed to delete pod {pod_name}: {e.body}")
            return False, f"Failed to delete pod {pod_name}: {e.body}"

    fluent_pod_name = f"simplyblock-fluentd-{rpc_port}-{first_six_cluster_id}"
    try:
        k8s_core_v1.read_namespaced_pod(fluent_pod_name, namespace)
        logger.info(f"Deleting fluent pod {fluent_pod_name}")
        k8s_core_v1.delete_namespaced_pod(fluent_pod_name, namespace)
    except ApiException as e:
        if e.status != 404:
            # Best-effort companion log pod; don't fail the whole call over it.
            logger.warning(f"Failed to delete fluent pod {fluent_pod_name}: {e.body}")

    max_retries = 10
    found = True
    for attempt in range(max_retries):
        resp = k8s_core_v1.list_namespaced_pod(namespace)
        found = any(pod.metadata.name.startswith(pod_name) for pod in resp.items)
        if not found:
            break
        logger.info("Container found, waiting...")
        if attempt < max_retries - 1:
            time.sleep(3)

    if found:
        logger.error(f"Pod {pod_name} still present {max_retries * 3}s after delete")
        return False, f"Pod {pod_name} did not terminate in time"

    return True, ""


@api.get('/spdk_process_cleanup', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'boolean'
    })}}},
})
def spdk_process_cleanup(query: utils.RPCPortParams):
    """Authoritative SPDK teardown for failure-cleanup paths. Pod deletion in
    this deployment mode is already synchronous and verified (see
    spdk_process_kill's poll-until-gone), so this is an alias kept for parity
    with the docker agent, where kill (fast, detached remove) and cleanup
    (slow, verified remove) are distinct."""
    return spdk_process_kill(query)


class SPDKPodLookupError(Exception):
    """The Kubernetes API could not be asked about this node's SPDK pod.

    It says nothing about the pod. The control plane reads "SPDK is not
    running" as a fact: it sets the node offline, restarts it, and lets a peer
    take its leadership. An API server that does not answer is not that fact.
    """


#: What a Kubernetes API call fails with while the API server cannot be asked:
#: an HTTP status (503 while it starts), or a refused, reset or timed-out
#: connection.
_K8S_API_ERRORS = (ApiException, urllib3.exceptions.HTTPError, OSError)

#: One lookup is at most three calls of two seconds, half a second apart: under
#: the ten seconds the monitor gives the agent, so the agent's answer is the
#: one the monitor reads.
_POD_LOOKUP_ATTEMPTS = 3
_POD_LOOKUP_WAIT_SEC = 0.5
_POD_LOOKUP_TIMEOUT_SEC = 2


def _spdk_pods(rpc_port, cluster_id):
    """The pods of this node's SPDK, as the Kubernetes API has them.

    Raises SPDKPodLookupError when the API cannot be asked. This used to be
    answered as "no such pod": while one K3s server restarted, the agents got
    `API error: (503)`, reported their running SPDK as not running, and the
    monitor set the storage nodes offline, which suspended the cluster and
    restarted all three of them (2026-11-16)."""
    pod_name = f"snode-spdk-pod-{rpc_port}-{cluster_id}"
    try:
        for attempt in Retrying(
                retry=retry_if_exception_type(_K8S_API_ERRORS),
                stop=stop_after_attempt(_POD_LOOKUP_ATTEMPTS),
                wait=wait_fixed(_POD_LOOKUP_WAIT_SEC),
                before_sleep=before_sleep_log(logger, logging.WARNING),
                reraise=True):
            with attempt:
                resp = core_utils.get_k8s_core_client().list_namespaced_pod(
                    node_utils_k8s.get_namespace(), _request_timeout=_POD_LOOKUP_TIMEOUT_SEC)
    except _K8S_API_ERRORS as e:
        raise SPDKPodLookupError(
            f"the Kubernetes API did not answer for pod {pod_name}: {e}") from e
    return [pod for pod in resp.items if pod.metadata.name.startswith(pod_name)]


def _is_pod_up(rpc_port, cluster_id):
    """Whether this node's SPDK container runs. Raises SPDKPodLookupError when
    the Kubernetes API cannot be asked."""
    container_name = "spdk-container"
    for pod in _spdk_pods(rpc_port, cluster_id):
        if pod.status.phase != "Running":
            continue
        cs = next((c for c in pod.status.container_statuses or [] if c.name == container_name), None)
        if cs is None:
            logger.error(f"Container '{container_name}' not found in pod '{pod.metadata.name}'")
            return False
        if cs.state.running:
            return True
    return False


def _is_pod_present(rpc_port, cluster_id):
    """Whether a pod of this node's SPDK exists, running or not. Raises
    SPDKPodLookupError when the Kubernetes API cannot be asked."""
    return bool(_spdk_pods(rpc_port, cluster_id))


@api.get('/spdk_process_is_up', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'boolean'
    })}}},
})
def spdk_process_is_up(query: utils.RPCPortParams):
    if not query.cluster_id:
        return utils.get_response(False, "param required: cluster_id")

    first_six_cluster_id = core_utils.first_six_chars(query.cluster_id)
    try:
        is_up = _is_pod_up(query.rpc_port, first_six_cluster_id)
    except SPDKPodLookupError as e:
        # Not an answer: the caller gets a failed request, which every caller
        # already reads as "unknown", the way it reads an agent it cannot reach.
        logger.error(f"SPDK liveness is unknown: {e}")
        return utils.get_response(False, f"SPDK liveness is unknown: {e}", http_code=503)
    if is_up:
        return utils.get_response(True)
    else:
        return utils.get_response(False, "SPDK container is not running")


DHCHAP_KEY_DIR = "/etc/simplyblock/dhchap_keys"


class WriteKeyFileBody(BaseModel):
    name: str = Field(..., description="Key name (used as filename)")
    content: str = Field(..., description="Key content in DHHC-1:XX:base64: format")


@api.post('/write_key_file', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'string'
    })}}},
})
def write_key_file(body: WriteKeyFileBody):
    """Write a DHCHAP key file for SPDK keyring_file module."""
    import re
    if not re.match(r'^[a-zA-Z0-9_\\-]+$', body.name):
        return utils.get_response(None, "Invalid key name")
    os.makedirs(DHCHAP_KEY_DIR, mode=0o700, exist_ok=True)
    key_path = os.path.join(DHCHAP_KEY_DIR, body.name)
    fd = os.open(key_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, body.content.encode())
    finally:
        os.close(fd)
    return utils.get_response(key_path)


@api.post('/persist_node_config', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'boolean'
    })}}},
})
def persist_node_config(body: snode_ops.PersistNodeConfigParams):
    return snode_ops.persist_node_config(body)


@api.post('/set_hugepages', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'boolean'
    })}}},
})
def set_hugepages():
    return utils.get_response(True)


@api.post('/release_hugepages', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'boolean'
    })}}},
})
def release_hugepages():
    """Give back the huge pages simplyblock set on this host and remove its
    records of them. The control plane calls it once no storage node is left
    on the host."""
    try:
        core_utils.release_hugepages()
    except core_utils.HugePagesNotReleasedError as e:
        return utils.get_response(False, str(e))
    return utils.get_response(True)


@api.post('/apply_config', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'boolean'
    })}}},
})
def apply_config():
    node_info = core_utils.load_config(constants.NODES_CONFIG_FILE)
    if node_info.get("nodes"):
        nodes = node_info["nodes"]
    else:
        logger.error("Please run sbcli sn configure before adding the storage node")
        return utils.get_response(False, "Please run sbcli sn configure before adding the storage noden")

    if not core_utils.validate_config(node_info):
        return utils.get_response(False, "Config validation is incorrect")

    # Set Huge page memory
    claimed = _hugepages_claimed_by_other_pods(os.environ.get("HOSTNAME", ""))
    for numa, num_pages in _hugepages_per_numa(nodes).items():
        core_utils.set_hugepages_if_needed(numa, num_pages, claimed_by_others=claimed)

    return utils.get_response(True)


@api.get('/check', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'boolean'
    })}}},
})
def is_alive():
    return utils.get_response(True)


@api.get('/spdk_proxy_restart', responses={
    200: {'content': {'application/json': {'schema': utils.response_schema({
        'type': 'boolean'
    })}}},
})
def spdk_proxy_restart(query: utils.RPCPortParams):
    return utils.get_response(True)

api.post('/bind_device_to_nvme')(snode_ops.bind_device_to_nvme)

api.post('/bind_device_to_spdk')(snode_ops.bind_device_to_spdk)

api.get('/ifc_is_tcp')(snode_ops.ifc_is_tcp)

api.get('/ifc_is_roce')(snode_ops.ifc_is_roce)

api.post('/format_device_with_4k')(snode_ops.format_device_with_4k)

api.get('/ping_ip')(snode_ops.ping_ip)

api.get('/read_allowed_list')(snode_ops.read_allowed_list)

api.post('/recalculate_cores_distribution')(snode_ops.recalculate_cores_distribution)
