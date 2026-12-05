import base64
import builtins
import contextlib
import copy
import json
import logging
import os
import re
import shlex
import socket
import subprocess
import threading
import time
import typing as t
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime

import fdb
import requests
import yaml
from docker.errors import DockerException
from kubernetes import client as k8s_client
from pydantic import SecretStr, TypeAdapter
from tenacity import (
    Retrying,
    before_sleep_log,
    retry_if_exception_type,
    stop_after_delay,
    wait_fixed,
)

import docker
from simplyblock_core import (
    constants,
    floors,
    index_ops,
    jm_raid,
    mgmt_node_ops,
    release_upgrades,
    scripts,
    storage_node_ops,
    utils,
)
from simplyblock_core.controllers import (
    activation_gate,
    array_controller,
    cluster_events,
    device_controller,
    pool_controller,
    qos_controller,
    storage_events,
    tasks_controller,
    tcp_ports_events,
)
from simplyblock_core.controllers.backup import controller as backup_controller
from simplyblock_core.controllers.backup import device as backup_device
from simplyblock_core.controllers.cluster_expansion.planner import (
    RemoteTripletPlacementError,
)
from simplyblock_core.controllers.cluster_expansion.planner import (
    fd_activation_min_domains as fd_planner_min_domains,
)
from simplyblock_core.db_controller import DBController
from simplyblock_core.exceptions import (
    BackupAlreadyConfiguredError,
    MonitoringConfigError,
    SyncReplicationSiteError,
    reject_on_sync_replication,
)
from simplyblock_core.kms import KMSSettings
from simplyblock_core.models import indices
from simplyblock_core.models.backup_config import UnresolvedBackupConfig
from simplyblock_core.models.cluster import (
    Cluster,
    DeployConfig,
    normalize_image_prefix,
)
from simplyblock_core.models.events import EventObj
from simplyblock_core.models.job_schedule import JobSchedule
from simplyblock_core.models.lock import DbLock, DbLockBusyError
from simplyblock_core.models.lvol_model import LVol
from simplyblock_core.models.mgmt_node import MgmtNode
from simplyblock_core.models.nvme_device import NVMeDevice
from simplyblock_core.models.pool import Pool
from simplyblock_core.models.stats import (
    ClusterStatObject,
    DeviceStatObject,
    LVolStatObject,
    NodeStatObject,
)
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_core.prom_client import PromClient
from simplyblock_core.settings import Settings
from simplyblock_core.utils import pull_docker_image_with_retry

logger = utils.get_logger(__name__)

db_controller = DBController()

SUPPORTED_ERASURE_CODING_SCHEMES = {
    (1, 0),
    (1, 1),
    (2, 1),
    (4, 1),
    (1, 2),
    (2, 2),
    (4, 2),
}

# Default window for both get_logs() and the watch_events() live tail, so a
# watch subscriber's initial snapshot matches the plain GET's default page.
EVENT_LOG_TAIL = 50


async def watch_clusters():
    """Stream changes across all clusters."""
    async for batch in db_controller.watch(Cluster):
        yield batch


async def watch_cluster(cluster_id):
    """Stream changes for a single cluster."""
    async for batch in db_controller.watch(Cluster, entity_id=cluster_id):
        yield batch


async def watch_events(cluster_id):
    """Stream the cluster's most recent log entries (tailed to EVENT_LOG_TAIL,
    since the event log is append-only and otherwise unbounded)."""
    async for batch in db_controller.watch(
            EventObj, scope=(cluster_id,), tail=EVENT_LOG_TAIL,
            select=lambda models: sorted(models, key=lambda e: e.date),
            ancestors=[(Cluster, (), cluster_id)]):
        yield batch


#: Per-request bound on a Grafana API call.
GRAFANA_REQUEST_TIMEOUT_SEC = 10
#: How long Grafana may stay unreachable (still starting, or the proxy in
#: front of it) before a user sync gives up.
GRAFANA_READY_TIMEOUT_SEC = 60


class _GrafanaUnavailable(Exception):
    """Grafana could not answer: a connection failure, a timeout or a 5xx.
    Transient, unlike a 4xx, which no retry changes."""


def _grafana_request(session: requests.Session, method: str, url: str, **kwargs) -> requests.Response:
    try:
        response = session.request(method, url, timeout=GRAFANA_REQUEST_TIMEOUT_SEC, **kwargs)
    except (requests.ConnectionError, requests.Timeout) as e:
        raise _GrafanaUnavailable(f"{method} {url}: {e}") from e
    if response.status_code >= 500:
        raise _GrafanaUnavailable(f"{method} {url}: HTTP {response.status_code}")
    return response


def _sync_grafana_user(cluster_id, grafana_url, grafana_secret: SecretStr, user_secret: SecretStr) -> None:
    """Make Grafana's user for the cluster exist, with ``user_secret`` as its password.

    Idempotent: the user is created when the lookup does not find it and has
    its password reset otherwise, so a run that failed half-way, or a cluster
    whose user was never created, converges on a re-run. Raises
    MonitoringConfigError when Grafana refuses the change or stays
    unreachable for GRAFANA_READY_TIMEOUT_SEC.
    """
    session = requests.Session()
    session.auth = ("admin", grafana_secret.get_secret_value())
    session.headers.update({'X-Requested-By': ''})

    def sync() -> None:
        lookup = _grafana_request(session, "GET", f"{grafana_url}/api/users/lookup",
                                  params={"loginOrEmail": cluster_id})
        if lookup.status_code == 404:
            action = "create"
            response = _grafana_request(session, "POST", f"{grafana_url}/api/admin/users", json={
                "name": cluster_id,
                "login": cluster_id,
                "password": user_secret.get_secret_value(),
            })
        elif lookup.ok:
            action = "update the password of"
            response = _grafana_request(
                session, "PUT", f"{grafana_url}/api/admin/users/{lookup.json()['id']}/password",
                json={"password": user_secret.get_secret_value()})
        else:
            action, response = "look up", lookup
        if not response.ok:
            raise MonitoringConfigError(
                f"Grafana at {grafana_url} refused to {action} user {cluster_id}: "
                f"HTTP {response.status_code} {response.text[:200]}")

    try:
        Retrying(
            stop=stop_after_delay(GRAFANA_READY_TIMEOUT_SEC),
            wait=wait_fixed(3),
            retry=retry_if_exception_type(_GrafanaUnavailable),
            before_sleep=before_sleep_log(logger, logging.WARNING),
            reraise=True,
        )(sync)
    except _GrafanaUnavailable as e:
        raise MonitoringConfigError(f"Grafana at {grafana_url} is unreachable: {e}") from e
    logger.debug(f"Grafana user {cluster_id} in sync")


def _add_grafana_user_or_disable_monitoring(cluster: Cluster, grafana_secret: SecretStr) -> None:
    """Create Grafana's user for a cluster being created; on failure, create it without monitoring.

    A cluster is usable without its dashboards, so an unreachable or refusing
    Grafana does not fail the create. The cluster is marked
    ``disable_monitoring`` instead, so nothing later (``update-secret``)
    expects a Grafana user that does not exist. Must run before the cluster
    record is first written.
    """
    try:
        _sync_grafana_user(cluster.uuid, cluster.grafana_endpoint, grafana_secret, cluster.secret)
    except MonitoringConfigError as e:
        logger.warning(
            f"Could not create the Grafana user for cluster {cluster.uuid}: {e}. "
            f"Continuing with monitoring disabled for this cluster")
        cluster.disable_monitoring = True


#: Graylog extractor condition: the message starts with a JSON object.
JSON_MESSAGE_CONDITION = r"^\s*\{"


def _add_graylog_input(cluster_ip, password: SecretStr):
    base_url = f"{cluster_ip}/api"
    input_url = f"{base_url}/system/inputs"

    retries = 30
    reachable = False
    session = requests.session()
    session.auth = ("admin", password.get_secret_value())
    headers = {
        'X-Requested-By': 'setup-script',
        'Content-Type': 'application/json',
    }

    last_error = None
    while retries > 0:
        payload = json.dumps({
            "title": "spdk log input",
            "type": "org.graylog2.inputs.gelf.tcp.GELFTCPInput",
            "configuration": {
                "bind_address": "0.0.0.0",
                "port": 12201,
                "recv_buffer_size": 262144,
                "number_worker_threads": 2,
                "override_source": None,
                "charset_name": "UTF-8",
                "decompress_size_limit": 8388608
            },
            "global": True
        })

        try:
            response = session.post(input_url, headers=headers, data=payload)
        except requests.exceptions.RequestException as e:
            # Graylog may still be starting (fresh cluster bootstrap) — a
            # refused/failed connection must retry the same as a bad status
            # code, not crash add_cluster() on the very first attempt.
            last_error = str(e)
            logger.debug("Graylog input POST failed, waiting for graylog to come up: %s", e)
            retries -= 1
            time.sleep(5)
            continue

        if response.status_code == 201:
            logger.info("Graylog input created...")
            reachable = True
            break

        last_error = f"status {response.status_code}"
        logger.debug("Graylog input POST returned status %s", response.status_code)
        retries -= 1
        time.sleep(5)

    if not reachable:
        logger.error("Failed to create graylog input (%s)", last_error)
        return False

    inputs_response = session.get(input_url, headers=headers)
    if inputs_response.status_code != 200:
        logger.error("Failed to retrieve inputs (status %s)", inputs_response.status_code)
        return False

    input_id = None
    for item in inputs_response.json()["inputs"]:
        if item["title"] == "spdk log input":
            input_id = item["id"]
            break

    if not input_id:
        logger.error("Could not find created input to add extractor.")
        return False

    extractor_url = f"{input_url}/{input_id}/extractors"
    # Only a message that IS a JSON document is parsed. Without the condition
    # Graylog ran the JSON extractor on every line, and every plain line (all
    # of SPDK's and spdk-proxy's) threw a NullPointerException inside it: on
    # the EKS bed bf34 (2026-11-24, ten storage nodes) that per-line exception
    # was a large part of why Graylog fell 13 minutes behind and never caught
    # up. fluent-bit already sends the kubernetes fields structured.
    extractor_payload = {
        "title": "Extract Kubernetes JSON",
        "extractor_type": "json",
        "converters": [],
        "order": 0,
        "cursor_strategy": "copy",
        "source_field": "message",
        "target_field": "",
        "extractor_config": {},
        "condition_type": "regex",
        "condition_value": JSON_MESSAGE_CONDITION,
    }

    extractor_response = session.post(extractor_url, headers=headers, data=json.dumps(extractor_payload))
    if extractor_response.status_code != 201:
        logger.error("Failed to add JSON extractor (status %s)", extractor_response.status_code)
        return False

    logger.info("JSON extractor added successfully.")
    return True

def _set_max_result_window(cluster_ip, max_window=100000):

    url_existing_indices = f"{cluster_ip}/_all/_settings"
    headers = {
        'Content-Type': 'application/json',
    }

    retries = 30
    reachable = False
    last_error = None
    while retries > 0:
        payload_existing = json.dumps({
            "settings": {
                "index.max_result_window": max_window
            }
        })
        try:
            response = requests.put(url_existing_indices, headers=headers, data=payload_existing)
        except requests.exceptions.RequestException as e:
            # OpenSearch may still be starting (fresh cluster bootstrap) — a
            # refused/failed connection must retry the same as a bad status
            # code, not crash add_cluster() on the very first attempt
            # (2026-07-28: cluster create failed outright with an unhandled
            # ConnectionError because opensearch wasn't listening yet).
            last_error = str(e)
            logger.debug("waiting for opensearch cluster to come up: %s", e)
            retries -= 1
            time.sleep(5)
            continue
        if response.status_code == 200:
            logger.info("Settings updated for existing indices.")
            reachable = True
            break
        last_error = response.text
        logger.debug(response.status_code)
        logger.debug("waiting for opensearch cluster to come up")
        retries -= 1
        time.sleep(5)

    if not reachable:
        logger.error(f"Failed to update settings for existing indices: {last_error}")
        return False

    url_template = f"{cluster_ip}/_template/all_indices_template"
    payload_template = json.dumps({
        "index_patterns": ["*"],
        "settings": {
            "index.max_result_window": max_window
        }
    })
    try:
        response_template = requests.put(url_template, headers=headers, data=payload_template)
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to create template for future indices: {e}")
        return False
    if response_template.status_code == 200:
        logger.info("Template created for future indices.")
        return True
    else:
        logger.error(f"Failed to create template for future indices: {response_template.text}")
        return False


def parse_protocols(input_str: str):
    valid = {"tcp", "rdma"}

    # split by comma, strip whitespace, and lowercase
    parts = {p.strip().lower() for p in input_str.split(",")}

    # validate input
    if not parts.issubset(valid):
        raise ValueError(f"Invalid protocol(s): {parts - valid}")

    return {
        "tcp": "tcp" in parts,
        "rdma": "rdma" in parts,
    }

def _validated_device_mode(device_mode) -> str:
    """Normalize/validate the cluster device mode ("nvme" | "lblk").
    Deploy-time only, like enable_failure_domain."""
    mode = (device_mode or constants.DEVICE_MODE_NVME).lower()
    if mode not in (constants.DEVICE_MODE_NVME, constants.DEVICE_MODE_LBLK):
        raise ValueError(
            f"invalid device_mode {device_mode!r}; must be "
            f"'{constants.DEVICE_MODE_NVME}' or '{constants.DEVICE_MODE_LBLK}'")
    return mode


def _validate_sync_replication(sync_replication, ha_type, is_single_node) -> None:
    """Sync replication runs a full HA triplet per LVS on each of two sites.

    Raises:
        ValueError: sync replication was asked for on a non-HA or single-node cluster.
    """
    if not sync_replication:
        return
    if ha_type != "ha":
        raise ValueError("sync replication requires ha_type='ha'")
    if is_single_node:
        raise ValueError("sync replication cannot be used on a single-node cluster")


def _validate_leader_site(sync_replication, leader_site, stretched_control_plane=False) -> None:
    """The leader site of a stretched cluster (Cluster.leader_site) exists
    only on a sync-replication cluster or one with a stretched control
    plane. No node exists at create, so the site is not checked against node
    sites here (sync_replication_controller.check_leader_site does that when
    it is moved).

    Raises:
        SyncReplicationSiteError: a leader site was given without sync
            replication or a stretched control plane.
    """
    if leader_site and not sync_replication and not stretched_control_plane:
        raise SyncReplicationSiteError(
            "leader_site is only allowed together with sync_replication or stretched_control_plane")


#: Erasure-coding scheme a multi-attach (array LUN) cluster runs: the array
#: already protects every LUN, so simplyblock adds no parity.
MULTI_ATTACH_SCHEME = (1, 0)


def _resolve_multi_attach(multi_attach, ftt, raid_devices, ha_type, is_single_node,
                          distr_ndcs, distr_npcs, max_fault_tolerance):
    """Validate the multi-attach array LUN options and return the effective
    ``(distr_ndcs, distr_npcs, max_fault_tolerance)``.

    Without ``multi_attach`` the inputs are returned unchanged (``ftt`` must
    then be unset). With it the cluster runs 1+0 (the array protects the
    LUNs) and tolerates ``ftt`` node failures by reopening an owner's LUN on
    another node, so it needs ``raid_devices``, an HA cluster (the LUN is
    attached to the LVS secondary/tertiary) and more than one node.

    Raises:
        ValueError: an inconsistent combination of options.
    """
    if not multi_attach:
        if ftt is not None:
            raise ValueError("ftt is only valid together with multi_attach")
        return distr_ndcs, distr_npcs, max_fault_tolerance
    if not raid_devices:
        raise ValueError("multi_attach requires raid_devices: the array must protect every LUN")
    if ftt not in (1, 2):
        raise ValueError("multi_attach requires ftt 1 or 2")
    if ha_type != "ha":
        raise ValueError("multi_attach requires ha_type='ha'")
    if is_single_node:
        raise ValueError("multi_attach cannot be used on a single-node cluster")
    if (distr_ndcs, distr_npcs) != MULTI_ATTACH_SCHEME:
        logger.info("multi_attach: erasure coding %s+%s overridden by %s+%s",
                    distr_ndcs, distr_npcs, *MULTI_ATTACH_SCHEME)
    return MULTI_ATTACH_SCHEME[0], MULTI_ATTACH_SCHEME[1], int(ftt)


def _validate_warm_standby(multi_attach, warm_standby):
    """Warm standbys (Cluster.multi_attach_warm_standby) are a multi-attach
    option only."""
    if warm_standby and not multi_attach:
        raise ValueError("multi_attach_warm_standby requires multi_attach")


def _validate_stretched_control_plane_params(stretched_control_plane, sync_replication, enable_failure_domain,
                                             distr_ndcs, distr_npcs, ha_type, is_single_node, leader_site, site):
    """The deploy-time rules of a stretched control plane
    (docs/stretched-control-plane.md): one of the three supported data-plane
    schemes, and the creating control plane's site named.

    Raises:
        ValueError: the scheme is unsupported, or ``site`` is missing.
        SyncReplicationSiteError: a leader site without a stretched cluster.
    """
    from simplyblock_core.controllers import control_plane_controller
    control_plane_controller.validate_stretched_control_plane(
        stretched_control_plane=stretched_control_plane, sync_replication=sync_replication,
        enable_failure_domain=enable_failure_domain, distr_ndcs=distr_ndcs, distr_npcs=distr_npcs,
        ha_type=ha_type, is_single_node=is_single_node)
    _validate_leader_site(sync_replication, leader_site, stretched_control_plane)
    if stretched_control_plane and not site:
        raise ValueError("a stretched control plane needs the site of this control plane (--site)")
    if site and not stretched_control_plane:
        raise ValueError("--site on cluster create is only allowed with --stretched-control-plane")


def _validate_integrity_flags(inline_checksum, atomic_4k):
    """atomic_4k only lifts the data plane's 4K gate on fallback-mode
    checksums, so without inline_checksum it is a setting that does nothing."""
    if atomic_4k and not inline_checksum:
        raise ValueError("atomic_4k requires inline_checksum")


def _validate_flex_geometry(flex_geometry, page_size_in_blocks):
    """A flex-geometry lvstore cluster must be a whole number of pages."""
    size = constants.FLEX_GEOMETRY_LVS_CLUSTER_SIZE
    if flex_geometry and (not page_size_in_blocks or size % int(page_size_in_blocks)):
        raise ValueError(f"flex_geometry needs a page size that divides {size >> 20} MiB "
                         f"(got {page_size_in_blocks})")


def create_cluster(blk_size, page_size_in_blocks, cli_pass,
                   cap_warn, cap_crit, prov_cap_warn, prov_cap_crit, ifname, mgmt_ip, log_del_interval, metrics_retention_period,
                   contact_point, grafana_endpoint, distr_ndcs, distr_npcs, distr_bs, distr_chunk_bs, ha_type, mode,
                   enable_node_affinity, qpair_count, client_qpair_count, max_queue_size, inflight_io_threshold, disable_monitoring, strict_node_anti_affinity, name,
                   tls_secret, ingress_host_source, dns_name, fabric, is_single_node, client_data_nic,
                   nvmeof_tls_config=None, max_fault_tolerance=1, backup_config=None,
                   nvmf_base_port=4420, rpc_base_port=8080, snode_api_port=50001, container_image_prefix=None,
                   kms_settings : t.Mapping[str, t.Any] | None = None,
                   enable_failure_domain=False,
                   lvol_geometry_enabled=True,
                   device_mode=constants.DEVICE_MODE_NVME,
                   enable_hang_device=False,
                   max_subsys=0, hugepages_mem=0, spdk_vcpu_count=0,
                   alert_config: dict[str, t.Any] | None = None,
                   inline_checksum=False,
                   atomic_4k=False,
                   flex_geometry=False,
                   cluster_vip=None,
                   sync_replication=False,
                   page_copy=False,
                   md_journal=True,
                   raid_devices=False,
                   multi_attach=False,
                   ftt=None,
                   multi_attach_warm_standby=False,
                   stretched_control_plane=False,
                   leader_site="",
                   site="",
                   site_api_endpoint="",
) -> str:
    distr_ndcs, distr_npcs, max_fault_tolerance = _resolve_multi_attach(
        multi_attach, ftt, raid_devices, ha_type, is_single_node,
        distr_ndcs, distr_npcs, max_fault_tolerance)
    _validate_warm_standby(multi_attach, multi_attach_warm_standby)
    if (distr_ndcs, distr_npcs) not in SUPPORTED_ERASURE_CODING_SCHEMES:
        raise ValueError("Unsupported erasure coding scheme")
    _validate_integrity_flags(inline_checksum, atomic_4k)
    _validate_flex_geometry(flex_geometry, page_size_in_blocks)

    _validate_sync_replication(sync_replication, ha_type, is_single_node)
    if stretched_control_plane and not leader_site:
        leader_site = site  # the creating control plane leads until an operator moves it
    _validate_stretched_control_plane_params(
        stretched_control_plane, sync_replication, enable_failure_domain, distr_ndcs, distr_npcs,
        ha_type, is_single_node, leader_site, site)

    if max_fault_tolerance > 1:
        if ha_type != "ha":
            raise ValueError("max_fault_tolerance > 1 requires ha_type='ha'")
        # Multi-attach runs 1+0: its FTT comes from the array LUN being
        # reopened on another node, not from parity.
        if distr_npcs < 2 and not multi_attach:
            raise ValueError("max_fault_tolerance > 1 requires distr_npcs >= 2")

    if kms_settings is not None:
        # Reject a configuration no backend could act on before installing
        # anything, rather than at the set_kms_settings below.
        TypeAdapter(KMSSettings).validate_python(kms_settings)
        if Settings().tls_connect != "authenticated":
            raise ValueError("External KMS requires mTLS authentication to be used")

    if ingress_host_source == "dns" or ingress_host_source == "loadbalancer":
        if not dns_name:
            raise ValueError("--dns-name is required when --ingress-host-source is dns or loadbalancer")

    if backup_config:
        # Reject a configuration the cluster could not act on before installing
        # anything, rather than at the set_backup_config below. Everything but
        # the bucket is checked here: that one is derived from a cluster id that
        # does not exist yet, so an absent one is not a caller's mistake.
        UnresolvedBackupConfig.model_validate(backup_config)

    if name and db_controller.kv_store is not None:
        existing_clusters = db_controller.get_clusters()
        for existing in existing_clusters:
            if existing.cluster_name and existing.cluster_name == name:
                raise ValueError(f"A cluster with the name '{name}' already exists")

    monitoring_secret = SecretStr(os.environ.get("MONITORING_SECRET", ""))

    logger.info("Installing dependencies...")
    scripts.install_deps(mode)
    logger.info("Installing dependencies > Done")

    if not ifname:
        ifname = "eth0"

    dev_ip = utils.get_iface_ip(ifname)
    if not dev_ip:
        raise ValueError(f"Error getting interface ip: {ifname}")

    db_connection = SecretStr(f"{utils.generate_string(8)}:{utils.generate_string(32)}@{dev_ip}:4500")
    scripts.set_db_config(db_connection.get_secret_value())
    logger.info(f"Node IP: {dev_ip}")
    scripts.configure_docker(dev_ip)
    logger.info("Configuring docker swarm...")
    c = docker.DockerClient(base_url=f"tcp://{dev_ip}:2375", version="auto")
    if c.swarm.attrs and "ID" in c.swarm.attrs:
        logger.warning("Warning! Docker swarm found")
        ret = utils.query_yes_no("Destroy current cluster and create new one?", default="no")
        if not ret:
            raise ValueError("Aborting")
        c.swarm.leave(force=True)
        try:
            c.volumes.get("monitoring_grafana_data").remove(force=True)
        except DockerException as e:
            logger.debug(
                "Best-effort cleanup: could not remove volume 'monitoring_grafana_data'; continuing cluster reset. Error: %s",
                e,
            )
        time.sleep(3)

    c.swarm.init(dev_ip)
    logger.info("Configuring docker swarm > Done")

    hostname = socket.gethostname()
    current_node = next((node for node in c.nodes.list() if node.attrs["Description"]["Hostname"] == hostname), None)
    if current_node:
        current_spec = current_node.attrs["Spec"]
        current_labels = current_spec.get("Labels", {})
        current_labels["app"] = "graylog"
        current_spec["Labels"] = current_labels

        current_node.update(current_spec)

        logger.info(f"Labeled node '{hostname}' with app=graylog")
    else:
        logger.warning("Could not find current node for labeling")


    if not cli_pass:
        cli_pass = SecretStr(utils.generate_string(10))

    logger.info("Adding new cluster object")
    cluster = Cluster()
    cluster.uuid = str(uuid.uuid4())
    cluster.cluster_name = name
    # New clusters use per-chunk (shared) placement from the start: every
    # distrib and JM created at add-node / activation / restart picks up the
    # flag via cluster.shared_placement (see create_lvstore and
    # bdev_jm_create). No legacy-then-migrate phase. The deferred migration
    # path (shared_placement_migration_pending) is only for clusters UPGRADED
    # from a legacy release, whose pre-existing bdevs need the one-shot
    # runtime flip via set_shared_placement.
    cluster.shared_placement = True
    # New clusters create every distrib with v2 write protection from the
    # start, so there is nothing to migrate and the runtime
    # distr_write_protection_v2 RPC is never needed here. Only a cluster
    # UPGRADED from a release without v2 goes through
    # `cluster switch-write-protection`.
    cluster.write_protection_v2 = True
    # New clusters build journals with the current RAID 0+1 layout.
    cluster.jm_raid_layout = jm_raid.LAYOUT_RAID01
    cluster.blk_size = blk_size
    cluster.page_size_in_blocks = page_size_in_blocks
    cluster.nqn = f"{constants.CLUSTER_NQN}:{cluster.uuid}"
    cluster.cli_pass = cli_pass
    cluster.secret = SecretStr(utils.generate_string(20))
    cluster.grafana_secret = monitoring_secret if mode == "kubernetes" else cluster.secret
    if cap_warn and cap_warn > 0:
        cluster.cap_warn = cap_warn
    if cap_crit and cap_crit > 0:
        cluster.cap_crit = cap_crit
    if prov_cap_warn and prov_cap_warn > 0:
        cluster.prov_cap_warn = prov_cap_warn
    if prov_cap_crit and prov_cap_crit > 0:
        cluster.prov_cap_crit = prov_cap_crit
    cluster.distr_ndcs = distr_ndcs
    cluster.distr_npcs = distr_npcs
    cluster.distr_bs = distr_bs
    cluster.distr_chunk_bs = distr_chunk_bs
    cluster.ha_type = ha_type
    protocols = parse_protocols(fabric)
    cluster.fabric_tcp = protocols["tcp"]
    cluster.fabric_rdma = protocols["rdma"]
    cluster.is_single_node = is_single_node
    if ingress_host_source == "hostip":
        base = dev_ip
    else:
        base = dns_name

    graylog_endpoint = f"http://{base}/graylog"
    os_endpoint      = f"http://{base}/opensearch"
    default_grafana  = f"http://{base}/grafana"

    cluster.grafana_endpoint = grafana_endpoint or default_grafana
    cluster.enable_node_affinity = enable_node_affinity
    cluster.enable_hang_device = enable_hang_device
    cluster.qpair_count = qpair_count or constants.QPAIR_COUNT
    cluster.client_qpair_count = client_qpair_count or constants.CLIENT_QPAIR_COUNT

    cluster.max_queue_size = max_queue_size
    cluster.inflight_io_threshold = inflight_io_threshold
    cluster.strict_node_anti_affinity = strict_node_anti_affinity
    cluster.enable_failure_domain = enable_failure_domain
    cluster.lvol_geometry_enabled = lvol_geometry_enabled
    cluster.sync_replication = bool(sync_replication)
    cluster.stretched_control_plane = bool(stretched_control_plane)
    cluster.leader_site = leader_site or ""
    if site and site_api_endpoint:
        cluster.site_api_endpoints[site] = site_api_endpoint
    validate_spdk_sizing(max_subsys, hugepages_mem, spdk_vcpu_count)
    cluster.max_subsys = max_subsys or 0
    cluster.hugepages_mem = hugepages_mem or 0
    cluster.spdk_vcpu_count = spdk_vcpu_count or 0
    cluster.device_mode = _validated_device_mode(device_mode)
    cluster.contact_point = contact_point or ""
    cluster.disable_monitoring = disable_monitoring
    cluster.mode = mode
    cluster.full_page_unmap = False
    cluster.inline_checksum = bool(inline_checksum)
    cluster.atomic_4k = bool(atomic_4k)
    cluster.flex_geometry = bool(flex_geometry)
    cluster.page_copy = bool(page_copy)
    cluster.md_journal = bool(md_journal)
    cluster.raid_devices = bool(raid_devices)
    cluster.multi_attach = bool(multi_attach)
    cluster.multi_attach_warm_standby = bool(multi_attach and multi_attach_warm_standby)
    cluster.client_data_nic = client_data_nic or ""
    cluster.max_fault_tolerance = max_fault_tolerance
    cluster.nvmf_base_port = nvmf_base_port
    cluster.rpc_base_port = rpc_base_port
    cluster.snode_api_port = snode_api_port
    cluster.container_image_prefix = normalize_image_prefix(container_image_prefix)
    cluster.set_kms_settings(kms_settings)
    cluster.backup_local_path = os.path.join(constants.KVD_DB_BACKUP_PATH, cluster.uuid)
    cluster.cluster_vip = cluster_vip or ""
    if nvmeof_tls_config:
        cluster.tls = True
        cluster.tls_config = nvmeof_tls_config

    if backup_config:
        cluster.set_backup_config(backup_config)

    if not disable_monitoring:
        utils.render_and_deploy_alerting_configs(alert_config, contact_point, cluster.grafana_endpoint, cluster.uuid, cluster.secret.get_secret_value())

    log_level = "DEBUG" if constants.LOG_WEB_DEBUG else "INFO"

    def deploy_stack_phase(phase):
        scripts.deploy_stack(cli_pass.get_secret_value(), dev_ip,
                             cluster.prefixed_image(constants.SIMPLY_BLOCK_DOCKER_IMAGE),
                             cluster.secret.get_secret_value(), cluster.uuid, log_del_interval,
                             metrics_retention_period, log_level, cluster.grafana_endpoint, str(disable_monitoring),
                             phase=phase, image_prefix=cluster.container_image_prefix)

    # Order matters: every simplyblock service exits on an unconfigured
    # database, so the database must be configured after FDB is up and before
    # those services are deployed (SFAM-2847).
    logger.info("Deploying monitoring stack ...")
    deploy_stack_phase("monitoring")
    logger.info("Deploying monitoring stack > Done")

    logger.info("Deploying FDB services ...")
    deploy_stack_phase("fdb")
    logger.info("Deploying FDB services > Done")

    logger.info("Configuring DB...")
    scripts.set_db_config_single()
    logger.info("Configuring DB > Done")

    logger.info("Deploying simplyblock services ...")
    deploy_stack_phase("app")
    logger.info("Deploying simplyblock services > Done")
    monitoring_secret = cluster.secret


    cfg = DeployConfig()
    cfg.mode = mode
    cfg.grafana_endpoint = grafana_endpoint or default_grafana
    cfg.grafana_secret = monitoring_secret if mode == "kubernetes" else cluster.secret
    cfg.db_connection = db_connection if db_connection else SecretStr("")
    cfg.disable_monitoring = disable_monitoring
    cfg.write_to_db()

    # Monitoring stack configuration (OpenSearch max_result_window, Graylog
    # GELF input + JSON extractor, Grafana admin user). Must run after the
    # mode-specific deploy block has produced a reachable graylog endpoint.
    # Pre-KMS (commit 7700b866) this lived in a single shared block after
    # the if/elif; the KMS refactor accidentally moved it into the
    # kubernetes branch only, which silently left every docker-swarm
    # deployment without a Graylog input — services were emitting GELF on
    # port 12201 but graylog was dropping them on the floor because no
    # input was configured. Restore the shared placement so both modes
    # provision monitoring.
    if not disable_monitoring:
        _set_max_result_window(os_endpoint)
        _add_graylog_input(graylog_endpoint, monitoring_secret)
        _add_grafana_user_or_disable_monitoring(cluster, monitoring_secret)

    cluster.db_connection = db_connection  # type: ignore[assignment]
    cluster.status = Cluster.STATUS_UNREADY
    cluster.create_dt = str(datetime.now())

    cluster.write_to_db(db_controller.kv_store)

    cluster_events.cluster_create(cluster)

    # Every declared index is complete from the first write on a cluster that
    # starts empty, so flip them to `ready` now rather than leaving every read
    # on the scan fallback until someone runs the backfill by hand. The walk is
    # over empty tables here; on a deployment that already holds clusters it
    # indexes what is there, which is equally correct.
    for line in index_ops.build_indices(log=logger.info):
        logger.info(line)

    mgmt_node_ops.add_mgmt_node(dev_ip, mode, cluster.uuid, site=site)

    logger.info("New Cluster has been created")
    logger.info(cluster.uuid)
    return cluster.uuid

def parse_nvme_list_output(output, target_model):
    lines = output.splitlines()
    for line in lines:
        if target_model in line:
            return line.split()[0]

    raise ValueError(f"Device with model {target_model} not found in nvme list")


def _cleanup_nvme(mount_point, nqn_value) -> None:
    logger.info(f"Starting cleanup for NVMe device with NQN: {nqn_value}")

    # Unmount the filesystem
    subprocess.check_call(["sudo", "umount", mount_point])
    logger.info(f"Unmounted {mount_point}")

    # Disconnect NVMe device
    subprocess.check_call(["sudo", "nvme", "disconnect", "-n", nqn_value])
    logger.info(f"Disconnected NVMe device: {nqn_value}")

    # Remove the mount point directory
    subprocess.check_call(["sudo", "rm", "-rf", mount_point])
    logger.info(f"Removed mount point: {mount_point}")


def _image_prefix_for_added_cluster(container_image_prefix: str | None, clusters) -> str:
    """The registry prefix a cluster added to this control plane is stored with.

    ``None`` -- the caller did not say -- inherits the prefix of a cluster
    already here: they are served by the same management hosts, and a registry
    those cannot reach is not reachable for the new cluster's images either. A
    given value is taken as is, ``""`` included, which is how a caller opts the
    new cluster out.
    """
    if container_image_prefix is not None:
        return normalize_image_prefix(container_image_prefix)
    for existing in clusters or []:
        inherited = normalize_image_prefix(existing.container_image_prefix)
        if inherited:
            return inherited
    return ""


def add_cluster(blk_size, page_size_in_blocks, cap_warn, cap_crit, prov_cap_warn, prov_cap_crit,
                distr_ndcs, distr_npcs, distr_bs, distr_chunk_bs, ha_type, enable_node_affinity, qpair_count,
                max_queue_size, inflight_io_threshold, strict_node_anti_affinity, is_single_node, name, cr_name=None,
                cr_namespace=None, cr_plural=None, fabric="tcp",
                max_subsys=0, hugepages_mem=0, spdk_vcpu_count=0,
                client_data_nic="", max_fault_tolerance=1, backup_config=None,
                nvmf_base_port=4420, rpc_base_port=8080, snode_api_port=50001,
                kms_settings : t.Mapping[str, t.Any] | None = None,
                enable_failure_domain=False,
                lvol_geometry_enabled=True,
                device_mode=constants.DEVICE_MODE_NVME,
                inline_checksum=False,
                atomic_4k=False,
                flex_geometry=False,
                sync_replication=False,
                leader_site="",
                page_copy=False,
                md_journal=True,
                raid_devices=False,
                multi_attach=False,
                ftt=None,
                multi_attach_warm_standby=False,
                snode_api_service=constants.K8S_SNODE_API_SERVICE,
                spdk_proxy_service=constants.K8S_SPDK_PROXY_SERVICE,
                spdk_proxy_tls_secret=constants.K8S_SPDK_PROXY_TLS_SECRET,
                node_label_suffix="",
                stretched_control_plane=False,
                site="",
                site_api_endpoint="",
                container_image_prefix: str | None = None,
) -> str:
    """Thin wrapper around _add_cluster_impl() that serializes create calls
    for the same name behind a DbLock.

    The duplicate-name check inside _add_cluster_impl is a plain
    read-then-write with no atomicity: concurrent/retried create calls for the
    same name can all pass it before any of them has committed (observed
    2026-07-28: a control-plane readiness flap made the operator retry
    cluster-create in a burst, producing 6 separate clusters named
    "simplyblock-cluster" instead of one). Acquiring this lock first — and
    only for named creates, matching the check it protects — closes that
    window without touching _add_cluster_impl's body. Kept as an explicit,
    identically-shaped signature (not *args/**kwargs) since existing callers
    pass ``name`` positionally.
    """
    kwargs = dict(
        blk_size=blk_size, page_size_in_blocks=page_size_in_blocks, cap_warn=cap_warn, cap_crit=cap_crit,
        prov_cap_warn=prov_cap_warn, prov_cap_crit=prov_cap_crit, distr_ndcs=distr_ndcs, distr_npcs=distr_npcs,
        distr_bs=distr_bs, distr_chunk_bs=distr_chunk_bs, ha_type=ha_type, enable_node_affinity=enable_node_affinity,
        qpair_count=qpair_count, max_queue_size=max_queue_size, inflight_io_threshold=inflight_io_threshold,
        strict_node_anti_affinity=strict_node_anti_affinity, is_single_node=is_single_node, name=name,
        max_subsys=max_subsys, hugepages_mem=hugepages_mem, spdk_vcpu_count=spdk_vcpu_count,
        cr_name=cr_name, cr_namespace=cr_namespace, cr_plural=cr_plural, fabric=fabric,
        client_data_nic=client_data_nic, max_fault_tolerance=max_fault_tolerance, backup_config=backup_config,
        nvmf_base_port=nvmf_base_port, rpc_base_port=rpc_base_port, snode_api_port=snode_api_port,
        kms_settings=kms_settings, enable_failure_domain=enable_failure_domain,
        lvol_geometry_enabled=lvol_geometry_enabled,
        device_mode=device_mode,
        inline_checksum=inline_checksum,
        atomic_4k=atomic_4k,
        flex_geometry=flex_geometry,
        sync_replication=sync_replication,
        leader_site=leader_site,
        page_copy=page_copy,
        md_journal=md_journal,
        raid_devices=raid_devices,
        multi_attach=multi_attach,
        ftt=ftt,
        multi_attach_warm_standby=multi_attach_warm_standby,
        snode_api_service=snode_api_service,
        spdk_proxy_service=spdk_proxy_service,
        spdk_proxy_tls_secret=spdk_proxy_tls_secret,
        node_label_suffix=node_label_suffix,
        stretched_control_plane=stretched_control_plane,
        site=site,
        site_api_endpoint=site_api_endpoint,
        container_image_prefix=container_image_prefix,
    )
    if not name:
        return _add_cluster_impl(**kwargs)

    # timeout=0: a create for a name someone else is already creating is
    # answered, not queued — the queued one would only reach the duplicate-name
    # check and fail there. DbLockUnavailableError deliberately propagates: an
    # unreachable database is not a name collision.
    lock = DbLock(f"cluster_create/{name}", timeout=0)
    try:
        with lock:
            return _add_cluster_impl(**kwargs)
    except DbLockBusyError as busy:
        raise ValueError(f"A cluster with the name '{name}' already exists or is currently being created "
                          f"(held by {busy.owner or 'unknown'})") from busy


def _add_cluster_impl(blk_size, page_size_in_blocks, cap_warn, cap_crit, prov_cap_warn, prov_cap_crit,
                distr_ndcs, distr_npcs, distr_bs, distr_chunk_bs, ha_type, enable_node_affinity, qpair_count,
                max_queue_size, inflight_io_threshold, strict_node_anti_affinity, is_single_node, name, cr_name=None,
                cr_namespace=None, cr_plural=None, fabric="tcp",
                max_subsys=0, hugepages_mem=0, spdk_vcpu_count=0,
                client_data_nic="", max_fault_tolerance=1, backup_config=None,
                nvmf_base_port=4420, rpc_base_port=8080, snode_api_port=50001,
                kms_settings : t.Mapping[str, t.Any] | None = None,
                enable_failure_domain=False,
                lvol_geometry_enabled=True,
                device_mode=constants.DEVICE_MODE_NVME,
                inline_checksum=False,
                atomic_4k=False,
                flex_geometry=False,
                sync_replication=False,
                leader_site="",
                page_copy=False,
                md_journal=True,
                raid_devices=False,
                multi_attach=False,
                ftt=None,
                multi_attach_warm_standby=False,
                snode_api_service=constants.K8S_SNODE_API_SERVICE,
                spdk_proxy_service=constants.K8S_SPDK_PROXY_SERVICE,
                spdk_proxy_tls_secret=constants.K8S_SPDK_PROXY_TLS_SECRET,
                node_label_suffix="",
                stretched_control_plane=False,
                site="",
                site_api_endpoint="",
                container_image_prefix: str | None = None,
) -> str:
    _validate_integrity_flags(inline_checksum, atomic_4k)
    _validate_flex_geometry(flex_geometry, page_size_in_blocks)

    clusters = db_controller.get_clusters()
    if name and clusters:
        for existing in clusters:
            if existing.cluster_name and existing.cluster_name == name:
                raise ValueError(f"A cluster with the name '{name}' already exists")

    distr_ndcs, distr_npcs, max_fault_tolerance = _resolve_multi_attach(
        multi_attach, ftt, raid_devices, ha_type, is_single_node,
        distr_ndcs, distr_npcs, max_fault_tolerance)
    _validate_warm_standby(multi_attach, multi_attach_warm_standby)
    if (distr_ndcs, distr_npcs) not in SUPPORTED_ERASURE_CODING_SCHEMES:
        raise ValueError("Unsupported erasure coding scheme")

    _validate_sync_replication(sync_replication, ha_type, is_single_node)
    if stretched_control_plane and not leader_site:
        leader_site = site  # the creating control plane leads until an operator moves it
    _validate_stretched_control_plane_params(
        stretched_control_plane, sync_replication, enable_failure_domain, distr_ndcs, distr_npcs,
        ha_type, is_single_node, leader_site, site)

    if max_fault_tolerance > 1:
        if ha_type != "ha":
            raise ValueError("max_fault_tolerance > 1 requires ha_type='ha'")
        # Multi-attach runs 1+0: its FTT comes from the array LUN being
        # reopened on another node, not from parity.
        if distr_npcs < 2 and not multi_attach:
            raise ValueError("max_fault_tolerance > 1 requires distr_npcs >= 2")

    if kms_settings is not None:
        # Reject a configuration no backend could act on before installing
        # anything, rather than at the set_kms_settings below.
        TypeAdapter(KMSSettings).validate_python(kms_settings)
        if Settings().tls_connect != "authenticated":
            raise ValueError("External KMS requires mTLS authentication to be used")

    logger.info("Adding new cluster")
    cluster = Cluster()
    cluster.uuid = str(uuid.uuid4())
    cluster.cluster_name = name
    # New clusters use per-chunk (shared) placement from the start: every
    # distrib and JM created at add-node / activation / restart picks up the
    # flag via cluster.shared_placement (see create_lvstore and
    # bdev_jm_create). No legacy-then-migrate phase. The deferred migration
    # path (shared_placement_migration_pending) is only for clusters UPGRADED
    # from a legacy release, whose pre-existing bdevs need the one-shot
    # runtime flip via set_shared_placement.
    cluster.shared_placement = True
    # New clusters create every distrib with v2 write protection from the
    # start, so there is nothing to migrate and the runtime
    # distr_write_protection_v2 RPC is never needed here. Only a cluster
    # UPGRADED from a release without v2 goes through
    # `cluster switch-write-protection`.
    cluster.write_protection_v2 = True
    # New clusters build journals with the current RAID 0+1 layout.
    cluster.jm_raid_layout = jm_raid.LAYOUT_RAID01
    cluster.blk_size = blk_size
    cluster.page_size_in_blocks = page_size_in_blocks
    cluster.nqn = f"{constants.CLUSTER_NQN}:{cluster.uuid}"
    cluster.secret = SecretStr(utils.generate_string(20))
    cluster.strict_node_anti_affinity = strict_node_anti_affinity
    cluster.enable_failure_domain = enable_failure_domain
    cluster.lvol_geometry_enabled = lvol_geometry_enabled
    cluster.sync_replication = bool(sync_replication)
    cluster.leader_site = leader_site or ""
    cluster.stretched_control_plane = bool(stretched_control_plane)
    if site and site_api_endpoint:
        cluster.site_api_endpoints[site] = site_api_endpoint
    cluster.device_mode = _validated_device_mode(device_mode)

    if clusters:
        cfg = db_controller.get_deploy_config()
        cluster.mode = cfg.mode
        cluster.db_connection = cfg.db_connection
        cluster.grafana_secret = cfg.grafana_secret
        cluster.grafana_endpoint = cfg.grafana_endpoint
        cluster.disable_monitoring = cfg.disable_monitoring
    else:
        # Bootstrapping the very first cluster of a fresh deployment: no
        # DeployConfig exists yet (only the docker-swarm create_cluster()
        # path writes one), so derive the cluster-wide settings here and
        # persist them as the DeployConfig every later add_cluster() call
        # will read.
        logger.info("No previous clusters found, bootstrapping first cluster")
        enable_monitoring = os.environ.get("ENABLE_MONITORING", "")
        monitoring_secret = SecretStr(os.environ.get("MONITORING_SECRET", ""))

        cluster.mode = "kubernetes"
        cluster.disable_monitoring = enable_monitoring != "true"
        logger.info("Retrieving foundationdb connection string...")
        cluster.db_connection = utils.get_fdb_cluster_string(constants.FDB_CONFIG_NAME, constants.K8S_NAMESPACE)
        if monitoring_secret:
            cluster.grafana_secret = monitoring_secret
        elif enable_monitoring != "true":
            cluster.grafana_secret = SecretStr("")
        else:
            raise ValueError("monitoring_secret is required")
        cluster.grafana_endpoint = constants.GRAFANA_K8S_ENDPOINT

        mgmt_node_ops.add_mgmt_node("0.0.0.0", "kubernetes", cluster.uuid, site=site)

        if not cluster.disable_monitoring:
            _set_max_result_window(constants.OS_K8S_ENDPOINT)
            _add_graylog_input(constants.GRAYLOG_K8S_ENDPOINT, cluster.grafana_secret)

        cfg = DeployConfig()
        cfg.mode = cluster.mode
        cfg.grafana_endpoint = cluster.grafana_endpoint
        cfg.grafana_secret = cluster.grafana_secret
        cfg.db_connection = cluster.db_connection
        cfg.disable_monitoring = cluster.disable_monitoring
        cfg.write_to_db()

    if not cluster.disable_monitoring:
        _add_grafana_user_or_disable_monitoring(cluster, cluster.grafana_secret)

    if cluster.mode == "kubernetes":
        utils.patch_prometheus_configmap(cluster.uuid, cluster.secret.get_secret_value())

    cluster.distr_ndcs = distr_ndcs
    cluster.distr_npcs = distr_npcs
    cluster.distr_bs = distr_bs
    cluster.distr_chunk_bs = distr_chunk_bs
    cluster.ha_type = ha_type
    cluster.is_single_node = is_single_node
    cluster.enable_node_affinity = enable_node_affinity
    cluster.qpair_count = qpair_count or constants.QPAIR_COUNT
    cluster.max_queue_size = max_queue_size
    cluster.inflight_io_threshold = inflight_io_threshold
    validate_spdk_sizing(max_subsys, hugepages_mem, spdk_vcpu_count)
    cluster.max_subsys = max_subsys or 0
    cluster.hugepages_mem = hugepages_mem or 0
    cluster.spdk_vcpu_count = spdk_vcpu_count or 0
    cluster.cr_name = cr_name
    cluster.cr_namespace = cr_namespace
    cluster.cr_plural = cr_plural
    cluster.snode_api_service = snode_api_service
    cluster.spdk_proxy_service = spdk_proxy_service
    cluster.spdk_proxy_tls_secret = spdk_proxy_tls_secret
    cluster.node_label_suffix = node_label_suffix
    if cap_warn and cap_warn > 0:
        cluster.cap_warn = cap_warn
    if cap_crit and cap_crit > 0:
        cluster.cap_crit = cap_crit
    if prov_cap_warn and prov_cap_warn > 0:
        cluster.prov_cap_warn = prov_cap_warn
    if prov_cap_crit and prov_cap_crit > 0:
        cluster.prov_cap_crit = prov_cap_crit
    protocols = parse_protocols(fabric)
    cluster.fabric_tcp = protocols["tcp"]
    cluster.fabric_rdma = protocols["rdma"]
    cluster.full_page_unmap = False
    cluster.inline_checksum = bool(inline_checksum)
    cluster.atomic_4k = bool(atomic_4k)
    cluster.flex_geometry = bool(flex_geometry)
    cluster.page_copy = bool(page_copy)
    cluster.md_journal = bool(md_journal)
    cluster.raid_devices = bool(raid_devices)
    cluster.multi_attach = bool(multi_attach)
    cluster.multi_attach_warm_standby = bool(multi_attach and multi_attach_warm_standby)
    cluster.client_data_nic = client_data_nic or ""
    cluster.max_fault_tolerance = max_fault_tolerance
    cluster.nvmf_base_port = nvmf_base_port
    cluster.rpc_base_port = rpc_base_port
    cluster.snode_api_port = snode_api_port
    cluster.container_image_prefix = _image_prefix_for_added_cluster(container_image_prefix, clusters)
    cluster.set_kms_settings(kms_settings)
    if backup_config:
        cluster.set_backup_config(backup_config)

    cluster.backup_local_path = os.path.join(constants.KVD_DB_BACKUP_PATH, cluster.uuid)
    cluster.status = Cluster.STATUS_UNREADY
    cluster.create_dt = str(datetime.now())
    cluster.write_to_db(db_controller.kv_store)
    cluster_events.cluster_create(cluster)

    return cluster.get_id()


def set_name(cl_id, name) -> Cluster:
    cluster = db_controller.get_cluster_by_id(cl_id)
    if name:
        for existing in db_controller.get_clusters():
            if existing.uuid != cl_id and existing.cluster_name and existing.cluster_name == name:
                raise ValueError(f"A cluster with the name '{name}' already exists")
    old_name = cluster.cluster_name
    cluster.cluster_name = name
    cluster.write_to_db(db_controller.kv_store)
    cluster_events.cluster_name_change(cluster, name, old_name)
    return cluster


def check_two_node_arbitration(cluster, enabled) -> None:
    """Raise SyncReplicationUnsupportedError when ``enabled`` would switch
    two-node arbitration on for a sync-replication cluster.

    Arbitration is a two-member data-plane mode; a sync-replication cluster
    runs six instances per LVS and has no HA state for the flag's port guards
    to read, so the flag would keep fenced ports blocked. Switching it off is
    always allowed.
    """
    if enabled:
        reject_on_sync_replication(cluster, "Two-node arbitration")


def set_two_node_arbitration(cl_id, enabled: bool) -> None:
    """Switch two-node arbitration (docs/design/two-node-arbitration.md) on
    or off; refused on a sync-replication cluster (check_two_node_arbitration),
    judged on the record the transaction writes."""
    cluster = db_controller.get_cluster_by_id(cl_id)
    check_two_node_arbitration(cluster, enabled)

    def mutate(fresh):
        check_two_node_arbitration(fresh, enabled)
        fresh.two_node_arbitration = enabled

    db_controller.atomic_update(cluster, mutate)


def check_backup_config(cluster) -> None:
    """Raise BackupAlreadyConfiguredError if ``cluster`` already has a backup
    configuration.

    The backup location is create-once: set at cluster creation, or through
    exactly this transition from none, and never changed again afterward.

    Raises:
        BackupAlreadyConfiguredError: the cluster already has one.
    """
    if cluster.backup_config:
        raise BackupAlreadyConfiguredError(f"Cluster {cluster.get_id()} already has a backup configuration")


def set_backup_config(cl_id, config: t.Mapping[str, t.Any]) -> None:
    """Set a cluster's backup configuration; refused unless the cluster
    currently has none (check_backup_config), judged on the record the
    transaction writes. ``config`` is validated the same way cluster creation
    validates it (Cluster.set_backup_config).

    Raises:
        BackupAlreadyConfiguredError: the cluster already has one.
        ValueError: ``config`` is not one this cluster could act on.
    """
    cluster = db_controller.get_cluster_by_id(cl_id)
    check_backup_config(cluster)

    def mutate(fresh):
        check_backup_config(fresh)
        fresh.set_backup_config(config)

    db_controller.atomic_update(cluster, mutate)


def set_array_plugin(cl_id, plugin: str, endpoint: str = "", options: dict | None = None,
                     credentials: dict | None = None, lun_size: int = 0) -> None:
    """Configure the storage-array plugin of a multi-attach cluster (see
    controllers/array_controller.register_array: the plugin is connected
    before anything is saved, credentials go to the KMS). An empty
    ``plugin`` removes the registration, after which takeovers are refused.

    Raises:
        ValueError: not a multi-attach cluster, the plugin cannot be loaded
            or connected, or (removal) LUNs created through it exist.
    """
    cluster = db_controller.get_cluster_by_id(cl_id)
    if not plugin:
        if cluster.array_plugin:
            array_controller.delete_array(cl_id, cluster.array_id)
        return
    array_controller.register_array(cl_id, plugin, endpoint, options, credentials, lun_size)


def _wait_for_full_device_connectivity(cl_id, timeout_sec=300, poll_sec=10, checkpoint=None):
    """Block until every ONLINE primary node holds a connected remote-device
    record for every ONLINE device of every OTHER online node, or raise.

    Activation's first create_lvstore builds distribs that immediately
    read/write across ALL cluster devices. A single missing cross-node
    connection fails that create ~12 s in with an opaque distrib
    ``error_read`` and aborts the whole activation (incident 2026-07-10
    14:12: the deploy retried two node-adds via delete+re-add, producing
    four fresh device records in the final 3 minutes, and activation
    started 70 s after the last join — before peers had attached to the
    re-added nodes' devices). Node records converge as the add/health
    flows finish attaching, so waiting here is both sufficient and
    bounded; on timeout the error names the exact missing links instead
    of a distrib read error.

    ``checkpoint`` (optional) is called between two repair rounds; whatever
    it raises ends the wait (the site activation's token check).
    """
    deadline = time.time() + timeout_sec
    prev_missing = None
    # A stalled repair is bounded by round count as well as by the wall-clock
    # deadline. The two express the same budget when the ``time.sleep`` below is
    # real, but only the round count holds when it is not: the integration
    # fixtures patch this module's ``time.sleep`` to a no-op, which turns the
    # wait into thousands of full-mesh repair passes burning CPU for the whole
    # timeout_sec. Rounds that make progress reset the counter, so a genuinely
    # long repair keeps the same unbounded-while-shrinking behavior as before.
    max_stalled_rounds = max(1, int(timeout_sec / poll_sec))
    stalled_rounds = 0
    while True:
        snodes = db_controller.get_storage_nodes_by_cluster_id(cl_id)
        online = [n for n in snodes
                  if not n.is_secondary_node and n.status == StorageNode.STATUS_ONLINE]
        expected = {}  # device uuid -> owner node id
        for node in online:
            for dev in node.nvme_devices:
                if dev.status in [NVMeDevice.STATUS_ONLINE, NVMeDevice.STATUS_READONLY,
                                  NVMeDevice.STATUS_CANNOT_ALLOCATE]:
                    expected[dev.get_id()] = node.get_id()
        missing = []
        for node in online:
            have = {rd.get_id() for rd in node.remote_devices if rd.remote_bdev}
            for dev_id, owner in expected.items():
                if owner != node.get_id() and dev_id not in have:
                    missing.append((node.get_id(), owner, dev_id))
        if not missing:
            logger.info("Pre-activation connectivity check passed: %d nodes fully meshed "
                        "over %d devices", len(online), len(expected))
            return
        if time.time() >= deadline or stalled_rounds >= max_stalled_rounds:
            sample = ", ".join(f"{n[:8]}->{o[:8]}/dev {d[:8]}" for n, o, d in missing[:8])
            raise ValueError(
                f"Failed to activate cluster: {len(missing)} cross-node device "
                f"connection(s) still missing after {timeout_sec}s "
                f"(node->device-owner/device): {sample}. Nodes are still "
                f"attaching to recently (re-)added peers — retry activation "
                f"once node health checks pass.")
        logger.warning("Pre-activation connectivity check: %d cross-node device "
                       "connection(s) missing; repairing, then waiting %ds "
                       "(%.0fs left)", len(missing), poll_sec,
                       deadline - time.time())

        # Actively REPAIR the missing links instead of only waiting for them.
        # Waiting is sufficient after node-add (the add/health flows are still
        # attaching), but after a whole-cluster parallel recovery nothing else
        # drives these: each restart's peer reconnect is best-effort and skips
        # peers that are mid-restart at that moment, and once the last restart
        # finishes no reconciliation sweeps the leftovers — a bare wait
        # livelocks activation (2026-07-13: 382 links static across repeated
        # in_activation -> suspended -> in_activation cycles). Repair mirrors
        # _reconnect_peers_to_restarted_node: per-node worker threads, DELTA
        # reconnect per missing owner, atomic_update so we never clobber the
        # node's concurrent flows. Best-effort — the re-check above is the
        # only pass/fail authority.
        # NB: a plain ``set()`` here would resolve to this module's ``set``
        # function (it shadows the builtin).
        by_node: dict = {}
        for n_id, owner_id, _ in missing:
            if n_id not in by_node:
                by_node[n_id] = {owner_id}
            else:
                by_node[n_id].add(owner_id)

        def _repair_node(node_id, owner_ids):
            # A full-mesh outage (whole-fleet reboot) leaves each node missing
            # MOST owners. The per-owner delta below pays its fixed overhead
            # (DB reads, connect round-trips, JM reconcile, atomic_update)
            # once per owner — measured ~40s each, and 31 sequential owners
            # made round 1 the 21-minute activation stall of 2026-07-16
            # (13:09:43 "1353 missing" -> 13:30:49 "15 missing", one round).
            # One FULL reconcile connects every peer's devices in parallel
            # behind a single shared surface-poll (~67s/node, 2026-07-13
            # measurement), so use it whenever more than a couple of owners
            # are missing; keep the delta for the small post-node-add case.
            if len(owner_ids) > 2:
                try:
                    node = db_controller.get_storage_node_by_id(node_id)
                    remote_devices = storage_node_ops._connect_to_remote_devs(
                        node, force_connect_restarting_nodes=True)
                    remote_jm_devices = None
                    if node.enable_ha_jm:
                        remote_jm_devices = storage_node_ops._connect_to_remote_jm_devs(node)

                    def _apply(snode, devices=remote_devices, jm_devices=remote_jm_devices):
                        snode.remote_devices = devices
                        if jm_devices is not None:
                            snode.remote_jm_devices = jm_devices
                    db_controller.atomic_update(node, _apply)
                except Exception as e:
                    logger.warning(
                        "Pre-activation full reconcile of %s failed: %s",
                        node_id[:8], e)
                return
            for owner_id in sorted(owner_ids):
                try:
                    node = db_controller.get_storage_node_by_id(node_id)
                    remote_devices = storage_node_ops._connect_to_remote_devs(
                        node, force_connect_restarting_nodes=True,
                        only_node_id=owner_id)
                    remote_jm_devices = None
                    if node.enable_ha_jm:
                        remote_jm_devices = storage_node_ops._connect_to_remote_jm_devs(
                            node, only_node_id=owner_id)

                    def _apply(snode, devices=remote_devices, jm_devices=remote_jm_devices):
                        snode.remote_devices = devices
                        if jm_devices is not None:
                            snode.remote_jm_devices = jm_devices
                    db_controller.atomic_update(node, _apply)
                except Exception as e:
                    logger.warning(
                        "Pre-activation repair of %s -> %s failed: %s",
                        node_id[:8], owner_id[:8], e)

        repair_threads = []
        for node_id, owner_ids in by_node.items():
            t = threading.Thread(
                target=_repair_node, args=(node_id, owner_ids),
                name=f"preact-repair-{node_id[:8]}")
            t.start()
            repair_threads.append(t)
        for t in repair_threads:
            t.join()

        # Progress-aware deadline. The FIRST completed repair round counts as
        # progress unconditionally: the round itself may consume the whole
        # initial budget (2026-07-13 validation run: 1116 links repaired at
        # ~38/min = 25+ min in round 1), and without this the already-expired
        # deadline forced a pointless abort lap on the re-check even though
        # the mesh was nearly healed. After that, extend only while the
        # missing count keeps shrinking — a stalled repair (no reduction
        # across a full round) still runs the clock out.
        if prev_missing is None or len(missing) < prev_missing:
            deadline = max(deadline, time.time() + timeout_sec / 2)
            stalled_rounds = 0
        else:
            stalled_rounds += 1
        prev_missing = len(missing)
        time.sleep(poll_sec)
        if checkpoint is not None:
            checkpoint()


def set_object_ops(cl_id, stopped) -> bool:
    """Stop or resume object lifecycle operations on one cluster.

    While stopped, creation, deletion and modification of lvols, snapshots,
    clones and pools are refused -- including parameter changes such as QoS
    limits and resizes. Read paths stay open, and the cluster keeps maintaining
    itself (restarts, migrations, rebalancing) so a stopped cluster still
    recovers from faults on its own.

    Enforcement lives in the controllers (see controllers/ops_gate.py), which
    is what both the CLI and the v2 API funnel through.
    """
    cluster = db_controller.get_cluster_by_id(cl_id)
    stopped = bool(stopped)
    if bool(getattr(cluster, "object_ops_stopped", False)) == stopped:
        logger.info(
            f"Object operations are already "
            f"{'stopped' if stopped else 'started'} on cluster {cl_id}")
        return True

    db_controller.atomic_update(
        cluster, lambda c, v=stopped: setattr(c, "object_ops_stopped", v))
    logger.info(
        f"Object operations {'stopped' if stopped else 'started'} on cluster {cl_id}")
    try:
        cluster_events.cluster_object_ops_change(
            db_controller.get_cluster_by_id(cl_id), stopped)
    except Exception as ev_err:
        # The switch is already persisted; failing to journal it must not
        # report the operation as failed.
        logger.warning(f"Could not log the object-ops change event: {ev_err}")
    return True


def validate_spdk_sizing(max_subsys=None, hugepages_mem=None, spdk_vcpu_count=None):
    """Check the cluster-wide SPDK sizing values, raising ValueError if unusable.

    These are cluster-level on purpose: set per node they let a cluster drift
    into nodes with different subsystem ceilings and different core budgets.
    """
    if max_subsys is not None and max_subsys:
        if max_subsys < 0 or max_subsys > constants.MAX_SUBSYSTEMS_PER_NODE:
            raise ValueError(
                f"max_subsys must be between 1 and "
                f"{constants.MAX_SUBSYSTEMS_PER_NODE} (0 = product default)")
    if hugepages_mem is not None and hugepages_mem < 0:
        raise ValueError("hugepages_mem cannot be negative (0 = computed)")
    if spdk_vcpu_count is not None and spdk_vcpu_count < 0:
        raise ValueError("spdk_vcpu_count cannot be negative (0 = heuristic)")


def set_spdk_sizing(cluster_id, max_subsys=None, hugepages_mem=None) -> bool:
    """Change the cluster-wide SPDK sizing that may be changed after creation.

    A node adopts these when it is added and on every restart, so the change
    lands node by node as they restart rather than immediately. spdk_vcpu_count
    is not settable here: changing a running cluster's core budget rewrites
    every node's core mask, which belongs to a deliberate re-deploy.
    """
    validate_spdk_sizing(max_subsys=max_subsys, hugepages_mem=hugepages_mem)
    cluster = db_controller.get_cluster_by_id(cluster_id)
    changes = {}
    if max_subsys is not None:
        changes["max_subsys"] = int(max_subsys)
    if hugepages_mem is not None:
        changes["hugepages_mem"] = int(hugepages_mem)
    if not changes:
        return True

    def _apply(c, values=changes):
        for key, value in values.items():
            setattr(c, key, value)

    db_controller.atomic_update(cluster, _apply)
    logger.info(
        f"Cluster {cluster_id} SPDK sizing updated: "
        + ", ".join(f"{k}={v}" for k, v in changes.items())
        + ". Nodes pick this up on their next restart.")
    return True


def _record_activated_nodes(cl_id) -> None:
    """Freeze the node set that is now part of the activated cluster.

    Written on the success path of both activation and expansion, so a later
    re-activation can tell "the same cluster" from "the same cluster plus nodes
    someone added while it was suspended".
    """
    try:
        cluster = db_controller.get_cluster_by_id(cl_id)
        node_ids = sorted(
            n.get_id() for n in db_controller.get_storage_nodes_by_cluster_id(cl_id))
        db_controller.atomic_update(
            cluster, lambda c, v=node_ids: setattr(c, "activated_node_ids", v))
    except Exception as e:
        # Never fail an otherwise-successful activation over bookkeeping; the
        # next activation or expansion rewrites it.
        logger.warning(f"Could not record the activated node set: {e}")


#: Seconds between two heartbeat stamps of a running activation.
ACTIVATION_HEARTBEAT_INTERVAL_SEC = 60


def cluster_activate(cl_id, force=False, force_lvstore_create=False, site="") -> None:
    """Wrapper around the activation body that keeps ``activation_heartbeat``
    fresh for its whole duration. The storage_node_monitor watchdog uses a
    stale heartbeat to tell a DEAD activation (driver process/container gone)
    from a merely long one: without it, a wedged IN_ACTIVATION sat for the
    full node-scaled budget — 42 minutes on a 32-node cluster — before the
    revert (incident 2026-07-13, monitor container replaced mid-activation).

    With ``site`` (sync replication): the site activation of that recorded
    site, main's activation narrowed to it (_cluster_activate). It runs only
    once begin_site_activation hands it the activation flag's token
    (ValueError otherwise), stamps ``site_activation_heartbeat`` under that
    token whatever the cluster status - which stays the stored one, never
    IN_ACTIVATION - and clears its own token at the end, whatever the outcome.
    It never creates an lvstore: ``force_lvstore_create`` is refused with it.
    """
    from simplyblock_core.controllers import sync_replication_controller as src
    site_activation = None
    if site and force_lvstore_create:
        raise ValueError(f"Failed to activate site {site}: a site activation rebuilds the existing "
                         f"lvstores, force_lvstore_create does not apply")
    if site:
        token = src.begin_site_activation(cl_id, site)
        if not token:
            raise ValueError(f"Failed to activate site {site}: it is not recorded ready to return, "
                             f"or a site activation already runs")
        site_activation = activation_gate.SiteActivation(site, token)
    stop_beat = threading.Event()

    def _beat():
        while not stop_beat.wait(ACTIVATION_HEARTBEAT_INTERVAL_SEC):
            if site_activation is not None:
                try:
                    src.stamp_site_activation(cl_id, site_activation.token)
                except (KeyError, fdb.FDBError) as e:  # type: ignore[attr-defined]  # injected by fdb.api_version()
                    # A missed beat only means the watchdog waits for the next one.
                    logger.warning("Site activation heartbeat of cluster %s failed: %s", cl_id, e)
                continue
            try:
                fresh = db_controller.get_cluster_by_id(cl_id)
                if fresh.status != Cluster.STATUS_IN_ACTIVATION:
                    continue
                now_iso = datetime.now(UTC).isoformat()
                db_controller.atomic_update(
                    fresh, lambda c, v=now_iso: setattr(c, "activation_heartbeat", v))
            except Exception:
                # Never let heartbeat trouble touch the activation itself; a
                # missed beat only means the watchdog waits for the next one.
                pass

    beat_thread = threading.Thread(
        target=_beat, daemon=True, name=f"activation-heartbeat-{cl_id[:8]}")
    beat_thread.start()
    try:
        _cluster_activate_impl(
            cl_id, force=force, force_lvstore_create=force_lvstore_create,
            site_activation=site_activation)
    finally:
        stop_beat.set()
        if site_activation is not None:
            src.end_site_activation(cl_id, site_activation.token)


def _activation_open_node_ana(node_id) -> None:
    """Activation Pass 4 for the LVS owned by ``node_id``: optimized on its
    primary, non_optimized on its secondary / tertiary - on a
    sync-replication cluster every member of both triplets, each under the
    site rule (storage_node_ops.lvol_ana_state)."""
    snode = db_controller.get_storage_node_by_id(node_id)
    node_lvols = [lv for lv in db_controller.get_lvols_by_node_id(node_id)
                  if lv.status not in [LVol.STATUS_IN_DELETION, LVol.STATUS_IN_CREATION]]
    if not node_lvols:
        return
    # Sync replication: every path, the remote triplet's too, follows the
    # site rule (a volume demoted on, or not active on, a site stays fenced
    # there), read under the LVS's site-rule lock by the setter.
    sync = bool(storage_node_ops._sync_site(snode))
    # primary path -> optimized (an offline owner of a remote-led LVS has none)
    for lv in node_lvols if snode.status == StorageNode.STATUS_ONLINE else []:
        try:
            storage_node_ops._set_lvol_ana_on_node(lv, snode, "optimized")
        except Exception as e:
            logger.error("Pass 4: set optimized ANA on primary %s for %s failed: %s",
                         node_id, lv.nqn, e)
    # secondary/tertiary paths -> non_optimized
    peer_ids = [snode.secondary_node_id, snode.tertiary_node_id]
    if sync:
        peer_ids += storage_node_ops.remote_triplet_refs(snode)
    for sec_id in peer_ids:
        if not sec_id:
            continue
        sec_node = db_controller.get_storage_node_by_id(sec_id)
        if not sec_node or sec_node.status != StorageNode.STATUS_ONLINE:
            continue
        for lv in node_lvols:
            try:
                storage_node_ops._set_lvol_ana_on_node(lv, sec_node, "non_optimized")
            except Exception as e:
                logger.error("Pass 4: set non_optimized ANA on %s for %s failed: %s",
                             sec_node.get_id(), lv.nqn, e)


def _restore_lvstore_statuses(statuses) -> None:
    """Give each node of ``statuses`` (id -> lvstore_status) its value back
    where it differs (field-scoped)."""
    for node_id, value in statuses.items():
        node = db_controller.get_storage_node_by_id(node_id)
        if node.lvstore_status != value:
            db_controller.atomic_update(node, lambda n, v=value: setattr(n, "lvstore_status", v))


def storage_pool_max_unavailable(cluster, nodes, worker_cap=None) -> int:
    """How many workers the storage MachineConfigPool may take at once.

    The pool's maxUnavailable is how many machines OpenShift cordons together
    when it rolls a MachineConfig. The storage can afford ``max_fault_tolerance``
    units down, and what a unit is depends on the layout:

      * With failure domains on, every node in a domain, and at least as many
        domains as a stripe has chunks, a domain holds one chunk of a stripe at
        most. A whole domain down then costs a stripe what one node down costs
        it, so the pool may take the workers of the ``max_fault_tolerance``
        largest domains, provided the domains left are still as many as the
        failure-domain floor asks for (``floors``, floor 3). A planned
        shutdown that leaves fewer online is refused, so without spare
        domains the last worker of a domain would only sit cordoned until
        another of its domain came back. The domains are those of the primary
        nodes, which is how the shutdown guard counts them
        (``floors.primary_members``): a secondary-only node holds no chunk,
        and a domain with no other node is not one a stripe is spread over.
        Its worker is still a worker of its domain and counts in its size.
      * Everywhere else a unit is a worker, and the answer is the fault
        tolerance. That includes a cluster spread over sites, sync replication
        or a stretched control plane, where a failure domain is a site.

    This is the same rule the operator applies to a maintenance window, and
    the pool is only the outer bound: OpenShift does not know the domains, so
    it may cordon workers of several, and the operator then holds back those
    the storage cannot lose yet.

    ``worker_cap`` is the owner's spec.maxConcurrentWorkerRestarts, counted in
    workers. It narrows the answer and cannot widen it. Never below one: a pool
    at zero never rolls a node.
    """
    tolerance = max(int(cluster.max_fault_tolerance or 0), 1)
    limit = tolerance

    nodes = [n for n in nodes if n.status != StorageNode.STATUS_REMOVED]
    chunks = cluster.distr_ndcs + cluster.distr_npcs
    # A cluster spread over sites keeps the count in workers. With a stretched
    # control plane the failure domain of a node is its site, and with sync
    # replication the nodes are on two sites while the pool selects the workers
    # of one: sized by failure domain, the pool would let a rollout take a
    # site's worth of workers at once.
    over_sites = (cluster.sync_replication or cluster.stretched_control_plane
                  or any(n.site for n in nodes))
    primaries = floors.primary_members(nodes)
    if cluster.enable_failure_domain and cluster.distr_npcs >= 1 and not over_sites \
            and primaries and all(n.failure_domain >= 0 for n in primaries):
        workers_by_domain: dict[int, set] = {n.failure_domain: set() for n in primaries}
        for node in nodes:
            if node.failure_domain in workers_by_domain:
                workers_by_domain[node.failure_domain].add(node.mgmt_ip)
        # The same number the shutdown guard holds a planned shutdown to
        # (check_node_shutdown_preconditions -> floors.evaluate).
        domain_floor = floors.cluster_floors(cluster, True).failure_domains or chunks
        if len(workers_by_domain) - tolerance >= max(chunks, domain_floor):
            sizes = sorted((len(workers) for workers in workers_by_domain.values()), reverse=True)
            limit = sum(sizes[:tolerance])

    if worker_cap:
        limit = min(limit, int(worker_cap))
    return max(limit, 1)


def _storage_pool_worker_cap(cluster):
    """The owner's cap on workers restarting together, for sizing the pool.

    None where no cap is stated. A cap that cannot be read may be any number,
    one included, so it is taken as one: the pool is sized once, at
    activation, and sized without the cap it would stay wider than the owner
    allows. The activation goes on either way; this is rollout pacing.
    """
    try:
        return utils.get_max_concurrent_worker_restarts_from_cr(
            cluster.cr_name, cluster.cr_namespace, cluster.cr_plural)
    except utils.WorkerRestartCapUnreadableError as e:
        logger.warning(f"{e}; the storage MachineConfigPool takes one worker at a time")
        return 1


def _cluster_activate_impl(cl_id, force=False, force_lvstore_create=False, site_activation=None) -> None:
    if site_activation is not None:
        # A site activation never writes the cluster status: nothing to revert.
        # The owners it holds (``held_status``, filled as Pass 1 begins) get
        # their lvstore_status back on any exit but its success (which gave it
        # back after Pass 2), once its workers are joined.
        held_status: dict[str, str] = {}
        succeeded = False
        try:
            _cluster_activate(cl_id, force=force, force_lvstore_create=force_lvstore_create,
                              site_activation=site_activation, held_status=held_status)
            succeeded = True
        finally:
            if not succeeded:
                _restore_lvstore_statuses(held_status)
        return
    cluster = db_controller.get_cluster_by_id(cl_id)
    prev_status = cluster.status
    if prev_status == Cluster.STATUS_IN_ACTIVATION:
        prev_status = Cluster.STATUS_UNREADY
    try:
        _cluster_activate(cl_id, force=force, force_lvstore_create=force_lvstore_create)
    except Exception:
        # Never leave the cluster wedged in in_activation: this often runs in
        # a fire-and-forget thread, and an unhandled failure would otherwise
        # block any retry (the activate API rejects in_activation clusters).
        # The expected-failure paths inside _cluster_activate restore the
        # status themselves; this only catches what they missed.
        cluster = db_controller.get_cluster_by_id(cl_id)
        if cluster.status == Cluster.STATUS_IN_ACTIVATION:
            logger.error("Cluster activation failed unexpectedly; reverting status "
                         f"from {Cluster.STATUS_IN_ACTIVATION} to {prev_status}")
            set_cluster_status(cl_id, prev_status)
        raise


def is_single_node_activation(cluster, online_nodes) -> bool:
    """A cluster with exactly one storage node activates as non-HA regardless
    of the chosen ha_type / EC schema: no secondary roles, no HA journaling
    (single local journal), no physical labels. This is what makes 1-node
    deployments activatable with the API defaults (ha_type='ha')."""
    return bool(cluster.is_single_node or len(online_nodes) == 1)


def _record_activation_topology(cluster, single_node, fresh) -> None:
    """Record whether a fresh activation made the cluster non-HA, which is what
    volume creation defaults a volume's ha_type from. A reactivation records
    nothing: an HA cluster reactivated with one node online is degraded, not
    single-node, and its volumes stay HA."""
    if not fresh or cluster.activated_single_node == single_node:
        return
    cluster.activated_single_node = single_node
    cluster.write_to_db()


def activation_minimum_devices(cluster, single_node_cluster) -> int:
    """The RE-activation device gate (recovery of an existing layout): ndcs+npcs
    devices are needed for placement; the +1 spare is rebuild headroom that a
    single-node cluster (no data redundancy to rebuild onto a spare) does not
    require. A FRESH activation is judged by the full floors instead
    (``activation_floor_violations``); a re-activation deliberately keeps
    this weaker gate so a drifted cluster can still be recovered."""
    return cluster.distr_ndcs + cluster.distr_npcs + (0 if single_node_cluster else 1)


def activation_floor_violations(cluster, snodes, online_nodes) -> builtins.list[str]:
    """The floors (simplyblock_core.floors) a fresh activation would violate
    with ``online_nodes`` online: node count, one data device per node, the
    cluster-wide data-device count and, with failure domains, the domain
    count. Journal devices never count (they sit in ``jm_device``)."""
    return floors.evaluate(cluster, snodes, online_nodes=online_nodes)


#: Sites of a sync-replication cluster: one simplyblock cluster spans exactly two.
SYNC_SITE_COUNT = 2
#: Distinct hosts a site needs for a host-disjoint primary/secondary/tertiary triplet.
SYNC_MIN_HOSTS_PER_SITE = 3


def _sync_configured_nodes(nodes) -> builtins.list[StorageNode]:
    """The node records that make up the configured site layout."""
    return [n for n in nodes
            if n.status != StorageNode.STATUS_REMOVED and not n.is_secondary_node]


def sync_topology_violation(cluster, nodes) -> str | None:
    """What is wrong with the CONFIGURED site layout of a sync cluster, or None.

    Judged over every non-removed primary node record, whatever its status: an
    offline node on a third site is as much a misconfiguration as an online
    one. Every node needs a site, the nodes span exactly two sites, and a host
    never spans two sites. Always None on a non-sync cluster.
    """
    if not cluster.sync_replication:
        return None
    configured = _sync_configured_nodes(nodes)
    unsited = sorted(n.get_id() for n in configured if not n.site)
    if unsited:
        return f"node(s) without a site: {', '.join(unsited)}"
    sites = sorted({n.site for n in configured})
    if len(sites) != SYNC_SITE_COUNT:
        return (f"a sync-replication cluster spans exactly {SYNC_SITE_COUNT} sites, "
                f"the nodes are on {len(sites)}: {sites}")
    host_site: dict[str, str] = {}
    for node in configured:
        if host_site.setdefault(node.mgmt_ip, node.site) != node.site:
            return (f"host {node.mgmt_ip} spans sites {host_site[node.mgmt_ip]} and {node.site}; "
                    f"a host must sit entirely on one site")
    return None


def sync_role_site_violations(cluster, nodes) -> builtins.list[str]:
    """Local role pointers of a sync cluster that cross a site.

    The secondary / tertiary of an LVS live on its home site (the other site
    holds its remote triplet). A pointer across sites is not a state an
    activation can repair -- moving a replica is a relocation -- so it is
    reported, one entry per pointer. Always empty on a non-sync cluster.
    """
    if not cluster.sync_replication:
        return []
    by_id = {n.get_id(): n for n in nodes}
    problems = []
    for owner in _sync_configured_nodes(nodes):
        for role, holder_id in (("secondary", owner.secondary_node_id),
                                ("tertiary", owner.tertiary_node_id)):
            holder = by_id.get(holder_id) if holder_id else None
            if holder is not None and holder.site != owner.site:
                problems.append(f"{role} of node {owner.get_id()} (site {owner.site}) is "
                                f"node {holder_id} on site {holder.site}")
    return problems


def sync_capacity_violation(cluster, nodes, online_nodes) -> str | None:
    """Whether each configured site has enough ONLINE nodes to build its LVS stacks.

    Each site holds a full zone of every LVS (``ndcs + npcs`` nodes for a
    stripe), a full host-disjoint triplet (``SYNC_MIN_HOSTS_PER_SITE``
    hosts) and its half of every node's journal, one copy per host: as many
    hosts as the largest per-site journal share (``ha_jm_count // 2``) of any
    node, since every node places that many copies on both sites. The sites
    come from the configured records (``nodes``), so a site with no online
    node at all is reported rather than overlooked. Always None on a non-sync
    cluster.
    """
    if not cluster.sync_replication:
        return None
    sites = {n.site for n in _sync_configured_nodes(nodes) if n.site}
    min_nodes = cluster.distr_ndcs + cluster.distr_npcs
    min_hosts = max(SYNC_MIN_HOSTS_PER_SITE,
                    storage_node_ops.get_required_ha_jm_count(cluster) // 2,
                    max((n.ha_jm_count // 2 for n in online_nodes), default=0))
    problems = []
    for site in sorted(sites):
        on_site = [n for n in online_nodes if n.site == site]
        hosts = {n.mgmt_ip for n in on_site}
        if len(on_site) < min_nodes or len(hosts) < min_hosts:
            problems.append(
                f"site {site} has {len(on_site)} online node(s) on {len(hosts)} host(s), "
                f"needs {min_nodes} node(s) on {min_hosts} host(s)")
    return "; ".join(problems) or None


def _rebuild_next_to_serving_leader(snode, owner) -> bool:
    """Site activation, Pass 2: rebuild ``owner``'s LVS on ``snode``, a node of
    the activating site, as a non-leader next to the leader that serves it
    from the other site, or next to its triplets while it is being moved -
    main's restart path, not the activation path: a remote-triplet instance
    by _rebuild_remote_instance, a local role (an LVS homed on the site, led
    from the other one or being moved) behind the node _rebuild_anchor names,
    with the LVS port released on its peers when that rebuild does not
    succeed, as the restart's own callers release it."""
    if snode.get_id() in storage_node_ops.remote_triplet_refs(owner):
        return storage_node_ops._rebuild_remote_instance(snode, owner)
    anchor = storage_node_ops._rebuild_anchor(owner, snode, db_controller)
    ok = False
    try:
        ok = storage_node_ops.recreate_lvstore_on_non_leader(snode, anchor, owner, activation_mode=False)
        return ok
    finally:
        if not ok:
            storage_node_ops._release_lvs_subsys_port_on_peers(owner, snode.get_id(), db_controller)


def _cluster_activate(cl_id, force=False, force_lvstore_create=False, site_activation=None,
                      held_status=None) -> None:
    """Activate the cluster: build every LVS (Pass 1 leaders, Pass 2
    non-leaders, Pass 3 hublvols), open its paths (Pass 4) and set it ACTIVE.

    With ``site_activation`` (activation_gate.SiteActivation; sync
    replication) it is the activation of that recorded site while the other
    one serves: only the LVS led from the site get their leader (Pass 1) and
    hublvols (Pass 3); Pass 2 runs on the site's nodes only - the activation
    path behind a leader of the site, main's restart path next to a leader
    that serves from the other site and for an LVS being moved
    (_rebuild_next_to_serving_leader, one at a time). No cluster status,
    role, label or capacity is written; an owner on the other site whose LVS
    is led from the site serves meanwhile: it is put in ``held_status`` with
    its lvstore_status as Pass 1 begins, and gets that back after Pass 1 and
    after each Pass 2 rebuild of its LVS - the caller (_cluster_activate_impl)
    gives it back on a failure. Before each pass, each LVS of
    Pass 1 and Pass 2 and each step after Pass 3 it checks it still holds the
    activation flag under a serving status (SiteActivationCancelled
    otherwise). It ends by sync_replication_controller.record_site_return
    (the catch-up queued, the record cleared), Pass 4 for the LVS led from the
    site, and the site's return event.
    """
    from simplyblock_core.controllers import sync_replication_controller as src
    cluster = db_controller.get_cluster_by_id(cl_id)
    storage_node_ops._remember_cluster_arbitration(cluster)
    site = site_activation.site if site_activation is not None else ""

    def _checkpoint() -> None:
        if site_activation is not None:
            src.site_activation_owned(cl_id, site_activation.token)

    _checkpoint()

    if cluster.status == Cluster.STATUS_ACTIVE:
        logger.warning("Cluster is ACTIVE")
        if not force:
            raise ValueError("Failed to activate cluster, Cluster is in an ACTIVE state, use --force to reactivate")

    if site_activation is None:
        blocked_by = activation_gate.site_activation_blocks(cluster)
        if blocked_by:
            raise ValueError(f"Failed to activate cluster: {blocked_by}")

    # Growth by re-activation is not a supported path. Once a cluster has been
    # activated its node set is fixed; nodes added afterwards are integrated by
    # the expansion flow ("sn add-node --expansion" on an ACTIVE cluster), which
    # rotates roles and rebalances data. Re-activating with extra nodes present
    # would pull them in with none of that.
    #
    # The ACTIVE check above does not catch it: suspend -> add-node -> activate
    # walks straight past, because a suspended cluster is not ACTIVE. There is
    # deliberately no --force escape here -- forcing it produces a cluster whose
    # roles and failure domains were never rotated for the new nodes, which is
    # not a state an operator can ask for meaningfully.
    current_node_ids = {
        n.get_id() for n in db_controller.get_storage_nodes_by_cluster_id(cl_id)}
    if cluster.activated_node_ids:
        added = sorted(current_node_ids - set(cluster.activated_node_ids))
        if added:
            raise ValueError(
                f"Cluster {cl_id} has already been activated and {len(added)} "
                f"node(s) were added since: {', '.join(n[:8] for n in added)}. "
                f"Re-activation must not grow a cluster. Remove those nodes, or "
                f"grow the cluster with 'sn add-node --expansion' while it is "
                f"ACTIVE.")

    ols_status = cluster.status
    if ols_status == Cluster.STATUS_IN_ACTIVATION:
        ols_status = Cluster.STATUS_UNREADY
    elif site_activation is None:
        set_cluster_status(cl_id, Cluster.STATUS_IN_ACTIVATION)

    if held_status is None:
        held_status = {}

    def _restore_held_status() -> None:
        _restore_lvstore_statuses(held_status)

    def _revert() -> None:
        # The undo of a failed activation: the cluster status it had. A site
        # activation writes no cluster status.
        if site_activation is None:
            set_cluster_status(cl_id, ols_status)

    # First-time activation runs while no primary LVS is serving fabric I/O
    # yet, so the recreate paths run with activation_mode=True (peer LVS /
    # leader / hublvol RPCs short-circuited — peer stacks aren't fully built
    # during this phase, so they would not be safe to call). Re-activation
    # (e.g. suspended → in_activation after JCERR, or force-reactivating an
    # active/degraded cluster) is different: every primary's SPDK and lvstore
    # are still alive and serving I/O — the secondary's examine of its non-
    # leader raid0 races the live leader's blob-metadata writes and fails
    # with bs_load_cur_extent_page_valid CRC mismatch on every retry
    # (observed 2026-05-11, LVS_6769 on node 8084 — 22+ minute examine loop).
    # We keep activation_mode=True (so peer LVS/hublvol RPCs stay disabled)
    # and add only a firewall-only port-block on the live leader around the
    # non-leader recreate in Pass 2. Port-block is benign on peers whose
    # service isn't listening, so it's safe even against not-fully-built peers.
    is_fresh_activation = site_activation is None and ols_status == Cluster.STATUS_UNREADY
    snodes = db_controller.get_storage_nodes_by_cluster_id(cl_id)
    online_nodes = []
    dev_count = 0

    raw_device_size = 0
    for node in snodes:
        if node.is_secondary_node:  # pass
            continue
        if node.status == node.STATUS_ONLINE:
            online_nodes.append(node)
            for dev in node.nvme_devices:
                if dev.status in [NVMeDevice.STATUS_ONLINE, NVMeDevice.STATUS_READONLY,
                                  NVMeDevice.STATUS_CANNOT_ALLOCATE]:
                    dev_count += 1
                    raw_device_size += int(dev.size or 0)
    single_node_cluster = is_single_node_activation(cluster, online_nodes)
    _record_activation_topology(cluster, single_node_cluster, is_fresh_activation)
    if single_node_cluster and cluster.ha_type == "ha":
        logger.warning("Single-node cluster: activating as non-HA "
                       "(no secondary nodes, single journal) regardless of ha_type")

    if is_fresh_activation:
        # Fresh activation refuses below any floor (simplyblock_core.floors).
        # A node without a data device is refused here too: downstream,
        # _prepare_cluster_devices_jm_on_dev accepts an empty device list.
        floor_violations = activation_floor_violations(cluster, snodes, online_nodes)
        if floor_violations:
            _revert()
            raise ValueError("Failed to activate cluster, below the resource floors for "
                             f"the {cluster.distr_ndcs}+{cluster.distr_npcs} scheme: "
                             + "; ".join(floor_violations))
    else:
        # Re-activation (recovery): the weaker device gate of before, so a
        # drifted or partially-online cluster can still be brought back.
        minimum_devices = activation_minimum_devices(cluster, single_node_cluster)
        if dev_count < minimum_devices:
            _revert()
            raise ValueError(f"Failed to activate cluster, No enough online device.. Minimum is {minimum_devices}")

    # Sync replication: the configured two-site layout is enforced on every
    # activation (force included) -- a third site or an unsited node is never
    # a state to recover into. The online capacity per site is only enforced on
    # a fresh activation: a re-activation after a site loss sees one site.
    topology_violation = sync_topology_violation(cluster, snodes)
    if topology_violation:
        _revert()
        raise ValueError(f"Failed to activate cluster: {topology_violation}")
    cross_site_roles = sync_role_site_violations(cluster, snodes)
    if cross_site_roles:
        _revert()
        raise ValueError("Failed to activate cluster: local roles must stay on the home site: "
                         + "; ".join(cross_site_roles))
    # A site activation brings back one site next to one that serves: no capacity check.
    capacity_violation = (sync_capacity_violation(cluster, snodes, online_nodes)
                          if site_activation is None else None)
    if capacity_violation:
        if is_fresh_activation:
            _revert()
            raise ValueError(f"Failed to activate cluster: {capacity_violation}")
        logger.warning("Re-activating a sync-replication cluster with reduced site capacity: %s",
                       capacity_violation)

    # The distribs created below span every online device — require the full
    # cross-node connectivity mesh before building on top of it (see
    # _wait_for_full_device_connectivity for the incident this prevents).
    try:
        if site_activation is None:
            _wait_for_full_device_connectivity(cl_id)
        else:
            _wait_for_full_device_connectivity(cl_id, checkpoint=_checkpoint)
    except ValueError:
        _revert()
        raise

    # Failure-domain coverage check (best-effort: warn, don't block). A 2-FD
    # layout can never absorb a second independent failure once one domain
    # is down, so the hard minimum below (enforced at fresh activation) is
    # npcs+2, not npcs+1 -- this warning uses the same number so a
    # reactivation that's short of it gets the same signal without being
    # blocked (recovering a drifted layout must not turn into an outage).
    fd_desired_layout: dict[str, tuple[str, str]] = {}
    if cluster.enable_failure_domain:
        distinct_domains = {node.failure_domain for node in online_nodes if node.failure_domain >= 0}
        min_domains = fd_planner_min_domains(cluster.distr_npcs, cluster.distr_ndcs)
        if len(distinct_domains) < min_domains:
            logger.warning(
                "Failure-domain feature is enabled but only %d distinct failure "
                "domain(s) are present (%s); at least %d are recommended to "
                "tolerate a full domain outage. Activating anyway with "
                "best-effort placement.",
                len(distinct_domains), sorted(distinct_domains) or "none", min_domains)

        # Fresh activation is the only point where the whole HA layout is
        # created at once, so the topology policy is enforced HARD here:
        # every domain must hold the same number of hosts (the +/-1 rule of
        # later expand/remove keeps oscillating around this balance), each
        # host must sit entirely in one domain, and the host topology must
        # be uniform. Roles are then assigned by an FD-interleaved rotation
        # (secondary always lands cross-domain; the planner's rotation
        # assumption becomes true by construction, which single-node
        # expansion relies on). Re-activation (recovery of an existing
        # layout) is deliberately NOT blocked: refusing to reactivate a
        # drifted cluster would turn a policy violation into an outage.
        if is_fresh_activation:
            from simplyblock_core.controllers.cluster_expansion import (
                planner as fd_planner,
            )

            def _fd_fail(msg: str) -> None:
                _revert()
                raise ValueError(f"Failed to activate cluster: {msg}")

            hosts: dict[str, builtins.list] = {}
            host_fd: dict[str, int] = {}
            for node in online_nodes:
                if node.failure_domain < 0:
                    _fd_fail(f"node {node.get_id()} has no failure-domain id; "
                             f"all nodes need one on this cluster")
                hosts.setdefault(node.mgmt_ip, []).append(node)
                if host_fd.setdefault(node.mgmt_ip, node.failure_domain) != node.failure_domain:
                    _fd_fail(f"host {node.mgmt_ip} spans failure domains "
                             f"{host_fd[node.mgmt_ip]} and {node.failure_domain}; "
                             f"a host must sit entirely in one domain")

            # Sync replication: local roles never cross a site, so the domain
            # rules and the rotation hold per site (one group elsewhere).
            site_of_host = {n.mgmt_ip: n.site if cluster.sync_replication else ""
                            for n in online_nodes}
            for site in sorted(set(site_of_host.values())):
                def _on_site(msg: str, site=site) -> str:
                    return f"site {site}: {msg}" if site else msg

                site_hosts = [ip for ip in hosts if site_of_host[ip] == site]
                fd_host_counts = Counter(host_fd[ip] for ip in site_hosts)
                # See fd_activation_domain_count_violation's docstring: npcs+2
                # domains, not just the bare rotation-correctness minimum, so a
                # later single add/remove has a spare candidate instead of
                # stranding another node's secondary/tertiary with none at all.
                # This also subsumes the plain "at least two domains" floor.
                domain_count_violation = fd_planner.fd_activation_domain_count_violation(
                    cluster.distr_npcs, len(fd_host_counts), ndcs=cluster.distr_ndcs,
                    site_bound=bool(cluster.stretched_control_plane and not cluster.sync_replication))
                if domain_count_violation:
                    _fd_fail(_on_site(domain_count_violation))
                if len(set(fd_host_counts.values())) != 1:
                    _fd_fail(_on_site(
                        f"failure domains must hold an EQUAL number of hosts at "
                        f"activation; current split: "
                        f"{ {fd: fd_host_counts[fd] for fd in sorted(fd_host_counts)} }. "
                        f"Add or remove hosts to balance the domains, then activate."))
                if cluster.ha_type == "ha":
                    host_order = fd_planner.fd_interleaved_host_order(
                        [(ip, host_fd[ip]) for ip in site_hosts])
                    topology = [[n.get_id() for n in hosts[ip]] for ip in host_order]
                    try:
                        site_layout = fd_planner.rotation_layout(
                            topology, cluster.max_fault_tolerance)
                    except ValueError as e:
                        _fd_fail(_on_site(f"cannot build the failure-domain rotation: {e}"))
                    violations = fd_planner.compute_fd_layout_violations(
                        topology, cluster.max_fault_tolerance,
                        {n.get_id(): n.failure_domain for n in online_nodes},
                        layout=site_layout)
                    if violations:
                        _fd_fail(_on_site("failure-domain layout invariant violated: "
                                          + "; ".join(violations)))
                    fd_desired_layout.update(site_layout)

    # A site activation writes no physical label: the layout stays the activated one.
    for node in (online_nodes if site_activation is None else []):
        if cluster.is_single_node or len(online_nodes) <= 2:
            node.physical_label = 0
        else:
            node.physical_label = storage_node_ops.get_next_physical_device_order(node)
        # Keep the per-device label copies in sync — the distrib cluster map
        # emits dev.physical_label, not the node's, so a stale non-zero copy
        # from node-add would re-enable label anti-affinity in the data plane.
        for dev in node.nvme_devices:
            dev.physical_label = node.physical_label
        if single_node_cluster and node.enable_ha_jm and not node.lvstore:
            # Fresh node in a single-node cluster: force the single-journal
            # shape before the LVS is created (jm_vuid=1, no remote JMs). A
            # node that already carries an lvstore keeps its shape.
            logger.info(f"Single-node cluster: disabling HA journaling on node {node.get_id()}")
            node.enable_ha_jm = False
        node.write_to_db()

    # Cluster raw capacity, for the reported cluster_max_size (create_lvstore
    # takes it but sizes its distribs from DISTRIB_SIZE_BYTES instead). The
    # capacity collector has not necessarily run yet on a freshly deployed
    # cluster — a single-node deployment reaches activation seconds after
    # add-node — and the unguarded records[0] aborted activation with a bare
    # "list index out of range". Fall back to the raw device sum.
    records = db_controller.get_cluster_capacity(cluster)
    if records:
        max_size = records[0]['size_total']
    else:
        max_size = raw_device_size
        logger.warning(
            "No cluster capacity record yet (stats collector has not run); "
            "using the raw online-device sum %s as cluster max size", max_size)

    used_nodes_as_sec: builtins.list[str] = []
    used_nodes_as_tertiary: builtins.list[str] = []
    snodes = db_controller.get_storage_nodes_by_cluster_id(cl_id)
    # Process primaries grouped by failure domain. get_secondary_nodes/
    # get_secondary_nodes_2 (and their splice repairs) already sort their own
    # candidate scan by domain, which alone is enough to keep the assignment
    # domain-disjoint when domains are evenly sized. But once any node needs
    # splice-repair (uneven domain sizes, some conflict unavoidable), the
    # repair works off whatever partial assignment already exists -- so which
    # primary gets processed first still changes the outcome. Grouping here
    # too makes the result deterministic instead of order-dependent in that
    # case. A no-op when FD is disabled (all nodes share one failure_domain).
    # Fresh FD+HA activation bypasses this fallback via fd_desired_layout,
    # but reactivation and non-HA/non-fresh paths still rely on it.
    snodes = sorted(snodes, key=lambda n: n.failure_domain)
    # A site activation assigns no role: every LVS keeps its triplets.
    if cluster.ha_type == "ha" and not single_node_cluster and site_activation is None:
        for snode in snodes:
            # Do not assign secondary to removed node
            if snode.status == StorageNode.STATUS_REMOVED:
                continue
            if snode.is_secondary_node:  # pass
                continue
            if snode.secondary_node_id:
                sec_node = db_controller.get_storage_node_by_id(snode.secondary_node_id)
                sec_node.lvstore_stack_secondary = snode.get_id()
                sec_node.write_to_db()
                used_nodes_as_sec.append(snode.secondary_node_id)
            else:
                if snode.get_id() in fd_desired_layout:
                    # FD-interleaved rotation (fresh FD activation): the
                    # secondary is cross-domain by construction.
                    secondary_nodes = [fd_desired_layout[snode.get_id()][0]]
                else:
                    secondary_nodes = storage_node_ops.get_secondary_nodes(snode)
                if secondary_nodes:
                    snode = db_controller.get_storage_node_by_id(snode.get_id())
                    snode.secondary_node_id = secondary_nodes[0]
                    snode.write_to_db()
                    sec_node = db_controller.get_storage_node_by_id(snode.secondary_node_id)
                    sec_node.lvstore_stack_secondary = snode.get_id()
                    sec_node.write_to_db()
                elif not storage_node_ops.splice_stranded_secondary(snode):
                    # get_secondary_nodes()'s greedy walk closed a cycle that
                    # excludes this node, and there isn't even one existing
                    # pairing left to splice it into (only possible this early
                    # in the pass, before 2+ pairings exist).
                    _revert()
                    raise ValueError("Failed to activate cluster, No enough secondary nodes")
                snode = db_controller.get_storage_node_by_id(snode.get_id())
                used_nodes_as_sec.append(snode.secondary_node_id)

            # Assign second secondary when max_fault_tolerance >= 2
            if cluster.max_fault_tolerance >= 2 and not snode.tertiary_node_id:
                snode = db_controller.get_storage_node_by_id(snode.get_id())
                sec_node = db_controller.get_storage_node_by_id(snode.secondary_node_id)
                if fd_desired_layout.get(snode.get_id(), ("", ""))[1]:
                    # FD-interleaved rotation: tertiary from the same
                    # deterministic layout as the secondary above.
                    secondary_nodes_2 = [fd_desired_layout[snode.get_id()][1]]
                else:
                    secondary_nodes_2 = storage_node_ops.get_secondary_nodes_2(
                        snode,
                        exclude_ids=[snode.secondary_node_id] + used_nodes_as_tertiary,
                        exclude_mgmt_ips=[sec_node.mgmt_ip],
                        exclude_failure_domains=[sec_node.failure_domain],
                        exclude_physical_labels=[sec_node.physical_label],
                    )
                if secondary_nodes_2:
                    snode.tertiary_node_id = secondary_nodes_2[0]
                    snode.write_to_db()
                    sec_node_2 = db_controller.get_storage_node_by_id(snode.tertiary_node_id)
                    sec_node_2.lvstore_stack_tertiary = snode.get_id()
                    sec_node_2.write_to_db()
                elif not storage_node_ops.splice_stranded_tertiary(snode):
                    # get_secondary_nodes_2()'s greedy walk closed a cycle that
                    # excludes this node, and there isn't even one existing
                    # tertiary pairing left to splice it into.
                    _revert()
                    raise ValueError("Failed to activate cluster, not enough nodes for dual fault tolerance")
                snode = db_controller.get_storage_node_by_id(snode.get_id())
                used_nodes_as_tertiary.append(snode.tertiary_node_id)

        # Multi-attach cluster with an array: present every owner's LUN to
        # its new secondary / tertiary (a no-op on every other cluster).
        array_controller.reconcile_after_role_change(cl_id)

        # Sync replication: every LVS also gets its remote triplet on the other
        # site. Refs a re-activation finds are kept; missing ones are picked.
        if cluster.sync_replication:
            owner_ids = [n.get_id() for n in db_controller.get_storage_nodes_by_cluster_id(cl_id)
                         if n.status != StorageNode.STATUS_REMOVED and not n.is_secondary_node
                         and n.secondary_node_id]
            try:
                storage_node_ops.assign_remote_triplets(cluster, owner_ids)
            except RemoteTripletPlacementError as e:
                _revert()
                raise ValueError(f"Failed to activate cluster: {e}") from e

    # Pass 1: bring up the primary LVS on every online primary node.
    #
    # Re-activation (recreate_lvstore, activation_mode=True) only touches the
    # node being recreated plus RPCs to its peers, and every worker operates on
    # a distinct node — safe to fan out (bounded pool). A fresh create_lvstore
    # additionally writes its secondary/tertiary records (full-object
    # read-modify-write), and in a cross-pair layout the same record is
    # written both as "own" by its create and as "sec" by its partner's —
    # so creates fan out on the pool too, serializing only creates whose
    # touched-record sets intersect (per-node locks taken in sorted order,
    # the Pass 3 pattern). The old fully-serial loop cost ~40s x n — 22 min
    # at n=32, the dominant cost of a fresh activation (2026-07-13 audit).
    # Port allocation inside create_lvstore is separately serialized by
    # storage_node_ops._lvstore_port_alloc_lock.
    _checkpoint()
    snodes = db_controller.get_storage_nodes_by_cluster_id(cl_id)
    snode_status = {n.get_id(): n.status for n in snodes}
    node_site = {n.get_id(): n.site for n in snodes}
    # Site activation: the nodes of its site it builds on, those ONLINE now.
    site_ids = {n.get_id() for n in snodes if site and n.site == site
                and n.status == StorageNode.STATUS_ONLINE}

    def _pass1_builder_id(owner) -> str:
        """The node Pass 1 builds ``owner``'s LVS leader on
        (storage_node_ops.activation_leader_builder_id). On a site activation
        none ("") for an LVS being moved: its instances on the site come back
        as non-leaders next to the triplet that serves it, by main's restart
        path, as _recreate_all_lvstores_serial rebuilds it at a restart."""
        if (site_activation is not None
                and owner.lvs_active_site.startswith(storage_node_ops.LVS_MOVING_PREFIX)):
            return ""
        return storage_node_ops.activation_leader_builder_id(owner)

    def _led_from_site(owner) -> bool:
        return node_site.get(_pass1_builder_id(owner)) == site

    if site_activation is not None:
        held_status.update({n.get_id(): n.lvstore_status for n in snodes
                            if n.lvstore and not n.is_secondary_node and n.site != site
                            and _led_from_site(n)})
    pass1_recreate_ids: builtins.list[str] = []
    pass1_create_ids: builtins.list[str] = []
    # Owner -> the node that builds its LVS leader (the owner itself, or on a
    # sync-replication cluster the primary of its remote triplet when the LVS
    # is led from there: storage_node_ops.activation_leader_builder_id).
    pass1_builders: dict[str, str] = {}
    for snode in snodes:
        if snode.is_secondary_node:  # pass
            continue
        if snode.status == StorageNode.STATUS_REMOVED:
            continue
        # Re-read node fresh before lvstore creation to avoid writing stale fields
        # (previous create_lvstore calls may have modified this node as a secondary)
        snode = db_controller.get_storage_node_by_id(snode.get_id())
        if snode.lvstore and force_lvstore_create is False:
            builder_id = _pass1_builder_id(snode)
            if snode_status.get(builder_id) != StorageNode.STATUS_ONLINE:
                continue
            if site_activation is not None and builder_id not in site_ids:
                continue        # led from the other site: its leader serves
            pass1_recreate_ids.append(snode.get_id())
            pass1_builders[snode.get_id()] = builder_id
        elif snode.status == StorageNode.STATUS_ONLINE and site_activation is None:
            pass1_create_ids.append(snode.get_id())

    def _set_lvstore_status(node_id, value) -> None:
        # Atomic: full-object writes of node records race concurrent
        # parallel-pass workers AND phase transitions on the same record —
        # a stale copy written back resurrects a just-cleared restart phase
        # (observed twice on fresh activation, 2026-07-10 20:22 soak run).
        node = db_controller.get_storage_node_by_id(node_id)
        db_controller.atomic_update(
            node, lambda n, v=value: setattr(n, "lvstore_status", v))

    def _fail_site_owner(owner_id) -> None:
        # Site activation: an owner on the site ends failed after its own
        # failure, whatever the exit; a held owner is restored instead.
        if site_activation is not None and owner_id not in held_status:
            _set_lvstore_status(owner_id, "failed")

    def _finish_pass1_node(node_id, ret) -> None:
        if node_id in held_status:
            # Site activation: the owner serves on the other site; its status
            # is restored, never set here.
            if not ret:
                logger.error(f"Failed to restore the leader of the lvstore of node {node_id}")
                _revert()
                raise ValueError("Failed to activate cluster")
            return
        if ret:
            _set_lvstore_status(node_id, "ready")

            # Create S3 bdev for backup support (only if backup is configured;
            # a remote-led LVS's owner may be offline)
            if cluster.backup_config:
                snode = db_controller.get_storage_node_by_id(node_id)
                if snode.status == StorageNode.STATUS_ONLINE:
                    backup_device.create_s3_bdev(snode, cluster.get_backup_config())

        else:
            _set_lvstore_status(node_id, "failed")
            logger.error(f"Failed to restore lvstore on node {node_id}")
            _revert()
            raise ValueError("Failed to activate cluster")

    site_kwargs = {"site_activation": site_activation} if site_activation is not None else {}

    def _recreate_primary_lvs(owner_id):
        snode = db_controller.get_storage_node_by_id(owner_id)
        builder_id = pass1_builders[owner_id]
        if builder_id == owner_id:
            logger.warning(f"Node {owner_id} already has lvstore {snode.lvstore}")
            return storage_node_ops.recreate_lvstore(snode, activation_mode=True, **site_kwargs)
        # Sync replication: led from its remote triplet - the leader is built
        # on that triplet's primary, every other instance (the owner included)
        # comes back non-leader in Pass 2.
        builder = db_controller.get_storage_node_by_id(builder_id)
        logger.warning("LVS %s is led from site %s: leader rebuilt on %s", snode.lvstore,
                       builder.site, builder_id)
        return storage_node_ops.recreate_lvstore(builder, lvs_primary=snode, activation_mode=True,
                                                 **site_kwargs)

    # One worker per builder node: the leader rebuilds one SPDK hosts (its
    # own LVS, and the remote-led LVS whose active primary it is) run one
    # after the other; different nodes stay parallel.
    pass1_groups: dict[str, builtins.list[str]] = {}
    for owner_id in pass1_recreate_ids:
        pass1_groups.setdefault(pass1_builders[owner_id], []).append(owner_id)

    def _recreate_builder_group(builder_id):
        out: dict[str, t.Any] = {}
        for owner_id in pass1_groups[builder_id]:
            try:
                _checkpoint()
                out[owner_id] = (_recreate_primary_lvs(owner_id), None)
            except Exception as e:
                out[owner_id] = (None, e)
                break
        return out

    if pass1_recreate_ids:
        pass1_results: dict[str, t.Any] = {}
        pass1_errors: builtins.list[ValueError] = []
        pass1_cancelled: builtins.list[Exception] = []
        workers = min(constants.CLUSTER_ACTIVATION_MAX_PARALLEL_NODES, len(pass1_groups))
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="activate-p1") as pool:
            group_futures = [pool.submit(_recreate_builder_group, bid) for bid in pass1_groups]
            for group_future in as_completed(group_futures):
                for owner_id, (result, error) in group_future.result().items():
                    if error is None:
                        pass1_results[owner_id] = result
                    elif isinstance(error, src.SiteActivationCancelled):
                        pass1_cancelled.append(error)
                    elif isinstance(error, storage_node_ops.LVSRestartRequiredError):
                        logger.error(error)
                        _fail_site_owner(owner_id)
                        pass1_errors.append(ValueError(
                            f"Failed to activate cluster: node {error.node_id} holds "
                            f"partial state for LVS {error.lvs_name} that examine could "
                            f"not recover. Restart node {error.node_id} before activating."))
                    else:
                        logger.error(error)
                        _fail_site_owner(owner_id)
                        pass1_errors.append(ValueError("Failed to activate cluster"))
        if pass1_cancelled:
            _revert()
            raise pass1_cancelled[0]
        if pass1_errors:
            _revert()
            raise pass1_errors[0]
        for node_id in pass1_recreate_ids:
            _finish_pass1_node(node_id, pass1_results.get(node_id))
        _restore_held_status()

    if pass1_create_ids:
        # Lock set per create = the records create_lvstore writes: the node
        # itself plus its secondary/tertiary (and on a sync cluster the members
        # of its remote triplet). Locks are acquired in sorted-id order so two
        # creates with intersecting sets serialize deadlock-free while disjoint
        # pairs run concurrently.
        pass1_create_lock_ids: dict[str, builtins.list[str]] = {}
        pass1_create_locks: dict[str, threading.Lock] = {}
        for nid in pass1_create_ids:
            n = db_controller.get_storage_node_by_id(nid)
            touched = {nid}
            for peer_id in (n.secondary_node_id, n.tertiary_node_id,
                            *storage_node_ops.remote_triplet_refs(n)):
                if peer_id:
                    touched.add(peer_id)
            pass1_create_lock_ids[nid] = sorted(touched)
            for lid in pass1_create_lock_ids[nid]:
                pass1_create_locks.setdefault(lid, threading.Lock())

        def _create_primary_lvs(node_id):
            locks = [pass1_create_locks[lid] for lid in pass1_create_lock_ids[node_id]]
            for lk in locks:
                lk.acquire()
            try:
                snode = db_controller.get_storage_node_by_id(node_id)
                return storage_node_ops.create_lvstore(
                    snode, cluster.distr_ndcs, cluster.distr_npcs, cluster.distr_bs,
                    cluster.distr_chunk_bs, cluster.page_size_in_blocks, max_size)
            finally:
                for lk in reversed(locks):
                    lk.release()

        create_results: dict[str, t.Any] = {}
        create_errors: builtins.list[ValueError] = []
        workers = min(constants.CLUSTER_ACTIVATION_MAX_PARALLEL_NODES, len(pass1_create_ids))
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="activate-p1c") as pool:
            futures = {pool.submit(_create_primary_lvs, nid): nid for nid in pass1_create_ids}
            for future in as_completed(futures):
                node_id = futures[future]
                try:
                    create_results[node_id] = future.result()
                except Exception as e:
                    logger.error(e)
                    create_errors.append(ValueError("Failed to activate cluster"))
        if create_errors:
            _revert()
            raise create_errors[0]
        for node_id in pass1_create_ids:
            _finish_pass1_node(node_id, create_results.get(node_id))

    # Pass 2: Recreate secondary/tertiary LVS on every node that participates
    # as a non-leader for another node's LVS. In a ring topology (FTT=2 with
    # 6 nodes) every node is both a primary AND a secondary/tertiary — the old
    # is_secondary_node filter only matched dedicated secondary-only nodes,
    # skipping the ring participants entirely. On a sync-replication cluster
    # that includes the remote-triplet instances.
    _checkpoint()
    snodes = db_controller.get_storage_nodes_by_cluster_id(cl_id)

    def _pass2_owners(snode) -> builtins.list[StorageNode]:
        """The LVS ``snode`` rebuilds as a non-leader: the ones it hosts as a
        secondary / tertiary / remote-triplet member, and - sync replication -
        its own when that is led from its remote triplet (or, on a site
        activation, being moved); never one whose leader Pass 1 built on
        ``snode`` itself."""
        owners = storage_node_ops.hosted_lvs_owners(snode, db_controller)
        if snode.lvstore and not snode.is_secondary_node and _pass1_builder_id(snode) != snode.get_id():
            owners = [snode, *owners]
        return [o for o in owners if _pass1_builder_id(o) != snode.get_id()]

    pass2_ids: builtins.list[str] = []
    # Site activation: the nodes of its site Pass 2 runs on - ONLINE now and
    # when Pass 1 took its node set; the record is cleared only for them.
    built_ids: builtins.set[str] = builtins.set()
    for snode in snodes:
        if snode.status != StorageNode.STATUS_ONLINE:
            continue
        if site_activation is not None:
            if snode.get_id() not in site_ids:
                continue
            built_ids.add(snode.get_id())
        if _pass2_owners(snode):
            pass2_ids.append(snode.get_id())

    # Workers fan out per non-leader node, but work on the SAME primary must
    # never interleave: with FTT=2 a primary's LVS is recreated on both its
    # secondary and tertiary, and the leader port-block plus the
    # lvstore_status writes on that primary are not concurrency-safe.
    # Pre-created per-primary locks serialize exactly that, nothing more.
    pass2_primary_locks: dict[str, threading.Lock] = {}
    for node_id in pass2_ids:
        for p in _pass2_owners(db_controller.get_storage_node_by_id(node_id)):
            pass2_primary_locks.setdefault(p.get_id(), threading.Lock())

    # Site activation: the rebuilds next to a leader that serves from the other
    # site run one at a time (each one port-blocks that leader).
    serving_leader_lock = threading.Lock()
    pass2_failed: builtins.set[str] = builtins.set()

    @contextlib.contextmanager
    def _held_owner_window(owner_id):
        # Site activation: an owner that serves from the other site carries
        # the in_creation marker of one Pass 2 rebuild only - the storage-node
        # monitor skips an in_creation node.
        try:
            yield
        finally:
            if owner_id in held_status:
                _restore_lvstore_statuses({owner_id: held_status[owner_id]})

    def _recreate_non_leader_lvs(node_id) -> bool:
        snode = db_controller.get_storage_node_by_id(node_id)
        primary_nodes = _pass2_owners(snode)
        logger.info(f"recreating secondary/tertiary LVS on node {node_id}")
        ret = True
        for primary_node in primary_nodes:
            _checkpoint()
            if site_activation is not None and not _led_from_site(primary_node):
                with serving_leader_lock:
                    _checkpoint()
                    if not _rebuild_next_to_serving_leader(snode, primary_node):
                        ret = False
                continue
            with pass2_primary_locks[primary_node.get_id()], _held_owner_window(primary_node.get_id()):
                _checkpoint()
                # Re-read under the lock: a peer worker (the other non-leader of
                # this primary) may have written lvstore_status meanwhile.
                # Atomic: a full-object write here races the primary's OWN
                # pass-2 worker transitioning restart phases on the same
                # record — writing a stale copy back resurrects a cleared
                # phase (stale-phase generator, 2026-07-10).
                primary_node = db_controller.get_storage_node_by_id(primary_node.get_id())
                db_controller.atomic_update(
                    primary_node,
                    lambda n: setattr(n, "lvstore_status", "in_creation"))

                # On re-activation the primary's LVS is still alive and serving
                # client I/O — snode's examine of its non-leader raid0 will race
                # the leader's blob-metadata writes unless we quiesce the leader
                # first. We do this with a firewall-only port-block on the leader:
                # it has no effect on a peer whose service isn't listening (per
                # design, safe even when peer stacks aren't fully built yet) but
                # it stops the live leader from issuing writes that race the
                # examine. We deliberately do NOT switch the helper out of
                # activation_mode here: that would enable peer leader/distrib/
                # lvstore/hublvol RPCs which presume the peer's full stack is up.
                # The leader Pass 1 built: the owner, or the active remote
                # primary of a remote-led LVS (sync replication).
                leader_node = db_controller.get_storage_node_by_id(
                    storage_node_ops.activation_leader_builder_id(primary_node))
                leader_blocked = False
                leader_port = None
                if not is_fresh_activation and leader_node.status == StorageNode.STATUS_ONLINE:
                    try:
                        leader_port = leader_node.get_lvol_subsys_port(primary_node.lvstore)
                        leader_node.rpc_client(timeout=3, retry=1).nvmf_port_block(leader_port)
                        tcp_ports_events.port_deny(leader_node, leader_port)
                        leader_blocked = True
                        time.sleep(0.5)
                    except Exception as e:
                        logger.warning(
                            "Re-activation: port-block on leader %s for %s failed: %s — "
                            "proceeding without block (secondary examine may race live leader writes)",
                            leader_node.get_id(), primary_node.lvstore, e)

                try:
                    try:
                        r = storage_node_ops.recreate_lvstore_on_non_leader(
                            snode, leader_node, primary_node, activation_mode=True)
                    except storage_node_ops.LVSRestartRequiredError as e:
                        logger.error(e)
                        raise ValueError(
                            f"Failed to activate cluster: node {e.node_id} holds "
                            f"partial state for LVS {e.lvs_name} (non-leader). "
                            f"Restart node {e.node_id} before activating.")
                finally:
                    if leader_blocked:
                        try:
                            leader_node.rpc_client(timeout=3, retry=1).nvmf_port_unblock(leader_port)
                            tcp_ports_events.port_allowed(leader_node, leader_port)
                        except Exception as ue:
                            logger.error(
                                "Failed to unblock leader %s:%s after non-leader recreate: %s — scheduling port_allow",
                                leader_node.get_id(), leader_port, ue)
                            try:
                                tasks_controller.add_port_allow_task(
                                    leader_node.cluster_id, leader_node.get_id(), leader_port)
                            except Exception as se:
                                logger.error("Failed to schedule port_allow fallback: %s", se)
            if not r:
                ret = False

        if ret:
            _set_lvstore_status(node_id, "ready")
        else:
            _set_lvstore_status(node_id, "failed")
            logger.error(f"Failed to restore lvstore on node {node_id}")
            raise ValueError("Failed to activate cluster")
        return True

    def _recreate_site_non_leader_lvs(node_id) -> bool:
        """Site activation: a node whose own Pass 2 fails ends failed, whatever
        the exit; a cancellation is no failure of the node."""
        failed = True
        try:
            _recreate_non_leader_lvs(node_id)
            failed = False
            return True
        except src.SiteActivationCancelled:
            failed = False
            raise
        finally:
            if failed:
                pass2_failed.add(node_id)
                _set_lvstore_status(node_id, "failed")

    if pass2_ids:
        pass2_errors: builtins.list[ValueError] = []
        pass2_cancelled: builtins.list[Exception] = []
        pass2_worker = _recreate_non_leader_lvs if site_activation is None else _recreate_site_non_leader_lvs
        workers = min(constants.CLUSTER_ACTIVATION_MAX_PARALLEL_NODES, len(pass2_ids))
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="activate-p2") as pool:
            futures = {pool.submit(pass2_worker, nid): nid for nid in pass2_ids}
            for future in as_completed(futures):
                try:
                    future.result()
                except src.SiteActivationCancelled as e:
                    pass2_cancelled.append(e)
                except ValueError as e:
                    pass2_errors.append(e)
                except Exception as e:
                    logger.error(e)
                    pass2_errors.append(ValueError("Failed to activate cluster"))
        # A later rebuild writes its owner ``ready`` (the non-leader rebuild's
        # own status write): a node that failed its own Pass 2 stays failed.
        for node_id in pass2_failed:
            _set_lvstore_status(node_id, "failed")
        # Site activation: every rebuild window of Pass 2 is closed. An owner
        # a peer's worker marked ``in_creation`` after the owner's own worker
        # had ended (only that one resets it) gets its outcome.
        for node_id in built_ids - pass2_failed:
            if db_controller.get_storage_node_by_id(node_id).lvstore_status == "in_creation":
                _set_lvstore_status(node_id, "ready")
        if pass2_cancelled:
            _revert()
            raise pass2_cancelled[0]
        if pass2_errors:
            _revert()
            raise pass2_errors[0]
    _restore_held_status()

    # --- Pass 3: Create hublvols and cross-connections ---
    # All lvstores (primary + secondary/tertiary) are now up. Safe to create
    # hublvols and connect peers. This mirrors the logic in create_lvstore()
    # lines 5350-5379 and must tolerate offline nodes (FTT=1 or FTT=2).
    snodes = db_controller.get_storage_nodes_by_cluster_id(cl_id)
    _checkpoint()
    pass3_ids = [n.get_id() for n in snodes
                 if not n.is_secondary_node and n.status == StorageNode.STATUS_ONLINE
                 and storage_node_ops.activation_leader_builder_id(n) == n.get_id()]
    if site_activation is not None:
        # Site activation: only the LVS led from its site (Pass 1's key).
        pass3_ids = [owner_id for owner_id, builder_id in pass1_builders.items()
                     if builder_id == owner_id]
    # Sync replication: an LVS led from its remote triplet gets its hublvol on
    # that triplet's primary (the leader Pass 1 built), whatever the owner's
    # own status.
    pass3_remote_ids = [owner_id for owner_id, builder_id in pass1_builders.items()
                        if builder_id != owner_id]

    # Workers fan out per primary, but a node may serve as secondary/tertiary
    # for several primaries: hublvol create/connect mutates DB state on both
    # the primary and its peers, so each worker holds the locks of every node
    # it touches. Locks are pre-created and acquired in sorted-id order so two
    # workers sharing a peer cannot deadlock.
    pass3_node_locks: dict[str, threading.Lock] = {
        n.get_id(): threading.Lock() for n in snodes}

    def _wire_hublvols(node_id) -> None:
        snode = db_controller.get_storage_node_by_id(node_id)

        secondary_ids = []
        if snode.secondary_node_id:
            secondary_ids.append(snode.secondary_node_id)
        if snode.tertiary_node_id:
            secondary_ids.append(snode.tertiary_node_id)

        if not secondary_ids:
            return

        held: builtins.list[threading.Lock] = []
        try:
            for nid in sorted({node_id, *secondary_ids}):
                lock = pass3_node_locks.setdefault(nid, threading.Lock())
                lock.acquire()
                held.append(lock)

            # Create hublvol on primary
            try:
                if not snode.recreate_hublvol():
                    logger.error("Failed to recreate hublvol on %s", node_id)
            except Exception as e:
                logger.error("Error creating hublvol on %s: %s", node_id, e)

            # Create secondary hublvol on sec_1 (for tertiary multipath
            # failover). sec_1 is the CONFIGURED secondary — never
            # secondary_ids[0], which is the tertiary whenever
            # secondary_node_id is unset (e.g. demoted after a failover).
            sec1 = None
            if snode.secondary_node_id:
                sec1 = db_controller.get_storage_node_by_id(snode.secondary_node_id)
            if sec1 and sec1.status == StorageNode.STATUS_ONLINE:
                try:
                    snode = db_controller.get_storage_node_by_id(node_id)
                    sec1.create_secondary_hublvol(snode, cluster.nqn)
                except Exception as e:
                    logger.error("Error creating secondary hublvol on sec_1 %s: %s", sec1.get_id(), e)

            # Connect each secondary/tertiary to primary's hublvol
            for sec_node_id in secondary_ids:
                sec_node = db_controller.get_storage_node_by_id(sec_node_id)
                if sec_node.status != StorageNode.STATUS_ONLINE:
                    continue
                try:
                    # Brief settle beat before the connect; connect_to_hublvol
                    # itself retries via the reconnect coordinator, so a full
                    # 1s per edge was pure serial latency across the pass.
                    time.sleep(0.2)
                    # Role and failover from topology, never list position:
                    # with secondary_node_id unset the tertiary sits at
                    # index 0 and an index rule marks it "secondary" — a
                    # duplicate secondary role on the LVS (recurred in
                    # mass_create_delete_k8s 2026-07-14; each LVS must hold
                    # a unique role per node).
                    is_tert = sec_node_id == snode.tertiary_node_id
                    failover_node = sec1 if is_tert and sec1 and sec1.status == StorageNode.STATUS_ONLINE else None
                    sec_role = "tertiary" if is_tert else "secondary"
                    sec_node.connect_to_hublvol(snode, failover_node=failover_node, role=sec_role)
                except Exception as e:
                    logger.error("Error connecting %s to hublvol on %s: %s", sec_node.get_id(), node_id, e)
        finally:
            for lock in reversed(held):
                lock.release()

    # Sync replication: what Pass 3 could not wire for a remote-led LVS. Unlike
    # the home-led wiring below it fails the activation: nothing repairs the
    # redirect of a remote follower later, and the site rule would open its
    # paths (Pass 4, then the lvol monitor's ANA self-heal) without one.
    pass3_remote_failures: builtins.list[str] = []

    def _wire_remote_led_hublvols(owner_id) -> None:
        """Pass 3 for an LVS led from its remote triplet: the hublvol on the
        leader (adopted: the LVS metadata is the owner's), the secondary
        hublvol on the triplet's secondary, and the triplet's secondary /
        tertiary connected to it. The home triplet gets none (a hublvol never
        crosses a site). A failed adoption or a follower connect that does
        not succeed is recorded in ``pass3_remote_failures``, which fails the
        activation."""
        owner = db_controller.get_storage_node_by_id(owner_id)
        leader_id, sec_id, tert_id = storage_node_ops.remote_triplet_refs(owner)
        held: builtins.list[threading.Lock] = []
        try:
            for nid in sorted({n for n in (leader_id, sec_id, tert_id) if n}):
                lock = pass3_node_locks.setdefault(nid, threading.Lock())
                lock.acquire()
                held.append(lock)
            leader = db_controller.get_storage_node_by_id(leader_id)
            try:
                leader.adopt_hublvol(owner, cluster.nqn)
            except Exception as e:
                logger.error("Error adopting hublvol of %s on %s: %s", owner.lvstore, leader_id, e)
                pass3_remote_failures.append(f"{owner.lvstore}: hublvol on {leader_id}: {e}")
                return
            sec1 = db_controller.get_storage_node_by_id(sec_id) if sec_id else None
            sec1_online = bool(sec1 and sec1.status == StorageNode.STATUS_ONLINE)
            if sec1_online and sec1 is not None:
                try:
                    sec1.create_secondary_hublvol(owner, cluster.nqn)
                except Exception as e:
                    logger.error("Error creating secondary hublvol of %s on %s: %s",
                                 owner.lvstore, sec_id, e)
            for peer_id, role in ((sec_id, "secondary"), (tert_id, "tertiary")):
                if not peer_id:
                    continue
                peer = db_controller.get_storage_node_by_id(peer_id)
                if peer.status != StorageNode.STATUS_ONLINE:
                    continue
                failover = sec1 if role == "tertiary" and sec1_online else None
                try:
                    time.sleep(0.2)
                    connected = peer.connect_to_hublvol(leader, failover_node=failover, role=role,
                                                        lvs_node=owner)
                except Exception as e:
                    logger.error("Error connecting %s to hublvol of %s on %s: %s", peer_id,
                                 owner.lvstore, leader_id, e)
                    connected = False
                if not connected:
                    pass3_remote_failures.append(f"{owner.lvstore}: {peer_id} not connected to "
                                                 f"the hublvol on {leader_id}")
        finally:
            for lock in reversed(held):
                lock.release()

    pass3_work = [(_wire_hublvols, nid) for nid in pass3_ids] + \
        [(_wire_remote_led_hublvols, oid) for oid in pass3_remote_ids]
    if pass3_work:
        workers = min(constants.CLUSTER_ACTIVATION_MAX_PARALLEL_NODES, len(pass3_work))
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="activate-p3") as pool:
            pass3_futures = {pool.submit(fn, nid): (fn, nid) for fn, nid in pass3_work}
            for future in as_completed(pass3_futures):
                try:
                    future.result()
                except Exception as e:
                    # Same tolerance as the sequential loop: hublvol wiring
                    # errors are logged, not fatal to activation - except for
                    # a remote-led LVS (pass3_remote_failures).
                    logger.error("Pass 3 hublvol wiring worker failed: %s", e)
                    fn, nid = pass3_futures[future]
                    if fn is _wire_remote_led_hublvols:
                        pass3_remote_failures.append(f"{nid}: {e}")
    if pass3_remote_failures:
        logger.error("Pass 3: remote-led LVS not wired: %s", pass3_remote_failures)
        _revert()
        raise ValueError(f"Failed to activate cluster: {pass3_remote_failures[0]}")

    # Class ids are not renumbered here: volumes store them, and classes can
    # be added and removed on an active cluster (qos_controller.set_config),
    # so a re-activation must not move them. Weights are sent always: the
    # replication service class has a share even without user classes.
    # (A site activation leaves the QoS alone: the restart of each of its
    # nodes set the weights there.)
    if site_activation is None:
        logger.info("Setting Alcemls QOS weights")
        qos_controller.push_qos_weights(cl_id)

    # Start JC compression on each node -- on every activation, not only the
    # first one: re-activating a suspended cluster restarts SPDK on its nodes,
    # and a fresh JC context starts with compression suspended. The release-
    # upgrade hold is applied inside storage_node_ops.resume_jc_compression.
    for node in db_controller.get_storage_nodes_by_cluster_id(cl_id):
        if node.status == StorageNode.STATUS_ONLINE:
            storage_node_ops.resume_jc_compression(node, node.jm_vuid)

    if not cluster.cluster_max_size and site_activation is None:
        cluster = db_controller.get_cluster_by_id(cl_id)
        cluster.cluster_max_size = max_size
        cluster.cluster_max_devices = dev_count
        cluster.cluster_max_nodes = len(online_nodes)
        cluster.write_to_db(db_controller.kv_store)

    if site_activation is not None:
        # Site activation, before its paths open: the JM mesh repaired best
        # effort (a re-activation: warn only), then the record cleared.
        if cluster.ha_type == "ha" and not single_node_cluster:
            jm_problems = storage_node_ops.verify_jm_mesh_coverage(cl_id, repair=True)
            if jm_problems:
                logger.warning("JM mesh coverage incomplete on the activation of site %s: %s",
                               site, "; ".join(jm_problems))
        _checkpoint()
        record_problems = src.record_site_return(cl_id, site, site_activation.token, built_ids)
        if record_problems:
            raise ValueError(f"Failed to activate site {site}: " + "; ".join(record_problems))
        _checkpoint()

    # --- Pass 4: open client IO only now, with correct ANA ---
    # Pass 1/2 created every client-facing listener INACCESSIBLE so no client IO
    # could flow while lvstores were coming up and before Pass 3 wired the
    # hublvol redirects. Now that redirects are connected and leadership is
    # settled, flip each listener to its correct ANA state: optimized on the
    # LVS's primary, non_optimized on its secondary/tertiary. Only after this do
    # we set the cluster ACTIVE — so clients never resume IO against a primary
    # whose redirect to its peers isn't established (which is what produced the
    # mid-activation writer-conflict / EIO).
    # ANA flips are RPC-only (no DB writes) so the per-primary workers need no
    # locks; different primaries touch different subsystems even when they
    # share a secondary node.
    # Sync replication: a remote-led LVS whose owner is offline is opened too
    # (its active triplet is up); every path follows the site rule.
    pass4_ids = [n.get_id() for n in db_controller.get_storage_nodes_by_cluster_id(cl_id)
                 if not n.is_secondary_node and (n.status == StorageNode.STATUS_ONLINE
                                                  or n.get_id() in pass3_remote_ids)]
    if site_activation is not None:
        # Site activation: the owners of the LVS led from its site (Pass 1's
        # key); the ANA site rule opens the site now that its record is gone.
        pass4_ids = builtins.list(pass1_builders)
    if pass4_ids:
        workers = min(constants.CLUSTER_ACTIVATION_MAX_PARALLEL_NODES, len(pass4_ids))
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="activate-p4") as pool:
            for future in as_completed({pool.submit(_activation_open_node_ana, nid) for nid in pass4_ids}):
                try:
                    future.result()
                except Exception as e:
                    logger.error("Pass 4 ANA worker failed: %s", e)

    if site_activation is not None:
        storage_events.sync_site_returned(db_controller.get_cluster_by_id(cl_id), site)
        logger.info("Site %s activated", site)
        return

    # The cluster is now active and about to serve IO. During node-add the
    # storage MCP was created wide (= parallel-add count) so the first-time
    # CPU-topology reboots happened in one parallel wave rather than a
    # serialized queue. Now narrow it to what the storage can afford to lose
    # together (storage_pool_max_unavailable) so any future
    # MachineConfig/KubeletConfig rollout never reboots more storage workers
    # at once than the data plane can absorb. Done here (success path,
    # before flipping to ACTIVE) so a failed/aborted activation leaves the
    # cluster non-serving with the wide value — harmless, since no data is at
    # risk until it goes ACTIVE.
    utils.set_storage_mcp_max_unavailable(cl_id, storage_pool_max_unavailable(
        cluster, db_controller.get_storage_nodes_by_cluster_id(cl_id),
        _storage_pool_worker_cap(cluster)))

    # JM mesh gate (2026-08-05 incident: nodes joined via add-node retries
    # activated with peers missing their remote_jm controllers — the cluster
    # reported healthy while a third of the journal mesh was unreachable,
    # and the first journal load collapsed n_safe_jms into a cluster-wide
    # JCERR). FRESH activation must not complete over such a hole; a
    # RE-ACTIVATION is a recovery path that may legitimately run with one
    # or two nodes unhealthy, so it repairs best-effort and only warns —
    # the verifier already skips JMs whose owner node is not ONLINE.
    if cluster.ha_type == "ha" and not single_node_cluster:
        jm_problems = storage_node_ops.verify_jm_mesh_coverage(cl_id, repair=True)
        if jm_problems:
            if is_fresh_activation:
                _revert()
                raise ValueError(
                    "Failed to activate cluster: JM mesh coverage incomplete "
                    "(journal quorum would silently run degraded): "
                    + "; ".join(jm_problems))
            logger.warning(
                "JM mesh coverage incomplete on re-activation (continuing — "
                "recovery path): %s", "; ".join(jm_problems))

    _record_activated_nodes(cl_id)
    set_cluster_status(cl_id, Cluster.STATUS_ACTIVE)
    logger.info("Cluster activated successfully")


def cluster_expand(cl_id) -> None:
    cluster = db_controller.get_cluster_by_id(cl_id)

    if cluster.status not in [Cluster.STATUS_ACTIVE, Cluster.STATUS_IN_EXPANSION,
                              Cluster.STATUS_READONLY, Cluster.STATUS_DEGRADED]:
        raise ValueError(f"Cluster status is not expected: {cluster.status}")
    site_activation = activation_gate.site_activation_blocks(cluster)
    if site_activation:
        raise ValueError(f"Failed to expand cluster: {site_activation}")

    ols_status = cluster.status
    set_cluster_status(cl_id, Cluster.STATUS_IN_EXPANSION)

    records = db_controller.get_cluster_capacity(cluster)
    max_size = records[0]['size_total']

    snodes = db_controller.get_storage_nodes_by_cluster_id(cl_id)
    for snode in snodes:
        if snode.status != StorageNode.STATUS_ONLINE or snode.lvstore:  # pass
            continue

        if cluster.ha_type == "ha" and not snode.secondary_node_id:

            secondary_nodes = storage_node_ops.get_secondary_nodes(snode)
            if not secondary_nodes:
                set_cluster_status(cl_id, ols_status)
                raise ValueError("A minimum of 2 new nodes are required to expand cluster")

            snode = db_controller.get_storage_node_by_id(snode.get_id())
            snode.secondary_node_id = secondary_nodes[0]
            snode.write_to_db()

            sec_node = db_controller.get_storage_node_by_id(snode.secondary_node_id)
            sec_node.lvstore_stack_secondary = snode.get_id()
            sec_node.write_to_db()

        if cluster.ha_type == "ha" and cluster.max_fault_tolerance >= 2 and not snode.tertiary_node_id:
            snode = db_controller.get_storage_node_by_id(snode.get_id())
            sec_node = db_controller.get_storage_node_by_id(snode.secondary_node_id)
            # Expansion must honor the same host / failure-domain / physical-label
            # anti-affinity as initial activation: the tertiary has to be
            # disjoint from BOTH the primary and the already-picked secondary.
            # (Previously this used get_secondary_nodes with only the secondary
            # excluded by id, so an expanded cluster could land the tertiary on
            # the secondary's host or domain.)
            secondary_nodes_2 = storage_node_ops.get_secondary_nodes_2(
                snode,
                exclude_ids=[snode.secondary_node_id],
                exclude_mgmt_ips=[sec_node.mgmt_ip],
                exclude_failure_domains=[sec_node.failure_domain],
                exclude_physical_labels=[sec_node.physical_label],
            )
            if not secondary_nodes_2:
                set_cluster_status(cl_id, ols_status)
                raise ValueError("A minimum of 3 new nodes are required to expand cluster with dual fault tolerance")

            snode.tertiary_node_id = secondary_nodes_2[0]
            snode.write_to_db()

            sec_node_2 = db_controller.get_storage_node_by_id(snode.tertiary_node_id)
            sec_node_2.lvstore_stack_tertiary = snode.get_id()
            sec_node_2.write_to_db()

        if cluster.ha_type == "ha":
            # Multi-attach cluster with an array: the new roles' LUN paths.
            array_controller.reconcile_after_role_change(cl_id)

        if cluster.ha_type == "ha" and cluster.sync_replication:
            try:
                storage_node_ops.assign_remote_triplets(cluster, [snode.get_id()])
            except RemoteTripletPlacementError as e:
                set_cluster_status(cl_id, ols_status)
                raise ValueError(f"Failed to expand cluster: {e}") from e
            snode = db_controller.get_storage_node_by_id(snode.get_id())

        ret = storage_node_ops.create_lvstore(snode, cluster.distr_ndcs, cluster.distr_npcs, cluster.distr_bs,
                                              cluster.distr_chunk_bs, cluster.page_size_in_blocks, max_size)
        snode = db_controller.get_storage_node_by_id(snode.get_id())
        if ret:
            snode.lvstore_status = "ready"
            snode.write_to_db()

        else:
            snode.lvstore_status = "failed"
            snode.write_to_db()
            set_cluster_status(cl_id, ols_status)
            raise ValueError("Failed to expand cluster")

    _record_activated_nodes(cl_id)
    set_cluster_status(cl_id, Cluster.STATUS_ACTIVE)
    logger.info("Cluster expanded successfully")


def get_cluster_status(cl_id) -> builtins.list[dict]:
    db_controller.get_cluster_by_id(cl_id)  # ensure exists

    return sorted([
        {
            "UUID": dev.get_id(),
            "Storage ID": dev.cluster_device_order,
            "Physical label": dev.physical_label,
            "Size": utils.humanbytes(dev.size),
            "Hostname": node.hostname,
            "Status": dev.status,
            "IO Error": dev.io_error,
            "Health": dev.health_check
        }
        for node in db_controller.get_storage_nodes_by_cluster_id(cl_id)
        for dev in node.nvme_devices
    ], key=lambda x: x["Storage ID"])


def set_cluster_status(cl_id, status) -> None:
    cluster = db_controller.get_cluster_by_id(cl_id)

    if cluster.status == status:
        return

    # Transactional compare-and-set: concurrent node-adds (now parallel) both
    # call this, and a plain read+write_to_db would clobber any other cluster
    # field a peer updated in between. atomic_update re-reads inside the tx and
    # only writes the status field change.
    captured = {}

    def _mutate(fresh):
        if fresh.status == status:
            return False  # already at target (a peer won the race); don't write
        captured['old'] = fresh.status
        fresh.status = status
        # Track when the cluster enters / leaves IN_ACTIVATION so the
        # storage_node_monitor watchdog can detect a wedged activation and
        # revert it. A half-finished cluster_activate otherwise leaves the
        # cluster stuck in IN_ACTIVATION forever — auto-restart refuses to queue
        # while the cluster is not SUSPENDED, so it can never recover on its own
        # (incident 2026-06-25). Stamped inside the CAS so it is written
        # atomically with the status flip.
        if status == Cluster.STATUS_IN_ACTIVATION:
            fresh.in_activation_since = datetime.now(UTC).isoformat()
            fresh.activation_heartbeat = fresh.in_activation_since
        elif captured['old'] == Cluster.STATUS_IN_ACTIVATION:
            fresh.in_activation_since = ""
            fresh.activation_heartbeat = ""
        # Leaving suspension for a healthy status closes the current
        # suspend-recovery episode: clear the drain marker so the next
        # suspension starts a fresh drain (auto-restart paused -> drain ->
        # resume). Kept set across the suspended<->in_activation flapping of a
        # single recovery so the drain does not restart on every failed
        # activation attempt. Inside the CAS so it is written atomically.
        if status in [Cluster.STATUS_ACTIVE, Cluster.STATUS_DEGRADED, Cluster.STATUS_READONLY]:
            fresh.suspend_drain_complete = False
        return True

    updated = db_controller.atomic_update(cluster, _mutate)
    if updated is None or 'old' not in captured:
        return
    cluster_events.cluster_status_change(updated, updated.status, captured['old'])


def cluster_set_active(cl_id) -> None:
    cluster = db_controller.get_cluster_by_id(cl_id)

    if cluster.status == Cluster.STATUS_ACTIVE:
        return

    set_cluster_status(cl_id, Cluster.STATUS_ACTIVE)
    st = db_controller.get_storage_nodes_by_cluster_id(cl_id)
    for node in st:
        if node.status not in [StorageNode.STATUS_ONLINE, StorageNode.STATUS_SUSPENDED, StorageNode.STATUS_DOWN]:
            continue

        for dev in node.nvme_devices:
            if dev.status in [NVMeDevice.STATUS_CANNOT_ALLOCATE, NVMeDevice.STATUS_READONLY]:
                dev_stat = db_controller.get_device_stats(dev, 1)
                if dev_stat and dev_stat[0].size_util < cluster.cap_crit:
                    device_controller.device_set_online(dev.get_id())


# The runtime RPCs the data-plane migrations dispatch per node. A data plane
# whose SPDK advertises them (rpc_get_methods) can be migrated at runtime.
SHARED_PLACEMENT_RUNTIME_RPCS = ("distr_shared_placement", "jm_set_shared_placement")
WRITE_PROTECTION_RUNTIME_RPCS = ("distr_write_protection_v2",)


def _all_nodes_support_rpcs(nodes, required) -> bool:
    """True when every given storage node's RUNNING SPDK advertises every RPC
    in ``required``.

    This is the data-plane capability gate for the post-upgrade
    auto-migrations (shared placement, write-protection v2): during a rolling
    upgrade, nodes still on an incapable image do not list the methods, so
    the probe holds the migration off until the LAST node has restarted onto
    a capable image. Any unreachable node counts as unsupported — a migration
    must only run against a fully settled cluster, and its own per-node RPC
    dispatch would abort on that node anyway.
    """
    for node in nodes:
        try:
            methods = node.rpc_client(timeout=5, retry=1).rpc_get_methods() or []
        except Exception as e:
            logger.debug("rpc_get_methods failed on node %s: %s",
                         node.get_id()[:8], e)
            return False
        if any(rpc not in methods for rpc in required):
            return False
    return True


def all_nodes_support_shared_placement(nodes) -> bool:
    return _all_nodes_support_rpcs(nodes, SHARED_PLACEMENT_RUNTIME_RPCS)


def all_nodes_support_write_protection_v2(nodes) -> bool:
    return _all_nodes_support_rpcs(nodes, WRITE_PROTECTION_RUNTIME_RPCS)


def set_shared_placement(cl_id, enable=True, force=False) -> bool:
    """Flip the cluster-wide shared_placement flag for distrib bdevs.

    Sequence (per upgrade procedure):
      1. Preflight: every storage node must be ONLINE; cluster status must
         be ACTIVE and not rebalancing. With force=True the rebalancing
         and node-status gates are bypassed (only valid for the off->on
         transition; off->on is always safe per the data-plane spec).
      2. For every online storage node, submit the runtime RPC
         ``distr_shared_placement`` with ``enable`` and no ``name`` so it
         applies to all distrib bdevs on that node.
      3. Persist the flag on the lvstore_stack[/_secondary/_tertiary]
         distrib entries of every node so that restarts re-create with
         the new mode.
      4. Persist cluster.shared_placement so future bdev_distrib_create
         calls (new nodes, new distribs) get the flag automatically.

    The off->on direction is always safe. The on->off direction is left
    for debug only and requires force=True; the spec calls out that a
    bdev created with shared_placement=True may host two layers sharing
    a storage_ID across columns on a page, so disabling it on such a
    bdev causes undefined behavior. Callers are expected to ensure the
    bdev is balanced or empty before flipping back.
    """
    cluster = db_controller.get_cluster_by_id(cl_id)
    enable = bool(enable)

    if cluster.shared_placement == enable:
        logger.info(
            "Cluster %s shared_placement already %s; nothing to do",
            cl_id, enable)
        return True

    # Direction-specific guards.
    if not enable and not force:
        logger.error(
            "Disabling shared_placement is a debug-only operation; pass "
            "force=True after verifying every distrib bdev is balanced or "
            "empty")
        return False

    # Preflight (skippable only via force; cluster-status gate is hard).
    if cluster.status != Cluster.STATUS_ACTIVE:
        logger.error(
            "Cluster %s is %s; shared_placement can only be toggled while "
            "the cluster is %s",
            cl_id, cluster.status, Cluster.STATUS_ACTIVE)
        return False
    # A node removal used to hold IN_SHRINK, which the check above refused;
    # it is now a flag beside an ACTIVE status, so it is checked by name.
    if any(n.status in StorageNode.REMOVAL_IN_PROGRESS_STATUSES
           for n in db_controller.get_storage_nodes_by_cluster_id(cl_id)):
        logger.error(
            "Cluster %s has a node removal in progress; shared_placement can "
            "not be toggled until it finishes", cl_id)
        return False
    if cluster.is_re_balancing and not force:
        logger.error(
            "Cluster %s is rebalancing; wait for rebalance to finish "
            "(or pass force=True for the off->on direction)", cl_id)
        return False

    nodes = db_controller.get_storage_nodes_by_cluster_id(cl_id)
    if not force:
        non_online = [
            n for n in nodes if n.status != StorageNode.STATUS_ONLINE
        ]
        if non_online:
            ids = ", ".join(f"{n.get_id()[:8]}={n.status}" for n in non_online)
            logger.error(
                "Cluster %s has non-online storage nodes; refusing to toggle "
                "shared_placement: %s", cl_id, ids)
            return False

    # Step 2: dispatch the runtime RPC to every online node. We do this
    # before persisting so that if SPDK rejects the flip we don't end up
    # with a divergent DB state. Failures on individual nodes are logged
    # but do not abort the operation — the per-node lvstore_stack update
    # below also gates the restart-time behavior.
    failures = []
    for node in nodes:
        if node.status != StorageNode.STATUS_ONLINE:
            logger.info(
                "Skipping runtime shared_placement RPC on %s (status=%s)",
                node.get_id()[:8], node.status)
            continue
        try:
            rpc = node.rpc_client(timeout=10, retry=2)
            ok = rpc.distr_shared_placement(enable=enable)
            if not ok:
                failures.append(node.get_id())
                logger.warning(
                    "Node %s rejected distr_shared_placement(enable=%s)",
                    node.get_id()[:8], enable)
            # JM shares the same shared-placement migration as distrib: flip
            # this node's JM bdev too. Unlike distr_shared_placement, the JM
            # RPC requires an explicit bdev name (there is exactly one JM per
            # node, named jm_<node_id>). New JMs created after this point pick
            # up the mode from cluster.shared_placement at (re)create time.
            jm_name = f"jm_{node.get_id()}"
            ok_jm = rpc.jm_set_shared_placement(name=jm_name, enable=enable)
            if not ok_jm:
                failures.append(node.get_id())
                logger.warning(
                    "Node %s rejected jm_set_shared_placement(enable=%s)",
                    node.get_id()[:8], enable)
        except Exception:
            failures.append(node.get_id())
            logger.exception(
                "Node %s raised on distr/jm shared_placement(enable=%s)",
                node.get_id()[:8], enable)

    if failures and not force:
        logger.error(
            "Aborting shared_placement toggle: %d node(s) rejected the "
            "runtime RPC: %s", len(failures), failures)
        return False

    # Step 3: persist the flag in every stored distrib stack entry on
    # every node, so restarts re-create with the new mode without needing
    # to consult the cluster row. Peers recreate their bdevs from the
    # primary's lvstore_stack, so updating primaries covers them too.
    for node in nodes:
        # Atomic compare-and-set: mutate only lvstore_stack on the freshly-read
        # node so the long per-node loop above can't clobber a concurrent
        # node.status change (lost-update class — incident 2026-06-18). Returning
        # False (no entry changed) aborts the write.
        def _mut(n, en=enable):
            changed = False
            for entry in (n.lvstore_stack or []):
                if not isinstance(entry, dict) or entry.get("type") != "bdev_distr":
                    continue
                params = entry.setdefault("params", {})
                if not isinstance(params, dict):
                    continue
                current = params.get("shared_placement", False)
                if en and not current:
                    params["shared_placement"] = True
                    changed = True
                elif not en and current:
                    # remove rather than set False, so the param dict stays
                    # minimal and matches the default-construct case.
                    params.pop("shared_placement", None)
                    changed = True
            return changed

        db_controller.atomic_update(
            db_controller.get_storage_node_by_id(node.get_id()), _mut)

    # Step 4: persist on the cluster row (atomic, so it doesn't clobber a
    # concurrent cluster.status change committed by set_cluster_status).
    db_controller.atomic_update(
        db_controller.get_cluster_by_id(cl_id),
        lambda c, v=enable: setattr(c, "shared_placement", v))
    logger.info("Cluster %s shared_placement set to %s", cl_id, enable)
    return True


def switch_write_protection(cl_id) -> bool:
    """Move a cluster from v1 to v2 distrib write protection.

    Two steps, strictly in this order, so the recorded generation never claims
    more than the data plane has actually done:

      1. Send the runtime ``distr_write_protection_v2(enable=True)`` RPC to
         every ONLINE storage node, with no ``name`` so it covers every distrib
         bdev on that node. This is the only way an already-created distrib
         gains v2 -- a create parameter cannot reach a bdev that exists. Every
         online node must succeed; a single failure aborts the switch and
         leaves the cluster on v1, so recovery is just re-running the command.

      2. Only then stamp the generation: into each node's stored distrib params
         (so a restart replays the right key) and onto the cluster row (so
         newly created distribs, and nodes added later, pick it up).

    Offline nodes are not a failure and are not skipped: they have no running
    bdevs to migrate, and step 2 rewrites their stored stack, so their distribs
    come back on v2 when they next restart.

    Idempotent: a cluster already on v2 returns True untouched.
    """
    cluster = db_controller.get_cluster_by_id(cl_id)
    if cluster.write_protection_v2:
        logger.info(
            "Cluster %s already runs v2 write protection; nothing to do", cl_id)
        return True

    nodes = db_controller.get_storage_nodes_by_cluster_id(cl_id)
    online = [n for n in nodes if n.status == StorageNode.STATUS_ONLINE]
    if not online:
        logger.error(
            "Cluster %s has no online storage node; cannot switch write "
            "protection", cl_id)
        return False

    # Step 1: the runtime RPC on every online node.
    failures = []
    for node in online:
        try:
            if node.rpc_client().distr_write_protection_v2(enable=True):
                logger.info("Node %s: v2 write protection activated",
                            node.get_id())
            else:
                failures.append(node.get_id())
                logger.error(
                    "Node %s rejected distr_write_protection_v2(enable=True)",
                    node.get_id())
        except Exception as e:
            failures.append(node.get_id())
            logger.error(
                "Node %s raised on distr_write_protection_v2(enable=True): %s",
                node.get_id(), e)

    if failures:
        logger.error(
            "Aborting write-protection switch: %d of %d online node(s) failed "
            "(%s). The cluster stays on v1 -- fix those nodes and re-run.",
            len(failures), len(online), ", ".join(failures))
        return False

    # Step 2a: persist the generation in every stored distrib stack entry, on
    # every node including offline ones. Atomic compare-and-set so the long
    # per-node RPC loop above cannot clobber a concurrent node.status write
    # (lost-update class -- incident 2026-06-18).
    for node in nodes:
        def _mut(n):
            changed = False
            for entry in (n.lvstore_stack or []):
                if not isinstance(entry, dict) or entry.get("type") != "bdev_distr":
                    continue
                params = entry.get("params")
                if not isinstance(params, dict):
                    continue
                before = ("write_protection" in params,
                          "write_protection_v2" in params)
                storage_node_ops.apply_write_protection_mode(params, True)
                if before != ("write_protection" in params,
                              "write_protection_v2" in params):
                    changed = True
            return changed

        db_controller.atomic_update(
            db_controller.get_storage_node_by_id(node.get_id()), _mut)

    # Step 2b: the cluster row (atomic, so it does not clobber a concurrent
    # cluster.status write from set_cluster_status).
    db_controller.atomic_update(
        db_controller.get_cluster_by_id(cl_id),
        lambda c: setattr(c, "write_protection_v2", True))
    logger.info("Cluster %s switched to v2 write protection (%d node(s))",
                cl_id, len(online))
    return True


def list() -> builtins.list[dict]:
    cls = db_controller.get_clusters()
    mt = db_controller.get_mgmt_nodes()

    data = []
    for cl in cls:
        st = db_controller.get_storage_nodes_by_cluster_id(cl.get_id())
        status = display_status(cl)
        data.append({
            "UUID": cl.get_id(),
            "Name": cl.cluster_name if cl.cluster_name is not None else "-",
            "NQN": cl.nqn,
            "ha_type": cl.ha_type,
            "#mgmt": len(mt),
            "#storage": len(st),
            "Mod": f"{cl.distr_ndcs}x{cl.distr_npcs}",
            "Status": status.upper(),
            "Replicate": cl.snapshot_replication_target_cluster,
        })
    return data



def list_all_info(cluster_id) -> str:
    cl = db_controller.get_cluster_by_id(cluster_id)

    mt = db_controller.get_mgmt_nodes()
    mt_online = [m for m in mt if m.status == MgmtNode.STATUS_ONLINE]

    data = []

    st = db_controller.get_storage_nodes_by_cluster_id(cl.get_id())
    st_online = [s for s in st if s.status == StorageNode.STATUS_ONLINE]

    pools = db_controller.get_pools(cluster_id)
    p_online = [p for p in pools if p.status == Pool.STATUS_ACTIVE]

    lvols = db_controller.get_lvols(cluster_id)
    lv_online = [p for p in lvols if p.status == LVol.STATUS_ONLINE]

    snaps = db_controller.get_snapshots(cluster_id)

    devs = []
    devs_online = []
    for n in st:
        for dev in n.nvme_devices:
            devs.append(dev)
            if dev.status == NVMeDevice.STATUS_ONLINE:
                devs_online.append(dev)

    records = db_controller.get_cluster_capacity(cl, 1)
    if records:
        rec = records[0]
    else:
        rec = ClusterStatObject()

    task_total = 0
    task_running = 0
    task_pending = 0
    for task in db_controller.get_job_tasks(cl.get_id()):
        task_total += 1
        if task.status == JobSchedule.STATUS_RUNNING:
            task_running += 1
        elif task.status in [JobSchedule.STATUS_NEW, JobSchedule.STATUS_SUSPENDED]:
            task_pending += 1

    status = display_status(cl)
    data.append({
        "Cluster UUID": cl.get_id(),
        "Type": cl.ha_type.upper(),
        "Mod": f"{cl.distr_ndcs}x{cl.distr_npcs}",

        "Mgmt Nodes": f"{len(mt)}/{len(mt_online)}",
        "Storage Nodes": f"{len(st)}/{len(st_online)}",
        "Devices": f"{len(devs)}/{len(devs_online)}",
        "Pools": f"{len(pools)}/{len(p_online)}",
        "Lvols": f"{len(lvols)}/{len(lv_online)}",
        "Snaps": f"{len(snaps)}",

        "Tasks total": f"{task_total}",
        "Tasks running": f"{task_running}",
        "Tasks pending": f"{task_pending}",
        #
        # "Size total": f"{utils.humanbytes(rec.size_total)}",
        # "Size Used": f"{utils.humanbytes(rec.size_used)}",
        # "Size prov": f"{utils.humanbytes(rec.size_prov)}",
        # "Size util": f"{rec.size_util}%",
        # "Size prov util": f"{rec.size_prov_util}%",
        "Status": status.upper(),

    })

    out = utils.print_table(data, title="Cluster Info")
    out += "\n"

    data = []

    data.append({
        "Cluster UUID": cl.uuid,
        # "Type": "Cluster Object",
        # "Devices": f"{len(devs)}/{len(devs_online)}",
        # "Lvols": f"{len(lvols)}/{len(lv_online)}",

        "Size prov": f"{utils.humanbytes(rec.size_prov)}",
        "Size Used": f"{utils.humanbytes(rec.size_used)}",
        "Size free": f"{utils.humanbytes(rec.size_free)}",
        "Size %": f"{rec.size_util}%",
        "Size prov %": f"{rec.size_prov_util}%",

        "Read BW/s": f"{utils.humanbytes(rec.read_bytes_ps)}",
        "Write BW/s": f"{utils.humanbytes(rec.write_bytes_ps)}",
        "Read IOP/s": f"{rec.read_io_ps}",
        "Write IOP/s": f"{rec.write_io_ps}",

        "Health": "True",
        "Status": status.upper(),

    })

    out += "\n"
    out += utils.print_table(data, title="Cluster Stats")
    out += "\n"

    data = []

    dev_data = []

    for node in st:
        nodecapacityrecs = db_controller.get_node_capacity(node, 1)
        if nodecapacityrecs:
            nodecapacityrec = nodecapacityrecs[0]
        else:
            nodecapacityrec = NodeStatObject()

        lvs = db_controller.get_lvols_by_node_id(node.get_id()) or []
        total_devices = len(node.nvme_devices)
        online_devices = 0
        for dev in node.nvme_devices:
            if dev.status == NVMeDevice.STATUS_ONLINE:
                online_devices += 1

        data.append({
            "Storage node UUID": node.uuid,

            "Size": f"{utils.humanbytes(nodecapacityrec.size_total)}",
            "Used": f"{utils.humanbytes(nodecapacityrec.size_used)}",
            "Free": f"{utils.humanbytes(nodecapacityrec.size_free)}",
            "Util": f"{nodecapacityrec.size_util}%",

            "Read BW/s": f"{utils.humanbytes(nodecapacityrec.read_bytes_ps)}",
            "Write BW/s": f"{utils.humanbytes(nodecapacityrec.write_bytes_ps)}",
            "Read IOP/s": f"{nodecapacityrec.read_io_ps}",
            "Write IOP/s": f"{nodecapacityrec.write_io_ps}",

            "Size prov": f"{utils.humanbytes(nodecapacityrec.size_prov)}",
            "Util prov": f"{nodecapacityrec.size_prov_util}%",

            "Devices": f"{total_devices}/{online_devices}",
            "LVols": f"{len(lvs)}",
            "Status": node.status,

        })

        for dev in node.nvme_devices:
            devicecapacityrecs = db_controller.get_device_capacity(dev)
            if devicecapacityrecs:
                devicecapacityrec = devicecapacityrecs[0]
            else:
                devicecapacityrec = DeviceStatObject()

            dev_data.append({
                "Device UUID": dev.uuid,
                "Size": f"{utils.humanbytes(devicecapacityrec.size_total)}",
                "Used": f"{utils.humanbytes(devicecapacityrec.size_used)}",
                "Free": f"{utils.humanbytes(devicecapacityrec.size_free)}",
                "Util": f"{devicecapacityrec.size_util}%",
                "Read BW/s": f"{utils.humanbytes(devicecapacityrec.read_bytes_ps)}",
                "Write BW/s": f"{utils.humanbytes(devicecapacityrec.write_bytes_ps)}",
                "Read IOP/s": f"{devicecapacityrec.read_io_ps}",
                "Write IOP/s": f"{devicecapacityrec.write_io_ps}",
                "StorgeID": dev.cluster_device_order,
                "Health": dev.health_check,
                "Status": dev.status,
            })

    out += "\n"
    if data:
        out +=  utils.print_table(data, title="Storage Nodes Stats")
        out += "\n"

    out += "\n"
    if dev_data:
        out +=  utils.print_table(dev_data, title="Storage Devices Stats")
        out += "\n"

    lvol_data = []
    for lvol in lvols:
        lvolstatsrecs = db_controller.get_lvol_stats(lvol, 1)
        if lvolstatsrecs:
            lvolstatsrec = lvolstatsrecs[0]
        else:
            lvolstatsrec = LVolStatObject()

        lvol_data.append({
            "LVol UUID": lvol.uuid,
            "Size": f"{utils.humanbytes(lvolstatsrec.size_total)}",
            "Used": f"{utils.humanbytes(lvolstatsrec.size_used)}",
            "Free": f"{utils.humanbytes(lvolstatsrec.size_free)}",
            "Util": f"{lvolstatsrec.size_util}%",
            "Read BW/s": f"{utils.humanbytes(lvolstatsrec.read_bytes_ps)}",
            "Write BW/s": f"{utils.humanbytes(lvolstatsrec.write_bytes_ps)}",
            "Read IOP/s": f"{lvolstatsrec.read_io_ps}",
            "Write IOP/s": f"{lvolstatsrec.write_io_ps}",
            "Health": lvol.health_check,
            "Status": lvol.status,
        })

    out += "\n"
    if lvol_data:
        out += utils.print_table(lvol_data, title="LVol Stats")
        out += "\n"

    return out


def get_capacity(cluster_id, history, records_count=20) -> builtins.list[dict]:
    try:
        _ = db_controller.get_cluster_by_id(cluster_id)
    except KeyError:
        logger.error(f"Cluster not found: {cluster_id}")
        return []

    cap_stats_keys = [
        "date",
        "size_total",
        "size_prov",
        "size_used",
        "size_free",
        "size_util",
        "size_prov_util",
    ]
    prom_client = PromClient(cluster_id)
    records = prom_client.get_cluster_metrics(cluster_id, cap_stats_keys, history)
    return utils.process_records(records, records_count, keys=cap_stats_keys)


def get_iostats_history(cluster_id, history_string, records_count=20, with_sizes=False) -> builtins.list[dict]:
    try:
        _ = db_controller.get_cluster_by_id(cluster_id)
    except KeyError:
        logger.error(f"Cluster not found: {cluster_id}")
        return []

    io_stats_keys = [
        "date",
        "read_bytes",
        "read_bytes_ps",
        "read_io_ps",
        "read_io",
        "read_latency_ps",
        "write_bytes",
        "write_bytes_ps",
        "write_io",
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

    prom_client = PromClient(cluster_id)
    records = prom_client.get_cluster_metrics(cluster_id, io_stats_keys, history_string)
    # combine records
    return utils.process_records(records, records_count, keys=io_stats_keys)


def get_ssh_pass(cluster_id) -> str:
    return db_controller.get_cluster_by_id(cluster_id).cli_pass.get_secret_value()


def get_secret(cluster_id) -> str:
    return db_controller.get_cluster_by_id(cluster_id).secret.get_secret_value()


def set_secret(cluster_id, secret: SecretStr) -> None:
    """Rotate the cluster secret.

    The copies outside FDB -- Grafana's user for the cluster, and the
    Prometheus scrape config and event log alert data source that authenticate
    with the secret -- are updated first and the record last. A failure part-way
    leaves the old secret in force for the API, and a re-run converges: the
    Grafana sync is idempotent and the config rotation is keyed on the stored
    secret, so a copy already rotated is left alone.
    """
    cluster = db_controller.get_cluster_by_id(cluster_id)
    plain = secret.get_secret_value().strip()
    if len(plain) < 20:
        raise ValueError("Secret must be at least 20 char")
    # The API splits "<cluster-id> <secret>" on whitespace, and the monitoring
    # configs carry the secret as a quoted YAML scalar.
    if any(c.isspace() or c in "'\"" for c in plain):
        raise ValueError("Secret must not contain whitespace or quotes")
    old = cluster.secret.get_secret_value()
    secret = SecretStr(plain)

    # A cluster created without monitoring has nothing outside FDB to update.
    if not cluster.disable_monitoring:
        _sync_grafana_user(cluster_id, cluster.grafana_endpoint, cluster.grafana_secret, secret)
        if cluster.mode == "kubernetes":
            if not utils.rotate_prometheus_configmap_secret(old, plain):
                logger.warning(
                    f"{utils.PROMETHEUS_CONFIGMAP} does not carry the secret of cluster {cluster_id}, "
                    f"so Prometheus is not scraping it with that secret; left unchanged")
        else:
            _rotate_docker_monitoring_secret(cluster_id, old, plain)

    def _apply(c):
        c.secret = secret

    db_controller.atomic_update(cluster, _apply)


def set_fabric(cluster_id, fabric) -> None:
    db_controller = DBController()
    cluster = db_controller.get_cluster_by_id(cluster_id)
    protocols = parse_protocols(fabric)
    cluster.fabric_tcp = protocols["tcp"]
    cluster.fabric_rdma = protocols["rdma"]
    cluster.write_to_db(db_controller.kv_store)


def change_cluster_name(cluster_id, new_name) -> None:
    cluster = db_controller.get_cluster_by_id(cluster_id)
    if new_name:
        for existing in db_controller.get_clusters():
            if existing.uuid != cluster_id and existing.cluster_name and existing.cluster_name == new_name:
                raise ValueError(f"A cluster with the name '{new_name}' already exists")
    old_name = cluster.cluster_name
    cluster.cluster_name = new_name
    cluster.write_to_db(db_controller.kv_store)
    cluster_events.cluster_name_change(cluster, new_name, old_name)
    logger.info(f"Cluster has been renamed: {old_name} -> {new_name}")


def get_log_events(cluster_id, limit=EVENT_LOG_TAIL) -> builtins.list[EventObj]:
    """Cluster's most recent log entries, oldest first.

    Shared by get_logs() (legacy dict shape, v1 API + CLI) and the v2 API's
    ClusterLogEntryDTO, so both render the exact same underlying set.
    """
    db_controller.get_cluster_by_id(cluster_id)  # ensure exists
    events = db_controller.get_events(cluster_id, limit=limit, reverse=True)
    events.reverse()
    return events


def set_lvol_geometry(cluster_id, enable) -> None:
    """Enable or disable LVol geometry cluster-wide. Applies to lvols
    created from now on; existing lvols keep their ndcs/npcs."""
    db_controller.atomic_update(
        db_controller.get_cluster_by_id(cluster_id),
        lambda c: setattr(c, "lvol_geometry_enabled", bool(enable)))
    logger.info(f"LVol geometry {'enabled' if enable else 'disabled'} on cluster {cluster_id}")


def get_logs(cluster_id, limit=50, **kwargs) -> builtins.list[dict]:
    out = []
    for record in get_log_events(cluster_id, limit):
        Storage_ID = None
        if record.storage_id >= 0:
            Storage_ID = record.storage_id

        elif 'cluster_device_order' in record.object_dict:
            Storage_ID = record.object_dict['cluster_device_order']

        vuid = None
        if record.vuid > 0:
            vuid = record.vuid

        msg =  record.message
        if record.event in ["device_status", "node_status"]:
            msg = msg+f" ({record.count})"

        out.append({
            "Date": record.get_date_string(),
            "NodeId": record.node_id,
            "Event": record.event,
            "Level": record.event_level,
            "Message":msg,
            "Storage_ID": str(Storage_ID),
            "VUID": str(vuid),
            "Status": record.status,
        })
    return out


# Grafana's provisioning paths inside the monitoring container, as mounted by
# docker-compose-swarm-monitoring.yml.
GRAFANA_DATASOURCE_TARGET = "/etc/grafana/provisioning/datasources/datasource.yaml"
GRAFANA_ALERTING_TARGET = "/etc/grafana/provisioning/alerting"
GRAFANA_EVENT_DATASOURCE_TARGET = "/etc/grafana/provisioning/datasources/datasource-events.yaml"

_GRAFANA_DURATION = re.compile(r'^(?:\d+(?:ms|[smhdwy]))+$')


def _event_alert_settings(enabled, log_limit, interval, pending_period,
                          plugin_url, plugin_preinstalled) -> dict[str, t.Any]:
    """Validate the tuning knobs and shape them for the templates.

    Validated here because Grafana answers a malformed duration or limit by
    refusing to start, long after the command that caused it.
    """
    settings = {
        'enabled': enabled,
        'logLimit': 1000 if log_limit is None else log_limit,
        'interval': interval or '1m',
        'for': pending_period or '1m',
        'plugin': {
            'url': constants.GRAFANA_EVENT_ALERTS_PLUGIN_URL if plugin_url is None else plugin_url,
            'preinstalled': plugin_preinstalled,
        },
    }

    if not enabled:
        return settings

    if settings['logLimit'] < 1:
        raise ValueError(f"--log-limit must be at least 1, got {settings['logLimit']}")

    for flag, key in (('--interval', 'interval'), ('--pending-period', 'for')):
        if not _GRAFANA_DURATION.match(settings[key]):
            raise ValueError(
                f"{flag} must be a Grafana duration such as 30s, 1m or 1h, got {settings[key]!r}")

    if not settings['plugin']['preinstalled'] and not settings['plugin']['url']:
        raise ValueError(
            "--plugin-url is empty and --plugin-preinstalled was not given, so the data source "
            "plugin the rules query would never be installed")

    return settings


def _grafana_provisioning_dirs(cluster_docker) -> tuple[str, str]:
    """The host directories the running Grafana reads its provisioning from.

    Read off the service rather than computed from this package's location, so
    the files land where the cluster's own mounts point.
    """
    try:
        service = cluster_docker.services.get(constants.MONITORING_GRAFANA_SERVICE)
    except docker.errors.NotFound as e:
        raise ValueError(
            f"Service {constants.MONITORING_GRAFANA_SERVICE} not found: this cluster has no "
            f"monitoring stack") from e

    mounts = service.attrs['Spec']['TaskTemplate']['ContainerSpec'].get('Mounts') or []
    sources = {mount.get('Target'): mount.get('Source') for mount in mounts}
    for target in (GRAFANA_DATASOURCE_TARGET, GRAFANA_ALERTING_TARGET):
        if not sources.get(target):
            raise ValueError(
                f"Service {constants.MONITORING_GRAFANA_SERVICE} has no bind mount at {target}; "
                f"redeploy the monitoring stack before provisioning event log alerts")

    return os.path.dirname(sources[GRAFANA_DATASOURCE_TARGET]), sources[GRAFANA_ALERTING_TARGET]


def _install_provisioning_on_all_managers(files: dict[str, str], image: str) -> None:
    """Write Grafana's provisioning files onto every management node.

    Grafana is constrained to node.role == manager and may be rescheduled to
    any of them, and these are host paths, so a manager that lacks them
    provisions no rules the first time Grafana lands there. They cannot ship
    with the package the way alert_rules.yaml does, carrying this cluster's id
    and secret. Written through each node's docker API, the same way SNodeAPI
    is started on a remote node; base64 keeps the YAML out of shell quoting,
    and user=root because the image runs as USER simplyblock, which cannot
    write into the package directory.
    """
    script = "; ".join(
        f"umask 022 && echo {base64.b64encode(content.encode('utf-8')).decode('ascii')} "
        f"| base64 -d > {shlex.quote(path)}"
        for path, content in files.items()
    )
    volumes = sorted({os.path.dirname(path) for path in files})

    failed = {}
    for node in db_controller.get_mgmt_nodes():
        try:
            node_docker = docker.DockerClient(
                base_url=f"tcp://{node.docker_ip_port}", version="auto", timeout=60)
            node_docker.containers.run(
                image, ["sh", "-c", script], user="root",
                volumes=[f"{directory}:{directory}" for directory in volumes],
                remove=True, detach=False)
            logger.info("Provisioning files written on %s", node.mgmt_ip)
        except Exception as e:
            failed[node.mgmt_ip] = str(e)

    if failed:
        raise RuntimeError(
            "Could not write the provisioning files on: "
            + "; ".join(f"{ip} ({reason})" for ip, reason in failed.items())
            + ". Fix those nodes and re-run; Grafana provisions nothing on a node it cannot "
              "read them from")


PROMETHEUS_CONFIG_TARGET = "/etc/prometheus/prometheus.yml"


def _service_mount_source(service, target: str) -> str | None:
    mounts = service.attrs['Spec']['TaskTemplate']['ContainerSpec'].get('Mounts') or []
    return {mount.get('Target'): mount.get('Source') for mount in mounts}.get(target)


def _run_on_mgmt_node(node, command: builtins.list[str], directory: str, image: str) -> bytes:
    """Run ``command`` as root on a management node, with ``directory`` mounted.

    Host paths of the monitoring stack belong to root, and the image runs as
    USER simplyblock; see _install_provisioning_on_all_managers. ``image`` is
    the management image as the cluster pulls it (Cluster.prefixed_image): the
    node may hold it under no other name, and may reach no other registry.
    """
    node_docker = docker.DockerClient(base_url=f"tcp://{node.docker_ip_port}", version="auto", timeout=60)
    return node_docker.containers.run(
        image, command, user="root",
        volumes=[f"{directory}:{directory}"], remove=True, detach=False)


def _rotate_secret_on_all_managers(nodes, path: str, old: str, new: str, image: str) -> bool:
    """Swap ``old`` for ``new`` in the host file ``path`` on every management node.

    Each manager holds its own copy (the monitoring services are global on, or
    reschedule among, the managers). Rewritten in place, so a single-file bind
    mount keeps its inode. Returns whether any copy carried ``old``.
    """
    directory = os.path.dirname(path)
    changed = False
    failed = {}
    for node in nodes:
        try:
            current = _run_on_mgmt_node(node, ["cat", path], directory, image).decode('utf-8')
            rotated, count = utils.replace_secret_token(current, old, new)
            if count:
                encoded = base64.b64encode(rotated.encode('utf-8')).decode('ascii')
                _run_on_mgmt_node(
                    node, ["sh", "-c", f"echo {encoded} | base64 -d > {shlex.quote(path)}"], directory, image)
                changed = True
        except DockerException as e:
            failed[node.mgmt_ip] = str(e)

    if failed:
        raise MonitoringConfigError(
            f"Could not rotate the cluster secret in {path} on: "
            + "; ".join(f"{ip} ({reason})" for ip, reason in failed.items())
            + ". Fix those nodes and re-run")
    return changed


def _rotate_docker_monitoring_secret(cluster_id, old: str, new: str) -> None:
    """Rotate the secret in the docker monitoring stack's config files.

    Prometheus scrapes /cluster/metrics with it, and the event log alert data
    source (present only once `cluster event-alerts` enabled it) queries the
    API with it. A service whose file changed is restarted to load it.
    """
    cluster_docker = utils.get_docker_client(cluster_id)
    nodes = db_controller.get_mgmt_nodes()
    image = db_controller.get_cluster_by_id(cluster_id).prefixed_image(constants.SIMPLY_BLOCK_DOCKER_IMAGE)
    for service_name, target, required in (
            (constants.MONITORING_PROMETHEUS_SERVICE, PROMETHEUS_CONFIG_TARGET, True),
            (constants.MONITORING_GRAFANA_SERVICE, GRAFANA_EVENT_DATASOURCE_TARGET, False)):
        try:
            service = cluster_docker.services.get(service_name)
        except docker.errors.NotFound as e:
            raise MonitoringConfigError(
                f"Service {service_name} not found: the monitoring stack is not deployed") from e

        source = _service_mount_source(service, target)
        if not source:
            if required:
                raise MonitoringConfigError(f"Service {service_name} has no bind mount at {target}")
            continue

        if _rotate_secret_on_all_managers(nodes, source, old, new, image):
            logger.info(f"Restarting {service_name} to load the rotated secret...")
            service.force_update()


def set_event_alerts(cluster_id, enabled=True, log_limit=None, interval=None, pending_period=None,
                     plugin_url=None, plugin_preinstalled=False) -> None:
    """Provision (or remove) the Grafana alert rules read from the cluster event log.

    Unlike the Thanos-backed rules in alerting/alert_rules.yaml, which ship
    with the package and are provisioned unconditionally, these are opt-in:
    they query the control plane's REST API, which needs a Grafana plugin the
    deployed image does not carry and downloads once.

    Runs against the live stack -- files onto every management node, then the
    Grafana task recreated so it re-reads them -- so it configures a cluster
    that already exists.
    """
    cluster = db_controller.get_cluster_by_id(cluster_id)

    if cluster.mode != "docker":
        raise ValueError(
            "Event log alerts are provisioned by the simplyblock-operator Helm chart on "
            "kubernetes; this command configures the docker monitoring stack only")

    if cluster.disable_monitoring:
        raise ValueError("This cluster was created with --disable-monitoring, so it has no Grafana")

    settings = _event_alert_settings(enabled, log_limit, interval, pending_period,
                                     plugin_url, plugin_preinstalled)

    cluster_docker = utils.get_docker_client(cluster_id)
    scripts_dir, alerting_dir = _grafana_provisioning_dirs(cluster_docker)

    # The secret is the bearer token the data source sends, and reaches
    # plaintext only here, on its way into a file Grafana reads -- the same
    # treatment prometheus.yml gets.
    rendered = utils.render_event_alert_configs(
        settings, [(cluster.get_id(), cluster.secret.get_secret_value())])
    datasource_path = os.path.join(scripts_dir, utils.EVENT_ALERT_DATASOURCE_FILE)
    _install_provisioning_on_all_managers({
        os.path.join(alerting_dir, utils.EVENT_ALERT_RULES_FILE):
            rendered[utils.EVENT_ALERT_RULES_FILE],
        datasource_path: rendered[utils.EVENT_ALERT_DATASOURCE_FILE],
    }, cluster.prefixed_image(constants.SIMPLY_BLOCK_DOCKER_IMAGE))

    # --force recreates the task, which is what makes Grafana re-read
    # provisioning; a single-file bind mount also tracks the inode it started
    # with, so the rewritten data source is only picked up here. Mounts are
    # keyed by target and env by name, so re-running updates both in place.
    # Disabling leaves them: both files are empty now, and keeping the plugin
    # makes re-enabling a restart instead of another download.
    update = ["sudo", "docker", "service", "update", "--force"]
    if enabled:
        if not settings['plugin']['preinstalled']:
            update += ["--env-add", (f"GF_INSTALL_PLUGINS={settings['plugin']['url']};"
                                    f"{constants.GRAFANA_EVENT_ALERTS_PLUGIN_ID}")]
        update += ["--mount-add", (f"type=bind,src={datasource_path},"
                                  f"dst={GRAFANA_EVENT_DATASOURCE_TARGET},readonly")]

    logger.info("Restarting Grafana...")
    subprocess.check_call(update + [constants.MONITORING_GRAFANA_SERVICE])


def get_cluster(cl_id) -> dict:
    cluster = db_controller.get_cluster_by_id(cl_id)
    data = cluster.get_clean_dict()
    # Derived, human-readable placement-migration state; the raw flags are
    # shared_placement / shared_placement_migration_pending.
    if cluster.shared_placement:
        data['data_placement'] = 'per-chunk'
    elif cluster.shared_placement_migration_pending:
        data['data_placement'] = 'per-page (migration pending)'
    else:
        data['data_placement'] = 'per-page (legacy)'
    if cluster.write_protection_v2:
        data['write_protection'] = 'v2'
    elif cluster.write_protection_migration_pending:
        data['write_protection'] = 'v1 (migration pending)'
    else:
        data['write_protection'] = 'v1 (legacy)'
    return data


#: Releases whose `cluster update` must restart Grafana to load a changed
#: alert_rules.yaml. Add a version here when a release changes that file.
GRAFANA_RESTART_RELEASE = "26.3.0.4"


#: Swarm service -> compose service, for the monitoring args reconciled on every
#: Docker ``cluster update``. Those args are fixed at ``docker stack deploy``
#: time, so a compose change otherwise never reaches a deployed cluster.
#:
#: An allowlist on purpose. Grafana must not be added: set_event_alerts() mutates
#: its spec at runtime, and the compose file would overwrite that.
_RECONCILED_MONITORING_ARGS = {"monitoring_node-exporter": "node-exporter"}


def _compose_monitoring_command_args(compose: dict[str, t.Any], service_key: str) -> builtins.list[str]:
    command = compose["services"][service_key]["command"]
    if isinstance(command, str):
        command = shlex.split(command)

    # Compose escapes a literal '$' as '$$'; Swarm stores it interpolated.
    return [arg.replace("$$", "$") for arg in command]


def _reconcile_monitoring_args(cluster_docker) -> None:
    compose_path = os.path.join(
        os.path.dirname(scripts.__file__), "docker-compose-swarm-monitoring.yml")
    with open(compose_path, encoding="utf-8") as f:
        compose = yaml.safe_load(f)

    for service_name, compose_key in _RECONCILED_MONITORING_ARGS.items():
        desired = _compose_monitoring_command_args(compose, compose_key)
        try:
            service = cluster_docker.services.get(service_name)
        except docker.errors.NotFound:
            logger.info("%s is not deployed; nothing to reconcile", service_name)
            continue

        spec = service.attrs["Spec"]
        current = spec["TaskTemplate"]["ContainerSpec"].get("Args", [])
        if current == desired:
            logger.info("%s args already current", service_name)
            continue

        logger.info("Reconciling %s args from %s to %s",
                    service_name, current, desired)
        task_template = copy.deepcopy(spec["TaskTemplate"])
        task_template["ContainerSpec"]["Args"] = desired
        cluster_docker.api.update_service(
            service.id, service.attrs["Version"]["Index"],
            task_template=task_template, fetch_current_spec=True)


def update_cluster(cluster_id, mgmt_only=False, restart=False, spdk_image=None, mgmt_image=None,
                   max_subsys=None, hugepages_mem=None, **kwargs) -> None:
    cluster = db_controller.get_cluster_by_id(cluster_id)  # ensure exists

    # Cluster-wide SPDK sizing is a settings write, not an upgrade. Handled
    # first, and when no image or control-plane flag was given this returns
    # before the rollout: changing a number must not drag a whole cluster
    # through an image update. Nodes adopt the new values on their next
    # restart, so nothing here restarts anything.
    if max_subsys is not None or hugepages_mem is not None:
        set_spdk_sizing(cluster_id, max_subsys=max_subsys,
                        hugepages_mem=hugepages_mem)
        if not (spdk_image or mgmt_image or mgmt_only):
            return

    # Release-specific pre-upgrade steps (simplyblock_core/release_upgrades/).
    # Must be the very first thing the upgrade does; raises to abort the
    # upgrade before anything was changed. Completed later by
    # `cluster upgrade-complete` (upgrade_complete below).
    release_upgrades.run_pre_update(cluster)

    # Pin this cluster's JM RAID geometry BEFORE the rolling restart, while the
    # JMDevice records still reflect what is on disk. The raid has no on-disk
    # superblock, so an image whose planner changed would otherwise rebuild the
    # journals under a different geometry and read the same bytes back scrambled
    # (prod incident 2026-09-08). Detect from the current records: any JM device
    # with recorded RAID0+1 legs means the cluster is raid01, else it is the
    # legacy N-way mirror. Only set it when still unpinned.
    if not (getattr(cluster, "jm_raid_layout", "") or "").strip():
        _detected_layout = jm_raid.LAYOUT_LEGACY
        for _n in db_controller.get_storage_nodes_by_cluster_id(cluster_id):
            _jd = _n.jm_device
            if _jd and (getattr(_jd, "jm_leg_bdevs", None) or []):
                _detected_layout = jm_raid.LAYOUT_RAID01
                break
        db_controller.atomic_update(
            db_controller.get_cluster_by_id(cluster_id),
            lambda c, v=_detected_layout: setattr(c, "jm_raid_layout", v))
        logger.info("Cluster %s JM RAID geometry pinned to %s for the upgrade",
                    cluster_id, _detected_layout)

    # An upgraded cluster's existing distribs carry v1 write protection, and no
    # create parameter can retrofit a bdev that already exists -- only the
    # runtime distr_write_protection_v2 RPC can, via
    # `sbctl cluster switch-write-protection`. Stamp the generation back to v1
    # BEFORE the rolling restart below, because those restarts replay each
    # node's stored distrib stack and must replay it under the key the running
    # bdevs actually use.
    #
    # This also demotes a cluster that was already on v2: after an upgrade the
    # switch has to be re-run either way, and claiming v2 we have not verified
    # on the new image is the one failure mode worth avoiding here.
    if cluster.write_protection_v2:
        db_controller.atomic_update(
            db_controller.get_cluster_by_id(cluster_id),
            lambda c: setattr(c, "write_protection_v2", False))
        logger.info(
            "Cluster %s stamped back to v1 write protection for the upgrade; "
            "run `sbctl cluster switch-write-protection` once every node is "
            "back online", cluster_id)

    logger.info("Updating mgmt cluster")
    if cluster.mode == "docker":
        cluster_docker = utils.get_docker_client(cluster_id)
        service_image = cluster.prefixed_image(mgmt_image or constants.SIMPLY_BLOCK_DOCKER_IMAGE)
        logger.info(f"Pulling image {service_image}")
        pull_docker_image_with_retry(cluster_docker, service_image)
        service_names = []
        image_parts = ["simplyblock-io/simplyblock:", "simplyblock/simplyblock:", "simply-block/simplyblock:"]
        for service in cluster_docker.services.list():
            container_image=service.attrs['Spec']['Labels']['com.docker.stack.image']
            for part in image_parts:
                if part in container_image:
                    if service.name in ["app_CachingNodeMonitor", "app_CachedLVolStatsCollector"]:
                        logger.info(f"Removing service {service.name}")
                        service.remove()
                    else:
                        logger.info(f"Updating service {service.name}")
                        service_env = service.attrs['Spec']['TaskTemplate']['ContainerSpec']['Env']
                        if "SIMPLYBLOCK_LOG_LEVEL=DEBUG" in service_env:
                            service_env.remove("SIMPLYBLOCK_LOG_LEVEL=DEBUG")
                            service_env.append("SIMPLYBLOCK_LOG_LEVEL=INFO")

                        service.update(image=service_image, env=service_env, force_update=True)
                        service_names.append(service.attrs['Spec']['Name'])
                    break

        if "app_SnapshotMonitor" not in service_names:
            utils.create_docker_service(
                cluster_docker=cluster_docker,
                service_name="app_SnapshotMonitor",
                command=["python3", "simplyblock_core/services/snapshot_monitor.py"],
                service_image=service_image)

        if "app_TasksRunnerLVolSyncDelete" not in service_names:
            utils.create_docker_service(
                cluster_docker=cluster_docker,
                service_name="app_TasksRunnerLVolSyncDelete",
                command=["simplyblock-task-runner", "tasks-runner-sync-lvol-del"],
                service_image=service_image)

        if "app_TasksRunnerJCCompResume" not in service_names:
            utils.create_docker_service(
                cluster_docker=cluster_docker,
                service_name="app_TasksRunnerJCCompResume",
                command=["simplyblock-task-runner", "tasks-runner-jc-comp"],
                service_image=service_image)

        if "app_TasksRunnerSyncResync" not in service_names:
            utils.create_docker_service(
                cluster_docker=cluster_docker,
                service_name="app_TasksRunnerSyncResync",
                command=["simplyblock-task-runner", "tasks-runner-sync-resync"],
                service_image=service_image)

        if "app_TasksRunnerSyncPromote" not in service_names:
            utils.create_docker_service(
                cluster_docker=cluster_docker,
                service_name="app_TasksRunnerSyncPromote",
                command=["simplyblock-task-runner", "tasks-runner-sync-promote"],
                service_image=service_image)

        if "app_BackupService" not in service_names:
            utils.create_docker_service(
                cluster_docker=cluster_docker,
                service_name="app_BackupService",
                command=["simplyblock-task-runner", "tasks-runner-fdb-backup"],
                service_image=service_image)

        if not cluster.disable_monitoring:
            try:
                _reconcile_monitoring_args(cluster_docker)
            except Exception as e:
                logger.error(f"Failed to reconcile monitoring service args: {e}")

        # Grafana reads provisioning at startup, and its upstream image is not
        # matched by the loop above, so the alert rules `pip` refreshed in the
        # directory it mounts are only picked up here. Gated on the release
        # that adds API_request_latency_high, so an update that changes no rule
        # does not interrupt Grafana; a later release that does has to add its
        # version here. Logged, not raised: a Grafana that will not restart
        # must not fail the whole update.
        if not cluster.disable_monitoring and release_upgrades.release_matches(
                constants.SIMPLY_BLOCK_VERSION, GRAFANA_RESTART_RELEASE):
            try:
                cluster_docker.services.get(
                    constants.MONITORING_GRAFANA_SERVICE).update(force_update=True)
                logger.info("Restarted Grafana to reload the alert rules")
            except Exception as e:
                logger.error(f"Failed to restart Grafana: {e}")

        logger.info("Done updating mgmt cluster")

    elif cluster.mode == "kubernetes":
        utils.load_kube_config_with_fallback()
        apps_v1 = k8s_client.AppsV1Api()
        namespace = constants.K8S_NAMESPACE
        image_parts = ["simplyblock-io/simplyblock:", "simplyblock/simplyblock:", "simply-block/simplyblock:"]
        service_image = cluster.prefixed_image(mgmt_image or constants.SIMPLY_BLOCK_DOCKER_IMAGE)
        deployment_names = []
        # Update Deployments
        deployments = apps_v1.list_namespaced_deployment(namespace=namespace)
        for deploy in deployments.items:
            if deploy.metadata.name == constants.ADMIN_DEPLOY_NAME:
                logger.info(f"Skipping deployment {deploy.metadata.name}")
                continue
            deployment_names.append(deploy.metadata.name)
            for c in deploy.spec.template.spec.containers:
                for part in image_parts:
                    if part in c.image:
                        logger.info(f"Updating deployment {deploy.metadata.name} image to {service_image}")
                        c.image = service_image
                        annotations = deploy.spec.template.metadata.annotations or {}
                        annotations["pod.kubernetes.io/restartedAt"] = datetime.now(UTC).isoformat()
                        deploy.spec.template.metadata.annotations = annotations
                        apps_v1.patch_namespaced_deployment(
                            name=deploy.metadata.name,
                            namespace=namespace,
                            body={"spec": {"template": deploy.spec.template}})
                        break

        if "simplyblock-tasks-runner-sync-lvol-del" not in deployment_names:
            utils.create_k8s_service(
                namespace=namespace,
                deployment_name="simplyblock-tasks-runner-sync-lvol-del",
                container_name="tasks-runner-sync-lvol-del",
                command=["simplyblock-task-runner", "tasks-runner-sync-lvol-del"],
                container_image=service_image)

        if "simplyblock-snapshot-monitor" not in deployment_names:
            utils.create_k8s_service(
                namespace=namespace,
                deployment_name="simplyblock-snapshot-monitor",
                container_name="snapshot-monitor",
                command=["python", "simplyblock_core/services/snapshot_monitor.py"],
                container_image=service_image)

        # Update DaemonSets
        daemonsets = apps_v1.list_namespaced_daemon_set(namespace=namespace)
        for ds in daemonsets.items:
            for c in ds.spec.template.spec.containers:
                for part in image_parts:
                    if part in c.image:
                        logger.info(f"Updating daemonset {ds.metadata.name} image to {service_image}")
                        c.image = service_image
                        annotations = ds.spec.template.metadata.annotations or {}
                        annotations["pod.kubernetes.io/restartedAt"] = datetime.now(UTC).isoformat()
                        ds.spec.template.metadata.annotations = annotations
                        apps_v1.patch_namespaced_daemon_set(
                            name=ds.metadata.name,
                            namespace=namespace,
                            body={"spec": {"template": ds.spec.template}})
                        break

        logger.info("Done updating mgmt cluster")


    if mgmt_only:
        return

    if cluster.mode == "docker":
        logger.info("Updating spdk image on storage nodes")
        for node in db_controller.get_storage_nodes_by_cluster_id(cluster_id):
            if node.status in [StorageNode.STATUS_ONLINE, StorageNode.STATUS_SUSPENDED, StorageNode.STATUS_DOWN]:
                node_docker = docker.DockerClient(base_url=f"tcp://{node.mgmt_ip}:2375", version="auto", timeout=60 * 5)
                img = cluster.prefixed_image(spdk_image or constants.SIMPLY_BLOCK_SPDK_ULTRA_IMAGE)
                logger.info(f"Pulling image {img}")
                pull_docker_image_with_retry(node_docker, img)

    if not restart:
        return

    logger.info("Restarting cluster")
    for node in db_controller.get_storage_nodes_by_cluster_id(cluster_id):
        if node.status == StorageNode.STATUS_ONLINE:
            logger.info(f"Suspending node: {node.get_id()}")
            storage_node_ops.suspend_storage_node(node.get_id())
            logger.info(f"Shutting down node: {node.get_id()}")
            storage_node_ops.shutdown_storage_node(node.get_id(), force=True, hand_over_luns=False)

    for node in db_controller.get_storage_nodes_by_cluster_id(cluster_id):
        if node.status == StorageNode.STATUS_OFFLINE:
            if spdk_image:
                logger.info(f"Restarting node: {node.get_id()} with SPDK image: {spdk_image}")
            else:
                logger.info(f"Restarting node: {node.get_id()}")
            try:
                storage_node_ops.restart_storage_node(node.get_id(), force=True, spdk_image=spdk_image)
            except Exception as e:
                logger.debug(e)
                logger.error(f"Failed to restart node: {node.get_id()}")
                return

    # The shared-placement migration is NOT armed here any more. This tail
    # only runs for restart=True callers, which no CLI invocation ever sets,
    # so arming here stranded every CLI-upgraded cluster on per-page
    # placement (customer incident 2026-09-04). It is armed by
    # upgrade_complete below, and storage_node_monitor additionally
    # self-heals via a data-plane capability probe
    # (all_nodes_support_shared_placement).
    logger.info("Done")


def upgrade_complete(cluster_id) -> bool:
    """Completes a cluster upgrade started by update_cluster: runs the
    completion step of every release-upgrade plugin that left state on the
    cluster (e.g. resuming JC compression) and stamps the installed release.
    Safe to re-run: with no pending plugin state it only re-stamps."""
    cluster = db_controller.get_cluster_by_id(cluster_id)
    for message in release_upgrades.run_upgrade_complete(cluster):
        logger.info(message)

    # Arm the one-shot per-chunk placement migration for clusters upgraded
    # from a pre-shared-placement release. upgrade-complete is the documented
    # final step of every upgrade, i.e. after the full rolling node restart —
    # exactly when the migration may start. storage_node_monitor performs the
    # actual flip once the cluster settles (ACTIVE, not rebalancing, all
    # nodes online) and disarms the flag; it also self-heals clusters whose
    # upgrade predates this arming via a data-plane capability probe.
    # No-op for clusters already on per-chunk (including all newly created
    # ones, which are born shared).
    if not cluster.shared_placement and not cluster.shared_placement_migration_pending:
        db_controller.atomic_update(
            db_controller.get_cluster_by_id(cluster_id),
            lambda c: setattr(c, "shared_placement_migration_pending", True))
        logger.info("Armed shared_placement migration for cluster %s "
                    "post-upgrade", cluster_id)

    # Same for write-protection v2: update_cluster deliberately stamps the
    # generation back to v1 before the rolling restart, so after every
    # upgrade the runtime switch has to run again. Previously that was a
    # manual `sbctl cluster switch-write-protection`; now the monitor runs it
    # once the cluster settles (and self-heals via the capability probe even
    # when this arming was never reached). The CLI command remains as the
    # manual override.
    if not cluster.write_protection_v2 and not cluster.write_protection_migration_pending:
        db_controller.atomic_update(
            db_controller.get_cluster_by_id(cluster_id),
            lambda c: setattr(c, "write_protection_migration_pending", True))
        logger.info("Armed write-protection v2 migration for cluster %s "
                    "post-upgrade", cluster_id)
    return True


def build_indices() -> bool:
    """Backfill every declared secondary index that is not ``ready`` yet.

    Idempotent and safe on a live cluster: live writes have maintained each
    index since its declaration shipped, so the backfill only has to cover the
    records that predate it, and it derives each one's entries inside the
    transaction that writes them — a record rewritten underneath is re-derived,
    never indexed under the value it used to carry. Re-running it after
    completion is a no-op.

    False when an index could not be completed — a ``Unique`` declaration whose
    values are already duplicated in the data, or a record that stayed under
    rewrite for the whole retry budget. Reads keep their scan fallback, so this
    is a job for the operator, not an outage.

    Deployment-wide: the index keyspace is shared by every cluster on the
    management node, so this takes no cluster id.
    """
    for line in index_ops.build_indices(log=logger.info):
        logger.info(line)
    unready = index_ops.unready_indices()
    for name in unready:
        logger.error("Index %s was not completed; reads still fall back to a "
                     "full scan. Run `sbctl cluster check-indices` for the "
                     "records behind it.", name)
    return not unready


def list_index_states(index=None) -> builtins.list[dict]:
    """The state record of every declared index, or of the one named.

    The only way to see where an index stands without reading ``index_meta/``
    out of FoundationDB by hand: ``build-indices`` reports an outcome and
    ``check-indices`` reports drift, neither reports state.
    """
    if index is None:
        return index_ops.index_states()
    model_cls, idx = index_ops.resolve_index(index)
    return index_ops.index_states(model_cls, idx)


def switch_index(index, state) -> bool:
    """Take one index out of service, or put it back.

    ``building`` empties the index on the way back in — see
    :func:`index_ops.enable_index` — and hands it to the next
    ``build-indices``.

    Blocks for ``ttl_cache.INDEX_STATE_CONVERGENCE_SEC`` while the new state
    reaches the other processes, so the command returns only once the switch is
    actually in effect across the deployment.
    """
    if not index:
        raise ValueError('--set needs an index to act on, e.g. LVol.node_id')
    if state == indices.STATE_READY:
        raise ValueError('an index reaches `ready` only by completing '
                         '`sbctl cluster build-indices`')
    if state not in indices.STATES:
        raise ValueError(f'unknown index state {state!r}')

    model_cls, idx = index_ops.resolve_index(index)
    if state == indices.STATE_DISABLED:
        index_ops.disable_index(model_cls, idx)
        logger.warning("Index %s is out of service everywhere; reads of it fall "
                       "back to a full scan of %s", index, model_cls.__name__)
    else:
        index_ops.enable_index(model_cls, idx)
        logger.info("Index %s is back in service at `building`. Run "
                    "`sbctl cluster build-indices` to fill and flip it.", index)
    return True


def check_indices(repair=False) -> bool:
    """Verify every secondary index in both directions and report the drift.

    False while anything is left for the operator to do — which is every finding
    of a read-only run, and the duplicated values a ``--repair`` run cannot
    settle by picking a winner. A repair that found its finding already gone is
    not one of them: the walks are not isolated from live traffic, so on a busy
    cluster that is the expected outcome rather than a problem.

    Deployment-wide, like :func:`build_indices`.
    """
    findings = index_ops.check_indices(repair=repair, log=logger.info)
    for entry in findings['missing']:
        logger.error("Missing index entry %s -> %s", *entry)
    for entry in findings['stale']:
        logger.error("Index entry %s points at %s, expected %s", *entry)
    for key in findings['orphaned']:
        logger.error("Orphaned index entry %s", key)
    for entry in findings['duplicate']:
        logger.error("Unique index key %s is derived by both %s and %s", *entry)
    total = sum(len(findings[kind])
                for kind in ('missing', 'stale', 'orphaned', 'duplicate'))
    logger.info("Index check: %d problem(s), %d repaired, %d no longer present, "
                "%d unresolved", total, findings['repaired'], findings['vanished'],
                findings['unresolved'])
    if findings['unresolved'] and not repair:
        logger.error("Re-run with --repair to write back the entries that can be "
                     "derived from the records.")
    elif findings['unresolved']:
        logger.error("%d problem(s) need an operator: a value two live records "
                     "both carry cannot be repaired by picking one of them.",
                     findings['unresolved'])
    return findings['unresolved'] == 0


def check_backups(cluster_id=None, repair=False) -> bool:
    """Verify every backup's FDB record agrees with its S3 manifest, in both
    directions, and report the drift. The backup analog of
    :func:`check_indices`.

    Deployment-wide when ``cluster_id`` is omitted.
    """
    return backup_controller.check_backups(cluster_id=cluster_id, repair=repair)


def cluster_grace_startup(cl_id, clear_data=False, spdk_image=None) -> None:
    get_cluster = db_controller.get_cluster_by_id(cl_id)  # ensure exists

    # Nodes a removal has shut down are left alone, as cluster_grace_shutdown
    # leaves them: restarting one would bring it back into service in the
    # middle of its removal (restart_storage_node refuses it anyway, and the
    # online check below would then fail the whole start over a node that was
    # never meant to come back).
    st = db_controller.get_storage_nodes_by_cluster_id(cl_id)
    for node in st:
        if _grace_shutdown_skipped(node):
            logger.info(f"Skipping node {node.get_id()} with status: {node.status}")
            continue
        logger.info(f"Shutting down node: {node.get_id()}")
        storage_node_ops.shutdown_storage_node(node.get_id(), force=True, hand_over_luns=False)
    st = db_controller.get_storage_nodes_by_cluster_id(cl_id)
    for node in st:
        if _grace_shutdown_skipped(node):
            logger.info(f"Skipping node {node.get_id()} with status: {node.status}")
            continue
        logger.info(f"Restarting node: {node.get_id()}")
        storage_node_ops.restart_storage_node(node.get_id(), clear_data=clear_data, force=True, spdk_image=spdk_image)
        # time.sleep(5)
        get_node = db_controller.get_storage_node_by_id(node.get_id())
        if get_node.status != StorageNode.STATUS_ONLINE:
            raise ValueError("failed to restart node")
    if get_cluster.status == Cluster.STATUS_UNREADY:
        logger.info("Cluster is not activated yet, please manually activate it")

    else:
        while True:
            get_cluster = db_controller.get_cluster_by_id(cl_id)
            if get_cluster.status != Cluster.STATUS_ACTIVE:
                logger.info(f"wait for cluster to be active, current status is: {get_cluster.status}")
                time.sleep(5)
            else:
                break
    logger.info("Cluster gracefully started")



def _grace_shutdown_skipped(node) -> bool:
    """Nodes a full-cluster shutdown must not touch.

    See the rationale in cluster_grace_shutdown's loop.
    """
    return node.status in StorageNode.REMOVAL_SHUT_DOWN_STATUSES


def display_status(cl) -> str:
    """The cluster status as the CLI shows it: the status, then what is
    running beside it -- "active - ReBalancing - Shrinking". Shrinking (a node
    removal in progress) used to be a status of its own, in_shrink."""
    status = cl.status
    if cl.is_re_balancing and status in [Cluster.STATUS_ACTIVE, Cluster.STATUS_DEGRADED]:
        status = f"{status} - ReBalancing"
    if cl.is_shrinking:
        status = f"{status} - Shrinking"
    return status


def cluster_grace_shutdown(cl_id) -> None:
    db_controller.get_cluster_by_id(cl_id)  # ensure exists

    st = db_controller.get_storage_nodes_by_cluster_id(cl_id)
    for node in st:
        # REMOVED is terminal and must survive a cluster shutdown. Without
        # this filter the sweep force-shuts-down every record it can see,
        # and shutdown_storage_node drives in_shutdown -> offline, so a node
        # that was deliberately removed comes back as a plain offline member
        # (live 2026-09-03: one graceful-shutdown resurrected all four nodes
        # removed earlier that day). That is not cosmetic --
        # failure_domain_host_map skips only STATUS_REMOVED, so those records
        # start counting toward FD host balance again, and the next
        # activation or startup acts on nodes whose devices are already
        # failed_and_migrated and which own no lvstore.
        #
        # IN_REMOVAL, MIGRATING_LVOLS and REMOVED_FAILED are skipped because
        # node_removal_orchestrate has already shut those nodes down and owns
        # the rest of their lifecycle -- that is exactly the
        # REMOVAL_SHUT_DOWN_STATUSES set. PENDING_REMOVAL is deliberately NOT
        # skipped, and is the one departing status left out of that set: it is
        # stamped when the removal is requested, before the shutdown step runs,
        # so the node may still be up and serving and a full-cluster shutdown
        # must stop it like any other member.
        if _grace_shutdown_skipped(node):
            logger.info(f"Skipping node {node.get_id()} with status: {node.status}")
            continue
        logger.info(f"Suspending node: {node.get_id()}")
        storage_node_ops.suspend_storage_node(node.get_id(), force=True)
        logger.info(f"Shutting down node: {node.get_id()}")
        # hand_over_luns=False: every node goes down; a multi-attach LUN
        # handed to the next node would only be chased along the sweep.
        storage_node_ops.shutdown_storage_node(node.get_id(), force=True, hand_over_luns=False)

    # Settle check. The sweep is serial, so a node it already passed can come
    # back up behind it -- that is exactly what happened on 2026-09-03, when
    # queued restart rows put s7457 and zdgtb back ONLINE seconds after the
    # sweep had shut them down, and the command still returned as if the
    # cluster were down. shutdown_storage_node now reaps those rows, but this
    # verifies the end state rather than assuming it: anything that resurrects
    # a node by another route is caught and stopped here, once.
    st = db_controller.get_storage_nodes_by_cluster_id(cl_id)
    stragglers = [n for n in st
                  if not _grace_shutdown_skipped(n)
                  and n.status != StorageNode.STATUS_OFFLINE]
    for node in stragglers:
        logger.warning(
            f"Node {node.get_id()} is {node.status} after the shutdown sweep; "
            f"shutting it down again")
        storage_node_ops.shutdown_storage_node(node.get_id(), force=True, hand_over_luns=False)

    st = db_controller.get_storage_nodes_by_cluster_id(cl_id)
    still_up = [n.get_id() for n in st
                if not _grace_shutdown_skipped(n)
                and n.status != StorageNode.STATUS_OFFLINE]
    if still_up:
        # Deliberately not raising: the caller asked for a shutdown and most
        # of the cluster is down, so failing here would be less useful than
        # saying precisely which nodes are not. An operator following up with
        # `sn shutdown` needs the list, not a traceback.
        logger.error(
            f"Graceful shutdown finished with {len(still_up)} node(s) not "
            f"offline: {still_up}")


def cluster_restart(cl_id) -> None:
    """Operator-requested full-cluster restart: force-shutdown every node that
    is not already offline, restart all nodes, then reactivate.

    Implemented by arming the suspend-recovery machinery instead of
    duplicating it: clear the deliberate-shutdown markers (so nodes an
    operator stopped earlier are restarted too, and the operator-caused-
    suspension suppression in the monitor disarms), reset the drain marker,
    and flip the cluster to SUSPENDED. The storage-node monitor then drives
    the full sequence: drain (parallel force-shutdown of every non-offline
    node), parallel auto-restart of all nodes, and the gated
    ``cluster_activate`` once every node is back ONLINE.

    Works from any steady state — ACTIVE/DEGRADED/READONLY (planned restart)
    or SUSPENDED (e.g. recover from a manual-shutdown-caused suspension).
    Returns immediately; progress is observable via ``cluster show`` /
    ``cluster get-logs`` (suspended -> in_activation -> active).
    """
    cluster = db_controller.get_cluster_by_id(cl_id)
    if cluster.status not in [Cluster.STATUS_ACTIVE, Cluster.STATUS_DEGRADED,
                              Cluster.STATUS_READONLY, Cluster.STATUS_SUSPENDED]:
        raise ValueError(
            f"Cluster restart requires a steady cluster state "
            f"(active/degraded/read_only/suspended), current: {cluster.status}")

    # Re-arm auto recovery for operator-stopped nodes: an explicit cluster
    # restart overrides the per-node "stay down" intent.
    for node in db_controller.get_storage_nodes_by_cluster_id(cl_id):
        if node.auto_restart_disabled:
            logger.info("Clearing deliberate-shutdown marker on node %s", node.get_id())
            db_controller.atomic_update(
                node, lambda n: setattr(n, "auto_restart_disabled", False))

    set_cluster_status(cl_id, Cluster.STATUS_SUSPENDED)

    # Reset the drain marker AFTER the status flip: set_cluster_status clears
    # it only when leaving suspension, and a marker left True (cluster already
    # SUSPENDED with a completed earlier drain) would make the drain a no-op.
    cluster = db_controller.get_cluster_by_id(cl_id)
    db_controller.atomic_update(
        cluster, lambda c: setattr(c, "suspend_drain_complete", False))

    logger.info(
        "Cluster %s restart initiated: monitor will drain all nodes, restart "
        "them in parallel and reactivate the cluster", cl_id)


def delete_cluster(cl_id, force=False) -> None:
    """Delete a cluster record, which an empty cluster only allows.

    With force, the cluster is brought down completely first: every storage
    node is shut down and deleted without migrating anything off it, and every
    pool is deleted with the volumes and snapshots in it. Nothing survives a
    forced delete; it is what deleting a cluster that will not come back
    means, and the node removal it skips is an online removal that drains a
    node onto the others, which the last node of a cluster has none of."""
    cluster = db_controller.get_cluster_by_id(cl_id)

    if force:
        _bring_down(cl_id)

    nodes = db_controller.get_storage_nodes_by_cluster_id(cl_id)
    if nodes:
        raise ValueError("Can only remove Empty cluster, Storage nodes found")

    pools = db_controller.get_pools(cl_id)
    if pools:
        raise ValueError("Can only remove Empty cluster, Pools found")

    # Multi-attach cluster with an array: the only place its LUNs are
    # deleted, with the array credentials in the KMS. No-op otherwise.
    array_controller.delete_cluster_luns(cluster, force=force)

    logger.info(f"Deleting Cluster {cl_id}")
    cluster_events.cluster_delete(cluster)
    cluster.remove(db_controller.kv_store)
    logger.info("Done")


def _bring_down(cl_id) -> None:
    """Delete every pool, then every node, of a cluster being deleted with
    force. The pools go first, while the nodes are up and the cluster's KMS
    configuration exists, so their keys are deleted with them. A node whose
    SPDK cannot be confirmed stopped is reported, and the teardown goes on:
    a node whose agent no longer answers is still a node to delete."""
    for pool in db_controller.get_pools(cl_id):
        pool_controller.force_delete_pool(pool.get_id())

    unconfirmed = [
        node.get_id() for node in db_controller.get_storage_nodes_by_cluster_id(cl_id)
        if not storage_node_ops.force_delete_storage_node(node.get_id())
    ]
    if unconfirmed:
        logger.error(f"Forced delete of cluster {cl_id}: SPDK could not be confirmed stopped on "
                     f"node(s) {', '.join(unconfirmed)}; check them by hand")


def set_(cl_id, attr, value) -> bool:
    cluster = db_controller.get_cluster_by_id(cl_id)
    key_splits = attr.split(".")
    key = key_splits[0]
    if key not in cluster.get_attrs_map():
        raise KeyError('Attribute not found')

    if len(key_splits) > 1:
        key_info = cluster.get_attrs_map()[key]
        if key_info["type"] is dict:
            sub_key = key_splits[1]
            if sub_key in cluster[key]:
                cluster[key][sub_key] = value
                logger.info(f"Setting {attr} to {value}")
                cluster.write_to_db()
                return True
    else:
        attr_type = cluster.get_attrs_map()[attr]['type']
        if attr_type is bool and isinstance(value, str):
            # bool("false") is True; parse the CLI's string form explicitly.
            lowered = value.strip().lower()
            if lowered in ("1", "true", "yes", "on"):
                value = True
            elif lowered in ("0", "false", "no", "off"):
                value = False
            else:
                raise ValueError(f"Not a boolean value for {attr}: {value!r}")
        else:
            value = attr_type(value)
        logger.info(f"Setting {attr} to {value}")
        if attr == "two_node_arbitration":
            set_two_node_arbitration(cl_id, value)
            return True
        setattr(cluster, attr, value)
        cluster.write_to_db()
    return True


def add_replication(source_cl_id, target_cl_id, timeout=0, target_pool=None) -> bool:
    db_controller = DBController()
    # The get_*_by_id() helpers raise KeyError rather than returning None, so
    # translate here; a bare KeyError traceback used to reach the operator.
    try:
        db_controller.get_cluster_by_id(source_cl_id)
    except KeyError:
        raise ValueError(f"Cluster not found: {source_cl_id}")

    try:
        db_controller.get_cluster_by_id(target_cl_id)
    except KeyError:
        raise ValueError(f"Target cluster not found: {target_cl_id}")

    logger.info("Updating Cluster replication target")
    new_pool = None
    if target_pool:
        # --target-pool is documented as "ID or name", and a name is only
        # unique within its cluster -- which is the target cluster here.
        try:
            pool = db_controller.get_pool_by_id_or_name(target_pool, target_cl_id)
        except KeyError:
            raise ValueError(f"Pool not found: {target_pool}")
        if pool.status != Pool.STATUS_ACTIVE:
            raise ValueError(f"Pool not active: {target_pool}")
        # Store the UUID: the name is mutable, the reference must not be.
        new_pool = pool.get_id()
    new_timeout = timeout if (timeout and timeout > 0) else None

    # Atomic: mutate only the replication fields on the freshly-read cluster so
    # a concurrent cluster.status change is not clobbered (incident 2026-06-18).
    def _mut(c):
        c.snapshot_replication_target_cluster = target_cl_id
        if new_pool is not None:
            c.snapshot_replication_target_pool = new_pool
        if new_timeout is not None:
            c.snapshot_replication_timeout = new_timeout
        return True

    db_controller.atomic_update(db_controller.get_cluster_by_id(source_cl_id), _mut)
    logger.info("Done")
    return True


def rebalance(cluster_id) -> bool:
    for node in db_controller.get_storage_nodes_by_cluster_id(cluster_id):
        if node.status in [StorageNode.STATUS_ONLINE, StorageNode.STATUS_DOWN]:
            tasks_controller.add_device_mig_task_for_node(node.get_id())
    return True
