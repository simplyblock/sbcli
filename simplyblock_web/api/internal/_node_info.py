"""Static, process-lifetime-constant identity info for a storage node.

Gathering this is not free: ``cpuinfo.get_cpu_info()`` parses ``/proc/cpuinfo``,
``hostname``/``dmidecode`` shell out, and cloud-metadata detection
(:func:`get_cloud_info`) makes network requests to well-known metadata
IPs/hostnames that block for their client timeout whenever the node isn't
actually on that cloud.

None of it changes for the life of the process, so it is gathered lazily on
first use and memoized with ``thread_safe_cache`` (not ``lru_cache``: several
concurrent first requests right after a restart would otherwise each pay the
gathering cost and race to populate the cache -- see its docstring) rather
than at import time.
``node_api_basic.py``, ``storage_node/docker.py`` and
``storage_node/kubernetes.py`` are imported transitively by almost anything
that touches ``simplyblock_web`` (test collection, the CLI, OpenAPI-schema
generation, ...), so computing this at module scope paid the network-probe cost
there regardless of whether a ``/info`` request was ever served -- that's what
made test collection slow. ``cpuinfo.get_cpu_info()`` additionally spawns a
child that probes CPUID by executing machine code from an mmap'd page; on
kernels that enforce W^X that child dies with SIGSEGV. py-cpuinfo expects this
and falls back to ``/proc/cpuinfo``, but each occurrence still costs a
multi-megabyte core dump, so it should not happen once per import.
"""
import os
from collections.abc import Callable
from typing import Any, TypedDict

import cpuinfo
import requests

from simplyblock_core.utils import get_k8s_core_client, host_network, thread_safe_cache
from simplyblock_core.utils import shell as shell_utils


class StaticNodeInfo(TypedDict):
    cpu_info: dict[str, Any]
    hostname: str
    system_id: str
    cloud_info: dict[str, Any]


@thread_safe_cache
def get_static_node_info() -> StaticNodeInfo:
    """Gather and cache this node's static identity info.

    Computed on first call, not at import time. Set ``WITHOUT_CLOUD_INFO`` to
    skip the cloud-metadata probe entirely (useful in deployments where it's
    known not to apply, avoiding up to a few seconds of network timeout on
    the first call after boot).
    """
    hostname = host_network.node_hostname().split(".")[0]
    system_id, _, _ = shell_utils.run_command("dmidecode -s system-uuid")

    cloud_info: dict[str, Any] = {}
    if not os.environ.get("WITHOUT_CLOUD_INFO"):
        cloud_info = get_cloud_info() or {}
        if cloud_info:
            system_id = cloud_info["id"]

    return StaticNodeInfo(
        cpu_info=cpuinfo.get_cpu_info(),
        hostname=hostname,
        system_id=system_id,
        cloud_info=cloud_info,
    )


def get_cloud_info() -> dict | None:
    """The instance this node runs on: from the cloud's metadata service, or,
    where a pod cannot reach it, from the node's Kubernetes object."""
    return _metadata_cloud_info() or _kubernetes_cloud_info()


def _metadata_cloud_info() -> dict | None:
    getters: list[Callable[[], dict | None]] = [_google_info, _amazon_info, _equinix_info]
    return next((
        info
        for getter in getters
        if (info := getter()) is not None
    ), None)


# _PROVIDER_CLOUDS maps a Node's spec.providerID scheme to the cloud name the
# metadata getters report.
_PROVIDER_CLOUDS = {"aws": "amazon", "gce": "google", "azure": "azure", "equinixmetal": "equinix"}


# _NODE_READ_TIMEOUT bounds the Node read, (connect, read) in seconds: it runs
# synchronously on the first node-info request, and an API server that accepts
# the connection and stops answering would hold discovery indefinitely.
_NODE_READ_TIMEOUT = (3, 5)

# _GKE_INSTANCE_ID is where GKE records a node's numeric instance id, the id
# the GCE metadata service reports.
_GKE_INSTANCE_ID = "container.googleapis.com/instance_id"


def _kubernetes_cloud_info() -> dict | None:
    """The instance as the node's Kubernetes object states it. On the pod
    network, the metadata service can be out of reach: AWS answers an IMDSv2
    token only within the hop limit, and a NetworkPolicy may block it. The
    cloud's node controller writes the same facts onto the Node."""
    node_name = os.environ.get("HOSTNAME")
    if not node_name:
        return None
    try:
        node = get_k8s_core_client().read_node(node_name, _request_timeout=_NODE_READ_TIMEOUT)
    except Exception:
        return None
    scheme, _, rest = (node.spec.provider_id or "").partition("://")
    instance = _provider_instance_id(scheme, rest, node.metadata.annotations or {})
    if scheme not in _PROVIDER_CLOUDS or not instance:
        return None
    addresses = {address.type: address.address for address in node.status.addresses or []}
    labels = node.metadata.labels or {}
    return {
        "id": instance,
        "type": labels.get("node.kubernetes.io/instance-type", ""),
        "cloud": _PROVIDER_CLOUDS[scheme],
        "ip": addresses.get("InternalIP", ""),
        "public_ip": addresses.get("ExternalIP", ""),
    }


def _provider_instance_id(scheme: str, rest: str, annotations: dict) -> str:
    """The instance id a providerID names, in the form the cloud's metadata
    service reports it, so a node reports the same identity whichever source
    answered; or an empty string when the node does not carry it.

    AWS and Equinix Metal end the providerID with that id. An Azure id is
    the whole resource path: a scale set's instances end in their ordinal,
    and two scale sets share ordinals. GCE ends it with the instance name,
    while the metadata service reports the numeric id, which GKE records in
    an annotation; without it the identity is not reported at all rather
    than as a name that changes with which source answered.
    """
    path = rest.strip("/")
    if scheme == "azure":
        return path
    if scheme == "gce":
        return annotations.get(_GKE_INSTANCE_ID, "")
    return path.rsplit("/", 1)[-1]


def _google_info() -> dict | None:
    try:
        headers = {'Metadata-Flavor': 'Google'}
        response = requests.get("http://169.254.169.254/computeMetadata/v1/instance/?recursive=true", headers=headers, timeout=2)
        data = response.json()
        return {
            "id": str(data["id"]),
            "type": data["machineType"].split("/")[-1],
            "cloud": "google",
            "ip": data["networkInterfaces"][0]["ip"],
            "public_ip": data["networkInterfaces"][0]["accessConfigs"][0]["externalIp"],
        }
    except Exception:
        return None


def _amazon_info() -> dict | None:
    # IMDSv2 directly: ec2_metadata.EC2Metadata no longer takes a session
    # (TypeError, so this returned None on every AWS instance).
    try:
        token = requests.put("http://169.254.169.254/latest/api/token", timeout=2,
                             headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"}).text
        data = requests.get("http://169.254.169.254/latest/dynamic/instance-identity/document",
                            timeout=2, headers={"X-aws-ec2-metadata-token": token}).json()
        return {
            "id": data["instanceId"],
            "type": data["instanceType"],
            "cloud": "amazon",
            "ip": data["privateIp"],
            "public_ip": "",
            # Multi-attach clusters on EBS (simplyblock_core.array.aws_ebs):
            # volumes attach only within their zone.
            "availability_zone": data.get("availabilityZone", ""),
            "region": data.get("region", ""),
        }
    except Exception:
        return None


def _equinix_info(timeout: int = 2) -> dict | None:
    try:
        response = requests.get("https://metadata.platformequinix.com/metadata", timeout=2)
        data = response.json()
        public_ip = ""
        ip = ""
        for interface in data["network"]["addresses"]:
            if interface["address_family"] == 4:
                if interface["enabled"] and interface["public"]:
                    public_ip = interface["address"]
                elif interface["enabled"] and not interface["public"]:
                    public_ip = interface["address"]
        return {
            "id": str(data["id"]),
            "type": data["class"],
            "cloud": "equinix",
            "ip": ip,
            "public_ip": public_ip
        }
    except Exception:
        return None
