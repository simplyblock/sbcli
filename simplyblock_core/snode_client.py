import json
import logging

import requests
from pydantic import SecretStr
from requests.adapters import HTTPAdapter
from urllib3 import Retry

from simplyblock_core.settings import Settings
from simplyblock_core.utils import lblk_identity, peer_address
from simplyblock_core.utils.secrets import unwrap_secrets_for_send

logger = logging.getLogger()


# A node of the other site of a stretched control plane is named by that
# site's DNS; connect to its node address instead (utils/peer_address.py).
peer_address.install()


class SNodeClientException(Exception):
    def __init__(self, message):
        self.message = message


class SNodeUnreachableError(SNodeClientException):
    """The node agent gave no answer: the request did not get to it, or its
    answer did not come back."""


class SNodeAgentError(SNodeClientException):
    """The node agent answered, and its answer was an error."""


# The most of an agent's stated error that an exception carries.
STATED_ERROR_MAX_LEN = 500


def _stated_error(response) -> str:
    """The reason the node agent gave for a request it failed, "" when it gave
    none.

    The agent answers a request it refuses with its usual envelope and a
    status of 400 or 500: `{"status": false, "error": "<reason>"}`
    (simplyblock_web.utils.get_response_error). One that raised while it was
    handled is answered with the text of what was raised and a stack trace:
    `{"exception": "<reason>", "stacktrace": [...]}`
    (simplyblock_web.utils.error_handler). Without the reason a caller can
    only report the status code, which says that the agent failed and not why.

    Only the `error` or the `exception` text is taken, and only when it is
    text. The stack trace and the body of any other failed answer (an HTML
    error page, say) are not quoted, and none is logged here: logging answers
    stays behind Settings().log_response_bodies.
    """
    try:
        body = response.json()
    except ValueError:
        # Not JSON (requests' JSONDecodeError is a ValueError): no envelope.
        return ""
    if not isinstance(body, dict):
        return ""
    for key in ("error", "exception"):
        stated = body.get(key)
        if isinstance(stated, str) and stated.strip():
            return stated.strip()[:STATED_ERROR_MAX_LEN]
    return ""


class SNodeClient:

    def __init__(self, host, timeout=300, retry=5, connect_retry=None, backoff_factor=1):
        settings = Settings()
        scheme = "https" if settings.tls_connect != "disabled" else "http"
        self.url = f'{scheme}://{host}/snode/'
        self.timeout = timeout
        # The lblk_devices of the node this client talks to, set by
        # StorageNode.client(); empty for a host that is no node yet.
        self.recorded_lblk_devices: list = []
        self.session = requests.session()
        if settings.tls_connect != "disabled":
            self.session.verify = str(settings.tls_certificate_authority)
        self.session.headers['Content-Type'] = "application/json"
        # NOTE: do NOT pass backoff_max= here — the deployed image ships
        # urllib3 1.26.x whose Retry.__init__ rejects it ("unexpected keyword
        # argument 'backoff_max'"), which breaks every SNodeClient call
        # (add-node, restart, …). Bounding per-attempt backoff for an
        # unreachable node agent is handled at the call layer instead (the
        # restart pre-flight reachability check in _restart_storage_node_impl).
        #
        # connect_retry lets liveness probes (the StorageNodeMonitor health
        # checks) FAIL FAST on connection errors: a refused/timed-out connect
        # (Errno 111) means the node agent is not serving, and retrying it with
        # backoff only delays detecting a down node. Such probes pass
        # connect_retry=0 so a connect failure raises immediately, while read
        # retries (a slow-but-alive agent) are still governed by `retry`.
        # Defaults to `retry` to preserve existing behaviour for all other
        # callers (e.g. add-node, which legitimately waits for the agent).
        if connect_retry is None:
            connect_retry = retry
        retries = Retry(total=retry, backoff_factor=backoff_factor,
                        connect=connect_retry, read=retry)
        self.session.mount("http://", HTTPAdapter(max_retries=retries))
        self.session.mount("https://", HTTPAdapter(max_retries=retries))
        if settings.tls_connect == "authenticated":
            self.session.cert = (str(settings.tls_certificate), str(settings.tls_key))

    def _request(self, method, path, payload=None):
        try:
            logger.debug("Requesting path: %s, params: %s", path, payload)
            wire_payload = unwrap_secrets_for_send(payload) if payload else None
            data = None
            params = None
            if wire_payload:
                if method == "GET":
                    params = wire_payload
                else:
                    data = json.dumps(wire_payload)

            response = self.session.request(method, self.url+path, data=data,
                                            timeout=self.timeout, params=params)
        except requests.RequestException as e:
            raise SNodeUnreachableError(str(e)) from e
        except Exception as e:
            raise SNodeClientException(str(e))

        log_body = Settings().log_response_bodies
        if log_body:
            logger.debug("Response: status_code: %s, content: %s",
                         response.status_code, response.content)
        else:
            logger.debug("Response: status_code: %s, content-length: %s",
                         response.status_code, len(response.content))
        ret_code = response.status_code

        result = None
        error = None
        if ret_code == 200:
            try:
                decoded_data = response.json()
            except Exception as e:
                logger.error("Failed to decode JSON response: %s", e)
                return response.content, None

            result = decoded_data.get('results')
            error = decoded_data.get('error')
            if result is not None or error is not None:
                return result, error
            else:
                return decoded_data, None

        if ret_code in [500, 400]:
            stated = _stated_error(response)
            if stated:
                raise SNodeAgentError(f"Invalid http status: {ret_code}: {stated}")
            raise SNodeAgentError("Invalid http status: %s" % ret_code)

        if ret_code == 422:
            raise SNodeAgentError("Request validation failed (status 422)")

        raise SNodeAgentError(f"Unknown http status: {ret_code}")

    def is_live(self):
        try:
            return self._request("GET", "check")
        except SNodeClientException:
            logger.warning("Failed to call snode/check, trying snode/info")
            return self.info()

    def info(self):
        return self._request("GET", "info")

    def write_key_file(self, name, content: SecretStr):
        """Write a DHCHAP key file on the storage node for SPDK keyring."""
        return self._request("POST", "write_key_file", {"name": name, "content": content})

    def read_allowed_list(self):
        return self._request("GET", "read_allowed_list")

    def recalculate_cores_distribution(self, cores, number_of_alceml_devices):
        params = {
            "cores": cores,
            "number_of_alceml_devices": number_of_alceml_devices
        }
        return self._request("POST", "recalculate_cores_distribution", params)

    def spdk_process_start(self, l_cores, spdk_mem, spdk_image=None, spdk_debug=None, cluster_ip=None,
                           fdb_connection: SecretStr | None = None, namespace=None, server_ip=None, rpc_port=None,
                           rpc_username=None, rpc_password: SecretStr | None = None, multi_threading_enabled=False, timeout=0, ssd_pcie=None,
                           total_mem=None, system_mem=None, cluster_mode=None, socket=0, cluster_id=None,
                           spdk_proxy_image=None, mcp_max_unavailable=None, spdk_proxy_tls_secret=None,
                           networks=None, pod_network=False, published_ports=None):
        params = {
            "cluster_ip": cluster_ip,
            "server_ip": server_ip,
            "rpc_port": rpc_port,
            "rpc_username": rpc_username,
            "rpc_password": rpc_password}

        if l_cores:
            params['l_cores'] = l_cores
        if spdk_mem:
            params['spdk_mem'] = spdk_mem
        if spdk_image:
            params['spdk_image'] = spdk_image
        if spdk_debug:
            params['spdk_debug'] = spdk_debug
        if fdb_connection:
            params['fdb_connection'] = fdb_connection
        if namespace:
            params["namespace"] = namespace
        if multi_threading_enabled:
            params["multi_threading_enabled"] = multi_threading_enabled
        if timeout:
            params["timeout"] = timeout
        if ssd_pcie:
            params["ssd_pcie"] = ssd_pcie
        if total_mem:
            params["total_mem"] = total_mem
        if system_mem:
            params["system_mem"] = system_mem
        if cluster_mode:
            params["cluster_mode"] = cluster_mode
        params["socket"] = socket
        if cluster_id:
            params["cluster_id"] = cluster_id
        if spdk_proxy_image:
            params["spdk_proxy_image"] = spdk_proxy_image
        if mcp_max_unavailable is not None:
            params["mcp_max_unavailable"] = mcp_max_unavailable
        if spdk_proxy_tls_secret:
            params["spdk_proxy_tls_secret"] = spdk_proxy_tls_secret
        if networks:
            params["networks"] = networks
        if pod_network:
            params["pod_network"] = True
            params["published_ports"] = list(published_ports or [])
        return self._request("POST", "spdk_process_start", params)

    def spdk_service_publish(self, rpc_port, cluster_id, ports):
        """Set the ports the pod-network node's Service forwards."""
        return self._request("POST", "spdk_service_publish",
                             {"rpc_port": rpc_port, "cluster_id": cluster_id, "ports": list(ports)})

    def spdk_service_delete(self, rpc_port, cluster_id):
        """Remove the pod-network node's Service; its cluster address is gone for good."""
        return self._request("GET", "spdk_service_delete", {"rpc_port": rpc_port, "cluster_id": cluster_id})

    def join_swarm(self, cluster_ip, join_token, db_connection, cluster_id):
        return True, None
        # params = {
        #     "cluster_ip": cluster_ip,
        #     "cluster_id": cluster_id,
        #     "join_token": join_token,
        #     "db_connection": db_connection}
        # return self._request("POST", "join_swarm", params)

    def spdk_thread_state(self, rpc_port):
        """Per-thread state of SPDK, sampled twice ~1s apart (diagnostic)."""
        return self._request("GET", "spdk_thread_state", {"rpc_port": rpc_port})

    def spdk_process_kill(self, rpc_port, cluster_id=None):
        return self._request("GET", "spdk_process_kill", {"rpc_port": rpc_port, "cluster_id": cluster_id})

    def spdk_process_cleanup(self, rpc_port, cluster_id=None):
        """Slow, authoritative SPDK teardown: restart policy cleared, remove
        synchronous, success only when the containers/pod are verifiably
        GONE. Use on failure-cleanup paths (spdk_process_kill is the fast
        peer-termination sibling whose detached remove can lose against a
        restart policy)."""
        return self._request("GET", "spdk_process_cleanup",
                             {"rpc_port": rpc_port, "cluster_id": cluster_id})

    def release_hugepages(self):
        """Give back the huge pages simplyblock set on the agent's host, for a
        host whose last storage node has left."""
        return self._request("POST", "release_hugepages")

    def leave_swarm(self):
        return True
        # return self._request("GET", "leave_swarm")

    def make_gpt_partitions(self, nbd_device, jm_percent, num_partitions, partition_percent):
        params = {
            "nbd_device": nbd_device,
            "jm_percent": int(jm_percent),
            "num_partitions": int(num_partitions),
            "partition_percent": int(partition_percent),
        }
        return self._request("POST", "make_gpt_partitions", params)

    def delete_dev_gpt_partitions(self, device_pci):
        params = {"device_pci": device_pci}
        return self._request("POST", "delete_dev_gpt_partitions", params)

    def bind_device_to_nvme(self, device_pci):
        params = {"device_pci": device_pci}
        return self._request("POST", "bind_device_to_nvme", params)

    def format_device_with_4k(self, device_pci):
        params = {"device_pci": device_pci}
        return self._request("POST", "format_device_with_4k", params)

    def bind_device_to_spdk(self, device_pci):
        params = {"device_pci": device_pci}
        return self._request("POST", "bind_device_to_spdk", params)

    def get_blockdevices(self):
        """Inventory of the host's disks and partitions for the lblk cluster
        mode. A partition that the node of this client recorded under a
        made-up id is reported under that id (lblk_identity): callers compare
        the serials of the inventory with the ones the node recorded."""
        inventory, error = self._request("GET", "blockdevices", {"partition_serials": "partuuid"})
        if isinstance(inventory, list):
            inventory = lblk_identity.under_recorded_serials(self.recorded_lblk_devices, inventory)
        return inventory, error

    def wipe_block_device(self, device_name):
        """--force-format for lblk add-node: wipe partition/FS signatures
        from a whole disk (refused when busy)."""
        return self._request("POST", "wipe_block_device",
                             {"device_name": device_name})

    def lun_info(self, wwn):
        """Multi-attach: the local disks carrying LUN ``wwn``, each with
        ``has_alceml_signature`` (block 0 read, nothing written).
        Returns ``(result, error)``."""
        return self._request("POST", "lun_info", {"wwn": wwn})

    def scan_new_luns(self):
        """Have the host look for LUNs newly presented by a storage array.
        Returns ``(result, error)``."""
        return self._request("POST", "scan_new_luns")

    def rescan_block_device(self, device_path):
        """Re-read the size of a grown whole-disk block device (lblk).

        Returns ``(result, error)``; ``result`` is
        ``{"device", "size", "rescanned"}`` with ``size`` in bytes."""
        return self._request("POST", "rescan_block_device",
                             {"device_path": device_path})

    def device_smart(self, device_path):
        """Raw health log of a kernel block device on the node (lblk/AIO).

        Returns ``(result, error)``; ``result`` is
        ``{"supported", "source", "device_path", "data", "reason"}`` with
        ``source`` one of ``"nvme-cli"``, ``"smartctl"`` or ``""``.
        """
        return self._request("GET", "device_smart", {"device_path": device_path})

    def spdk_process_is_up(self, rpc_port, cluster_id):
        params = {"rpc_port": rpc_port, "cluster_id": cluster_id}
        return self._request("GET", "spdk_process_is_up", params)

    def spdk_proxy_restart(self,rpc_port=None):
        params = {"rpc_port": rpc_port}
        return self._request("GET", "spdk_proxy_restart", params)

    def set_hugepages(self):
        return self._request("POST", "set_hugepages")

    def persist_node_config(self, max_lvol, huge_page_memory, numa_node, ssd_list,
                            cpu_mask=None, isolated=None, l_cores=None,
                            distribution=None, core_to_index=None,
                            small_pool_count=None, large_pool_count=None,
                            number_of_distribs=None, lblk_serials=None):
        """Write sizing/CPU fields onto ONE of the host's node-config slots.

        ``numa_node`` plus the slot's device set selects it: ``ssd_list`` (PCI
        addresses) in nvme mode, ``lblk_serials`` in lblk mode. Pass the one
        the host's mode populates -- an lblk node's ssd_list is always empty,
        and empty means "no device filter", so lblk callers that send only
        ssd_list select the socket's FIRST slot rather than their own.
        """
        payload = {
            "max_lvol": max_lvol,
            "huge_page_memory": huge_page_memory,
            "numa_node": numa_node,
            "ssd_list": ssd_list,
            "lblk_serials": sorted(lblk_serials) if lblk_serials else None,
        }
        if cpu_mask is not None:
            payload["cpu_mask"] = cpu_mask
        if isolated is not None:
            payload["isolated"] = isolated
        if l_cores is not None:
            payload["l_cores"] = l_cores
        if distribution is not None:
            payload["distribution"] = distribution
        if core_to_index is not None:
            payload["core_to_index"] = core_to_index
        if small_pool_count is not None:
            payload["small_pool_count"] = small_pool_count
        if large_pool_count is not None:
            payload["large_pool_count"] = large_pool_count
        if number_of_distribs is not None:
            payload["number_of_distribs"] = number_of_distribs
        return self._request("POST", "persist_node_config", payload)

    def ifc_is_roce(self, nic):
        params = {"nic": nic}
        return self._request("GET", "ifc_is_roce", params)

    def ifc_is_tcp(self, nic):
        params = {"nic": nic}
        return self._request("GET", "ifc_is_tcp", params)
    def nvme_connect(self, ip, port, nqn):
        params = {"ip": ip, "port": port, "nqn": nqn}
        return self._request("POST", "nvme_connect", params)

    def disconnect_nqn(self, nqn):
        params = {"nqn": nqn}
        return self._request("POST", "disconnect_nqn", params)


    def ping_ip(self, ip_address, ifname):
        params = {
            "ip": ip_address,
            "ifname": ifname,
        }
        return self._request("GET", "ping_ip", params)
