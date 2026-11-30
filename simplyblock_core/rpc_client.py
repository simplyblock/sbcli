import errno
import hashlib
import http.client
import json
import os
import threading
from collections import OrderedDict
from enum import IntEnum
from json import JSONDecodeError
from typing import Any, ClassVar

import jsonschema
import requests
from jsonschema.exceptions import ValidationError
from pydantic import SecretStr
from requests.adapters import HTTPAdapter
from requests.exceptions import ConnectionError, HTTPError, ReadTimeout
from urllib3 import Retry

from simplyblock_core import constants, utils
from simplyblock_core.settings import Settings
from simplyblock_core.utils import peer_address
from simplyblock_core.utils.helpers import single_or_none
from simplyblock_core.utils.secrets import redact_rpc_params, unwrap_secrets_for_send

# The other site's SPDK proxies are named by that site's DNS (utils/peer_address.py).
peer_address.install()

logger = utils.get_logger()


def namespace_matches(ns, dev_name=None, nsid=None, uuid=None):
    """True iff a namespace dict from ``nvmf_get_subsystems`` is the namespace
    identified by ``(dev_name, nsid, uuid)``.

    Identity matches on EITHER the namespace UUID or the bdev name, because
    SPDK reports ``bdev_name`` as whichever name the bdev was registered
    under. For an lvol that is its **raw UUID**, not the ``<lvs>/<lvol>``
    alias carried in ``lvol.top_bdev`` — so comparing bdev_name alone reports
    "no namespace" for a namespace that is plainly present.

    That false negative is not cosmetic. Soak 2026-08-11, first outage pair:
    on both recovered nodes every lvol subsystem ended up with its namespace
    attached and **zero listeners**, because ``add_lvol_thread``'s
    post-condition ("refusing to add a listener for an empty subsystem", the
    guard added for the 2026-08-09 listener-without-namespace incident) read
    the namespace as absent and skipped listener creation. 4 of 6 volumes
    silently lost a path, the control plane still reported every lvol ``ha``,
    and fio never errored because the primary path still served IO. The
    lvol-monitor repair loop detected it correctly and then re-refused it on
    every cycle for the same reason, so the state was permanent.

    A contradicting UUID still disqualifies a bdev_name match: the same bdev
    name carrying a different volume UUID is a real conflict, not a match.
    """
    if nsid is not None and ns.get("nsid") != nsid:
        return False
    ns_uuid = str(ns.get("uuid") or "").lower()
    want_uuid = str(uuid or "").lower()
    if want_uuid and ns_uuid:
        # Both sides know the UUID: it is authoritative in both directions.
        return ns_uuid == want_uuid
    if dev_name is not None:
        return ns.get("bdev_name") == dev_name
    return True


_response_schema = {
    "$schema": "http://json-schema.org/draft-07/schema#",
    "title": "JSON-RPC 2.0 Response",
    "description": "A JSON-RPC 2.0 response object",
    "type": "object",
    "required": ["jsonrpc"],
    "properties": {
        "jsonrpc": {
            "type": "string",
            "enum": ["2.0"],
            "description": "JSON-RPC version string",
        },
        "result": {
            "description": "The result of the RPC call if successful",
        },
        "error": {
            "description": "Error information if an error occurred",
            "$ref": "#/definitions/error",
        },
        "id": {
            "description": "Identifier matching the request",
            "oneOf": [
                { "type": "string" },
                { "type": "number" },
                { "type": "null" },
            ],
        },
    },
    "oneOf": [
        { "required": ["result", "id"] },
        { "required": ["error", "id"] },
    ],
    "additionalProperties": False,
    "definitions": {
        "error": {
            "type": "object",
            "required": ["code", "message"],
            "properties": {
                "code": {
                    "type": "integer",
                    "description": "Error code",
                },
                "message": {
                    "type": "string",
                    "description": "Error message",
                },
                "data": {
                    "description": "Additional error information",
                },
            },
            "additionalProperties": False
        },
    },
}


def nvme_bdev_opts_params():
    """The bdev_nvme global options this control plane intends to run with.

    Single source of truth for bdev_nvme_set_options() and for verification
    via RPCClient.get_effective_nvme_options() -- checking the live SPDK
    against a stale second copy of the intent would be worse than not
    checking at all.

    bdev_retry_count must be non-zero so SPDK's bdev_nvme retries an aborted
    IO on the alternate path of an NVMe-oF multipath bdev, per
    https://spdk.io/doc/nvme_multipath.html. Hublvol bdevs are multipath
    whenever an FTT>=1 cluster exists, regardless of how many data NICs the
    local node has, so the retries are set unconditionally. See
    constants.BDEV_RETRY / constants.TRANSPORT_RETRY for the chosen values
    and the worst-case retry budget.
    """
    params = {
        "bdev_retry_count": constants.BDEV_RETRY,
        "transport_retry_count": constants.TRANSPORT_RETRY,
        "ctrlr_loss_timeout_sec": constants.CTRL_LOSS_TO,
        "fast_io_fail_timeout_sec" : constants.FAST_FAIL_TO,
        "reconnect_delay_sec": constants.RECONNECT_DELAY_CLUSTER,
        "keep_alive_timeout_ms": constants.KATO,
        "timeout_us": constants.NVME_TIMEOUT_US,
        "pci_timeout_us": constants.PCIE_TIMEOUT_US,
        "transport_ack_timeout": constants.ACK_TO,
        # action_on_timeout=abort caused multi-minute IO hangs when a
        # remote target wedged: the timeout_cb sent an NVMe abort that
        # itself never completed against the wedged qpair, and the bdev
        # IO sat pending until something else (keep-alive, reset on
        # abort_cpl failure) eventually disconnected the qpair. reset
        # tears down the qpair immediately, which fails the in-flight
        # IOs back up to the bdev/distrib layer with a clean error.
        "action_on_timeout": "reset"
    }
    return params


class RPCErrorCode(IntEnum):
    invalid_state = -1
    invalid_request = -32600
    method_not_found = -32601
    invalid_params = -32602
    internal_error = -32603
    parser_error = -32700


class RPCException(Exception):
    """Base class for all client-raised operational errors."""


class RPCConnectionError(RPCException):
    """Network/connection-level failure (couldn't reach the server)."""


class RPCHTTPError(RPCException):
    """Non-2xx HTTP status (raise_for_status failure)."""
    def __init__(self, message, status_code, response_text=None):
        super().__init__(message)
        self.status_code = status_code
        self.response_text = response_text


class RPCProtocolError(RPCException):
    """Response wasn't valid/well-formed JSON-RPC."""


# strerror text -> errno, for SPDK handlers that answer with a generic
# JSON-RPC code and carry the errno only as spdk_strerror() in the message.
_ERRNO_BY_STRERROR = {os.strerror(n): n for n in errno.errorcode}


class RPCRemoteError(RPCException):
    def __init__(self, message: str, code: int, data: Any = None):
        super().__init__(message)
        self.code = code
        self.data = data

    @property
    def posix_errno(self) -> int | None:
        """The errno SPDK failed with, or None when it cannot be told.

        SPDK reports it two ways: as the code itself (``-errno``), or under a
        generic JSON-RPC code with ``spdk_strerror(errno)`` as the message --
        a repeated ``bdev_lvol_add_clone`` answers
        ``{"code": -32602, "message": "File exists"}``. Comparing ``code``
        against ``-errno.X`` alone misses the second form. ``-1`` is
        ``RPCErrorCode.invalid_state``, not EPERM, so it is not read as one.
        """
        if self.code < -1 and -self.code in errno.errorcode:
            return -self.code
        return _ERRNO_BY_STRERROR.get(str(self))


def request_reached_remote(err: BaseException) -> bool:
    """True when a failed RPC provably reached SPDK: it answered with an
    error, answered garbage, or was still working when the read timed out.
    False for "never connected" / "dropped before any response", where the
    request may never have been executed.

    Callers that probe a transfer's state after a raise need this: a
    ``transfer_state`` of "No process" means "finished and cleaned up" only
    if the final step actually ran.
    """
    if isinstance(err, (RPCRemoteError, RPCProtocolError)):
        return True
    return isinstance(err, RPCConnectionError) and isinstance(err.__cause__, ReadTimeout)


def transfer_base_unreachable(err: BaseException) -> bool:
    """True when SPDK refused a delta transfer because the destination's base
    cannot be reached from the source (simplyblock/spdk#108).

    ``bdev_lvol_transfer`` and ``bdev_lvol_transfer_final_step`` with
    ``allow_partial`` + ``partial_base``: when the delta falls back to whole
    clusters and the source's parent is not ``partial_base``, SPDK must also
    send the snapshots in between; if it cannot walk to the base through
    snapshots open on that node (xfer_full_bridge), ``spdk_lvol_transfer``
    returns -ENOENT before anything is sent (a final step's freeze is undone)
    and both handlers answer ``-32602`` with ``spdk_strerror(ENOENT)``. No
    other path of these two RPCs returns ENOENT (lookups answer ENODEV,
    validation EINVAL), and a request without ``partial_base`` is never
    refused this way: the caller sends it again without one (a full send).
    """
    return (isinstance(err, RPCRemoteError) and err.code == RPCErrorCode.invalid_params
            and err.posix_errno == errno.ENOENT)


_response_validator = jsonschema.validators.validator_for(_response_schema)(_response_schema)  # type: ignore[call-arg]


#: JSON-RPC's "method not found". Used to tell "this build is older than the
#: RPC" apart from "the call failed", which callers must treat differently.
RPC_METHOD_NOT_FOUND = -32601
#: Returned instead of a result when the target does not implement the method.
RPC_UNSUPPORTED = "__rpc_unsupported__"
#: ``jc_remove_jm``: the JM is still referenced by at least one jm_vuid, so JC
#: refuses to release it and the bdev must NOT be deleted. Deliberately a
#: module-local constant rather than a member of RPCErrorCode: the JC codes are
#: a separate, JC-specific space whose small negatives collide with that enum's
#: generic meanings (-1 there is invalid_state). See RPCClient.jc_remove_jm.
JC_REMOVE_JM_STILL_IN_USE = -22
#: ``jc_remove_jm``: JC does not know this JM at all. After a successful
#: ``jc_replace_jm`` this is the NORMAL answer, not a failure -- measured live
#: 2026-09-02 on spdk R26.3: replacing the JM out of every vuid on a node also
#: drops it from JC, so the follow-up release finds nothing left to do.
JC_REMOVE_JM_NOT_USED = -13


#: Socket-level failures meaning the peer dropped the connection before
#: sending any part of a response (stale keep-alive socket). RemoteDisconnected
#: is a ConnectionResetError subclass; listed for clarity.
_DROPPED_BEFORE_RESPONSE = (http.client.RemoteDisconnected, ConnectionResetError,
                            BrokenPipeError, ConnectionAbortedError)


def _is_dropped_before_response(exc: BaseException) -> bool:
    """True when a requests ``ConnectionError`` was caused by the peer
    dropping the connection before replying. requests wraps the urllib3
    ``ProtocolError('Connection aborted.', <OSError>)`` in ``args``, so walk
    args as well as the cause/context chain."""
    seen = set()
    stack: list = [exc]
    while stack:
        e = stack.pop()
        if e is None or id(e) in seen:
            continue
        seen.add(id(e))
        if isinstance(e, _DROPPED_BEFORE_RESPONSE):
            return True
        stack.extend(a for a in getattr(e, "args", ()) if isinstance(a, BaseException))
        stack.extend((e.__cause__, e.__context__))
    return False


def _build_session(host, port, username, password: SecretStr, retry: int,
                   settings: Settings) -> requests.Session:
    """Build one fully-configured ``requests.Session``. Split out of
    ``RPCClient.__init__`` so ``RPCSessionPool`` can memoize it."""
    session = requests.session()
    if settings.tls_connect != "disabled":
        session.verify = str(settings.tls_certificate_authority)
    session.auth = (username, password.get_secret_value())
    retries = Retry(total=retry, backoff_factor=1, connect=retry, read=retry,
                    allowed_methods=RPCClient.DEFAULT_ALLOWED_METHODS)
    session.mount("http://", HTTPAdapter(max_retries=retries))
    session.mount("https://", HTTPAdapter(max_retries=retries))
    if settings.tls_connect == "authenticated":
        session.cert = (str(settings.tls_certificate), str(settings.tls_key))
    return session


class RPCSessionPool:
    """Process-local cache of configured ``requests.Session`` objects,
    shared across ``RPCClient`` instances instead of building a fresh one
    (TCP+TLS+auth setup) per instance.

    Key is ``(host, port, username, password, tls_connect, retry)`` —
    ``retry`` is included because it's baked into the mounted ``Retry`` at
    ``Session``-construction time; ``timeout`` is deliberately excluded
    because it's already applied per-call (``effective_timeout`` in
    ``_request``) and never touches the ``Session`` itself.

    Bounded LRU rather than unbounded, in case a node's identity churns
    (IP failover, credential rotation) faster than ``evict()`` is called.
    """

    _MAX_ENTRIES = 256

    def __init__(self):
        self._lock = threading.Lock()
        self._sessions: OrderedDict[tuple, requests.Session] = OrderedDict()

    @staticmethod
    def _fingerprint(password: SecretStr) -> str:
        # Hashed rather than stored raw so the key tuple never carries the
        # plaintext secret (e.g. into a repr() in a stack trace). Not a
        # security comparison, so a plain hash is fine here.
        return hashlib.sha256(password.get_secret_value().encode()).hexdigest()

    def get(self, host, port, username, password: SecretStr, retry: int,
            settings: Settings) -> requests.Session:
        key = (host, port, username, self._fingerprint(password),
               settings.tls_connect, retry)
        with self._lock:
            session = self._sessions.get(key)
            if session is not None:
                self._sessions.move_to_end(key)
                return session
        # Built outside the lock — no sockets are opened here, so a race
        # costs at most a duplicate build, never a lock held during I/O.
        session = _build_session(host, port, username, password, retry, settings)
        with self._lock:
            existing = self._sessions.get(key)
            if existing is not None:
                self._sessions.move_to_end(key)
                return existing
            self._sessions[key] = session
            if len(self._sessions) > self._MAX_ENTRIES:
                self._sessions.popitem(last=False)
        return session

    def evict(self, host, port) -> None:
        """Drop every cached session for ``(host, port)`` (all retry
        buckets/credentials). Call wherever a node's ``mgmt_ip`` or RPC
        credentials change, so a stale session isn't reused afterward."""
        with self._lock:
            for key in [k for k in self._sessions if k[0] == host and k[1] == port]:
                del self._sessions[key]

    def clear(self) -> None:
        """Drop every cached session. Test-only, for pool-reset fixtures."""
        with self._lock:
            self._sessions.clear()


#: One pool per process, shared by every RPCClient constructed in it.
_session_pool = RPCSessionPool()


def evict_cached_session(host, port) -> None:
    """Public wrapper around ``_session_pool.evict()`` for callers outside
    this module (e.g. ``storage_node_ops`` on node restart/failover)."""
    _session_pool.evict(host, port)



def _add_affinity_floor(params: dict, affinity_floor) -> None:
    """Add the placement anti-affinity floor ("device" or "relaxed", see
    simplyblock_core.floors.migration_affinity_floor) to a migration start,
    but only while constants.DISTR_AFFINITY_FLOOR_RPC is on: an older data
    plane rejects an RPC with a parameter it does not know."""
    if affinity_floor and constants.DISTR_AFFINITY_FLOOR_RPC:
        params["affinity_floor"] = affinity_floor


class RPCClient:

    # ref: https://spdk.io/doc/jsonrpc.html
    # POST is deliberately EXCLUDED. SPDK JSON-RPC sends every call — including
    # non-idempotent mutations (bdev/snapshot create, resize, add_ns, transfer)
    # — as a POST. urllib3 gates *read*-error retries (e.g. a read timeout after
    # the request was already delivered and is executing on the node) on this
    # set, so retrying POST here silently re-applies a mutation that may already
    # have taken effect — e.g. a second snapshot, a re-triggered async transfer.
    # Connection-error retries (`connect=`) are independent of this set and
    # still apply, since a failed *connect* means the request never reached the
    # node and is safe to resend.
    DEFAULT_ALLOWED_METHODS: ClassVar[list] = ["HEAD", "GET", "PUT", "DELETE", "OPTIONS", "TRACE"]
    RPC_NO_PRINT_OUTPUT: ClassVar[list] = ["bdev_get_bdevs", "nvmf_get_subsystems", "bdev_get_iostat", "bdev_get_histogram"]

    def __init__(self, host, port, username, password: SecretStr, timeout=180, retry=3):
        self.host = host
        self.port = port
        settings = Settings()
        scheme = "https" if settings.tls_connect != "disabled" else "http"
        self.url = '%s://%s:%s/' % (scheme, self.host, self.port)
        self.username = username
        self.password = password
        self.timeout = timeout
        self.retry = retry
        self.session = _session_pool.get(host, port, username, password, retry, settings)

    def _request(self, method: str, *, request_timeout=None, **kwargs):
        logger.debug("Requesting method: %s, params: %s", method, redact_rpc_params(kwargs))
        payload: dict = {'id': 1, 'method': method}
        # Some SPDK RPC handlers (e.g. framework_start_init) reject a request
        # that carries a "params" field at all, even an empty object -- so a
        # zero-argument call must omit the key entirely, not send `{}`.
        if kwargs:
            payload['params'] = kwargs
        wire_payload = unwrap_secrets_for_send(payload)
        # Per-call override of the client-level HTTP timeout -- see
        # bdev_nvme_attach_controller for why this exists (the LVS rejoin
        # freeze window). Keyword-only so it can never collide with an RPC
        # param of the same name landing in **kwargs.
        effective_timeout = request_timeout if request_timeout is not None else self.timeout
        try:
            response = self._post_with_stale_retry(method, wire_payload, effective_timeout)
            response.raise_for_status()
            data = response.json()
            _response_validator.validate(data)
            if method not in self.RPC_NO_PRINT_OUTPUT and Settings().log_response_bodies:
                logger.debug("Response json: %s", utils.dump_json(data))
        except ConnectionError as e:
            raise RPCConnectionError("Could not reach remote") from e
        except ReadTimeout as e:
            raise RPCConnectionError("Did not get a response from remote within timeout") from e
        except HTTPError as e:
            raise RPCHTTPError(
                f"HTTP {response.status_code} from remote",
                status_code=response.status_code,
                response_text=response.text,
            ) from e
        except (JSONDecodeError, ValidationError) as e:
            raise RPCProtocolError("Invalid result payload") from e

        if (error := data.get('error')) is not None:
            raise RPCRemoteError(**error)

        return data['result']

    def _post_with_stale_retry(self, method, wire_payload, effective_timeout):
        """POST once; on a connection that died before ANY response byte
        came back, rebuild the session and POST exactly once more.

        urllib3 never resends a POST after the request was written (see
        DEFAULT_ALLOWED_METHODS), and pooled keep-alive connections outlive
        the peer: a restarted SPDK/proxy, or a network outage that swallowed
        the FIN, leaves sockets in the pool that look open until the next
        write is answered with RST. That RPC then fails although SPDK never
        saw it (SFAM-2834: bdev_alceml_create during a node restart).

        Only "dropped with no response" is retried (RemoteDisconnected,
        reset, broken pipe, aborted). A read timeout is NOT: there the
        request is known to have been delivered and may be executing.
        The whole pooled session for this host is evicted first, because
        every other idle socket in it is very likely just as dead.
        """
        for attempt in (1, 2):
            try:
                return self.session.post(
                    self.url, data=json.dumps(wire_payload), timeout=effective_timeout,
                    headers={"X-RPC-Timeout": str(effective_timeout)})
            except ConnectionError as e:
                if attempt == 2 or not _is_dropped_before_response(e):
                    raise
                logger.warning(
                    "RPC %s to %s:%s: connection dropped before any response (%s); "
                    "retrying once on a fresh connection", method, self.host, self.port, e)
                self._refresh_session()
        raise AssertionError("unreachable")

    def _refresh_session(self):
        _session_pool.evict(self.host, self.port)
        self.session = _session_pool.get(
            self.host, self.port, self.username, self.password, self.retry, Settings())

    def net_check(self, ifname: str, ip: str) -> bool:
        """Whether the interface has carrier and the address answers a ping sent out of
        it, in the SPDK pod's network namespace."""
        return self._request("sbcli_net_check", ifname=ifname, ip=ip)

    def get_version(self):
        return self._request("spdk_get_version")

    def subsystem_list(self) -> list[dict]:
        return self._request("nvmf_get_subsystems")

    def subsystem_get(self, nqn: str) -> dict | None:
        try:
            return single_or_none(self._request("nvmf_get_subsystems", nqn=nqn))
        except RPCRemoteError as e:
            if e.code == -errno.ENODEV:
                return None
            raise

    def subsystem_delete(self, nqn):
        return self._request("nvmf_delete_subsystem", nqn=nqn)

    def subsystem_create(self, nqn, serial_number, model_number, min_cntlid=1, max_namespaces=32, allow_any_host=True,
                         max_cntlid=None):
        params = {
            "nqn": nqn,
            "serial_number": serial_number,
            "allow_any_host": allow_any_host,
            "min_cntlid": min_cntlid,
            "ana_reporting": True,
            "max_namespaces": max_namespaces,
            "model_number": model_number}
        # Sent only when given (multi-attach device subsystems: a per-node
        # controller-ID range), so every other call is unchanged.
        if max_cntlid is not None:
            params["max_cntlid"] = int(max_cntlid)
        return self._request("nvmf_create_subsystem", **params)

    def keyring_file_add_key(self, name: str, path: str, *, allow_existing: bool = False):
        """Register a file-based key in SPDK's keyring by path.

        Args:
            name: Key name for the SPDK keyring.
            path: Path to the key file on the storage node.
            allow_existing: When True, silently succeed if the key is already
                registered (SPDK errno -17). When False (default) an existing
                key raises RPCException.
        """
        try:
            return self._request("keyring_file_add_key", name=name, path=path)
        except RPCRemoteError as e:
            if allow_existing and e.code == -17:
                logger.debug("Key %s already in SPDK keyring, reusing", name)
                return None
            raise

    def keyring_file_remove_key(self, name):
        """Remove a key from SPDK's keyring."""
        return self._request("keyring_file_remove_key", name=name)

    def subsystem_add_host(self, nqn, host, psk=None, dhchap_key=None, dhchap_ctrlr_key=None, dhchap_group=None):
        """Add a host to a subsystem. Key params are keyring key names (not raw values).

        dhchap_group: DH group for DH-HMAC-CHAP (e.g. 'null', 'ffdhe2048').
        When dhchap_key is set but dhchap_group is omitted, SPDK may advertise
        DH groups it cannot fulfil, causing 'failed to generate DH key' on the
        target.  Always pass an explicit group when using DH-CHAP.
        """
        params = {"nqn": nqn, "host": host}
        if psk:
            params["psk"] = psk
        if dhchap_key:
            params["dhchap_key"] = dhchap_key
        if dhchap_ctrlr_key:
            params["dhchap_ctrlr_key"] = dhchap_ctrlr_key
        if dhchap_group:
            params["dhchap_group"] = dhchap_group
        return self._request("nvmf_subsystem_add_host", **params)

    def subsystem_remove_host(self, nqn, host):
        return self._request("nvmf_subsystem_remove_host", nqn=nqn, host=host)

    def subsystem_allow_any_host(self, nqn, allow_any_host):
        return self._request("nvmf_subsystem_allow_any_host", nqn=nqn,
                             allow_any_host=bool(allow_any_host))

    def transport_list(self, trtype=None):
        kwargs = {"trtype": trtype} if trtype else {}
        return self._request("nvmf_get_transports", **kwargs)

    def transport_create(self, trtype, qpair_count=6, shared_bufs=24576):
        """
            [{'trtype': 'TCP', 'max_queue_depth': 128,
               'max_io_qpairs_per_ctrlr': 127, 'in_capsule_data_size': 4096,
               'max_io_size': 131072, 'io_unit_size': 131072, 'max_aq_depth': 128,
               'num_shared_buffers': 511, 'buf_cache_size': 4294967295,
               'dif_insert_or_strip': False, 'zcopy': False, 'c2h_success': True,
               'sock_priority': 0, 'abort_timeout_sec': 1}]
            The output above is the default values of nvmf_get_transports
            Failing of creating more than 127 lvols is because of max_io_qpairs_per_ctrlr
            Currently, we set it to 256 and the max now is 246 lvols, because of bdev_io_pool_size
            TODO, investigate what is the best configuration for the parameters above and bdev_io_pool_size
        """
        params = {
            "trtype": trtype,
            "max_io_qpairs_per_ctrlr": constants.QPAIR_COUNT,
            "max_queue_depth": 128,
            "abort_timeout_sec": 5,
            "zcopy": True,
            "in_capsule_data_size": 8192,
            "max_io_size": 131072,
            "io_unit_size": 8192,
            "max_aq_depth": 128,
            "num_shared_buffers": shared_bufs,
            "buf_cache_size": constants.NVMF_BUF_CACHE_SIZE,
            "dif_insert_or_strip": False,
            "ack_timeout": 2000,
        }
        if trtype=="TCP":
            params.update({"c2h_success": True,"sock_priority": 0})
        return self._request("nvmf_create_transport", **params)

    def sock_impl_set_options(self, bind_to_device=None):
        params = {
            "impl_name": "posix", "enable_quickack": True,
            "enable_zerocopy_send_server": True,
            "enable_zerocopy_send_client": True}
        if bind_to_device:
            params["bind_to_device"] = bind_to_device
        return self._request("sock_impl_set_options", **params)

    def transport_create_caching(self, trtype):
        return self._request("nvmf_create_transport", trtype=trtype)

    def listeners_list(self, nqn) -> list[dict] | None:
        """None when the subsystem itself no longer exists; [] when it exists but has no listeners."""
        try:
            return self._request("nvmf_subsystem_get_listeners", nqn=nqn)
        except RPCRemoteError as e:
            if e.code == -errno.ENOENT:
                return None
            raise

    def listeners_create(self, nqn, trtype, traddr, trsvcid, ana_state=None):
        """"
            nqn: Subsystem NQN.
            trtype: Transport type ("RDMA").
            traddr: Transport address.
            trsvcid: Transport service ID (required for RDMA or TCP).
        """
        params = {
            "nqn": nqn,
            "listen_address": {
                "trtype": trtype,
                "adrfam": "IPv4",
                "traddr": traddr,
                "trsvcid": str(trsvcid)
            }}

        if ana_state:
            params["ana_state"] = ana_state
        return self._request("nvmf_subsystem_add_listener", **params)

    def bdev_nvme_controller_list(self, name=None) -> list[dict]:
        """Every attached NVMe-oF controller, or -- filtered by ``name`` --
        the (at most one) matching controller. An unmatched ``name`` yields
        ``[]``; any other RPC error still raises."""
        kwargs = {"name": name} if name else {}
        try:
            return self._request("bdev_nvme_get_controllers", **kwargs)
        except RPCRemoteError as e:
            # bdev_nvme_rpc.c sends EINVAL un-negated here, unlike ENODEV elsewhere.
            if name and abs(e.code) == errno.EINVAL:
                return []
            raise

    def bdev_nvme_controller_attach(self, name, pci_addr, max_bdevs=1024):
        return self._request(
                "bdev_nvme_attach_controller",
                name=name,
                trtype='pcie',
                traddr=pci_addr,
                max_bdevs=max_bdevs,
        )

    def alloc_bdev_controller_attach(self, name, pci_addr):
        params = {"traddr": pci_addr, "ns_id": 1, "label": name}
        return self._request("ultra21_alloc_ns_mount", **params)

    def bdev_nvme_detach_controller(self, name, traddr=None, trsvcid=None,
                                    trtype="TCP", adrfam="ipv4"):
        """Detach a controller, or -- with a trid -- only the paths on that
        address.

        Note the SPDK semantics before using this to prune: bdev_nvme_delete()
        walks EVERY nvme_ctrlr under the bdev and removes each one whose
        path matches, so a trid detach removes *all* controllers on that
        address, not one of them. There is deliberately no way to single out
        one of two identical trids -- the duplicate-path repair in
        storage_node_ops therefore detaches the address and re-attaches it
        once, rather than trying to drop a single copy.
        """
        params = {"name": name}
        if traddr:
            params.update({"traddr": traddr, "trtype": trtype, "adrfam": adrfam})
            if trsvcid:
                params["trsvcid"] = str(trsvcid)
        return self._request("bdev_nvme_detach_controller", **params)

    def bdev_nvme_remove_trid(self, name, traddr, trsvcid, trtype="TCP"):
        """Remove a single transport path from an NVMe controller without
        detaching the whole controller. Used during single-node cluster
        expansion to prune the dead failover path on a sibling sec_2 node
        after its sec_1 was re-homed to a different node."""
        return self._request(
            "bdev_nvme_remove_trid",
            name=name,
            traddr=traddr,
            trsvcid=str(trsvcid),
            trtype=trtype,
        )

    def ultra21_alloc_ns_init(self, pci_addr):
        params = {
            "traddr": pci_addr,
            "ns_id": 1,
            "label": "SYSVMS84-x86",
            "desc": "A volume to keep OpenVMS/VAX/Alpha/IA64/x86 operation system data",
            "pagesz": 16384
        }
        return self._request("ultra21_alloc_ns_init", **params)

    def nvmf_subsystem_add_ns(self, nqn, dev_name, uuid=None, nguid=None, nsid=None, eui64=None, idempotent=True):
        """Convenience wrapper over :meth:`nvmf_subsystem_add_ns2` for callers
        that only need success/failure, not the error detail: swallows
        ``RPCRemoteError`` and returns ``None``, same as the old tuple-return
        contract's discarded ``err``."""
        try:
            return self.nvmf_subsystem_add_ns2(nqn, dev_name, uuid, nguid, nsid, eui64, idempotent)
        except RPCRemoteError:
            return None

    def nvmf_subsystem_add_ns2(self, nqn, dev_name, uuid=None, nguid=None, nsid=None, eui64=None,
                              idempotent=True):
        """Add a namespace to an NVMe-oF subsystem.

        Idempotency: by default, a rejected add is followed by a subsystem
        lookup — if a namespace already exists with a matching ``bdev_name``
        (and matching ``nsid`` / ``uuid`` if those were specified), the
        existing nsid is returned instead of the error. The probe used to run
        BEFORE every add, but ``nvmf_get_subsystems`` has no filter parameter:
        it serializes every subsystem with all namespaces, an O(total-lvols)
        response paid on every single add (3× per HA create). Duplicate adds
        are the rare re-entry case (e.g. a cluster_activate cycle in
        2026-05-14 logs emitted the same add twice, 12s apart), so the probe
        belongs on the error path. Callers that need the strict behavior
        (e.g. tests asserting on RPC traffic) can pass ``idempotent=False``.

        Returns the nsid as the SPDK RPC would, or the existing nsid when
        the no-op branch fires. Raises ``RPCRemoteError`` (the original
        failure, not the idempotency probe's) when the add fails and no
        matching namespace is found.
        """
        params = {
            "nqn": nqn,
            "namespace": {
                "bdev_name": dev_name
            }
        }

        if uuid:
            params['namespace']['uuid'] = uuid

        if nguid:
            params['namespace']['nguid'] = nguid

        if nsid:
            params['namespace']['nsid'] = nsid

        if eui64:
            params['namespace']['eui64'] = eui64

        # ptpl_file is what makes a namespace advertise RESCAP bit 0, i.e.
        # Persist Through Power Loss reservations. It used to be set only
        # alongside eui64, which no caller passes, so it never reached the
        # wire. Punctuation is stripped so one namespace cannot end up with two
        # reservation files across a restart.
        ptpl_id = eui64 or nguid or uuid
        if ptpl_id:
            params['namespace']['ptpl_file'] = f"/mnt/ns_resv{str(ptpl_id).replace('-', '')}.json"

        try:
            return self._request("nvmf_subsystem_add_ns", **params)
        except RPCRemoteError:
            if idempotent:
                try:
                    for ns in (self.subsystem_get(nqn) or {}).get("namespaces", []):
                        if not namespace_matches(ns, dev_name=dev_name, nsid=nsid,
                                                 uuid=uuid):
                            continue
                        existing_nsid = ns.get("nsid")
                        logger.info(
                            "nvmf_subsystem_add_ns: %s already has %s at nsid=%s, "
                            "treating rejected duplicate add as success",
                            nqn, dev_name, existing_nsid)
                        return existing_nsid
                except Exception as e:
                    # Don't let the idempotency probe mask the original error.
                    logger.debug(
                        "nvmf_subsystem_add_ns idempotency probe failed for %s: %s — "
                        "returning original error", nqn, e)
            raise

    def nvmf_subsystem_remove_ns(self, nqn, nsid):
        return self._request("nvmf_subsystem_remove_ns", nqn=nqn, nsid=nsid)

    def nvmf_subsystem_ns_update(self, nqn, nsid, bdev_name):
        """Atomically swap the bdev backing *nsid* in *nqn* for *bdev_name*.

        Keeps the same nsid, UUID, NGUID, and ANA group — the client sees the
        namespace as unchanged (no AER namespace-change event, no rediscovery
        delay).  Available in SPDK ≥ 24.01.

        Returns the SPDK result on success, or None if the RPC is unavailable
        or the call fails (caller should fall back to remove + add_ns).
        """
        try:
            return self._request("nvmf_subsystem_ns_update",
                                  nqn=nqn, nsid=nsid, bdev_name=bdev_name)
        except Exception as e:
            logger.debug("nvmf_subsystem_ns_update not available or failed: %s", e)
            return None

    def nvmf_subsystem_listener_set_ana_state(self, nqn, ip, port, trtype="TCP", is_optimized=True,
                                              ana=None, anagrpid=None):
        """Set a listener's ANA state, optionally for a SINGLE ANA group.

        Without ``anagrpid`` the state applies to the whole subsystem, which is
        wrong once a subsystem carries several namespaces: volumes sharing one
        subsystem (and therefore one controller on the client) can be migrated,
        suspended or failed over independently, and a subsystem-wide flip would
        drag the others with it. In SPDK every namespace gets its own ANA group
        whose id equals the namespace id, so pass ``anagrpid=lvol.ns_id`` to
        confine the change to that volume. The parameter is optional in the SPDK
        RPC decoder, so omitting it keeps the old subsystem-wide behaviour for
        single-namespace subsystems such as the hublvols.
        """
        params = {
            "nqn": nqn,
            "listen_address": {
                "trtype": trtype,
                "adrfam": "ipv4",
                "traddr": ip,
                "trsvcid": str(port)
            },
        }

        if is_optimized:
            params['ana_state'] = "optimized"
        else:
            params['ana_state'] = "non_optimized"

        if ana:
            params['ana_state'] = ana

        if anagrpid is not None:
            params['anagrpid'] = int(anagrpid)

        return self._request("nvmf_subsystem_listener_set_ana_state", **params)

    def get_device_stats(self, uuid):
        return self._request("bdev_get_iostat", name=uuid)

    def reset_device(self, device_name):
        return self._request("bdev_nvme_reset_controller", name=device_name)

    def create_lvstore(self, name, bdev_name, cluster_sz, clear_method, md_journal,
                       num_md_pages_per_cluster_ratio=1):
        # md_journal has no default and is always sent: the cluster decides
        # it, never the data plane's own default.
        params = {
            "bdev_name": bdev_name,
            "lvs_name": name,
            "cluster_sz": cluster_sz,
            "clear_method": clear_method,
            "num_md_pages_per_cluster_ratio": num_md_pages_per_cluster_ratio,
            "md_journal": bool(md_journal),
        }
        return self._request("bdev_lvol_create_lvstore", **params)

    def create_lvol(self, name, size_in_mib, lvs_name, lvol_priority_class=0, ndcs=0, npcs=0, uuid=None):
        params = {
            "lvol_name": name,
            "size_in_mib": size_in_mib,
            "lvs_name": lvs_name,
            "thin_provision": True,
            "clear_method": "unmap",
            "lvol_priority_class": lvol_priority_class,
        }
        if ndcs or npcs:
            params.update({
                'ndcs' : ndcs,
                'npcs' : npcs,
            })
        if uuid:
            params["uuid"] = uuid
        return self._request("bdev_lvol_create", **params)

    def delete_lvol(self, name, sync=False, special_delete=False):
        params = {
            "name": name,
            "sync": sync,
            "special_delete": special_delete,
        }
        return self._request("bdev_lvol_delete", **params)

    def bdev_list(self) -> list[dict]:
        """Every bdev on the SPDK app thread. Scales with lvol+snapshot
        count, not device count — run 20260725 (~21k object bdevs): 18s+ per
        dump, KATO starved, JC/JM exclusions, node aborts. Reserve this for
        cold paths that genuinely need the full inventory (node-add on a
        near-empty node); anything periodic must use ``bdev_get`` (single
        name) or ``bdev_nvme_controller_list`` (scales with attached
        controllers) instead."""
        return self._request("bdev_get_bdevs")

    def bdev_get(self, name) -> dict | None:
        """Single bdev lookup by exact name, mirroring ``subsystem_get``.
        ``None`` means the bdev does not exist (SPDK answers ENODEV, or the
        filtered lookup comes back empty). Raises ``RPCConnectionError`` /
        ``RPCHTTPError`` / ``RPCProtocolError`` for a transport-level failure,
        or ``RPCRemoteError`` for any other RPC error — callers must not read
        an unknown answer as "absent"."""
        try:
            return single_or_none(self._request("bdev_get_bdevs", name=name))
        except RPCRemoteError as e:
            if e.code == -errno.ENODEV:
                return None
            raise

    def resize_lvol(self, lvol_bdev, blockcnt):
        return self._request("ultra21_lvol_set", lvol_bdev=lvol_bdev, blockcnt=blockcnt)

    def resize_clone(self, clone_bdev, blockcnt):
        return self._request("ultra21_lvol_set", clone_bdev=clone_bdev, blockcnt=blockcnt)

    def lvol_read_only(self, name):
        return self._request("bdev_lvol_set_read_only", name=name)

    def lvol_create_snapshot(self, lvol_id, snapshot_name):
        """Convenience wrapper over :meth:`lvol_create_snapshot2` for callers
        that only need success/failure: swallows ``RPCRemoteError`` and
        returns ``None``, same as the old tuple-return contract's discarded
        ``err``."""
        try:
            return self.lvol_create_snapshot2(lvol_id, snapshot_name)
        except RPCRemoteError:
            return None

    def lvol_create_snapshot2(self, lvol_id, snapshot_name):
        params = {
            "lvol_name": lvol_id,
            "snapshot_name": snapshot_name}
        return self._request("bdev_lvol_snapshot", **params)

    def lvol_clone(self, snapshot_name, clone_name):
        return self._request("bdev_lvol_clone",
                              snapshot_name=snapshot_name, clone_name=clone_name)

    def lvol_compress_create(self, base_bdev_name, pm_path):
        return self._request("bdev_compress_create",
                              base_bdev_name=base_bdev_name, pm_path=pm_path)

    def lvol_crypto_create(self, name, base_name, key_name):
        return self._request("bdev_crypto_create",
                              base_bdev_name=base_name, name=name, key_name=key_name)

    def lvol_crypto_key_create(self, name, key: SecretStr, key2: SecretStr):
        return self._request("accel_crypto_key_create", cipher="AES_XTS",
                              key=key, key2=key2, name=name)

    def lvol_crypto_delete(self, name, *, idempotent=False):
        """``idempotent=True``: a retried delete against a bdev already
        removed on a prior pass gets -ENODEV here, not a fresh failure —
        treat it as the no-op it is instead of raising (SFAM-2826)."""
        try:
            return self._request("bdev_crypto_delete", name=name)
        except RPCRemoteError as e:
            if idempotent and e.code == -errno.ENODEV:
                return None
            raise

    def lvol_compress_delete(self, name):
        return self._request("bdev_compress_delete", name=name)

    def ultra21_bdev_pass_create(self, base_bdev, vuid, pt_name):
        params = {
            "base_bdev": base_bdev,
            "vuid": vuid,
            "pt_bdev": pt_name
        }
        return self._request("ultra21_bdev_pass_create", **params)

    def ultra21_bdev_pass_delete(self, name):
        return self._request("ultra21_bdev_pass_delete", name=name)

    def qos_vbdev_create(self, qos_bdev, base_bdev_name, inflight_io_threshold):
        params = {
            "base_bdev_name": base_bdev_name,
            "name": qos_bdev,
            "max_num_queues": 2,
            "standard_queue_weight": 3,
            "low_priority_3_queue_weight": 1,
            "inflight_io_threshold": inflight_io_threshold or 12
        }

        return self._request("qos_vbdev_create", **params)

    def qos_vbdev_delete(self, name):
        return self._request("qos_vbdev_delete", name=name)

    def bdev_alceml_create(self, alceml_name, nvme_name, uuid, pba_init_mode=3,
                           alceml_cpu_mask="", alceml_worker_cpu_mask="", pba_page_size=2097152,
                           write_protection=False, full_page_unmap=False,
                           checksum_method=0, cache_size=0, cache_eviction_threshold=0,
                           force_4k_atomic=False, stuck_io_timeout_ms=0,
                           reservation_key=0, standby=False, refresh_interval_ms=0,
                           warm_verify=False):
        params = {
            "name": alceml_name,
            "cntr_path": nvme_name,
            "num_blocks": 0,
            "block_size": 0,
            "num_blocks_reported": 0,
            "md_size": 0,
            "use_ram": False,
            "pba_init_mode": pba_init_mode,
            "pba_page_size": pba_page_size,
            "uuid": uuid,
            # "use_scheduling": True,
            "use_optimized": True,
            "pba_nbalign": 4096
        }
        if alceml_cpu_mask:
            params["bdb_lcpu_mask"] = int(alceml_cpu_mask, 16)
        if alceml_worker_cpu_mask:
            params["bdb_lcpu_mask_alt_workers"] = int(alceml_worker_cpu_mask, 16)
        if write_protection:
            params["write_protection"] = True
        if full_page_unmap:
            params["use_map_whole_page_on_1st_write"] = True
        # Inline CRC checksum validation. method: 0=off, 1=md-on-device, 2=fallback (extra md page).
        # The data plane reads md_size from spdk_bdev_get_md_size and refuses method=1 when md_size==0,
        # so the caller must pick method=2 for devices without NVMe metadata support.
        if checksum_method:
            params["checksum_validation_method"] = int(checksum_method)
            if cache_size:
                params["cache_size"] = int(cache_size)
            if cache_eviction_threshold:
                params["cache_eviction_threshold"] = int(cache_eviction_threshold)
            # The device's logical block size is <4K but it guarantees 4K write
            # atomicity (cluster.atomic_4k). Tell the data plane to skip its >=4K
            # block-size gate for fallback-mode checksum validation.
            params["cv_ignore_block_size"] = bool(force_4k_atomic)
        # Fail pending I/O and unregister after this long without completion
        # (data-plane default 4000 ms). Sent only when non-zero: multi-attach
        # devices, whose array LUN needs longer than multipath failover.
        if stuck_io_timeout_ms:
            params["stuck_io_timeout_ms"] = int(stuck_io_timeout_ms)
        # LUN failover (multi-attach): a non-zero key makes the instance
        # register it on the LUN at open, and an active one (standby False)
        # take the reservation, preempting the old holder (fence). Sent only
        # when set: older data planes reject the parameters.
        if reservation_key:
            params["reservation_key"] = int(reservation_key)
        if standby:
            params["standby"] = True
            # Warm standby: how often its page map is refreshed from the
            # LUN's region counters (data-plane default 2000 ms when unset).
            if refresh_interval_ms:
                params["refresh_interval_ms"] = int(refresh_interval_ms)
            # Diagnostics: verify the warm map at activation (sent only
            # when set: older data planes reject the parameter).
            if warm_verify:
                params["warm_verify"] = True
        return self._request("bdev_alceml_create", **params)

    def alceml_get_role(self, name):
        """LUN failover state of an alceml (role, state, epoch, keys, ...)."""
        return self._request("alceml_get_role", name=name)
       
    def bdev_distrib_create(self, name, vuid, ndcs, npcs, num_blocks, block_size, jm_names,
                            chunk_size, ha_comm_addrs=None, ha_inode_self=None, pba_page_size=2097152,
                            distrib_cpu_mask="", ha_is_non_leader=True, jm_vuid=0, write_protection=False,
                            full_page_unmap=True, shared_placement=False,
                            write_protection_v2=False, page_copy=False,
                            synchronous_replication_mode=None, jm_n_local=None,
                            allow_device_colocation: bool | None = None):
        """"
            // Optional (cluster.raid_devices): several chunks of a stripe may share one
            //  device when no other device is writable. Sent only while
            //  constants.DISTR_AFFINITY_FLOOR_RPC is on (older data planes reject it).
          "allow_device_colocation": true

            // Optional, sync replication only: 0 disabled, 1 full. Not sent when None.
          "synchronous_replication_mode": 1

            // Optional, sync replication only: the number of local JMs among jm_names
            //  (the first N after JC's name sort). Not sent when None.
          "jm_n_local": 3

            // Optional (not specified = no HA)
            // Comma-separated communication addresses, for each node, e.g. "192.168.10.1:45001,192.168.10.1:32768".
            // Number of addresses in the list is exactly the number of nodes in HA group,
            //  this must be common among all DISTRIB instances in the group.
          "ha_comm_addrs": "192.168.10.1:45001,192.168.10.1:32768"

            // Optional, default = 0
            //  This node (device) number, in the group, defined by ha_comm_addrs.
          "ha_inode_self": 1
        """
        ret = self.bdev_get(name)
        if ret:
            return ret
        params = {
            "name": name,
            "jm_names": ",".join(jm_names),
            "vuid": vuid,
            "ndcs": ndcs,
            "npcs": npcs,
            "num_blocks": num_blocks,
            "block_size": block_size,
            "chunk_size": chunk_size,
            "pba_page_size": pba_page_size,
        }
        if jm_vuid > 0:
            params["jm_vuid"] = jm_vuid
            params["ha_is_non_leader"] = ha_is_non_leader

        if ha_comm_addrs:
            params['ha_comm_addrs'] = ha_comm_addrs
            params['ha_inode_self'] = ha_inode_self
        if distrib_cpu_mask:
            params["bdb_lcpu_mask"] = int(distrib_cpu_mask, 16)
        # Write protection has two generations and a distrib is created with
        # exactly one of them. v2 supersedes v1 -- the data plane derives the
        # old flag from the new one (b_write_protection = b_write_protection ||
        # b_write_protection_v2), so sending both is redundant and sending the
        # wrong one for the cluster's generation is a correctness problem. The
        # caller decides via cluster.write_protection_v2; see
        # storage_node_ops.apply_write_protection_mode.
        if write_protection_v2:
            params["write_protection_v2"] = True
        elif write_protection:
            params["write_protection"] = True
        if full_page_unmap:
            params["use_map_whole_page_on_1st_write"] = True
        if shared_placement:
            params["shared_placement"] = True
        if synchronous_replication_mode is not None:
            params["synchronous_replication_mode"] = synchronous_replication_mode
        if jm_n_local is not None:
            params["jm_n_local"] = jm_n_local
        if page_copy:
            params["page_copy"] = True
        if allow_device_colocation is not None and constants.DISTR_AFFINITY_FLOOR_RPC:
            params["allow_device_colocation"] = bool(allow_device_colocation)
        return self._request("bdev_distrib_create", **params)

    def distr_shared_placement(self, name=None, enable=True):
        """Flip the shared_placement (data placement-binding mode) of distrib
        bdevs at runtime.

        Args:
            name: target a single distrib bdev. If None / empty, the flag is
                applied to every distrib bdev on this node.
            enable: True flips per-page -> per-chunk (always safe).
                False is reserved for debug only: it is only safe on a
                balanced or empty bdev. A bdev created with shared_placement
                = True may host two layers that share a storage_ID across
                different columns on a page; disabling on such a bdev causes
                undefined behavior.

        Response shape (per spec):
            - normal success on success
            - ENODEV if name is given but no such bdev exists
            - normal success if name is omitted / empty and no distrib bdevs
              exist (nothing to do)
        """
        params: dict = {"enable": bool(enable)}
        if name:
            params["name"] = name
        return self._request("distr_shared_placement", **params)

    def distr_write_protection_v2(self, name=None, enable=True):
        """Activate (or deactivate) v2 write protection on distrib bdevs at
        runtime.

        This is the one-shot migration RPC for bdevs that already exist:
        a distrib created by an older release carries v1 write protection and
        cannot gain v2 by being told about it at create time -- it is already
        created. `sbctl cluster switch-write-protection` sends this to every
        online node after an upgrade, then stamps cluster.write_protection_v2
        so subsequent (re-)creations use the v2 create parameter instead.

        Args:
            name: target a single distrib bdev. If None / empty, applies to
                every distrib bdev on this node -- which is what the cluster
                switch wants.
            enable: True activates v2.

        Returns True on success; raises on RPC error (the data plane answers
        with an error response carrying ndev/nfail when some devices failed).
        """
        params: dict = {"enable": bool(enable)}
        if name:
            params["name"] = name
        return self._request("distr_write_protection_v2", **params)

    def jm_set_shared_placement(self, name, enable=True):
        """Flip the shared_placement mode of a JM bdev at runtime.

        The JM analog of ``distr_shared_placement`` — invoked once after an
        upgrade (from ``cluster_ops.set_shared_placement``) to migrate an
        already-existing JM bdev into shared-placement mode.

        Unlike ``distr_shared_placement`` (where an omitted name targets all
        distrib bdevs on the node), the data-plane ``jm_set_shared_placement``
        RPC requires ``name``: there is exactly one JM bdev per node
        (``jm_<node_id>``), so the caller always passes it explicitly.

        Args:
            name: the JM bdev to target (required).
            enable: True to enable shared-placement mode, False to disable.
        """
        return self._request("jm_set_shared_placement", name=name, enable=bool(enable))

    def bdev_lvol_delete_lvstore(self, name):
        return self._request("bdev_lvol_delete_lvstore", lvs_name=name)

    def bdev_distrib_delete(self, name):
        return self._request("bdev_distrib_delete", name=name)

    def bdev_alceml_delete(self, name):
        return self._request("bdev_alceml_delete", name=name)

    def get_lvol_stats(self, name=""):
        kwargs = {"name": name} if name else {}
        return self._request("bdev_get_iostat", **kwargs)

    def bdev_raid_create(self, name, bdevs_list, raid_level="0", strip_size_kb=4, superblock=False):
        ret = self.bdev_get(name)
        if ret:
            return ret
        params = {
            "name": name,
            "raid_level": raid_level,
            "strip_size_kb": strip_size_kb,
            "base_bdevs": bdevs_list,
            "io_unmap_limit": 100,
            "superblock": superblock
        }
        if raid_level == "1":
            params["strip_size_kb"] = 0
        return self._request("bdev_raid_create", **params)

    def bdev_raid_delete(self, name):
        return self._request("bdev_raid_delete", name=name)

    def bdev_set_qos_limit(self, name, rw_ios_per_sec, rw_mbytes_per_sec, r_mbytes_per_sec, w_mbytes_per_sec):
        params = {
            "name": name
        }
        if rw_ios_per_sec is not None and rw_ios_per_sec >= 0:
            params['rw_ios_per_sec'] = rw_ios_per_sec
        if rw_mbytes_per_sec is not None and rw_mbytes_per_sec >= 0:
            params['rw_mbytes_per_sec'] = rw_mbytes_per_sec
        if r_mbytes_per_sec is not None and r_mbytes_per_sec >= 0:
            params['r_mbytes_per_sec'] = r_mbytes_per_sec
        if w_mbytes_per_sec is not None and w_mbytes_per_sec >= 0:
            params['w_mbytes_per_sec'] = w_mbytes_per_sec
        return self._request("bdev_set_qos_limit", **params)

    def bdev_lvol_add_to_group(self, group_id, lvol_name_list):
        return self._request("bdev_lvol_add_to_group",
                              bdev_group_id=group_id, lvol_vbdev_list=lvol_name_list)

    def bdev_lvol_set_qos_limit(self, bdev_group_id, rw_ios_per_sec, rw_mbytes_per_sec, r_mbytes_per_sec, w_mbytes_per_sec):
        return self._request("bdev_lvol_set_qos_limit",
                              bdev_group_id=bdev_group_id,
                              rw_ios_per_sec=rw_ios_per_sec,
                              rw_mbytes_per_sec=rw_mbytes_per_sec,
                              r_mbytes_per_sec=r_mbytes_per_sec,
                              w_mbytes_per_sec=w_mbytes_per_sec)

    def distr_send_cluster_map(self, params):
        return self._request("distr_send_cluster_map", **params)

    def distr_get_cluster_map(self, name):
        return self._request("distr_dump_cluster_map", name=name)

    def distr_add_nodes(self, params, name=None):
        """``name`` targets one distrib; without it every distrib of the node is updated."""
        if name:
            params = {**params, "name": name}
        return self._request("distr_add_nodes", **params)

    def distr_add_devices(self, params, name=None):
        """``name`` targets one distrib; without it every distrib of the node is updated."""
        if name:
            params = {**params, "name": name}
        return self._request("distr_add_devices", **params)

    def distr_sync_replication_status(self, name=None):
        """Sync-replication state of one distrib (``name``) or of every distrib of the node.

        Returns the list of per-distrib elements; an unknown name yields [].
        """
        params = {"name": name} if name else {}
        return self._request("distr_sync_replication_status", **params)

    def distr_status_events_update(self, params):
        # ultra/DISTR_v2/src_code_app_spdk/specs/message_format_rpcs__distrib__v5.txt#L396C1-L396C27
        return self._request("distr_status_events_update", **params)

    def bdev_nvme_attach_controller(self, name, nqn, traddr, trsvcid, trtype, multipath=False,
                                    ctrlr_loss_timeout_sec=None,
                                    reconnect_delay_sec=None,
                                    fast_io_fail_timeout_sec=None,
                                    request_timeout=None):
        """Attach an NVMe-oF controller.

        multipath: False/"disable", True/"failover", or "multipath" (ANA-based).

        ctrlr_loss_timeout_sec / reconnect_delay_sec / fast_io_fail_timeout_sec
        tune SPDK's controller reset window. Defaults (None) leave SPDK's
        own defaults untouched. For hublvol controllers the coordinator
        passes higher values so a short peer blip becomes a successful
        reset instead of a destroy→reattach cycle.

        request_timeout: per-call HTTP timeout for the underlying SPDK RPC.
        Used by the LVS rejoin to bound a single attach inside the
        leader-port-block freeze window — a slow connect against a stale
        listener must abort fast rather than hold IO frozen.
        """
        params = {
            "name": name,
            "trtype": trtype,
            "traddr": traddr,
            "trsvcid": str(trsvcid),
            "subnqn": nqn,
            "adrfam": "ipv4",
        }
        if multipath == "multipath":
            params["multipath"] = "multipath"
        elif multipath:
            params["multipath"] = "failover"
        else:
            params["multipath"] = "disable"
        if ctrlr_loss_timeout_sec is not None:
            params["ctrlr_loss_timeout_sec"] = int(ctrlr_loss_timeout_sec)
        if reconnect_delay_sec is not None:
            params["reconnect_delay_sec"] = int(reconnect_delay_sec)
        if fast_io_fail_timeout_sec is not None:
            params["fast_io_fail_timeout_sec"] = int(fast_io_fail_timeout_sec)
        # Two SPDK success shapes are falsy, and callers gate on truthiness:
        #
        #  * adding a path to an EXISTING multipath controller creates no new
        #    bdev, so the RPC succeeds and returns an empty name list;
        #  * re-adding a path that is already present fails with -EALREADY
        #    ("A controller named X already exists with the specified network
        #    path", bdev_nvme_rpc.c) — which means the path is there, i.e. the
        #    strongest possible success signal.
        #
        # Returning those as falsy made hublvol reconcile report "no path
        # attached" for a controller whose paths were both enabled, so
        # recreate_lvstore failed and the node oscillated offline <-> in_restart
        # indefinitely (multipath soak 2026-08-19 iteration 4). Report success
        # as True and keep the name list when SPDK actually created bdevs.
        try:
            result = self._request("bdev_nvme_attach_controller", request_timeout=request_timeout, **params)
        except RPCRemoteError as e:
            if e.code == -errno.EALREADY or "already exists with the specified network path" in str(e):
                logger.info(
                    "bdev_nvme_attach_controller: %s already has path %s:%s — "
                    "treating as attached", name, traddr, trsvcid)
                return True
            logger.error(
                "bdev_nvme_attach_controller failed for %s %s:%s: %s",
                name, traddr, trsvcid, e)
            return None
        # Empty list == path added to an existing controller (no new bdev).
        return result if result else True

    def bdev_split(self, base_bdev, split_count):
        return self._request("bdev_split_create",
                              base_bdev=base_bdev, split_count=split_count)

    def bdev_PT_NoExcl_create(self, name, base_bdev_name):
        return self._request("bdev_ptnonexcl_create", name=name, base_bdev_name=base_bdev_name)

    def bdev_PT_NoExcl_delete(self, name):
        return self._request("bdev_ptnonexcl_delete", name=name)

    def bdev_passtest_create(self, name, base_name):
        return self._request("bdev_passtest_create", base_name=base_name, pt_name=name)

    def bdev_delay_create(self, name, base_name, avg_read_latency=0, p99_read_latency=0,
                          avg_write_latency=0, p99_write_latency=0):
        # Transparent pass-through when all latencies are 0; arm later via
        # bdev_delay_update_latency to make the device "hang".
        return self._request("bdev_delay_create",
                              base_bdev_name=base_name, name=name,
                              avg_read_latency=avg_read_latency,
                              p99_read_latency=p99_read_latency,
                              avg_write_latency=avg_write_latency,
                              p99_write_latency=p99_write_latency)

    def bdev_delay_update_latency(self, name, latency_type, latency_us):
        # latency_type: one of avg_read, p99_read, avg_write, p99_write
        return self._request("bdev_delay_update_latency", delay_bdev_name=name,
                              latency_type=latency_type, latency_us=latency_us)

    def bdev_passtest_mode(self, name, mode):
        return self._request("bdev_passtest_mode", pt_name=name, mode=mode)

    def bdev_passtest_delete(self, name):
        return self._request("bdev_passtest_delete", pt_name=name)

    def framework_get_config(self, name):
        """Dump one SPDK subsystem's effective configuration.

        Reads back what is actually in force on a running SPDK rather than
        what we believe we told it. bdev_nvme writes its global options into
        this dump (bdev_nvme.c, bdev_nvme_config_json), so the ``bdev``
        subsystem carries the real timeout_us / transport_ack_timeout /
        keep_alive_timeout_ms.
        """
        return self._request("framework_get_config", name=name)

    def get_effective_nvme_options(self):
        """The bdev_nvme global options actually in force; {} if unknown.

        There is no bdev_nvme_get_options RPC in our SPDK, so this picks the
        bdev_nvme_set_options entry out of the ``bdev`` subsystem config dump.
        """
        try:
            cfg = self.framework_get_config("bdev")
        except Exception as e:
            logger.warning("framework_get_config(bdev) failed: %s", e)
            return {}
        if isinstance(cfg, dict):
            cfg = cfg.get("config") or cfg.get("subsystems") or []
        for entry in cfg or []:
            if isinstance(entry, dict) and entry.get("method") == "bdev_nvme_set_options":
                return entry.get("params") or {}
        return {}

    def bdev_nvme_set_options(self):
        return self._request("bdev_nvme_set_options", **nvme_bdev_opts_params())


    def bdev_set_options(self, bdev_io_pool_size, bdev_io_cache_size, iobuf_small_cache_size, iobuf_large_cache_size):
        params = {"bdev_auto_examine": False}
        if bdev_io_pool_size > 0:
            params['bdev_io_pool_size'] = bdev_io_pool_size
        if bdev_io_cache_size > 0:
            params['bdev_io_cache_size'] = bdev_io_cache_size
        if iobuf_small_cache_size > 0:
            params['iobuf_small_cache_size'] = iobuf_small_cache_size
        if iobuf_large_cache_size > 0:
            params['iobuf_large_cache_size'] = iobuf_large_cache_size
        if params:
            return self._request("bdev_set_options", **params)
        else:
            return False

    def iobuf_set_options(self, small_pool_count, large_pool_count, small_bufsize, large_bufsize):
        params = {}
        if small_pool_count > 0:
            params['small_pool_count'] = small_pool_count
        if large_pool_count > 0:
            params['large_pool_count'] = large_pool_count
        if small_bufsize > 0:
            params['small_bufsize'] = small_bufsize
        if large_bufsize > 0:
            params['large_bufsize'] = large_bufsize
        if params:
            return self._request("iobuf_set_options", **params)
        else:
            return False

    def accel_set_options(self):
        # accel is not in the data path: its per-thread iobuf caches only park
        # buffers (512 small + 64 large per thread used to hold ~160 MiB on a
        # 13-thread node).
        return self._request("accel_set_options",
                             small_cache_size=constants.ACCEL_SMALL_CACHE_SIZE,
                             large_cache_size=constants.ACCEL_LARGE_CACHE_SIZE)

    def distr_status_events_get(self):
        return self._request("distr_status_events_get")

    def distr_status_events_discard_then_get(self, nev_discard, nev_read):
        return self._request("distr_status_events_discard_then_get",
                              nev_discard=nev_discard, nev_read=nev_read)

    def alceml_get_capacity(self, name):
        return self._request("alceml_get_pages_usage", name=name)

    def bdev_ocf_create(self, name, mode, cache_name, core_name):
        return self._request("bdev_ocf_create", name=name, mode=mode,
                              cache_bdev_name=cache_name, core_bdev_name=core_name)

    def bdev_ocf_delete(self, name):
        return self._request("bdev_ocf_delete", name=name)

    def bdev_malloc_create(self, name, block_size, num_blocks):
        return self._request("bdev_malloc_create", name=name,
                              block_size=block_size, num_blocks=num_blocks)

    def ultra21_lvol_bmap_init(self, bdev_name, num_blocks, block_len, page_len, max_num_blocks):
        return self._request("ultra21_lvol_bmap_init",
                              base_bdev=bdev_name, blockcnt=num_blocks,
                              blocklen=block_len, pagelen=page_len,
                              maxblockcnt=max_num_blocks)

    def ultra21_lvol_mount_snapshot(self, snapshot_name, lvol_bdev, base_bdev):
        return self._request("ultra21_lvol_mount", modus="SNAPSHOT",
                              lvol_bdev=lvol_bdev, base_bdev=base_bdev,
                              snapshot_bdev=snapshot_name)

    def ultra21_lvol_mount_lvol(self, lvol_name, base_bdev):
        return self._request("ultra21_lvol_mount", modus="BASE",
                              lvol_bdev=lvol_name, base_bdev=base_bdev)

    def ultra21_lvol_dismount(self, lvol_name):
        return self._request("ultra21_lvol_dismount", lvol_bdev=lvol_name)

    def bdev_jm_create(self, name, name_storage1, block_size=4096, jm_cpu_mask="", shared_placement=False,
                       compression_thread=False, compression_cpu_mask=""):
        params = {
            "name": name,
            "name_storage1": name_storage1,
            "block_size": block_size
        }
        # Per-chunk placement is a cluster-wide opt-in, the JM analog of
        # distrib's shared_placement create flag. Sent only when the cluster
        # has actually been migrated (cluster.shared_placement), so a JM
        # recreated on a node restart matches the distrib placement mode and
        # the on-disk journal records. Omitted (not False) by default to match
        # the spec's "Default: false" semantics.
        if shared_placement:
            params["shared_placement"] = True
        if jm_cpu_mask:
            params["bdb_lcpu_mask"] = int(jm_cpu_mask, 16)
        # Compression thread: currently always off (no caller passes True).
        # compression_cpu_mask is a hex mask string; the data plane wants it
        # as an int, matching bdb_lcpu_mask above.
        if compression_thread:
            params["compression_thread"] = True
            if compression_cpu_mask:
                params["compression_cpu_mask"] = int(compression_cpu_mask, 16)
        return self._request("bdev_jm_create", **params)

    def bdev_jm_delete(self, name, safe_removal=False):
        params = {"name": name}
        if safe_removal is True:
            params["safe_removal"] = True
        return self._request("bdev_jm_delete", **params)

    def ultra21_util_get_malloc_stats(self):
        return self._request("ultra21_util_get_malloc_stats", socket_id=0)

    def ultra21_lvol_mount_clone(self, clone_name, snap_bdev, base_bdev, blockcnt):
        return self._request("ultra21_lvol_mount", modus="CLONE",
                              clone_bdev=clone_name, base_bdev=base_bdev,
                              lvol_bdev=snap_bdev, blockcnt=blockcnt)

    def alceml_unmap_vuid(self, name, vuid):
        return self._request("alceml_unmap_vuid", name=name, vuid=vuid)

    def jm_delete(self):
        return self._request("jm_delete", name=0, vuid=0)

    def framework_start_init(self):
        return self._request("framework_start_init")

    def bdev_examine(self, name):
        return self._request("bdev_examine", name=name)

    def bdev_wait_for_examine(self):
        return self._request("bdev_wait_for_examine")

    def bdev_aio_create(self, name, filename, block_size=0):
        """Create an SPDK AIO bdev over a Linux block device (lblk cluster
        mode). ``filename`` is the device path — prefer the stable
        /dev/disk/by-id symlink. ``block_size`` 0 lets SPDK use the device's
        logical block size. Callers go through utils.create_aio_bdev, which
        passes the block size a device was formatted with
        (NVMeDevice.aio_block_size)."""
        kwargs = {"name": name, "filename": filename}
        if block_size:
            kwargs["block_size"] = block_size
        return self._request("bdev_aio_create", **kwargs)

    def bdev_aio_delete(self, name):
        return self._request("bdev_aio_delete", name=name)

    def bdev_aio_rescan(self, name):
        """Re-read the backing device's size (device grow pickup)."""
        return self._request("bdev_aio_rescan", name=name)

    def bdev_uring_create(self, name, filename, block_size=0):
        """Create an SPDK io_uring bdev over a Linux block device (lblk
        cluster mode, device-mapper nodes: see constants.LBLK_IO_ENGINE_URING).
        Same arguments as bdev_aio_create; callers go through
        utils.create_aio_bdev with io_engine="uring"."""
        kwargs = {"name": name, "filename": filename}
        if block_size:
            kwargs["block_size"] = block_size
        return self._request("bdev_uring_create", **kwargs)

    def bdev_uring_delete(self, name):
        return self._request("bdev_uring_delete", name=name)

    def bdev_uring_rescan(self, name):
        """Re-read the backing device's size (device grow pickup)."""
        return self._request("bdev_uring_rescan", name=name)

    def alceml_bdev_backend_resize_begin(self, name, request_timeout=None):
        """Put an alceml bdev into its resize state: new I/O is held, pending
        I/O drains, and the backing bdev is closed. Answers once the backing
        bdev is closed, so the timeout covers the drain."""
        return self._request("alceml_bdev_backend_resize_begin",
                             request_timeout=request_timeout, name=name)

    def alceml_bdev_backend_resize_end(self, name, b_fail=False, cntr_path="", request_timeout=None):
        """Leave the resize state. With ``b_fail`` False, alceml reopens its
        backing bdev (``cntr_path``, or its own when empty), takes its new
        size, and releases the held I/O. With ``b_fail`` True, alceml fails
        all held and future I/O until it is destroyed."""
        return self._request("alceml_bdev_backend_resize_end",
                             request_timeout=request_timeout,
                             name=name, b_fail=b_fail, cntr_path=cntr_path)

    def bdev_set_qd_sampling_period(self, name, period_us):
        """Enable queue-depth sampling on a bdev so bdev_get_iostat reports
        queue_depth/io_time — the hung-IO watchdog's signal for AIO base
        bdevs (period 0 disables)."""
        return self._request("bdev_set_qd_sampling_period", name=name, period=period_us)

    def bdev_enable_histogram(self, name, enable=True, opc=None):
        # opc filters to a single I/O type (e.g. "read"/"write"); requires
        # SPDK >= 24.01. Toggling disable->enable clears the collected data,
        # which is the only way to reset the (cumulative) histogram.
        kwargs = {"name": name, "enable": enable}
        if opc:
            kwargs["opc"] = opc
        return self._request("bdev_enable_histogram", **kwargs)

    def bdev_get_histogram(self, name):
        # Returns {"histogram": <base64 of uint64 buckets>, "bucket_shift",
        # "tsc_rate"}. Counts are cumulative since enable; diff two snapshots
        # to get a time window.
        return self._request("bdev_get_histogram", name=name)

    def nbd_start_disk(self, bdev_name, nbd_device="/dev/nbd0"):
        return self._request("nbd_start_disk", bdev_name=bdev_name, nbd_device=nbd_device)

    def nbd_stop_disk(self, nbd_device):
        return self._request("nbd_stop_disk", nbd_device=nbd_device)

    def nbd_get_disk(self, nbd_device) -> dict | None:
        """Single nbd-exported disk lookup by ``nbd_device``, mirroring
        ``bdev_get``/``subsystem_get``. ``None`` means the device is not
        currently exported -- including right after ``nbd_stop_disk`` for the
        device just stopped, which SPDK answers with ENODEV ("No such
        device")."""
        try:
            return single_or_none(self._request("nbd_get_disks", nbd_device=nbd_device))
        except RPCRemoteError as e:
            if e.code == -errno.ENODEV:
                return None
            raise

    def bdev_jm_unmap_vuid(self, name, vuid):
        return self._request("bdev_jm_unmap_vuid", name=name, vuid=vuid)

    def nvmf_set_config(self, poll_groups_mask, dhchap_digests=None, dhchap_dhgroups=None):
        params = {"poll_groups_mask": poll_groups_mask}
        if dhchap_digests:
            params["dhchap_digests"] = dhchap_digests
        if dhchap_dhgroups:
            params["dhchap_dhgroups"] = dhchap_dhgroups
        return self._request("nvmf_set_config", **params)

    def jc_set_hint_lcpu_mask(self, jc_singleton_mask):
        return self._request("jc_set_hint_lcpu_mask", hint_lcpu_mask=int(jc_singleton_mask, 16))


    def thread_get_stats(self):
        return self._request("thread_get_stats")

    def framework_get_reactors(self):
        return self._request("framework_get_reactors")

    def thread_set_cpumask(self, app_thread_process_id, app_thread_mask):
        return self._request("thread_set_cpumask",
                              id=app_thread_process_id, cpumask=app_thread_mask)

    def distr_migration_to_primary_start(self, storage_ID, name, qos_high_priority=False):
        params = {
            "name": name,
            "storage_ID": storage_ID,
        }
        if qos_high_priority:
            params["qos_high_priority"] = qos_high_priority
        return self._request("distr_migration_to_primary_start", **params)

    def distr_migration_status(self, name):
        return self._request("distr_migration_status", name=name)

    def distr_migration_failure_start(self, name, storage_ID, qos_high_priority=False, job_size=constants.MIG_JOB_SIZE, jobs=constants.MIG_PARALLEL_JOBS,
                                      relaxed_mode=False, affinity_floor: str | None = None):
        params = {
            "name": name,
            "storage_ID": storage_ID,
        }
        if qos_high_priority:
            params["qos_high_priority"] = qos_high_priority
        if job_size:
            params["job_size"] = job_size
        if jobs:
            params["jobs"] = jobs
        if relaxed_mode:
            params["relaxed_mode"] = True
        _add_affinity_floor(params, affinity_floor)
        return self._request("distr_migration_failure_start", **params)

    def distr_migration_expansion_start(self, name, qos_high_priority=False, job_size=constants.MIG_JOB_SIZE, jobs=constants.MIG_PARALLEL_JOBS,
                                        relaxed_mode=False, keep_placed=False, affinity_floor: str | None = None):
        params = {
            "name": name,
        }
        if qos_high_priority:
            params["qos_high_priority"] = qos_high_priority
        if job_size:
            params["job_size"] = job_size
        if jobs:
            params["jobs"] = jobs
        if relaxed_mode:
            params["relaxed_mode"] = True
        _add_affinity_floor(params, affinity_floor)
        # Page copy distribs only (older data planes reject the parameter): a balancing migration keeps
        # columns that page copies placed on another online device with anti-affinity kept.
        if keep_placed:
            params["keep_placed"] = True
        return self._request("distr_migration_expansion_start", **params)

    def distr_migration_replica_sync_start(self, name, qos_high_priority=False, job_size=constants.MIG_JOB_SIZE,
                                           jobs=constants.MIG_PARALLEL_JOBS):
        """Start the sync-replication catch-up of one distrib (migration type 3, stage "resync").

        A refusal raises ``RPCRemoteError`` whose ``code`` is a positive errno (EBUSY, EAGAIN,
        EALREADY, ...).
        """
        params = {
            "name": name,
        }
        if qos_high_priority:
            params["qos_high_priority"] = qos_high_priority
        if job_size:
            params["job_size"] = job_size
        if jobs:
            params["jobs"] = jobs
        return self._request("distr_migration_replica_sync_start", **params)

    def bdev_raid_add_base_bdev(self, raid_bdev, base_bdev):
        return self._request("bdev_raid_add_base_bdev",
                              raid_bdev=raid_bdev, base_bdev=base_bdev)

    def bdev_raid_remove_base_bdev(self, base_bdev):
        return self._request("bdev_raid_remove_base_bdev", name=base_bdev)

    def get_lvstore(self, name) -> dict | None:
        """Single lvstore lookup by ``name``, mirroring ``bdev_get``/
        ``subsystem_get``/``nbd_get_disk``. ``None`` means the lvstore does
        not currently exist -- SPDK answers ENODEV ("No such device") for an
        unmatched name, an expected outcome while an lvstore has not (yet, or
        no longer) recovered, not a failure."""
        try:
            return single_or_none(self._request("bdev_lvol_get_lvstores", lvs_name=name))
        except RPCRemoteError as e:
            if e.code == -errno.ENODEV:
                return None
            raise

    def bdev_lvol_rename(self, old_name, new_name):
        return self._request("bdev_lvol_rename", old_name=old_name, new_name=new_name)

    def bdev_lvol_resize(self, name, size_in_mib):
        return self._request("bdev_lvol_resize", name=name, size_in_mib=size_in_mib)

    def bdev_lvol_inflate(self, name):
        return self._request("bdev_lvol_inflate", name=name)

    def bdev_distrib_toggle_cluster_full(self, name, cluster_full=False):
        return self._request("bdev_distrib_toggle_cluster_full",
                              name=name, cluster_full=cluster_full)

    def log_set_print_level(self, level):
        return self._request("log_set_print_level", level=level)

    def bdev_lvs_dump(self, lvs_name, file):
        return self._request("bdev_lvs_dump", lvs_name=lvs_name, file=file)

    def jc_explicit_synchronization(self, jm_vuid):
        return self._request("jc_explicit_synchronization", jm_vuid=jm_vuid)

    def jc_replace_jm(self, name_old: str, replacements: list):
        """Swap the JM bdev backing one or more live JC members from
        ``name_old`` to a per-member ``name_new`` in place -- JC re-syncs
        each new JM's journal in the background and, from then on, treats
        it as the member for that slot. Replaces the old
        override_name_on_node naming trick (which faked the replacement
        under the removed peer's old name so JC wouldn't need touching):
        this RPC updates JC's live state directly, so the caller can
        connect the replacement(s) under their own natural name.

        A single storage node can run more than one local JC instance
        against the SAME ``name_old`` bdev at once -- its own redundancy
        set, plus one instance per primary it hosts as secondary/tertiary
        and, on a sync-replication cluster, as a member of a remote triplet
        (each such role uses a distinct ``jm_vuid``). This call covers ALL of
        them in one shot -- never split it: a call that leaves out one of
        them is rejected (-17).

        The new JM keeps the position, and so the site locality, of the old
        one in each journal (``jm_n_local`` of bdev_distrib_create), so on a
        sync-replication cluster ``name_new`` must be on ``name_old``'s site.

        ``replacements``: 1..16 dicts (c_jc_nmax_replace_jm_pairs), each
        ``{"jm_vuid": int, "name_new": str}`` -- ``jm_vuid`` identifies which local JC instance to patch
        (must currently use ``name_old``), ``name_new`` is the bdev to use
        instead (must already exist as a bdev; the caller connects it
        first). The SAME ``name_new`` may cover multiple ``jm_vuid``
        entries -- reusing a bdev already in use by a DIFFERENT jm_vuid on
        this node is fine, only reusing one already in THIS jm_vuid's own
        member list is rejected. Must cover every jm_vuid on this node
        that currently uses ``name_old``, or the whole call is rejected.

        Raises RPCRemoteError with one of the documented codes on
        rejection/failure:
            -10 JC is closing
            -11 invalid JM names (empty, or name_new == name_old)
            -12 another JM replacement is already in progress
            -13 name_old is not used by JC
            -14 this jm_vuid uses name_new already
            -15 the JM of name_old is being removed
            -16 invalid number of replacements (0, or more than 16)
            -17 the replacements do not cover all jm_vuids that use name_old
            -18 the same jm_vuid is given twice
            -19 unknown jm_vuid
            -20 this jm_vuid does not use name_old
            -3  JC started closing during the operation
            -4  the JM context has disappeared during the operation
            -5  failed to prepare or substitute the JM contexts (OOM)
            -6  timed out connecting to the new JM bdev(s)
                (c_jc_tmo_ms_replace_jm_open) -- NOT undone in this case:
                JC keeps retrying to connect. Check the JM bdevs and log.
        """
        return self._request("jc_replace_jm", name_old=name_old, replacements=replacements)

    def listeners_del(self, nqn, trtype, traddr, trsvcid):
        """"
            nqn: Subsystem NQN.
            trtype: Transport type ("RDMA").
            traddr: Transport address.
            trsvcid: Transport service ID (required for RDMA or TCP).
        """
        params = {
            "nqn": nqn,
            "listen_address": {
                "trtype": trtype,
                "adrfam": "IPv4",
                "traddr": traddr,
                "trsvcid": str(trsvcid)
            }
        }

        return self._request("nvmf_subsystem_remove_listener", **params)


    def bdev_distrib_force_to_non_leader(self, jm_vuid=0):
        kwargs = {"jm_vuid": jm_vuid} if jm_vuid else {}
        return self._request("bdev_distrib_force_to_non_leader", **kwargs)

    def bdev_lvol_set_leader(self, lvs, *, leader=False, bs_nonleadership=False):
        return self._request("bdev_lvol_set_leader_all", **{
            "uuid" if utils.UUID_PATTERN.match(lvs) else "lvs_name": lvs,
            "lvs_leadership": leader,
            "bs_nonleadership": bs_nonleadership,
        })

    def bdev_lvol_update_lvstore(self, lvs):
        """Reload the lvstore's blob metadata from disk (spdk_lvs_update_live).

        Pure md refresh — does NOT change leadership. Must be called on a
        non-leader LVS (the SPDK side asserts leader == false). Used before a
        control-plane leadership grant so the grant never serves stale blob
        metadata (the 2026-07-06 LVS_13 hazard of a bare set_leader)."""
        params = {"uuid" if utils.UUID_PATTERN.match(lvs) else "lvs_name": lvs}
        return self._request("bdev_lvol_update_lvstore", **params)

    def bdev_lvol_set_lvs_signal(self, lvs):
        """Send a fabric-level signal to an LVS to drop leadership.

        Used when a peer node's management interface is unavailable but its
        data plane is still healthy.  The signal travels through the hublvol
        fabric connection from THIS node to the peer, causing the peer's
        SPDK to drop LVS leadership without needing a management RPC to the
        peer.
        """
        params = {"uuid" if utils.UUID_PATTERN.match(lvs) else "lvs_name": lvs}
        return self._request("bdev_lvol_set_lvs_signal", **params)

    def bdev_lvol_register(self, name, lvs_name, registered_uuid, blobid, priority_class=0):
        params = {
            "lvol_name": name,
            "lvs_name": lvs_name,
            "thin_provision": True,
            "clear_method": "unmap",
            "blobid": blobid,
            "registered_uuid": registered_uuid,
        }
        if priority_class:
            params["lvol_priority_class"] = priority_class
        return self._request("bdev_lvol_register", **params)

    def bdev_lvol_set_priority_class(self, lvol_name, priority_class):
        """Set the in-memory IO service class of an lvol/snapshot blob.

        Not persisted by SPDK: lost on restart/re-register.
        """
        return self._request("bdev_lvol_set_priority_class",
                             lvol_name=lvol_name, lvol_priority_class=priority_class)

    def nvmf_subsystem_get_controllers(self, nqn):
        return self._request("nvmf_subsystem_get_controllers", nqn=nqn)

    def lvol_crypto_key_delete(self, name, *, idempotent=False):
        """``idempotent=True``: unlike ``bdev_crypto_delete``, a missing key
        does not answer -ENODEV -- ``accel_crypto_key_destroy`` rejects it as
        ``invalid_params`` with message "No key object found" (checked live
        against SPDK), so that is what a retried delete must recognize as
        the no-op it is instead of raising (SFAM-2826)."""
        try:
            return self._request("accel_crypto_key_destroy", key_name=name)
        except RPCRemoteError as e:
            if (idempotent and e.code == RPCErrorCode.invalid_params
                    and "No key object found" in str(e)):
                return None
            raise

    def bdev_lvol_snapshot_register(self, lvol_name, snapshot_name, registered_uuid, blobid):
        params = {
            "lvol_name": lvol_name,
            "snapshot_name": snapshot_name,
            "blobid": blobid,
            "registered_uuid": registered_uuid,
        }
        return self._request("bdev_lvol_snapshot_register", **params)

    def bdev_lvol_clone_register(self, clone_name, snapshot_name, registered_uuid, blobid):
        return self._request("bdev_lvol_clone_register",
                              snapshot_name=snapshot_name, clone_name=clone_name,
                              blobid=blobid, registered_uuid=registered_uuid)

    def distr_replace_id_in_map_prob(self, storage_ID_from, storage_ID_to):
        return self._request("distr_replace_id_in_map_prob",
                              storage_ID_from=storage_ID_from, storage_ID_to=storage_ID_to)

    def nvmf_set_max_subsystems(self, max_subsystems):
        return self._request("nvmf_set_max_subsystems", max_subsystems=max_subsystems)

    def bdev_lvol_set_lvs_opts(self, lvs, *, groupid, subsystem_port=9090, hublvol_port=0, role="primary"):
        """Set lvstore options

        `lvs` must be either an ID or the lvstore name.
        `role` must be one of: "primary", "secondary", "tertiary".
        `hublvol_port` is the NVMe-oF port the LVS exposes its hublvol on
        (per-LVS, distinct from `subsystem_port` which serves lvols).
        """

        return self._request('bdev_lvol_set_lvs_opts', **{
            "uuid" if utils.UUID_PATTERN.match(lvs) else "lvs_name": lvs,
            "groupid": groupid,
            "subsystem_port": subsystem_port,
            "hublvol_port": hublvol_port,
            "role": role,
        })

    def bdev_lvol_get_lvol_delete_status(self, name):
        """
            https://docs.google.com/spreadsheets/d/1cQ1MkCRVRJUTXeO35erFaQc7CF0mV5t52jTIzZsARyY/edit?gid=0#gid=0
        """
        return self._request("bdev_lvol_get_lvol_delete_status", name=name)

    def bdev_lvol_set_lvs_read_only(self, lvs_name, read_only=False):
        return self._request("bdev_lvol_set_lvs_read_only",
                              lvs_name=lvs_name, read_only=read_only)

    def bdev_lvol_create_hublvol(self, lvs, name=None):
        # Only send "name" when explicitly requested. Older data-plane SPDK
        # images (pre 3fcea32f8, 2026-06-16) have no "name" decoder, and
        # spdk_json_decode_object rejects unknown keys outright — sending it
        # unconditionally fails bdev_lvol_create_hublvol on those images, so
        # the hublvol bdev (and its NVMe-oF listener) never gets created on
        # activate. SPDK itself defaults name to "hublvol" when omitted, so
        # leaving it out is behaviour-identical on new images too.
        params = {
            "uuid" if utils.UUID_PATTERN.match(lvs) else "lvs_name": lvs,
        }
        if name is not None:
            params["name"] = name
        return self._request('bdev_lvol_create_hublvol', **params)

    def bdev_lvol_delete_hublvol(self, lvs):
        return self._request('bdev_lvol_delete_hublvol', **{
            "uuid" if utils.UUID_PATTERN.match(lvs) else "lvs_name": lvs,
        })

    def bdev_lvol_connect_hublvol(self, lvs, bdev):
        params = {
            "uuid" if utils.UUID_PATTERN.match(lvs) else "lvs_name": lvs,
            "remote_bdev": bdev,
        }
        return self._request('bdev_lvol_connect_hublvol', **params)

    def jc_set_dual_node(self, enable, *, hold_ms=None, lease_ttl_ms=None, arbitration=None,
                         remote_jm_timeout_ms=None):
        """Tell the journal component whether this is a DUAL-NODE cluster.

        The JC aborts its whole SPDK application when the number of reachable
        journal members drops below jc_ha_nmin_jms(), which is 2 unless the
        dual-node flag is set, and 1 when it is. On a 2-node cluster losing
        the peer leaves exactly 1 of 2 JMs, so without this flag the SURVIVING
        node aborts itself the moment its partner stops -- a single graceful
        `sn shutdown` takes the entire cluster down (soak case 6: "JC detected
        a network outage nd=1 njms=2" / "JC aborts the node due to network
        outage" / core dump, every client path gone, XFS shut down).
        The fork implements the tolerance; nothing ever switched it on.

        The two-node arbitration fields (docs/design/two-node-arbitration.md,
        section 3.1) are optional and sent only when given, so a node without
        the protocol still accepts the call. A call without them resets the
        node to its defaults (arbitration off), so callers on an arbitrated
        cluster pass ``arbitration.dual_node_params``. There is no preferred
        node: the node's own ``preferred`` field defaults to false and is never
        sent.

        Raises ``RPCRemoteError`` when the node rejects the call, for example
        because it was built without the arbitration fields.
        """
        params: dict = {"enable": bool(enable)}
        if hold_ms is not None:
            params["hold_ms"] = int(hold_ms)
        if lease_ttl_ms is not None:
            params["lease_ttl_ms"] = int(lease_ttl_ms)
        if arbitration is not None:
            params["arbitration"] = bool(arbitration)
        if remote_jm_timeout_ms is not None:
            # Campaign c2 (F5); older nodes reject it, see arbitration.set_dual_node.
            params["remote_jm_timeout_ms"] = int(remote_jm_timeout_ms)
        return self._request("jc_set_dual_node", **params)

    # ---- two-node arbitration (docs/design/two-node-arbitration.md, section 3) ----
    # These raise RPCRemoteError with code -errno.ESTALE / EBUSY / EAGAIN /
    # ENOENT / EINVAL as the contract lists; callers decide what each means.

    def jc_lease_renew(self, epoch, ttl_ms):
        return self._request("jc_lease_renew", epoch=int(epoch), ttl_ms=int(ttl_ms))

    def jc_grant_solo(self, epoch, lvs, ttl_ms):
        return self._request("jc_grant_solo", epoch=int(epoch),
                             lvs=[int(v) for v in lvs], ttl_ms=int(ttl_ms))

    def jc_fence(self, epoch, lvs):
        return self._request("jc_fence", epoch=int(epoch), lvs=[int(v) for v in lvs])

    def jc_unfence(self, epoch, lvs):
        return self._request("jc_unfence", epoch=int(epoch), lvs=[int(v) for v in lvs])

    def jc_ha_status(self):
        return self._request("jc_ha_status")

    def jc_wait_events(self, instance, after_seq, timeout_ms=20000, max_events=256):
        """Long-poll for HA events (contract section 3.7).

        The node may hold the request for ``timeout_ms``, so the HTTP timeout
        is set above it; the proxy derives its own SPDK wait from that.
        """
        return self._request(
            "jc_wait_events", request_timeout=int(timeout_ms) / 1000.0 + 5,
            instance=str(instance), after_seq=int(after_seq),
            timeout_ms=int(timeout_ms), max=int(max_events))

    def supports_two_node_arbitration(self):
        """True when the node exposes every RPC the arbiter drives
        (constants.TWO_NODE_ARBITRATION_RPCS).

        Raises:
            RPCException: the node's method list could not be read.
        """
        return set(constants.TWO_NODE_ARBITRATION_RPCS) <= set(self.rpc_get_methods())

    def bdev_lvol_snapshot_group(self, lvs_name, snapshots):
        """One crash-consistent snapshot per consistency-group member.

        ``snapshots`` is a list of {"lvol_name": "LVS_1/LVOL_5",
        "snapshot_name": "SNAP_123"}; all members must be in ``lvs_name``.
        IO on every member is frozen before the first snapshot and released
        after the last; a mid-sequence failure unfreezes first and then
        garbage-collects the snapshots already taken (SPDK side).
        Returns [{"lvol_name", "snapshot_name", "uuid"}, ...]; raises on error.
        """
        return self._request("bdev_lvol_snapshot_group",
                              lvs_name=lvs_name, snapshots=snapshots)

    def jc_suspend_compression(self, jm_vuid, suspend=False):
        """Suspend or resume JC compression on ``jm_vuid``.

        Returns True on success. The data plane
        (alg_journal.cpp:_s_jc_suspend_compression) has exactly one failure
        mode -- ``jm_vuid`` is not in JC's compression tracking map -- and
        always answers plain ``true`` on success; it has no concept of
        "already in that state" (setting the flag to its current value is
        itself a success). So that one failure is not a real error, just
        "nothing to suspend/resume here": returns False for it instead of
        raising, which is what every caller in this codebase already did by
        hand. A connection-level failure
        (``RPCConnectionError``/``RPCHTTPError``/``RPCProtocolError``) still
        raises -- that one IS a real failure, since it means the outcome is
        unknown.
        """
        try:
            return self._request("jc_suspend_compression", jm_vuid=jm_vuid, suspend=suspend)
        except RPCRemoteError:
            return False

    def bdev_nvme_set_multipath_policy(self, name, policy, selector=None,
                                       rr_min_io=None, request_timeout=None):
        """Set the multipath policy on an NVMe bdev.

        ``policy``: ``active_active`` or ``active_passive``.

        ``selector`` (``active_active`` only): ``round_robin`` or
        ``queue_depth``. Omitting it lets SPDK default to ``round_robin``
        with ``rr_min_io`` coerced to 1 (bdev_nvme.c:5626), i.e. the path
        alternates on every IO.

        Note that ``active_active`` load-balances only WITHIN an ANA state:
        ``_bdev_nvme_find_io_path`` (bdev_nvme.c:1150) returns the first
        available ``optimized`` path and reaches ``non_optimized`` only when
        no optimized path exists. Setting it therefore never overrides an
        ANA-expressed primary/failover preference.
        """
        params = {
            "name": name,
            "policy": policy,
        }
        if selector:
            params["selector"] = selector
        if rr_min_io is not None:
            params["rr_min_io"] = rr_min_io
        return self._request("bdev_nvme_set_multipath_policy",
                              request_timeout=request_timeout, **params)

    def bdev_jm_get_status(self, jm_vuid):
        """Journal status for one JM group.

        Returns (on res > 0) a dict with jm_vuid, generation_id,
        total_records, total_bytes, uncompressed_bytes, compression_threshold
        and compression_status -- total_records is the record count the
        compression-backlog alert keys on.
        """
        return self._request("bdev_jm_get_status", jm_vuid=jm_vuid)

    def jc_get_jm_status(self, jm_vuid):
        """
        Returns :-
            { 'jm1': True, 'remote_jm2': True, 'remote_jm3': False}
        If the state is False, it means JM is not ready, or it has an active replication task.
        """
        return self._request("jc_get_jm_status", jm_vuid=jm_vuid)

    def jc_disable_replication(self, jm_vuid):
        """Suspend journal replication on the target JM before a leadership flap.

        Return value:
            True  - no active replication; replication is now suspended for ~12s.
            False - active replication present; management must unblock the LVS
                    port, wait for replication to finish, and retry the full
                    block sequence.
        """
        params = {
            "jm_vuid": jm_vuid,
        }
        return self._request("jc_disable_replication", **params)

    def bdev_distrib_check_inflight_io(self, jm_vuid):
        return self._request("bdev_distrib_check_inflight_io", jm_vuid=jm_vuid)


    def bdev_lvol_remove_from_group(self, group_id, lvol_name_list):
        return self._request("bdev_lvol_remove_from_group",
                              bdev_group_id=group_id, lvol_vbdev_list=lvol_name_list)

    def distrib_set_qos_weights(self, qos_weights):
        """distrib's per-class shares (one table per process: every distrib of
        the node). Set together with alceml's by
        qos_controller.set_node_qos_weights."""
        return self._request("bdev_distrib_set_qos_weights", qos_weights=qos_weights)

    def alceml_set_qos_weights(self, qos_weights):
        """alceml's per-class shares (one table per process: every alceml of
        the node), or ``RPC_UNSUPPORTED`` on a build without the RPC.

        This wrapper used to send bdev_distrib_set_qos_weights, so alceml kept
        its built-in {75, 25, 0, ...}: a class with weight 0 -- replication
        among them -- only got the minimum budget per round on a busy device
        (bf17, 2026-11-08).
        """
        try:
            return self._request("alceml_set_qos_weights", qos_weights=qos_weights)
        except RPCRemoteError as e:
            if e.code == RPC_METHOD_NOT_FOUND:
                return RPC_UNSUPPORTED
            raise

    def jm_get_events(self):
        """Fetch every event the JM currently holds.

        Each entry looks like::

            {"timestamp": "2026-08-19T18:59:59.010000Z",
             "event_type": "jm_compression", "jm_vuid": "1",
             "status": "compression_started", "error_code": 0}

        ``status`` is one of compression_started / compression_finished /
        compression_failed, and a non-zero ``error_code`` means failure.

        Returns the list ([] when the JM holds nothing), ``RPC_UNSUPPORTED``
        when the target build has no such RPC, or None when the call failed.
        The sentinel matters: without it, a cluster running an SPDK build from
        before this RPC existed would log a JSON-RPC error every poll forever.
        """
        try:
            result = self._request("jm_get_events")
        except RPCRemoteError as e:
            if e.code == RPC_METHOD_NOT_FOUND:
                return RPC_UNSUPPORTED
            logger.error(f"jm_get_events failed: {e}")
            return None
        return result or []

    def jc_remove_jm(self, name):
        """Close JC's descriptor + IO channel on a JM bdev and drop its JC
        context, so the bdev itself can then safely be deleted.

        ``name``: the JM bdev name (e.g. ``remote_jm_<uuid>n1``). It must be
        known to JC and **unused by every jm_vuid** -- swap it out of each one
        with ``jc_replace_jm`` first.

        This is the step that must come BEFORE deleting the bdev. Detaching the
        controller while JC still holds a descriptor leaves JC referencing a
        bdev that no longer exists (observed live 2026-09-02: a JC member list
        naming a ``remote_jm_*`` bdev absent from that node's
        ``bdev_get_bdevs``).

        Only one removal may be in progress cluster-side at a time.

        Returns True on success, or ``RPC_UNSUPPORTED`` on a build without the
        RPC (checked, not assumed -- ``spdk:main-latest`` as of 2026-09-02 does
        not expose it, so callers must degrade rather than fail). Any other
        error raises ``RPCRemoteError``, whose ``.code`` distinguishes:

            -10 JC is closing
            -11 invalid (empty) JM name
            -12 this JM is already being removed, or another removal is running
            -13 this JM is not used by JC (unknown name)
            -21 involved in a pending jc_replace_jm
            -22 STILL IN USE by one or more jm_vuids
             -3 JC started closing during the operation
             -6 timed out closing the JM (c_jc_tmo_ms_remove_jm)

        -22 is the useful one for node removal: it is positive proof that some
        jm_vuid on this node still references the JM, including one the control
        plane cannot enumerate (a vuid whose primary has already been removed
        appears in no `decisions` map and under no back-reference). Treat it as
        "do not delete this bdev", never as a transient failure.
        """
        try:
            return self._request("jc_remove_jm", name=name)
        except RPCRemoteError as e:
            if e.code == RPC_METHOD_NOT_FOUND:
                return RPC_UNSUPPORTED
            raise

    def jc_compression_get_status(self, jm_vuid):
        """
        Return value:
            'False': indicates compression has finished or there is no pending compression.
            'True': indicates there is an in-progress compression, and management needs to wait before the fallback.
                    In this situation, management must retry this RPC call every 1 minute until compression is
                    complete. (False response)
        """
        return self._request("jc_compression", jm_vuid=jm_vuid, get_status=True)

    def jc_compression_start(self, jm_vuid):
        return self._request("jc_compression", jm_vuid=jm_vuid)

    def nvmf_port_block(self, port, is_reject=False):
        """Fence ``port``: SPDK stops serving client connections on it.

        Callers fencing a peer's client listener build this client with a
        short budget, e.g. ``node.rpc_client(timeout=0.5, retry=1)``.
        ``timeout`` is per HTTP attempt and the client retries ``retry``
        times with backoff, so the wall clock is roughly (retry+1) x timeout
        plus backoff. While the port is blocked the peer cannot answer
        keep-alives, and the client KATO is 4s: a fence window longer than
        that is an outage. On 2026-08-31 a failing block on a rebooting peer
        with a (5s, 2) budget took 12s, left a healthy survivor fenced, and
        the client lost its last path at 4.1s. A healthy peer answers in
        ~11ms, so 0.5s is ~45x the observed latency.
        """
        params = {"port": port}
        if is_reject:
            params["reject"] = is_reject
        return self._request("nvmf_port_block", **params)

    def nvmf_port_unblock(self, port):
        return self._request("nvmf_port_unblock", port=port)

    def nvmf_get_blocked_ports(self) -> set[int]:
        """Ports currently fenced on this SPDK.

        The RPC returns ``{"blocked_ports": [{"port": N, ...}, ...]}``. Test
        membership against the projected set, never against the raw reply:
        ``port in reply`` tested the dict's keys and read every fenced port as
        open (2026-09-11, k8s rapid failover)."""
        blocked = self._request("nvmf_get_blocked_ports")
        if not blocked:
            return set()
        entries = blocked.get("blocked_ports", []) if isinstance(blocked, dict) else []
        return {int(e.get("port", -1)) for e in entries}

    def bdev_raid_get_bdevs(self, category="online"):
        """The raid bdevs of ``category``: "online" (the default), "configuring",
        "offline" or "all". A raid that lost a member it cannot run without is
        not online, and is still there to be deleted."""
        return self._request("bdev_raid_get_bdevs", category=category)

    def rpc_get_methods(self):
        """Names of every RPC method the node's running SPDK app exposes
        (standard SPDK ``rpc_get_methods``). Used to probe data-plane
        capabilities without side effects — e.g. whether the image carries
        the runtime shared-placement RPCs (see
        cluster_ops.all_nodes_support_shared_placement)."""
        return self._request("rpc_get_methods")

    def bdev_lvs_dump_tree(self, lvstore_uuid):
        return self._request("bdev_lvs_dump_tree", uuid=lvstore_uuid)

    # -----------------------------------------------------------------------
    # Live volume migration RPCs
    # -----------------------------------------------------------------------

    def bdev_lvol_set_migration_flag(self, name):
        """Mark *name* (composite lvol bdev) as a migration-target lvol."""
        return self._request("bdev_lvol_set_migration_flag", lvol_name=name)

    def bdev_lvol_transfer(self, name, offset, batch_size, bdev_name, operation="migrate", lvol_id=0,
                           allow_partial=False, priority_class=0, partial_base=0, dest_clone=False,
                           cow_landing=False, applied=None):
        """
        Start an async blob transfer from *name* (source composite bdev) to the
        NVMe-oF bdev *bdev_name* attached on the caller's node.

        Returns the RPC result (truthy on success) or None on error.
        Poll progress with :meth:`bdev_lvol_transfer_stat`.

        *allow_partial* opts this transfer into the dirty-bitmap delta path: the
        SPDK side then ships only the ranges written since the previous snapshot
        instead of every allocated cluster. It is a REQUEST, not a guarantee --
        the fork gates the bitmap path on the snapshot carrying a COMPLETE
        dirty generation and silently sends a full transfer whenever it does
        not, so passing it can never produce less data than the destination
        needs *from this transfer*.

        What it does NOT excuse is the destination's starting content: a partial
        transfer only ships the delta, so everything outside the delta must
        already be on the destination. Pass it only when the landing volume is a
        clone of the destination's copy of the PREVIOUS snapshot, and pass that
        snapshot's SOURCE blob id as *partial_base*: the fork sends a delta only
        if the snapshot's dirty generation started at exactly that blob, and
        without a base it sends everything. Passing it for a transfer into a
        fresh empty volume would silently drop every cluster the delta does not
        cover.

        *dest_clone*: the destination is a clone of the snapshot whose copy
        the delta applies on (the cutover clone): partial clusters are CoW'd
        there (cow_landing), no merge follows, and no completion signal is
        written into it. Never dropped on a retry: an SPDK without it answers
        with a decode error (strict decoding), which the caller reads as "not
        supported" -- sending into the clone without it would write that
        signal as data at offset 0 of the clone.

        *priority_class* is the IO class the transfer reads its source in,
        without changing the source's own class (0 = the source's own). An SPDK
        older than the parameter refuses the whole request, so it is retried
        once without it, which reads in the source's class as before.

        *cow_landing* (delta transfers only) asks the source NOT to pre-allocate
        the clusters the delta covers only partly: the destination's first
        write into such a cluster copies it from the landing volume's base
        (page copy on a copy-offload lvstore), so no bdev_lvol_merge_base is
        needed afterwards. Pass it only when the landing volume was chained to
        its base BEFORE the transfer and the destination has page copy. An SPDK
        without the parameter refuses it as undecodable; the transfer is then
        retried without it (the merge path).

        *applied*, if a dict, receives ``cow_landing``: whether the request the
        SPDK accepted carried it -- only then may the caller skip the merge.
        """
        if applied is not None:
            applied["cow_landing"] = False
        params = {
            "lvol_name": name,
            "lvol_id": lvol_id,
            "offset": offset,
            "cluster_batch": batch_size,
            "gateway": bdev_name,
            "operation": operation,
        }
        # A delta needs both: the request and the base it applies on top of.
        # An SPDK older than partial_base refuses the whole request (it was
        # disabled in 52e75afb2 while the fork's destination side corrupted
        # partial transfers), so it is retried without the delta, then without
        # the class: each step back sends more, never less.
        if dest_clone:
            params["dest_clone"] = True
        attempts = []
        if allow_partial and partial_base:
            delta = dict(params, allow_partial=True, partial_base=int(partial_base),
                         **({"priority_class": priority_class} if priority_class else {}))
            if cow_landing:
                attempts.append(dict(delta, cow_landing=True))
            attempts.append(delta)
        if priority_class:
            attempts.append(dict(params, priority_class=priority_class))
        for i, extra in enumerate(attempts):
            try:
                ret = self._request("bdev_lvol_transfer", **extra)
            except RPCRemoteError as e:
                if "decode" not in str(e):
                    raise
                nxt = attempts[i + 1] if i + 1 < len(attempts) else params
                logger.warning("bdev_lvol_transfer: SPDK does not take %s; retrying %s without it",
                               ", ".join(k for k in ("cow_landing", "partial_base", "priority_class")
                                         if k in extra and k not in nxt),
                               name)
                continue
            if applied is not None:
                applied["cow_landing"] = bool(extra.get("cow_landing"))
            return ret
        return self._request("bdev_lvol_transfer", **params)

    def bdev_lvol_merge_base(self, name, priority_class=None):
        """After a partial transfer into the landing volume *name*: START
        filling every block the transfer did not write from the volume's base
        (its parent), before it is converted. Returns the job's state at once
        (``state`` none/running/done/failed, ``rc``, ``clusters``, ``ranges``,
        ``bytes``, ``ms``); idempotent. A failed job with ``rc`` ``-ESTALE``:
        the node no longer knows what arrived (it restarted), and the transfer
        must be repeated into a fresh landing volume.

        *priority_class* is the wire IO class of the merge's reads and writes
        (the replication's, like the transfer's source reads); None leaves the
        blobs' own classes. An SPDK older than the parameter refuses it as an
        undecodable request: the merge is then started without it."""
        if priority_class is None:
            return self._request("bdev_lvol_merge_base", lvol_name=name)
        try:
            return self._request("bdev_lvol_merge_base", lvol_name=name,
                                 priority_class=priority_class)
        except RPCRemoteError as e:
            if "decode" not in str(e):
                raise
            logger.warning("bdev_lvol_merge_base on %s:%s does not take priority_class "
                           "(older SPDK): merging %s in the blobs' own classes",
                           self.host, self.port, name)
            return self._request("bdev_lvol_merge_base", lvol_name=name)

    def bdev_lvol_merge_base_stat(self, name):
        """State of the landing volume *name*'s merge job (see bdev_lvol_merge_base)."""
        return self._request("bdev_lvol_merge_base_stat", lvol_name=name)

    def bdev_lvol_dirty_bitmap_info(self, name):
        """The dirty-tracking state of *name*'s blob and the lvstore's count of
        writes executed locally while not leading (replication_delta.py)."""
        return self._request("bdev_lvol_dirty_bitmap_info", lvol_name=name)

    def bdev_lvol_transfer_stat(self, name: str):
        """
        Return transfer status for *name* (source composite bdev).

        Result dict keys:
          ``transfer_state``: "No process" | "In progress" | "Failed" | "Done"
          ``offset``:         last written byte offset
        """
        return self._request("bdev_lvol_transfer_stat", lvol_name=name)

    def bdev_lvol_add_clone(self, lvol_name, parent_snapshot_name):
        """
        Link *lvol_name* (composite) to its predecessor snapshot
        *parent_snapshot_name* (composite) on the same lvstore.

        Must be called on the target node after a successful blob transfer,
        before converting the lvol to a snapshot.
        """
        return self._request("bdev_lvol_add_clone",
                              lvol_name=parent_snapshot_name, child_name=lvol_name)

    def bdev_lvol_convert(self, name):
        """
        Convert a writable lvol *name* (composite) into an immutable snapshot
        in-place.  Called on the target node after :meth:`bdev_lvol_add_clone`.
        """
        return self._request("bdev_lvol_convert", lvol_name=name)

    def bdev_lvol_get_lvols(self, lvs_name):
        """
        Return the list of lvols on *lvs_name*.

        Each entry is a dict that includes at least ``name`` and ``blobid``.
        Used during the final migration step to retrieve the target lvol's blobid.
        """
        return self._request("bdev_lvol_get_lvols", lvs_name=lvs_name)

    def bdev_lvol_transfer_final_step(self, lvol_name, lvol_id, snapshot_name, batch_size, gateway, operation,
                                      partial_base=0, cow_landing=False, applied=None):
        """
        Start the final (live) transfer of a writable lvol from source to target.
        The source I/O is frozen for the brief delta transfer, then resumed.

        Used both for intra-cluster migration (``operation="migrate"``, metadata
        only) and cross-cluster replication cutover / fail-back
        (``operation="replicate"``, metadata + data).

        Args:
            lvol_name:     source lvol composite bdev name
            lvol_id:       map_id of the target lvol (from :meth:`bdev_lvol_get_lvols`)
            snapshot_name: composite name of the last transferred snapshot on target
            batch_size:    cluster batch size – pass ``2`` for the final step
            gateway:       target hub lvol bdev name (NVMe-oF attached on source)
            operation:     ``"migrate"`` or ``"replicate"``
            partial_base:  SOURCE blob id of the snapshot whose copy the target
                           lvol is a clone of. Non-zero asks for the dirty-page
                           delta written since that snapshot instead of every
                           dirty cluster whole, landed copy-on-write in the clone
                           (``allow_partial`` + ``cow_landing``). The caller must
                           have checked what SPDK cannot see (no other member
                           wrote, the target really is that copy's clone). SPDK
                           still falls back to whole clusters on its own when the
                           volume's dirty generation does not qualify.
            cow_landing:   the target lvol is already a clone of *snapshot_name*:
                           SPDK sends no "transfer_task_completed" chaining page.
                           A cross-cluster receiver never intercepts that page (it
                           does so only for lvols with the intra-cluster
                           migration flag), so without this it lands as DATA on
                           the clone's first 4 KiB. Always true for the
                           replicate cutover, whose target is always that clone.
            applied:       optional dict; receives ``partial`` and
                           ``cow_landing`` -- whether SPDK accepted those
                           parameters (not whether it used the delta; its log
                           says that).

        A delta never goes without ``cow_landing``: the target is a clone and
        has no merge step afterwards, so pre-allocated clusters would read the
        blocks the delta does not carry as zeroes. An SPDK that does not decode
        the parameters gets the plain request: whole clusters, as before.

        Poll progress with :meth:`bdev_lvol_transfer_stat` using *lvol_name*.
        """
        params = {
            "lvol_name": lvol_name,
            "lvol_id": lvol_id,
            "snapshot_name": snapshot_name,
            "cluster_batch": batch_size,
            "gateway": gateway,
            "operation": operation,
        }
        if applied is not None:
            applied.update(partial=False, cow_landing=False)
        extra: dict = {}
        if cow_landing or partial_base:
            extra["cow_landing"] = True
        if partial_base:
            extra.update(allow_partial=True, partial_base=int(partial_base))
        if extra:
            try:
                ret = self._request("bdev_lvol_transfer_final_step", **extra, **params)
            except RPCRemoteError as e:
                if "decode" not in str(e):
                    raise
                logger.warning("bdev_lvol_transfer_final_step: SPDK does not take %s; "
                               "sending %s in whole clusters", ", ".join(sorted(extra)), lvol_name)
            else:
                if applied is not None:
                    applied.update(partial=bool(partial_base), cow_landing=True)
                return ret
        return self._request("bdev_lvol_transfer_final_step", **params)

    def bdev_lvol_batch_transfer_final_step(self, lvol_names, lvol_ids, snapshot_names, batch_size, gateway, operation):
        """
        Start the final transfer step for a batch of lvols simultaneously.

        Intended for shared-namespace subsystems where multiple lvols must be
        frozen, transferred, and resumed together to keep their namespace IDs
        consistent across source and target.  Each list argument must have the
        same length; position N in each list describes one lvol.

        Args:
            lvol_names:     list of source lvol composite bdev names
            lvol_ids:       list of map_ids of the corresponding target lvols
                            (from :meth:`bdev_lvol_get_lvols`)
            snapshot_names: list of composite names of the last transferred
                            snapshot for each lvol on the target
            batch_size:     cluster batch size – pass ``2`` for the final step
            gateway:        target hub lvol bdev name (NVMe-oF attached on source);
                            shared across all lvols in the batch
            operation:      ``"migrate"`` or ``"replicate"``

        Poll per-lvol progress with :meth:`bdev_lvol_transfer_stat` using
        the corresponding entry from *lvol_names*.
        """
        return self._request("bdev_lvol_batch_transfer_final_step",
                              lvol_names=lvol_names,
                              ids=lvol_ids,
                              snapshots=snapshot_names,
                              cluster_batch=batch_size,
                              gateway=gateway,
                              operation=operation)

    # ---- S3 Backup RPCs ----

    def bdev_s3_create(self, name: str, bucket_name: str,
                       secondary_target: int, with_compression: bool,
                       snapshot_backups: bool, verify_tls: bool = True,
                       use_path_style: bool = False,
                       region: str | None = None,
                       endpoint: str | None = None,
                       access_key_id: SecretStr | None = None,
                       secret_access_key: SecretStr | None = None,
                       bdb_lcpu_mask: int | None = None,
                       s3_lcpu_mask: int | None = None,
                       s3_thread_pool_size: int | None = None,
                       s3_request_timeout_ms: int | None = None,
                       s3_request_hard_abort_ms: int | None = None,
                       s3_request_max_attempts: int | None = None,
                       s3_retry_burst: int | None = None,
                       s3_retry_refill_ms: int | None = None,
    ):
        """Create an S3 bdev for one bucket.

        A device serves exactly one bucket with one set of credentials, so
        reading a second bucket means creating a second device. Attach it to an
        lvstore with bdev_lvol_s3_bdev.

        What the device cannot function without has no default. What the data
        plane has its own default for is Optional and omitted from the payload
        when absent. Nothing here uses ``0`` or ``""`` to mean "unset": the data
        plane already reads zero that way for the masks and the pool size
        (bdev_s3_impl.cpp:1204, 1222, 1239), so an explicit 0 would behave as
        absent while reading as a deliberate choice.

        Args:
            bucket_name: the bucket this device reads and writes. A device
                without one cannot service any I/O.
            region: the bucket's region. Absent means the SDK resolves it, the
                same way it resolves credentials -- the data plane leaves its
                config untouched when this is not given.
            secondary_target: 0=S3, 1=FileSystem. The caller holds a
                SecondaryTarget enum and converts at this boundary.
            with_compression: enable ISA-L compression.
            snapshot_backups: selects the backup object layout
                ({s3_id}/{mid}/{extent}) rather than the tiering one.
            verify_tls: verify the endpoint's certificate.
            use_path_style: path-style addressing, needed by MinIO and most
                S3-compatible stores.
            endpoint: an S3-compatible endpoint, e.g. "http://minio:9000".
                Absent means the SDK resolves AWS's endpoint from the region.
            access_key_id / secret_access_key: absent means the node's instance
                role, via the SDK's default credential provider chain. Callers
                derive them from an S3Credentials pair, so they arrive together
                or not at all.
            bdb_lcpu_mask: CPU mask for this bdev's SPDK thread. Absent lets the
                data plane derive one from the app core mask.
            s3_lcpu_mask: CPU mask for the AWS SDK thread pool. Absent leaves the
                data plane's own choice, which pins onto SPDK reactor cores --
                so callers that care should compute one.
            s3_thread_pool_size: AWS SDK thread pool size. Absent means the data
                plane's default of 32.
            s3_request_timeout_ms: how long a single AWS SDK call may hang
                before the watchdog cooperatively aborts it. Absent means the
                data plane's default of 5000.
            s3_request_hard_abort_ms: grace period *after*
                s3_request_timeout_ms before the watchdog forces the request
                to a terminal FAILED state, bypassing the AWS SDK entirely --
                not a standalone threshold. Absent means the data plane's
                default of 10000.
            s3_request_max_attempts: attempts the bdev makes at the AWS SDK
                per I/O, including the first. Absent means the data plane's
                default.
            s3_retry_burst: retry budget shared by all requests of this
                device. Absent means the data plane's default.
            s3_retry_refill_ms: refill period for the retry budget, one
                token per this many ms. Absent means the data plane's
                default.
        """
        params: dict[str, Any] = {
            "name": name,
            "bucket_name": bucket_name,
            "secondary_target": secondary_target,
            "with_compression": with_compression,
            "snapshot_backups": snapshot_backups,
            "verify_tls": verify_tls,
            "use_path_style": use_path_style,
        }
        optional: dict[str, Any] = {
            "region": region,
            "endpoint": endpoint,
            "access_key_id": access_key_id,
            "secret_access_key": secret_access_key,
            "bdb_lcpu_mask": bdb_lcpu_mask,
            "s3_lcpu_mask": s3_lcpu_mask,
            "s3_thread_pool_size": s3_thread_pool_size,
            "s3_request_timeout_ms": s3_request_timeout_ms,
            "s3_request_hard_abort_ms": s3_request_hard_abort_ms,
            "s3_request_max_attempts": s3_request_max_attempts,
            "s3_retry_burst": s3_retry_burst,
            "s3_retry_refill_ms": s3_retry_refill_ms,
        }
        params.update({k: v for k, v in optional.items() if v is not None})
        return self._request("bdev_s3_create", **params)

    def bdev_lvol_create_poller_group(self, cpu_mask):
        """Create helper poll group threads for S3 backup transfers.
        Must be called before any S3 backup/recovery operations.
        Args:
            cpu_mask: hex CPU mask for helper threads (e.g. '0x1')
        """
        return self._request("bdev_lvol_create_poller_group", cpu_mask=cpu_mask)

    def bdev_lvol_s3_bdev(self, lvs_name: str, bdev_name: str):
        """Attach an S3 bdev to the given lvstore.
        The S3 bdev must already exist (created via bdev_s3_create).
        Called once per lvstore at setup time (cluster activate, node restart)."""
        return self._request("bdev_lvol_s3_bdev", lvs_name=lvs_name, s3_bdev=bdev_name)

    def bdev_lvol_s3_backup(self, s3_id: int, snapshot_names: list[str],
                            s3_bdev: str, cluster_batch: int = 1):
        """Start an async backup of snapshots to S3.
        Args:
            s3_id: unique backup identifier (uint32, < 2**30)
            snapshot_names: snapshot composite bdev names, NEWEST first -- the
                data plane unions their cluster maps first-writer-wins, so the
                newest snapshot's allocation must be seen first.
            s3_bdev: which S3 device to write through. Required: an lvstore may
                carry several, and "the first" is ambiguous.
            cluster_batch: batch size in clusters (default 1)
        Returns RPC result (truthy on success). Poll with bdev_lvol_transfer_stat.

        Raises:
            RPCRemoteError: with code -errno.EBUSY if s3_bdev already has
                another backup/recovery/merge transfer in flight -- the caller
                should retry once that transfer completes, not treat this as a
                failure. Concurrent transfers against the same device corrupt
                the shared channel state.
        """
        return self._request(
            "bdev_lvol_s3_backup", 
            s3_id=s3_id,
            s3_bdev=s3_bdev,
            snapshot_names=snapshot_names,
            cluster_batch=cluster_batch,
)

    # Backup/recovery polling: use bdev_lvol_transfer_stat(lvol_name) which
    # reads lvol->transfer_status on the data plane. Works for backup (pass
    # snapshot bdev name) and recovery (pass target lvol name). Merge has
    # lvol=NULL on data plane, so it's polled separately via
    # bdev_lvol_s3_merge_stat(s3_id, old_s3_id) below.

    def bdev_lvol_s3_merge(self, s3_id: int, old_s3_id: int, cluster_batch: int,
                           s3_bdev: str, lvs_name: str | None = None,
                           allow_exist: bool = True):
        """Merge two backups: keep s3_id and merge old_s3_id into it.

        This shortens the backup chain. Both backups must live in the bucket
        served by s3_bdev -- a merge reads one and writes the other.

        allow_exist: if True (default), an EEXIST response -- a matching
        merge already queued/running on the data plane, e.g. from a prior
        call whose RPC connection dropped before the response arrived -- is
        treated the same as a fresh success (returns True) rather than
        raised. A caller that needs to distinguish "started this call" from
        "already running" can pass allow_exist=False.

        Raises:
            RPCRemoteError: with code -errno.EBUSY if s3_bdev already has
                another transfer in flight -- retry rather than fail; see
                bdev_lvol_s3_backup.
        """
        params: dict[str, Any] = {
            "s3_id": s3_id,
            "old_s3_id": old_s3_id,
            "cluster_batch": cluster_batch,
            "s3_bdev": s3_bdev,
        }
        if lvs_name:
            params["lvs_name"] = lvs_name
        try:
            return self._request("bdev_lvol_s3_merge", **params)
        except RPCRemoteError as e:
            if allow_exist and e.code == -17:
                logger.debug("Merge %s -> %s already in progress", old_s3_id, s3_id)
                return True
            raise

    def bdev_lvol_s3_merge_stat(self, s3_id, old_s3_id):
        """Return merge status for the (s3_id, old_s3_id) pair.

        Result dict keys:
          ``transfer_state``: "No process" | "In progress" | "Failed" | "Done"
        """
        return self._request("bdev_lvol_s3_merge_stat", s3_id=s3_id, old_s3_id=old_s3_id)

    def bdev_lvol_s3_recovery(self, lvol_name: str, s3_ids: list[int],
                              cluster_batch: int, s3_bdev: str):
        """Restore a chain of S3 backups into a new lvol.
        Args:
            lvol_name: target lvol name to restore into
            s3_ids: list of S3 backup IDs (uint32) forming the chain, NEWEST
                first: the data plane claims each cluster for the first id that
                offers it (prepare_s3_clusters is first-writer-wins), so the
                newest backup's data must win.
            cluster_batch: batch size in clusters
            s3_bdev: which S3 device to read from. Required: a restore from a
                foreign bucket attaches a second device, so "the first" is
                ambiguous exactly when it matters.

        Raises:
            RPCRemoteError: with code -errno.EBUSY if s3_bdev already has
                another transfer in flight -- retry rather than fail; see
                bdev_lvol_s3_backup.
        """
        return self._request("bdev_lvol_s3_recovery",
                              lvol_name=lvol_name,
                              cluster_batch=cluster_batch,
                              s3_ids=s3_ids,
                              s3_bdev=s3_bdev)

    def bdev_s3_delete(self, name: str):
        """Delete an S3 bdev.

        Used to release the device a restore attached for a foreign bucket.
        """
        return self._request("bdev_s3_delete", name=name)

    def bdev_lvol_s3_delete(self, s3_ids: list[int]):
        """Delete all S3 backups for the given IDs (list of uint32)."""
        # RPC still missing on data plane — use dummy
        return self._request("bdev_lvol_s3_delete", s3_ids=s3_ids)

    def bdev_nvme_get_controller_health_info(self, name):
        return self._request("bdev_nvme_get_controller_health_info", name=name)
