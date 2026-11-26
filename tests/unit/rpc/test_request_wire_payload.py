"""Regression test: _request must omit "params" entirely for a zero-argument
call, not send an empty object.

Some SPDK RPC handlers (framework_start_init is the one that broke in
production) reject any request carrying a "params" field at all, even `{}` --
"framework_start_init requires no parameters". _request2 already got this
right (`if params: payload['params'] = params`); _request regressed it by
always setting `'params': kwargs`.

Also the wire payloads of the distrib create and of the cluster-map updates.
"""
import itertools
import json
from unittest.mock import MagicMock, patch

import pytest
from pydantic import SecretStr

from simplyblock_core.rpc_client import RPCClient


def _make_json_response(payload):
    response = MagicMock()
    response.status_code = 200
    response.json.return_value = payload
    response.content = json.dumps(payload).encode()
    response.text = json.dumps(payload)
    return response


def _make_client():
    with patch("simplyblock_core.rpc_client.requests.session") as session_factory:
        session = MagicMock()
        session_factory.return_value = session
        client = RPCClient("host", 9999, "user", SecretStr("pass"))
        client._fake_session = session
        return client


def _posted_payload(client):
    return json.loads(client._fake_session.post.call_args.kwargs["data"])


def test_zero_argument_call_omits_params_key():
    client = _make_client()
    client._fake_session.post.return_value = _make_json_response({
        "jsonrpc": "2.0", "id": 1, "result": True,
    })

    client.framework_start_init()

    assert "params" not in _posted_payload(client)


def test_call_with_arguments_still_sends_params():
    client = _make_client()
    client._fake_session.post.return_value = _make_json_response({
        "jsonrpc": "2.0", "id": 1, "result": True,
    })

    client._request("bdev_examine", name="foo")

    assert _posted_payload(client)["params"] == {"name": "foo"}


# RPCSessionPool caches a session per (host, port, ...): a port per client
# keeps each test on the session it patched.
_ports = itertools.count(19100)


def _response(result):
    payload = {"jsonrpc": "2.0", "id": 1, "result": result}
    response = MagicMock()
    response.status_code = 200
    response.json.return_value = payload
    response.text = json.dumps(payload)
    return response


def _answering_client(*results):
    """A client whose session answers ``results`` in order."""
    with patch("simplyblock_core.rpc_client.requests.session") as session_factory:
        session = MagicMock()
        session_factory.return_value = session
        client = RPCClient("127.0.0.1", next(_ports), "user", SecretStr("pass"), timeout=1, retry=0)
    session.post.side_effect = [_response(r) for r in results]
    return client, session


def _posted(session):
    """Every posted JSON-RPC request, in order."""
    return [json.loads(call.kwargs["data"]) for call in session.post.call_args_list]


def test_distrib_create_sends_jm_names_and_vuid():
    # The create probes for an existing bdev first: none.
    client, session = _answering_client([], True)
    client.bdev_distrib_create(
        "distrib_1", 1, 2, 1, 1000, 4096, ["jm_n1", "remote_jm_n2n1"], 4096, jm_vuid=7)
    probe, create = _posted(session)
    assert probe["method"] == "bdev_get_bdevs" and probe["params"] == {"name": "distrib_1"}
    assert create["method"] == "bdev_distrib_create"
    assert create["params"]["jm_names"] == "jm_n1,remote_jm_n2n1"
    assert create["params"]["jm_vuid"] == 7


@pytest.mark.parametrize("method", ["distr_add_nodes", "distr_add_devices"])
def test_cluster_map_update_posts_the_payload_unchanged(method):
    client, session = _answering_client(True)
    payload = {"map_cluster": {"n1": {"status": "online"}}}
    getattr(client, method)(payload)
    assert _posted(session) == [{"id": 1, "method": method,
                                 "params": {"map_cluster": {"n1": {"status": "online"}}}}]
