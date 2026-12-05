"""A restart that finds no device says so in terms of what went wrong.

When the node agent refuses every bind, SPDK starts with no device on its
driver and the restart ends in "No NVMe devices was found!". The refusals were
logged thirty seconds earlier, as separate errors, and the last line named a
symptom (OpenShift on GCP, 2026-11-30: "SPDK PCI drivers are not fully loaded"
read as missing drives).

The restart itself is left as it is, refused binds or not. On that host the
attempt after the failed one succeeded, with the drivers loaded during the
failed one. A restart that stopped at the refusals would not have got there.
"""
import inspect
from unittest.mock import MagicMock, patch

import pytest
from flask import Flask

from simplyblock_core import snode_client, storage_node_ops
from simplyblock_core.models.nvme_device import NVMeDevice
from simplyblock_core.models.storage_node import StorageNode
from simplyblock_web import utils as web_utils
from simplyblock_web.api.internal.storage_node import docker as agent_api

ADDRESSES = ["0000:00:04.0", "0000:00:05.0", "0000:00:06.0", "0000:00:07.0"]


class Agent:
    def __init__(self, refuse=()):
        self.refuse = set(refuse)
        self.bound: list[str] = []

    def bind_device_to_spdk(self, pci):
        if pci in self.refuse:
            raise RuntimeError("Invalid http status: 500")
        self.bound.append(pci)


def _node():
    snode = StorageNode()
    snode.uuid = "d97664ba-3282-4916-b2c5-1ecdae8f1bbd"
    snode.ssd_pcie = list(ADDRESSES)
    snode.nvme_devices = []
    for pci in ADDRESSES:
        device = NVMeDevice()
        device.pcie_address = pci
        device.status = NVMeDevice.STATUS_ONLINE
        snode.nvme_devices.append(device)
    return snode


def _refused(agent, spdk_bound=()):
    return storage_node_ops._rebind_own_devices_to_spdk(
        _node(), agent, {"spdk_pcie_list": list(spdk_bound)})


def _answered(reason="Invalid http status: 500"):
    return snode_client.SNodeAgentError(reason)


def _not_reached(reason="HTTPConnectionPool(host='10.0.0.1', port=5000): Max retries exceeded"):
    return snode_client.SNodeUnreachableError(reason)


def test_the_refused_binds_are_handed_back():
    refused = _refused(Agent(refuse=ADDRESSES[:2]))
    assert {pci: str(error) for pci, error in refused.items()} == {
        ADDRESSES[0]: "Invalid http status: 500", ADDRESSES[1]: "Invalid http status: 500"}


def test_a_refused_bind_does_not_stop_the_others():
    agent = Agent(refuse=ADDRESSES[:1])
    _refused(agent)
    assert sorted(agent.bound) == ADDRESSES[1:]


def test_nothing_refused_hands_back_nothing():
    assert _refused(Agent()) == {}
    assert _refused(Agent(refuse=ADDRESSES), spdk_bound=ADDRESSES) == {}


def test_no_device_after_refused_binds_names_the_binds():
    message = storage_node_ops._no_nvme_devices_message(
        _node(), {pci: _answered() for pci in ADDRESSES})
    assert message.startswith("No NVMe devices was found!")
    for pci in ADDRESSES:
        assert pci in message
    assert "Invalid http status: 500" in message
    assert "node agent" in message


def test_an_agent_that_was_not_reached_is_not_said_to_have_answered():
    """No answer is not a refusal, and the agent's log has nothing on a
    request that never got to it."""
    message = storage_node_ops._no_nvme_devices_message(
        _node(), {pci: _not_reached() for pci in ADDRESSES})
    assert "gave no answer" in message
    assert "Max retries exceeded" in message
    for pci in ADDRESSES:
        assert pci in message
    assert "answered" not in message
    assert "refused" not in message
    assert "log" not in message


def test_an_agent_that_answered_an_error_is_said_to_have_answered():
    message = storage_node_ops._no_nvme_devices_message(
        _node(), {pci: _answered("Invalid http status: 500: [Errno 19] No such device") for pci in ADDRESSES})
    assert "answered" in message
    assert "[Errno 19] No such device" in message
    assert "gave no answer" not in message
    assert "refused" not in message


def test_binds_that_failed_in_different_ways_are_each_named_with_their_own():
    message = storage_node_ops._no_nvme_devices_message(_node(), {
        ADDRESSES[0]: _not_reached(), ADDRESSES[1]: _answered(), ADDRESSES[2]: _answered()})
    not_reached, answered = sorted(
        (sentence for sentence in message.split(". ") if "0000:" in sentence),
        key=lambda sentence: "answered" in sentence)
    assert "gave no answer" in not_reached and "Max retries exceeded" in not_reached
    assert ADDRESSES[0] in not_reached and ADDRESSES[1] not in not_reached
    assert "Invalid http status: 500" in answered and ADDRESSES[0] not in answered
    assert ADDRESSES[1] in answered and ADDRESSES[2] in answered
    assert ADDRESSES[3] not in message


def test_a_failure_that_is_neither_is_called_neither():
    message = storage_node_ops._no_nvme_devices_message(_node(), {ADDRESSES[0]: ValueError("not a payload")})
    assert "not a payload" in message
    assert "answered" not in message
    assert "gave no answer" not in message


def test_no_device_with_no_refused_bind_keeps_the_plain_message():
    assert storage_node_ops._no_nvme_devices_message(_node(), {}) == "No NVMe devices was found!"


def test_an_exception_with_no_text_is_still_named():
    class Silent(Agent):
        def bind_device_to_spdk(self, pci):
            raise TimeoutError()

    snode = _node()
    refused = storage_node_ops._rebind_own_devices_to_spdk(snode, Silent(), {"spdk_pcie_list": []})
    assert "(TimeoutError)" in storage_node_ops._no_nvme_devices_message(snode, refused)


def test_the_restart_goes_on_after_refused_binds_and_reports_them():
    """The restart is too large to drive here, so this reads its source: the
    answer is kept, nothing returns on it, and the message is built from it.
    That it carries on is shown on a cluster, not by this test."""
    src = inspect.getsource(storage_node_ops._restart_storage_node_impl)
    assert "failed_binds = _rebind_own_devices_to_spdk(" in src
    assert "if not _rebind_own_devices_to_spdk(" not in src
    assert "_no_nvme_devices_message(snode, failed_binds)" in src


def test_a_device_named_with_the_restart_is_bound_with_the_node_s_own():
    """--ssd-pcie adds the address to the node's own before they are bound, so
    its bind is one of those the last line names. The restart had a bind of
    its own for it, whose failure went to the log alone."""
    src = inspect.getsource(storage_node_ops._restart_storage_node_impl)
    taken = src.index("snode.ssd_pcie.append(new_ssd)")
    bound = src.index("_rebind_own_devices_to_spdk(")
    assert taken < bound
    assert "bind_device_to_spdk(" not in src[src.index("for new_ssd in new_ssd_pcie:"):bound]


def test_a_new_device_whose_bind_fails_is_named():
    snode = _node()
    snode.ssd_pcie.append("0000:00:08.0")
    refused = storage_node_ops._rebind_own_devices_to_spdk(
        snode, Agent(refuse=["0000:00:08.0"]), {"spdk_pcie_list": []})
    assert sorted(refused) == ["0000:00:08.0"]


# ---- what the agent answered reaches the message, through the real client --

NOT_LOADED = "SPDK PCI drivers are not fully loaded and device lacks IOMMU group"


def _http_answer(status_code, body: bytes):
    """A requests response carrying exactly these bytes."""
    import requests
    response = requests.Response()
    response.status_code = status_code
    response._content = body
    return response


def _client_answered(response):
    with patch.object(snode_client.requests, "session", return_value=MagicMock()):
        client = snode_client.SNodeClient("10.0.0.1:5000", timeout=1, retry=0)
    client.session.request.return_value = response
    return client


def _agent_refuses_for_lack_of_drivers():
    """The answer of the agent's own bind endpoint on a host with neither
    userspace PCI driver loaded."""
    with Flask(__name__).app_context():
        with patch.object(agent_api.pci_utils, "driver_loaded", return_value=False):
            response, status_code = agent_api.bind_device_to_spdk(
                web_utils.DeviceParams(device_pci=ADDRESSES[0]))
    return _http_answer(status_code, response.get_data())


def test_the_message_carries_what_the_agent_answered():
    """Agent endpoint, client, rebind, message: the reason the agent stated is
    in the line the restart ends with, not only its status code."""
    client = _client_answered(_agent_refuses_for_lack_of_drivers())
    snode = _node()
    refused = storage_node_ops._rebind_own_devices_to_spdk(snode, client, {"spdk_pcie_list": []})
    assert sorted(refused) == ADDRESSES
    message = storage_node_ops._no_nvme_devices_message(snode, refused)
    assert NOT_LOADED in message
    assert "500" in message
    assert "answered" in message


def test_an_exception_in_the_agent_reaches_the_message():
    """A bind the kernel turns down raises in the agent, which answers with
    the exception's text (simplyblock_web.utils.error_handler)."""
    body = (b'{"exception": "[Errno 19] No such device", '
            b'"stacktrace": [["/app/simplyblock_core/utils/pci.py", 90, "ensure_driver", "bind"]]}')
    client = _client_answered(_http_answer(500, body))
    with pytest.raises(snode_client.SNodeAgentError) as raised:
        client.bind_device_to_spdk(ADDRESSES[0])
    assert str(raised.value) == "Invalid http status: 500: [Errno 19] No such device"
    assert "ensure_driver" not in str(raised.value)


def test_a_request_the_agent_never_got_is_not_an_answer():
    import requests
    with patch.object(snode_client.requests, "session", return_value=MagicMock()):
        client = snode_client.SNodeClient("10.0.0.1:5000", timeout=1, retry=0)
    client.session.request.side_effect = requests.ConnectionError("Max retries exceeded with url: /snode/bind")
    with pytest.raises(snode_client.SNodeUnreachableError) as raised:
        client.bind_device_to_spdk(ADDRESSES[0])
    assert "Max retries exceeded" in str(raised.value)
    assert not isinstance(raised.value, snode_client.SNodeAgentError)
    snode = _node()
    refused = storage_node_ops._rebind_own_devices_to_spdk(snode, client, {"spdk_pcie_list": []})
    assert "gave no answer" in storage_node_ops._no_nvme_devices_message(snode, refused)


@pytest.mark.parametrize("status_code", [400, 500])
def test_a_failed_answer_carries_the_error_the_agent_stated(status_code):
    body = b'{"status": false, "results": [], "error": "no such device"}'
    client = _client_answered(_http_answer(status_code, body))
    with pytest.raises(snode_client.SNodeClientException) as raised:
        client.bind_device_to_spdk(ADDRESSES[0])
    assert str(raised.value) == f"Invalid http status: {status_code}: no such device"


@pytest.mark.parametrize("body", [
    b"<html><body><h1>Internal Server Error</h1></body></html>",
    b"",
    b'["not", "an", "object"]',
    b'{"status": false, "results": []}',
    b'{"error": {"nested": "not text"}}',
    b'{"error": "   "}',
])
def test_a_failed_answer_that_states_no_error_keeps_the_plain_message(body):
    """Only the agent's own `error` text is carried. A body that is anything
    else (an unhandled exception's page, say) is not quoted."""
    client = _client_answered(_http_answer(500, body))
    with pytest.raises(snode_client.SNodeClientException) as raised:
        client.bind_device_to_spdk(ADDRESSES[0])
    assert str(raised.value) == "Invalid http status: 500"


def test_a_long_error_is_cut():
    body = b'{"error": "' + b"x" * 5000 + b'"}'
    client = _client_answered(_http_answer(500, body))
    with pytest.raises(snode_client.SNodeClientException) as raised:
        client.bind_device_to_spdk(ADDRESSES[0])
    assert len(str(raised.value)) < 600


def test_the_answer_is_not_logged_with_the_error(caplog):
    """The reason travels in the exception. The client does not start logging
    answers for it: that stays behind SB_LOG_RESPONSE_BODIES."""
    client = _client_answered(_agent_refuses_for_lack_of_drivers())
    settings = MagicMock(log_response_bodies=False)
    with patch.object(snode_client, "Settings", return_value=settings):
        with caplog.at_level("DEBUG"), pytest.raises(snode_client.SNodeClientException):
            client.bind_device_to_spdk(ADDRESSES[0])
    assert NOT_LOADED not in caplog.text
