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


def test_the_refused_binds_are_handed_back():
    assert _refused(Agent(refuse=ADDRESSES[:2])) == {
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
        _node(), {pci: "Invalid http status: 500" for pci in ADDRESSES})
    assert message.startswith("No NVMe devices was found!")
    for pci in ADDRESSES:
        assert pci in message
    assert "Invalid http status: 500" in message
    assert "node agent" in message


def test_no_device_with_no_refused_bind_keeps_the_plain_message():
    assert storage_node_ops._no_nvme_devices_message(_node(), {}) == "No NVMe devices was found!"


def test_an_exception_with_no_text_is_still_named():
    class Silent(Agent):
        def bind_device_to_spdk(self, pci):
            raise TimeoutError()

    assert set(_refused(Silent()).values()) == {"TimeoutError"}


def test_the_restart_goes_on_after_refused_binds_and_reports_them():
    """The restart is too large to drive here, so this reads its source: the
    answer is kept, nothing returns on it, and the message is built from it.
    That it carries on is shown on a cluster, not by this test."""
    src = inspect.getsource(storage_node_ops._restart_storage_node_impl)
    assert "refused_binds = _rebind_own_devices_to_spdk(" in src
    assert "if not _rebind_own_devices_to_spdk(" not in src
    assert "_no_nvme_devices_message(snode, refused_binds)" in src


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
