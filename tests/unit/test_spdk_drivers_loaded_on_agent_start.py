"""The userspace PCI drivers are loaded on every start of the node agent.

SPDK takes an NVMe device through vfio-pci or uio_pci_generic, and neither is
loaded by the kernel at boot. The configure that loads them is skipped when the
host already has its SPDK pod, which is right for the configuration and wrong
for the drivers: a host that reboots without being drained keeps the pod and
loses the modules. The first restart of its storage node then fails on
`bind_device_to_spdk` ("SPDK PCI drivers are not fully loaded") and ends in
"No NVMe devices was found!".

Seen on OpenShift on GCP, 2026-11-30: one worker rebooted with no drain failed
its first restart and came back on the second, seven minutes after the reboot.
The kernel log showed the VFIO driver being loaded during the failed attempt.
"""
import argparse
from unittest.mock import patch

import pytest

from simplyblock_core import utils
from simplyblock_web import node_configure


def _configure_args(**overrides):
    args = argparse.Namespace(
        upgrade=False,
        max_lvol="30", max_prov="0", nodes_per_socket="1", sockets_to_use="0",
        pci_allowed="0000:01:00.0", pci_blocked="", nvme_names="",
        device_model="", size_range="", force=False, lblk=False,
        blk_names="", blk_names_exclude="", blk_serials="",
        jm_percent="3", force_format=False,
    )
    for key, value in overrides.items():
        setattr(args, key, value)
    return args


def _start_agent_on_a_host_with_its_pod(**overrides):
    with patch.object(node_configure, "parse_arguments", return_value=_configure_args(**overrides)), \
         patch.object(node_configure, "validate_arguments"), \
         patch.object(node_configure, "_is_pod_present_for_node", return_value=True), \
         patch.object(node_configure, "generate_automated_deployment_config") as generated, \
         patch.object(utils, "load_kernel_module", return_value=True) as loaded:
        with pytest.raises(SystemExit) as exit_info:
            node_configure.main()
    assert exit_info.value.code == 0
    assert not generated.called, "the configuration of a host with its pod was regenerated"
    return [call.args[0] for call in loaded.call_args_list]


def test_a_host_that_kept_its_pod_still_gets_the_drivers():
    assert _start_agent_on_a_host_with_its_pod() == ["vfio_pci", "uio_pci_generic"]


def test_an_lblk_host_is_left_on_its_kernel_drivers():
    """lblk devices stay on their kernel driver and SPDK reaches them through
    AIO, so there is nothing to load."""
    assert _start_agent_on_a_host_with_its_pod(lblk=True) == []


def test_an_upgrade_start_gets_the_drivers_too():
    """--upgrade returns before the configuration is looked at, and a host
    upgraded after a reboot is as short of modules as any other."""
    with patch.object(node_configure, "parse_arguments", return_value=_configure_args(upgrade=True)), \
         patch.object(node_configure, "upgrade_automated_deployment_config") as upgraded, \
         patch.object(utils, "load_kernel_module", return_value=True) as loaded:
        node_configure.main()
    assert upgraded.called
    assert [call.args[0] for call in loaded.call_args_list] == ["vfio_pci", "uio_pci_generic"]


def test_a_module_that_does_not_load_does_not_stop_the_agent():
    """A host with the drivers built in, or without modprobe's module, still
    starts: the bind is what reports a host that cannot take a device."""
    with patch.object(node_configure, "parse_arguments", return_value=_configure_args()), \
         patch.object(node_configure, "validate_arguments"), \
         patch.object(node_configure, "_is_pod_present_for_node", return_value=True), \
         patch.object(utils, "load_kernel_module", return_value=False):
        with pytest.raises(SystemExit) as exit_info:
            node_configure.main()
    assert exit_info.value.code == 0
