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
import subprocess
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
    """The agent starts whether or not the modules load: the bind is what
    reports a host that cannot take a device. What "does not load" covers is
    in the tests below."""
    failed = subprocess.CalledProcessError(1, ["modprobe", "vfio_pci"])
    with patch.object(node_configure, "parse_arguments", return_value=_configure_args()), \
         patch.object(node_configure, "validate_arguments"), \
         patch.object(node_configure, "_is_pod_present_for_node", return_value=True), \
         patch.object(utils, "load_kernel_module", side_effect=failed):
        with pytest.raises(SystemExit) as exit_info:
            node_configure.main()
    assert exit_info.value.code == 0


def test_a_module_modprobe_cannot_load_is_raised_by_the_loader():
    """Drivers built into the kernel, or a module the host does not have."""
    failed = subprocess.CalledProcessError(1, ["modprobe", "uio_pci_generic"])
    with patch.object(utils.subprocess, "check_call", side_effect=failed):
        with pytest.raises(subprocess.CalledProcessError):
            utils.load_kernel_module("uio_pci_generic")


@pytest.mark.parametrize("error", [
    FileNotFoundError(2, "No such file or directory", "modprobe"),
    PermissionError(13, "Permission denied", "modprobe"),
])
def test_a_host_where_modprobe_cannot_be_run_does_not_end_the_load(error):
    """No modprobe on the PATH is not a CalledProcessError. The loader raises
    either, and loading the SPDK drivers, which the agent does on every start,
    ignores both and says so."""
    with patch.object(utils.subprocess, "check_call", side_effect=error):
        with pytest.raises(OSError):
            utils.load_kernel_module("vfio_pci")
    with patch.object(utils.subprocess, "check_call", side_effect=error):
        utils.load_spdk_pci_drivers()


def test_a_module_that_does_not_load_is_logged_and_the_next_one_is_tried(caplog):
    failed = subprocess.CalledProcessError(1, ["modprobe", "vfio_pci"])
    with patch.object(utils, "load_kernel_module", side_effect=[failed, None]) as loaded, \
         caplog.at_level("WARNING"):
        utils.load_spdk_pci_drivers()
    assert [call.args[0] for call in loaded.call_args_list] == ["vfio_pci", "uio_pci_generic"]
    assert "Failed to load vfio_pci module" in caplog.text


def test_a_loaded_module_is_written_where_the_host_loads_modules_from(tmp_path):
    with patch.object(utils.subprocess, "check_call"), \
         patch.object(utils, "HOST_MODULES_LOAD_DIR", str(tmp_path)):
        utils.load_kernel_module("vfio_pci")
    assert (tmp_path / "vfio_pci.conf").read_text() == "vfio_pci\n"


def test_a_file_on_the_host_is_logged_as_what_keeps_the_module(tmp_path, caplog):
    with patch.object(utils.subprocess, "check_call"), \
         patch.object(utils, "HOST_MODULES_LOAD_DIR", str(tmp_path)), \
         caplog.at_level("INFO"):
        utils.load_kernel_module("vfio_pci")
    assert "Created persistent module config" in caplog.text


def test_a_file_inside_the_agent_s_container_is_not_logged_as_persistent(tmp_path, caplog):
    """An agent whose pod does not mount the host's modules-load.d writes the
    file into its own container, where the host never reads it."""
    with patch.object(utils.subprocess, "check_call"), \
         patch.object(utils, "HOST_MODULES_LOAD_DIR", str(tmp_path / "not-mounted")), \
         patch.object(utils, "LOCAL_MODULES_LOAD_DIR", str(tmp_path / "local")), \
         patch.dict(utils.os.environ, {"KUBERNETES_SERVICE_HOST": "10.96.0.1"}), \
         caplog.at_level("INFO"):
        utils.load_kernel_module("vfio_pci")
    assert (tmp_path / "local" / "vfio_pci.conf").read_text() == "vfio_pci\n"
    assert "persistent module config" not in caplog.text
    assert "not after a reboot" in caplog.text


def test_a_file_on_a_host_that_runs_no_container_is_logged_as_persistent(tmp_path, caplog):
    """`sn configure` on the host itself: its own modules-load.d is the host's."""
    environ = {k: v for k, v in utils.os.environ.items() if k != "KUBERNETES_SERVICE_HOST"}
    with patch.object(utils.subprocess, "check_call"), \
         patch.object(utils, "HOST_MODULES_LOAD_DIR", str(tmp_path / "not-mounted")), \
         patch.object(utils, "LOCAL_MODULES_LOAD_DIR", str(tmp_path / "local")), \
         patch.dict(utils.os.environ, environ, clear=True), \
         caplog.at_level("INFO"):
        utils.load_kernel_module("vfio_pci")
    assert "Created persistent module config" in caplog.text


def test_a_loaded_module_whose_file_cannot_be_written_is_not_logged_as_not_loaded(tmp_path, caplog):
    """modprobe loaded it. What failed is keeping it across a reboot."""
    denied = PermissionError(13, "Permission denied")
    with patch.object(utils.subprocess, "check_call"), \
         patch.object(utils, "HOST_MODULES_LOAD_DIR", str(tmp_path)), \
         patch.object(utils.Path, "write_text", side_effect=denied), \
         caplog.at_level("WARNING"):
        with pytest.raises(OSError):
            utils.load_kernel_module("vfio_pci")
        utils.load_spdk_pci_drivers()
    assert "Failed to load" not in caplog.text
    assert "vfio_pci module is loaded" in caplog.text
    assert "Permission denied" in caplog.text
