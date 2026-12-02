"""utils.ping_host runs ``ping`` itself, never through sudo."""
from unittest.mock import patch

from simplyblock_core import utils


def test_ping_host_runs_ping_without_sudo():
    """The control plane pods may run as a random UID without privilege
    escalation (OpenShift restricted-v2), where sudo fails. They allow
    unprivileged ICMP sockets through net.ipv4.ping_group_range instead, so
    ping_host must call ping directly."""
    with patch.object(utils.subprocess, "run") as run:
        run.return_value.returncode = 0
        assert utils.ping_host("10.0.0.1") is True
    assert run.call_args.args[0][0] == "ping"
