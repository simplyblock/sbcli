"""The CLI forwards --site of ``sn add-node`` to storage_node_ops.add_node.

Driven through the generated ``CLIWrapper.run()`` so the dispatch, including the
defaults it fills in for developer-only arguments, is the real one.
"""
import sys
from unittest.mock import MagicMock, patch

import pytest

from simplyblock_cli import cli as cli_module
from simplyblock_cli import clibase

CLUSTER_ID = "2c1e0a3b-77b2-4a5e-9d0e-6f3b8c2a1d55"


def _add_node_call(argv):
    ops = MagicMock()
    ops.add_node.return_value = "ok"
    with patch.object(sys, "argv", ["sbctl", "sn", "add-node", CLUSTER_ID, "10.0.0.10:5000", "eth0", *argv]), \
            patch.object(clibase, "storage_ops", ops), \
            patch("builtins.print"):
        cli_module.CLIWrapper().run()
    ops.add_node.assert_called_once()
    return ops.add_node.call_args


@pytest.mark.parametrize("argv, expected", [
    pytest.param(["--site", "site-a"], "site-a", id="add_node_forwards_site"),
    pytest.param([], None, id="add_node_without_site_passes_none"),
])
def test_add_node_site(argv, expected):
    call = _add_node_call(argv)
    assert call.kwargs["site"] == expected
