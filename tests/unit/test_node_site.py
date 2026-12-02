"""validate_node_site: the site a new node gets. A cluster with a stretched
control plane requires a well-formed site; any other cluster refuses one."""
import pytest

from simplyblock_core.models.cluster import Cluster
from simplyblock_core.storage_node_ops import NodeSiteError, validate_node_site


def _cluster(stretched=True):
    cluster = Cluster()
    cluster.uuid = "c1"
    cluster.stretched_control_plane = stretched
    return cluster


@pytest.mark.parametrize("stretched, site, expected", [
    (True, "site-a", "site-a"),
    (True, "A", "A"),
    (True, "dc1.rack_2", "dc1.rack_2"),
    (True, "x" * 63, "x" * 63),
    (False, None, ""),
    (False, "", ""),
])
def test_validate_node_site_accepts_site_input(stretched, site, expected):
    assert validate_node_site(_cluster(stretched=stretched), site) == expected


@pytest.mark.parametrize("stretched, site, message", [
    (True, None, "--site is required"),
    (True, "", "--site is required"),
    *[(True, site, "invalid site")
      for site in ["a:b", "a/b", "-a", "a b", "x" * 64, "site-a\n", "rack:site-a"]],
    (False, "site-a", "--site was given"),
])
def test_validate_node_site_rejects_site_input(stretched, site, message):
    with pytest.raises(NodeSiteError, match=message):
        validate_node_site(_cluster(stretched=stretched), site)
