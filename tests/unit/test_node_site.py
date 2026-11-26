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


@pytest.mark.parametrize("site", ["site-a", "A", "dc1.rack_2", "x" * 63])
def test_valid_site_on_stretched_cluster(site):
    assert validate_node_site(_cluster(), site) == site


@pytest.mark.parametrize("site", [None, ""])
def test_missing_site_on_stretched_cluster(site):
    with pytest.raises(NodeSiteError, match="--site is required"):
        validate_node_site(_cluster(), site)


@pytest.mark.parametrize("site", ["a:b", "a/b", "-a", "a b", "x" * 64, "site-a\n", "rack:site-a"])
def test_malformed_site_on_stretched_cluster(site):
    with pytest.raises(NodeSiteError, match="invalid site"):
        validate_node_site(_cluster(), site)


def test_site_on_plain_cluster_is_refused():
    with pytest.raises(NodeSiteError, match="--site was given"):
        validate_node_site(_cluster(stretched=False), "site-a")


@pytest.mark.parametrize("site", [None, ""])
def test_plain_cluster_without_site(site):
    assert validate_node_site(_cluster(stretched=False), site) == ""
