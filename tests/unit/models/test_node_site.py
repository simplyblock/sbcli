"""StorageNode.site: a record without the key loads with no site, and a site
survives a round trip."""
from simplyblock_core.models.storage_node import StorageNode


def test_record_without_site_key_loads_without_site():
    """A record written by a release without the field has no ``site`` key."""
    node = StorageNode().from_dict({"uuid": "n1", "cluster_id": "c1", "failure_domain": 2})
    assert node.site == ""
    assert node.failure_domain == 2


def test_site_survives_round_trip():
    node = StorageNode()
    node.site = "site-a"
    restored = StorageNode().from_dict(node.to_dict())
    assert restored.site == "site-a"
