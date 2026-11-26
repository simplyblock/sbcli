"""Role assignment, splice repairs and failure-domain admission on clusters
whose nodes have no site or carry one only for the stretched control plane,
against the real FoundationDB: the failure-domain balance and the candidates
of a secondary / tertiary are judged over the whole cluster, across sites.
Storage nodes and every other external side effect are mocked; the database
never is.
"""
import uuid
from unittest.mock import patch

import pytest

from simplyblock_core import cluster_ops, storage_node_ops
from simplyblock_core.controllers.cluster_expansion import preconditions
from simplyblock_core.db_controller import DBController
from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.nvme_device import NVMeDevice
from simplyblock_core.models.storage_node import StorageNode
from tests.integration import stretched_layout as layout

FIRST_SITE, SECOND_SITE = layout.FIRST_SITE, layout.SECOND_SITE


@pytest.fixture()
def db():
    return DBController()


def _seed_cluster(db, *, ftt=1, fd=False, status=Cluster.STATUS_UNREADY, npcs=1):
    cluster = Cluster()
    cluster.uuid = str(uuid.uuid4())
    cluster.cluster_name = f"cl-{cluster.uuid[:8]}"
    cluster.nqn = f"nqn.2023-02.io.simplyblock:{cluster.uuid}"
    cluster.status = status
    cluster.ha_type = "ha"
    cluster.enable_failure_domain = fd
    cluster.distr_ndcs = 1
    cluster.distr_npcs = npcs
    cluster.max_fault_tolerance = ftt
    cluster.mode = "docker"
    cluster.cluster_vip = "10.0.0.1"
    cluster.write_to_db(db.kv_store)
    return cluster


def _seed_node(db, cluster, site, host, *, fd=-1, status=StorageNode.STATUS_ONLINE, name=None,
               lvstore=""):
    node = StorageNode()
    node.uuid = name or str(uuid.uuid4())
    node.cluster_id = cluster.get_id()
    node.site = site
    node.mgmt_ip = host
    node.status = status
    node.failure_domain = fd
    node.lvstore = lvstore
    device = NVMeDevice()
    device.uuid = str(uuid.uuid4())
    device.status = NVMeDevice.STATUS_ONLINE
    device.size = 10 * 1024 ** 3
    node.nvme_devices = [device]
    node.write_to_db(db.kv_store)
    return node


def _seed_site(db, cluster, site, count, *, fds=None, net=None, lvstore=False):
    """``count`` nodes on ``site`` ("" = no site), one host each."""
    prefix = "b" if site == SECOND_SITE else "a"
    net = net if net is not None else (4 if site == SECOND_SITE else 3)
    return [_seed_node(db, cluster, site, f"10.{net}.0.{i + 1}",
                       fd=fds[i] if fds else -1,
                       name=f"{prefix}{i}-{uuid.uuid4().hex[:6]}",
                       lvstore=f"LVS_{prefix}{i}" if lvstore else "")
            for i in range(count)]


def _update(db, node, **fields):
    fresh = db.get_storage_node_by_id(node.get_id())
    for key, value in fields.items():
        setattr(fresh, key, value)
    fresh.write_to_db(db.kv_store)
    return fresh


def _nodes(db, cluster):
    return {n.get_id(): n for n in db.get_storage_nodes_by_cluster_id(cluster.get_id())}


def _activate(cluster, force=False):
    """Run activation through the role assignment; Pass 1 is refused by the
    patched create_lvstore, which ends the activation with a plain error."""
    with patch.object(cluster_ops, "_wait_for_full_device_connectivity"), \
            patch.object(storage_node_ops, "create_lvstore", return_value=False) as create:
        with pytest.raises(ValueError, match="^Failed to activate cluster$"):
            cluster_ops._cluster_activate(cluster.get_id(), force=force)
    return create


# ---------------------------------------------------------------------------
# activation
# ---------------------------------------------------------------------------

class TestActivation:

    def test_fd_balance_is_judged_cluster_wide_without_sites(self, db):
        """(3, 3, 3) hosts per failure domain over the whole cluster: the
        balance check passes and the activation reaches the lvstore create."""
        cluster = _seed_cluster(db, fd=True)
        _seed_site(db, cluster, "", 4, fds=[0, 0, 1, 2])
        for i, fd in enumerate([0, 1, 1, 2, 2]):
            _seed_node(db, cluster, "", f"10.9.0.{i + 1}", fd=fd)
        create = _activate(cluster)
        assert create.called
        assert all(n.secondary_node_id for n in _nodes(db, cluster).values())

    def test_activation_assigns_local_roles_without_sites(self, db):
        cluster = _seed_cluster(db, ftt=2)
        for i in range(4):
            _seed_node(db, cluster, "", f"10.8.0.{i + 1}")
        _activate(cluster)
        nodes = _nodes(db, cluster)
        assert all(n.secondary_node_id and n.tertiary_node_id for n in nodes.values())


# ---------------------------------------------------------------------------
# candidate lists and splice repairs on a stretched cluster
# ---------------------------------------------------------------------------

class TestCandidatesAcrossSites:

    def test_get_secondary_nodes_may_pick_another_site(self, db):
        """Every other first-site node already hosts a secondary and a
        tertiary: the free candidates are on the second site, and they are
        taken."""
        cluster = _seed_cluster(db, ftt=2)
        a = _seed_site(db, cluster, FIRST_SITE, 3)
        b = _seed_site(db, cluster, SECOND_SITE, 3)
        for node in a[1:]:
            _update(db, node, lvstore_stack_secondary="x", lvstore_stack_tertiary="x")
        b_ids = {n.get_id() for n in b}
        secs = storage_node_ops.get_secondary_nodes(a[0])
        terts = storage_node_ops.get_secondary_nodes_2(a[0])
        assert secs and set(secs) <= b_ids
        assert terts and set(terts) <= b_ids

    def test_splice_secondary_may_use_another_site(self, db):
        """The first site's only edge points across sites; it is spliced."""
        cluster = _seed_cluster(db)
        a = _seed_site(db, cluster, FIRST_SITE, 3)
        b = _seed_site(db, cluster, SECOND_SITE, 3)
        _update(db, a[0], secondary_node_id=b[2].get_id())
        _update(db, b[0], secondary_node_id=b[1].get_id())
        assert storage_node_ops.splice_stranded_secondary(
            db.get_storage_node_by_id(a[2].get_id())) is True

    def test_splice_tertiary_may_use_another_site(self, db):
        cluster = _seed_cluster(db, ftt=2)
        a = _seed_site(db, cluster, FIRST_SITE, 4)
        b = _seed_site(db, cluster, SECOND_SITE, 4)
        _update(db, a[3], secondary_node_id=a[0].get_id())
        _update(db, a[1], tertiary_node_id=b[3].get_id())
        _update(db, b[0], tertiary_node_id=b[2].get_id())
        assert storage_node_ops.splice_stranded_tertiary(
            db.get_storage_node_by_id(a[3].get_id())) is True

    def test_relocation_splice_target_may_be_on_another_site(self, db):
        cluster = _seed_cluster(db)
        a = _seed_site(db, cluster, FIRST_SITE, 3)
        b = _seed_site(db, cluster, SECOND_SITE, 3)
        _update(db, b[0], secondary_node_id=b[1].get_id())
        target = storage_node_ops._find_splice_target_for_relocation(
            db.get_storage_node_by_id(a[0].get_id()), "secondary", db)
        assert target is not None


# ---------------------------------------------------------------------------
# failure-domain admission on a stretched cluster
# ---------------------------------------------------------------------------

class TestFailureDomainAdmission:
    """First site hosts per domain (3, 1, 1), second site (1, 3, 3): (4, 4, 4)
    overall, which is what the admission judges."""

    def _layout(self, db):
        cluster = _seed_cluster(db, fd=True, status=Cluster.STATUS_ACTIVE)
        a = _seed_site(db, cluster, FIRST_SITE, 5, fds=[0, 0, 0, 1, 2], lvstore=True)
        b = _seed_site(db, cluster, SECOND_SITE, 7, fds=[0, 1, 1, 1, 2, 2, 2], lvstore=True)
        return cluster, a, b

    def test_current_balance_is_judged_cluster_wide(self, db):
        cluster, _, _ = self._layout(db)
        assert preconditions.check_fd_balance_current(cluster, db) == (True, "")

    def test_remove_is_judged_cluster_wide(self, db):
        """Removing a domain-1 host of the second site: (4, 3, 4) overall."""
        cluster, a, b = self._layout(db)
        assert preconditions.check_fd_admission_for_remove(cluster, db, b[1]) == (True, "")
