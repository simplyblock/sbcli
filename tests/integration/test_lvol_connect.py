"""lvol_controller.connect_lvol on a plain cluster, against the real
FoundationDB: the connect entries are every path of the volume, and a
volume in a cutover_pending replication hands out the paths of both ends.
The database is never mocked; no storage node is asked.
"""
import uuid

from simplyblock_core.controllers import lvol_controller
from simplyblock_core.models.lvol_model import LVolReplication
from tests.integration import stretched_layout as layout

db = layout.db


def _connect_ips(db, vol_id, **kwargs):
    entries, err = lvol_controller.connect_lvol(vol_id, **kwargs)
    assert err is None, err
    return [e.ip for e in entries]


def test_connect_returns_every_path(db):
    """No site, every path; a cutover_pending relationship hands out both
    ends, nothing filtered."""
    cluster = layout._seed_cluster(db)
    nodes = [layout._seed_node(db, cluster, f"n{i}", "") for i in range(4)]
    for node in nodes:
        layout._update(db, node, data_nics=[layout._nic(node.mgmt_ip)])
    nodes = [layout._fresh(db, n) for n in nodes]
    pool = layout._pool(db, cluster)
    source = layout._volume(db, cluster, nodes[0], pool, ns_id=1,
                            nodes=[nodes[0].get_id(), nodes[1].get_id()])
    target = layout._volume(db, cluster, nodes[2], pool, ns_id=1,
                            nodes=[nodes[2].get_id(), nodes[3].get_id()])
    rep = LVolReplication()
    rep.uuid = str(uuid.uuid4())
    rep.cluster_id = cluster.get_id()
    rep.source_lvol = source
    rep.target_lvol = target
    rep.state = LVolReplication.STATE_CUTOVER_PENDING
    rep.write_to_db(db.kv_store)
    assert sorted(_connect_ips(db, source.get_id())) == sorted(layout._ip(n) for n in nodes)
