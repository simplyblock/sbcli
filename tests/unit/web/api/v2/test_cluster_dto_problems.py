"""The lasting problems ``ClusterDTO`` reports, which the operator turns into
conditions (simplyblock-operator design-control-plane-event-bridge.md §4.1,
§6.3): the resource floors the cluster is below, and its client ports left
fenced by a fence loop.
"""
import time

from simplyblock_web.api.v2._dtos import ClusterDTO
from tests.unit.web.api.v2 import _factories as factories


def test_a_cluster_below_a_floor_says_which():
    cluster = factories.make_cluster()
    cluster.floor_violations = ["nodes online 3 < floor 4 (n+2k)"]

    assert ClusterDTO.from_model(cluster).floor_violations == ["nodes online 3 < floor 4 (n+2k)"]


def test_a_healthy_cluster_reports_no_problem():
    dto = ClusterDTO.from_model(factories.make_cluster())

    assert dto.floor_violations == []
    assert dto.fence_loops == []


def test_a_fence_loop_names_its_lvstore_nodes_and_end():
    until = time.time() + 300
    cluster = factories.make_cluster()
    cluster.fence_loops = {"LVS_4033": {"node_ids": ["n1", "n2"], "until": until}}

    [loop] = ClusterDTO.from_model(cluster).fence_loops

    assert (loop.lvstore, loop.node_ids) == ("LVS_4033", ["n1", "n2"])
    assert abs(loop.until.timestamp() - until) < 1e-3


def test_a_fence_loop_whose_end_passed_is_over():
    # Nothing notices a loop stopping; its end passing is what closes it.
    cluster = factories.make_cluster()
    cluster.fence_loops = {
        "LVS_OLD": {"node_ids": ["n1"], "until": time.time() - 1},
        "LVS_LIVE": {"node_ids": ["n2"], "until": time.time() + 300},
    }

    assert [loop.lvstore for loop in ClusterDTO.from_model(cluster).fence_loops] == ["LVS_LIVE"]
