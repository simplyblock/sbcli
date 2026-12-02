"""The v2 volume suspend / resume routes on a plain cluster, against the real
FoundationDB: a POST flips the ANA state of the volume's paths (suspend: the
owner's path inaccessible, resume: optimized) and answers true; a GET is not
a route (405) and touches no path. Storage nodes (RPC) are mocked; the
database never is.
"""
import pytest

from tests.integration import stretched_layout as layout

db = layout.db
rpcs = layout.rpcs
web_client = layout.web_client


def _url(cluster, pool, vol, verb):
    return (f"/api/v2/clusters/{cluster.get_id()}/storage-pools/{pool.get_id()}"
            f"/volumes/{vol.get_id()}/{verb}")


@pytest.mark.parametrize("verb, owner_state", [
    ("suspend", {"ana": "inaccessible"}),
    ("resume", {"is_optimized": True}),
], ids=["suspend", "resume"])
def test_v2_suspend_resume_work_on_plain_cluster(db, rpcs, web_client, verb, owner_state):
    cluster, a, b, owner = layout._layout(db, sited=False)
    pool = layout._pool(db, cluster)
    vol = layout._volume(db, cluster, owner, pool, ns_id=1)
    response = web_client.post(_url(cluster, pool, vol, verb))
    assert response.status_code == 200, response.text
    assert response.json() is True
    calls = rpcs[owner.get_id()].nvmf_subsystem_listener_set_ana_state.call_args_list
    assert calls, "the owner's path was not flipped"
    for call in calls:
        assert call.args[0] == vol.nqn
        assert call.kwargs == {**owner_state, "anagrpid": vol.ns_id}


@pytest.mark.parametrize("verb", ["suspend", "resume"])
def test_v2_suspend_resume_reject_get(db, rpcs, web_client, verb):
    cluster, a, b, owner = layout._layout(db, sited=False)
    pool = layout._pool(db, cluster)
    vol = layout._volume(db, cluster, owner, pool, ns_id=1)
    response = web_client.get(_url(cluster, pool, vol, verb))
    assert response.status_code == 405, response.text
    assert not rpcs[owner.get_id()].nvmf_subsystem_listener_set_ana_state.called
