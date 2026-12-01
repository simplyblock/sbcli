"""The agent starts SPDK on OpenShift only once the node runs the render that
carries the CPU-topology kubelet settings, and it reads that render from the
pool MCO actually put the node in.

A master node never leaves the master pool: MCO keeps it there even when a
custom pool selects it, and logs "defaulting to master". The topology job
therefore gives the master pool the storage KubeletConfig, and the gate has to
wait on the master pool's render, not the storage pool's, which a master never
reaches.
"""

import json
import re
from types import SimpleNamespace
from unittest import mock

import pytest
from kubernetes.client import ApiException
from tenacity import wait_none

from simplyblock_core.utils import storage_mco_names
from simplyblock_web.api.internal.storage_node.kubernetes import (
    _converged_on_pool,
    _kubelet_configs_owned_by,
    _kubelet_pins_cpus,
    _mco_pool_name,
    _pool_kubelet_config_name,
    _pool_kubelet_configs,
    _wait_converged_on_pool,
)

MASTER_LABEL = "node-role.kubernetes.io/master"
KC = "storage-kubelet-ac85c3"


def _pool(spec_name, status_name, sources):
    return {
        "spec": {"configuration": {"name": spec_name, "source": [{"name": s} for s in sources]}},
        "status": {"configuration": {"name": status_name}},
    }


_AS_CURRENT = object()


def _annotations(current, state="Done", desired=_AS_CURRENT):
    """A node's MCO annotations. MCO writes the desired render on every node it
    manages, so it is here unless a test leaves it out by name: by default the
    render the node runs, which is a node MCO has nothing queued for."""
    annotations = {
        "machineconfiguration.openshift.io/currentConfig": current,
        "machineconfiguration.openshift.io/state": state,
    }
    if desired is _AS_CURRENT:
        desired = current
    if desired is not None:
        annotations["machineconfiguration.openshift.io/desiredConfig"] = desired
    return annotations


def test_a_worker_is_gated_on_the_cluster_storage_pool():
    assert _mco_pool_name({"node-role.kubernetes.io/worker": ""}, "ac85c3") == "storage-ac85c3"


def test_a_master_is_gated_on_the_master_pool():
    labels = {MASTER_LABEL: "", "node-role.kubernetes.io/worker": ""}
    assert _mco_pool_name(labels, "ac85c3") == "master"


def test_a_control_plane_label_alone_is_not_the_master_pool():
    """The master pool selects node-role.kubernetes.io/master; a node without
    it is not kept there whatever else it carries."""
    assert _mco_pool_name({"node-role.kubernetes.io/control-plane": ""}, "ac85c3") == "storage-ac85c3"


def test_a_storage_pool_node_on_the_pool_render_has_converged():
    pool = _pool("rendered-storage-ac85c3-aaa", "rendered-storage-ac85c3-aaa", [])
    assert _converged_on_pool("storage-ac85c3", pool, _annotations("rendered-storage-ac85c3-aaa"), False, None)


def test_a_storage_pool_node_on_an_identical_older_render_has_converged():
    """Same content hash under a previous cluster's pool name: no reboot due."""
    pool = _pool("rendered-storage-ac85c3-aaa", "rendered-storage-ac85c3-aaa", [])
    assert _converged_on_pool("storage-ac85c3", pool, _annotations("rendered-storage-old111-aaa"), False, None)


def test_a_storage_pool_node_that_has_updated_has_converged_while_the_pool_rolls():
    """The pool's status names the old render until its last node has updated.
    A gate on it held the storage of every updated node until the whole pool
    was done, and the rollout waited for that storage (OpenShift 4.20 to 4.22,
    2026-11-30)."""
    pool = _pool("rendered-storage-ac85c3-new", "rendered-storage-ac85c3-old", [])
    assert _converged_on_pool("storage-ac85c3", pool, _annotations("rendered-storage-ac85c3-new"), False, None)


def test_a_storage_pool_node_waiting_for_its_turn_has_converged_while_the_pool_rolls():
    """It runs the render the pool is rolling from, and MCO is not working on
    it. Its storage node restarting meanwhile is not held for the rollout."""
    pool = _pool("rendered-storage-ac85c3-new", "rendered-storage-ac85c3-old", [])
    assert _converged_on_pool("storage-ac85c3", pool, _annotations("rendered-storage-ac85c3-old"), False, None)


def test_a_storage_pool_node_on_neither_render_has_not_converged():
    """A host that has just been joined to the pool still runs its previous
    pool's render."""
    pool = _pool("rendered-storage-ac85c3-new", "rendered-storage-ac85c3-old", [])
    assert not _converged_on_pool("storage-ac85c3", pool, _annotations("rendered-worker-zzz"), False, None)


def test_a_storage_pool_that_has_not_rendered_converges_nothing():
    pool = {"spec": {"configuration": {}}, "status": {}}
    assert not _converged_on_pool("storage-ac85c3", pool, _annotations("rendered-worker-zzz"), False, None)


def test_a_storage_pool_node_being_updated_has_not_converged_while_the_pool_rolls():
    pool = _pool("rendered-storage-ac85c3-new", "rendered-storage-ac85c3-old", [])
    working = _annotations("rendered-storage-ac85c3-old", state="Working")
    assert not _converged_on_pool("storage-ac85c3", pool, working, False, None)
    assert not _converged_on_pool("storage-ac85c3", pool, _annotations("rendered-storage-ac85c3-new"), True, None)


def test_a_cordoned_node_has_not_converged():
    pool = _pool("rendered-storage-ac85c3-aaa", "rendered-storage-ac85c3-aaa", [])
    assert not _converged_on_pool("storage-ac85c3", pool, _annotations("rendered-storage-ac85c3-aaa"), True, None)


def test_a_node_mid_update_has_not_converged():
    pool = _pool("rendered-storage-ac85c3-aaa", "rendered-storage-ac85c3-aaa", [])
    annotations = _annotations("rendered-storage-ac85c3-aaa", state="Working")
    assert not _converged_on_pool("storage-ac85c3", pool, annotations, False, None)


def test_a_master_still_on_the_old_render_has_not_converged_while_the_pool_rolls():
    """The master pool's status names the old render until every master has
    rebooted, so a master that has not rebooted yet matches it. The target is
    the spec's render."""
    pool = _pool("rendered-master-new", "rendered-master-old", ["00-master", "99-master-generated-kubelet"])
    assert not _converged_on_pool("master", pool, _annotations("rendered-master-old"), False,
                                  {"99-master-generated-kubelet"})


def test_a_master_on_the_target_render_with_the_kubelet_config_has_converged():
    pool = _pool("rendered-master-new", "rendered-master-old", ["00-master", "99-master-generated-kubelet-1"])
    assert _converged_on_pool("master", pool, _annotations("rendered-master-new"), False,
                              {"99-master-generated-kubelet-1"})


def test_a_master_render_without_the_kubelet_config_has_not_converged():
    """Before the topology job's KubeletConfig reaches the master pool, the
    master already runs the pool's target render; that is not the settings."""
    pool = _pool("rendered-master-old", "rendered-master-old", ["00-master", "01-master-kubelet"])
    assert not _converged_on_pool("master", pool, _annotations("rendered-master-old"), False, set())


def test_another_kubelet_configs_generated_config_is_not_the_settings():
    """After a rerun the master render still carries the previous cluster's
    generated kubelet config, under the name this cluster's will take."""
    pool = _pool("rendered-master-old", "rendered-master-old", ["00-master", "99-master-generated-kubelet"])
    assert not _converged_on_pool("master", pool, _annotations("rendered-master-old"), False, set())


def test_the_generated_configs_of_a_kubelet_config_are_found_by_owner():
    def mc(name, owner=None, kind="KubeletConfig"):
        refs = [{"kind": kind, "name": owner}] if owner else []
        return {"metadata": {"name": name, "ownerReferences": refs}}

    items = [
        mc("00-master"),
        mc("99-master-generated-kubelet", KC),
        mc("99-storage-ac85c3-generated-kubelet", KC),
        mc("99-master-generated-kubelet-1", "site-tuning"),
        mc("99-master-generated-registries", KC, kind="ContainerRuntimeConfig"),
    ]
    assert _kubelet_configs_owned_by(items, KC) == {
        "99-master-generated-kubelet", "99-storage-ac85c3-generated-kubelet"}


def test_the_storage_pool_takes_the_cluster_kubelet_config():
    assert _pool_kubelet_config_name("storage-ac85c3", "ac85c3") == KC


def test_the_master_pool_takes_a_kubelet_config_of_its_own():
    """MCO evaluates a KubeletConfig when it is created, never when a pool's
    labels change, so the masters get one that selects the master pool from
    the start: the topology job's storage-kubelet-<id>-master."""
    assert _pool_kubelet_config_name("master", "ac85c3") == KC + "-master"


def test_the_names_of_a_clusters_storage_objects_come_from_one_place():
    names = storage_mco_names("ac85c3d4-1ce7-428e-82d9-e212828594ba")
    assert names.pool == "storage-ac85c3"
    assert names.machine_config == "storage-mc-ac85c3"
    assert names.kubelet_config == KC
    assert names.kubelet_label == "storage-cpumanager-ac85c3"
    assert names.master_kubelet_config == KC + "-master"
    assert re.match(names.master_kubelet_config_pattern, "storage-kubelet-old111-master")
    assert not re.match(names.master_kubelet_config_pattern, KC)


def test_a_master_gate_without_its_kubelet_configs_is_an_error():
    """Leaving them out must not read as "none rendered yet" and wait the
    whole 40 minutes."""
    pool = _pool("rendered-master-new", "rendered-master-new", ["99-master-generated-kubelet"])
    with pytest.raises(ValueError):
        _converged_on_pool("master", pool, _annotations("rendered-master-new"), False, None)


def _co(sources, machine_configs):
    co = mock.Mock()
    co.get_cluster_custom_object.side_effect = lambda **kw: _get(kw, sources, machine_configs)
    return co


def _get(kw, sources, machine_configs):
    if kw["plural"] == "machineconfigpools":
        return _pool("rendered-master-new", "rendered-master-old", sources)
    if kw["name"] not in machine_configs:
        raise ApiException(status=404)
    owner = machine_configs[kw["name"]]
    return {"metadata": {"name": kw["name"], "ownerReferences": [{"kind": "KubeletConfig", "name": owner}]}}


def test_only_the_pools_generated_kubelet_configs_are_read():
    """Every MachineConfig, rendered payloads included, every 10 seconds for
    40 minutes is far more than the gate needs: the candidates are named in
    the pool's sources."""
    co = _co([], {"99-master-generated-kubelet": "site-tuning", "99-master-generated-kubelet-1": KC + "-master"})
    pool = _pool("rendered-master-new", "rendered-master-old",
                 ["00-master", "99-master-generated-kubelet", "99-master-generated-kubelet-1", "99-master-ssh"])
    assert _pool_kubelet_configs(co, "master", pool, KC + "-master") == {"99-master-generated-kubelet-1"}
    read = sorted(call.kwargs["name"] for call in co.get_cluster_custom_object.call_args_list)
    assert read == ["99-master-generated-kubelet", "99-master-generated-kubelet-1"]
    co.list_cluster_custom_object.assert_not_called()


def test_a_generated_config_deleted_meanwhile_is_skipped():
    co = _co([], {})
    pool = _pool("rendered-master-new", "rendered-master-old", ["99-master-generated-kubelet"])
    assert _pool_kubelet_configs(co, "master", pool, KC + "-master") == set()


def _node(current, state="Done", unschedulable=False, labels=None):
    return SimpleNamespace(
        metadata=SimpleNamespace(labels=labels or {MASTER_LABEL: ""},
                                 annotations=_annotations(current, state)),
        spec=SimpleNamespace(unschedulable=unschedulable))


PINNED = {"cpuManagerPolicy": "static", "topologyManagerPolicy": "single-numa-node",
          "topologyManagerScope": "container", "reservedSystemCPUs": "0,1"}
UNPINNED = {"cpuManagerPolicy": "none", "topologyManagerPolicy": "none"}


def _kubelet(core, *configs):
    """Make ``core`` answer /configz with each of ``configs`` in turn, the last
    one from then on. An ApiException in the list is raised."""
    answers = [c if isinstance(c, Exception)
               else SimpleNamespace(data=json.dumps({"kubeletconfig": c}).encode()) for c in configs]

    def configz(*_args, **_kwargs):
        answer = answers[0] if len(answers) == 1 else answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    core.connect_get_node_proxy_with_path.side_effect = configz
    return core


def test_the_gate_waits_until_the_node_runs_the_render():
    co = _co(["99-master-generated-kubelet"], {"99-master-generated-kubelet": KC + "-master"})
    core = _kubelet(mock.Mock(), PINNED)
    # One read for the labels that pick the pool, then one per poll.
    core.read_node.side_effect = [_node("rendered-master-old"), _node("rendered-master-old"),
                                  _node("rendered-master-old"), _node("rendered-master-new")]
    assert _wait_converged_on_pool(co, core, "master-3", "ac85c3", wait=wait_none())
    assert core.read_node.call_count == 1 + 3


def test_the_gate_gives_up_after_its_attempts():
    co = _co(["99-master-generated-kubelet"], {"99-master-generated-kubelet": KC + "-master"})
    core = mock.Mock()
    core.read_node.return_value = _node("rendered-master-old")
    assert not _wait_converged_on_pool(co, core, "master-3", "ac85c3", wait=wait_none(), attempts=4)
    assert core.read_node.call_count == 1 + 4


def test_a_missing_pool_degrades_to_waiting_for_the_uncordon():
    co = mock.Mock()
    co.get_cluster_custom_object.side_effect = ApiException(status=404)
    core = mock.Mock()
    core.read_node.side_effect = [_node("x"), _node("x", unschedulable=True), _node("x", unschedulable=False)]
    assert _wait_converged_on_pool(co, core, "master-3", "ac85c3", wait=wait_none())


# A storage pool's node is judged by what MCO has left to do to it and by
# whether it runs a render of its pool, not by the two renders the pool object
# happens to name.

ROLLING = ("rendered-storage-ac85c3-new", "rendered-storage-ac85c3-old")


def _desiring(current, desired):
    return _annotations(current, desired=desired)


def test_a_storage_pool_node_on_a_render_the_pool_moved_on_from_has_converged():
    """The pool rolled old -> mid, two nodes reached mid, and the spec moved to
    new before the rest had updated. The status still names old. A node on mid
    matches neither name and still runs a render of its pool, with nothing
    left for MCO to do to it until its turn comes again."""
    pool = _pool(*ROLLING, [])
    assert _converged_on_pool("storage-ac85c3", pool, _annotations("rendered-storage-ac85c3-mid"), False, None)


def test_a_storage_pool_node_on_the_spec_render_has_converged_before_the_pool_has_a_status():
    pool = {"spec": {"configuration": {"name": "rendered-storage-ac85c3-new"}}, "status": {}}
    assert _converged_on_pool("storage-ac85c3", pool, _annotations("rendered-storage-ac85c3-new"), False, None)


def test_an_identical_render_of_a_previous_clusters_pool_matches_the_spec_too():
    """Same content hash as the render the pool is rolling to, under the pool
    name of a cluster that is gone."""
    pool = _pool(*ROLLING, [])
    assert _converged_on_pool("storage-ac85c3", pool, _annotations("rendered-storage-old111-new"), False, None)


def test_a_render_of_another_pool_is_not_a_render_of_this_one():
    pool = _pool(*ROLLING, [])
    for other in ("rendered-storage-old111-mid", "rendered-storage-ac85c3x-mid", "rendered-worker-mid"):
        assert not _converged_on_pool("storage-ac85c3", pool, _annotations(other), False, None), other


def test_a_storage_pool_node_mco_has_just_picked_has_not_converged():
    """MCO writes the render it wants before it cordons the node, and the
    state still says Done. SPDK started in that moment is drained seconds
    later, which is what the gate is there to prevent."""
    pool = _pool(*ROLLING, [])
    picked = _desiring("rendered-storage-ac85c3-old", "rendered-storage-ac85c3-new")
    assert not _converged_on_pool("storage-ac85c3", pool, picked, False, None)


def test_a_storage_pool_node_whose_desired_render_is_the_one_it_runs_has_converged():
    pool = _pool(*ROLLING, [])
    for render in ROLLING:
        assert _converged_on_pool("storage-ac85c3", pool, _desiring(render, render), False, None), render
    # The same content under two names is the same render.
    renamed = _desiring("rendered-storage-old111-new", "rendered-storage-ac85c3-new")
    assert _converged_on_pool("storage-ac85c3", pool, renamed, False, None)


@pytest.mark.parametrize("current", [None, ""])
def test_a_node_that_reports_no_render_has_not_converged(current):
    pool = _pool("rendered-storage-ac85c3-aaa", "rendered-storage-ac85c3-aaa", [])
    assert not _converged_on_pool("storage-ac85c3", pool, _annotations(current), False, None)
    assert not _converged_on_pool("storage-ac85c3", pool, None, False, None)


def test_the_gate_lets_an_updated_worker_through_while_its_pool_rolls():
    """The wait itself, for a storage pool: a worker is let through as soon as
    it runs a render of its pool, with the pool's status still on the render
    the rollout started from, and no kubelet config is looked up for it."""
    co = mock.Mock()
    co.get_cluster_custom_object.return_value = _pool(*ROLLING, [])
    worker = {"node-role.kubernetes.io/worker": ""}
    core = mock.Mock()
    # One read for the labels that pick the pool, then one per poll: a host
    # just joined, the same host being updated, and the host on the new render.
    core.read_node.side_effect = [
        _node("rendered-worker-zzz", labels=worker),
        _node("rendered-worker-zzz", labels=worker),
        _node("rendered-worker-zzz", state="Working", unschedulable=True, labels=worker),
        _node("rendered-storage-ac85c3-new", labels=worker),
    ]
    assert _wait_converged_on_pool(co, core, "worker-4", "ac85c3", wait=wait_none())
    assert core.read_node.call_count == 1 + 3
    assert {call.kwargs["plural"] for call in co.get_cluster_custom_object.call_args_list} == {"machineconfigpools"}
    assert {call.kwargs["name"] for call in co.get_cluster_custom_object.call_args_list} == {"storage-ac85c3"}


# What MCO has left to do to a node, in the states the pool object does not
# tell apart.

def test_a_master_mco_has_just_picked_has_not_converged():
    """The master runs the spec's render and the spec has just moved on: the
    pool read here is the one from before the move, and the node already
    desires the next render. Done, on the render the pool named, and about to
    be drained."""
    pool = _pool("rendered-master-new", "rendered-master-old", ["99-master-generated-kubelet"])
    picked = _desiring("rendered-master-new", "rendered-master-newer")
    assert not _converged_on_pool("master", pool, picked, False, {"99-master-generated-kubelet"})
    settled = _desiring("rendered-master-new", "rendered-master-new")
    assert _converged_on_pool("master", pool, settled, False, {"99-master-generated-kubelet"})


@pytest.mark.parametrize("desired", [None, ""])
def test_a_node_that_reports_no_desired_render_is_judged_on_the_render_it_runs(desired):
    """Nothing to compare the render with. Holding such a node would hold it
    for the whole gate, on an annotation that says nothing about its config."""
    pool = _pool(*ROLLING, [])
    on_the_pool = _annotations("rendered-storage-ac85c3-new", desired=desired)
    assert _converged_on_pool("storage-ac85c3", pool, on_the_pool, False, None)
    elsewhere = _annotations("rendered-worker-zzz", desired=desired)
    assert not _converged_on_pool("storage-ac85c3", pool, elsewhere, False, None)


@pytest.mark.parametrize("state", ["Degraded", "Unreconcilable", "Working", "Rebooting", None])
def test_a_node_mco_is_not_done_with_has_not_converged(state):
    pool = _pool("rendered-storage-ac85c3-aaa", "rendered-storage-ac85c3-aaa", [])
    annotations = _annotations("rendered-storage-ac85c3-aaa", state=state)
    assert not _converged_on_pool("storage-ac85c3", pool, annotations, False, None)


def test_a_node_of_a_paused_pool_has_converged_on_the_render_it_runs():
    """A paused pool keeps rendering its spec and hands the render to no node:
    the node goes on desiring what it runs, and MCO will not touch it."""
    pool = _pool("rendered-storage-ac85c3-new", "rendered-storage-ac85c3-old", [])
    pool["spec"]["paused"] = True
    held_back = _desiring("rendered-storage-ac85c3-old", "rendered-storage-ac85c3-old")
    assert _converged_on_pool("storage-ac85c3", pool, held_back, False, None)


def test_a_host_just_joined_from_the_worker_pool_waits_for_its_pools_render():
    """Its desired render lags the join, so it is Done and desires what it
    runs, on a render that is none of this pool's."""
    pool = _pool(*ROLLING, [])
    joined = _desiring("rendered-worker-zzz", "rendered-worker-zzz")
    assert not _converged_on_pool("storage-ac85c3", pool, joined, False, None)


# The settings themselves, asked of the kubelet: a render of the pool does not
# have to carry them.

def test_the_settings_of_the_pools_kubelet_config_are_recognised_on_a_kubelet():
    assert _kubelet_pins_cpus(PINNED)
    assert not _kubelet_pins_cpus(UNPINNED)
    assert not _kubelet_pins_cpus(dict(PINNED, topologyManagerPolicy="best-effort"))
    assert not _kubelet_pins_cpus({})


def _storage_world(*kubelet_configs):
    pool = _pool("rendered-storage-ac85c3-aaa", "rendered-storage-ac85c3-aaa", [])
    co = mock.Mock()
    co.get_cluster_custom_object.return_value = pool
    core = _kubelet(mock.Mock(), *kubelet_configs)
    core.read_node.return_value = _node("rendered-storage-ac85c3-aaa", labels={"node-role.kubernetes.io/worker": ""})
    return co, core


def test_the_gate_holds_a_node_whose_pool_render_has_no_kubelet_settings():
    """The job joined the host to the pool after five minutes without the
    generated kubelet config. The host is Done on a render of its pool, and its
    kubelet still runs without the static CPU manager: SPDK started now is
    unpinned, and is drained when the render that carries the settings lands."""
    co, core = _storage_world(UNPINNED)
    assert not _wait_converged_on_pool(co, core, "worker-1", "ac85c3", wait=wait_none(), attempts=3)
    assert core.connect_get_node_proxy_with_path.call_count == 3


def test_the_gate_lets_the_node_through_once_its_kubelet_has_the_settings():
    co, core = _storage_world(UNPINNED, UNPINNED, PINNED)
    assert _wait_converged_on_pool(co, core, "worker-1", "ac85c3", wait=wait_none(), attempts=5)
    assert core.connect_get_node_proxy_with_path.call_count == 3


def test_a_kubelet_that_cannot_be_asked_does_not_hold_the_node():
    """Without ``nodes/proxy get`` the annotations are all there is, as before
    the kubelet was asked at all."""
    co, core = _storage_world(ApiException(status=403))
    assert _wait_converged_on_pool(co, core, "worker-1", "ac85c3", wait=wait_none(), attempts=2)


def test_a_node_that_has_not_converged_is_not_asked_for_its_kubelet():
    co, core = _storage_world(PINNED)
    core.read_node.return_value = _node("rendered-storage-ac85c3-aaa", state="Working",
                                        labels={"node-role.kubernetes.io/worker": ""})
    assert not _wait_converged_on_pool(co, core, "worker-1", "ac85c3", wait=wait_none(), attempts=2)
    assert core.connect_get_node_proxy_with_path.call_count == 0
