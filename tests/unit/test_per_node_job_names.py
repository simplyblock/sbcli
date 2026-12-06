"""A preparation Job belongs to one node, and its name says which.

The names were the prefix and the node name cut to their last 63 characters.
With a long prefix that leaves the end of the node name alone, and on a cloud
whose node names are fully qualified the end is the zone and the domain: every
node of a zone got the same name. Two nodes of a zone starting SPDK together
then shared one Job, and each deleted the other's as a stale one. With three
nodes, a whole failure domain restarting at once, the starts never finished.
"""
import inspect
import os
import re
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from flask import Flask
from kubernetes.client import ApiException

from simplyblock_web.api.internal.storage_node import kubernetes as k8s_node

PREFIXES = (
    "snode-spdk-job-",
    "snode-spdk-ubuntu-extra-",
    "snode-spdk-core-isolate-",
    "snode-spdk-enable-cpu-topology-",
    "snode-talos-hugepages-",
)
ZONE_A = [f"ocp-ha-ddmvf-wza-{n}.us-central1-a.c.some-project.internal" for n in ("6h66f", "9hv4z", "nk85v")]
LABEL = re.compile(r"^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$")


class TestAJobNameIsOneNodes(unittest.TestCase):

    def test_nodes_of_one_zone_get_names_of_their_own(self):
        for prefix in PREFIXES:
            with self.subTest(prefix=prefix):
                names = {k8s_node._job_name(prefix, node) for node in ZONE_A}
                self.assertEqual(len(names), len(ZONE_A), names)

    def test_nodes_that_differ_at_either_end_get_names_of_their_own(self):
        """Generated names differ at the end, qualified ones at the start, and
        a name can be long enough for a cut to lose either."""
        tail = ["worker-" + "x" * 80 + s for s in ("-aaaaa", "-bbbbb")]
        head = [s + "-worker-" + "x" * 80 for s in ("aaaaa", "bbbbb")]
        for nodes in (tail, head):
            names = {k8s_node._job_name("snode-spdk-enable-cpu-topology-", n) for n in nodes}
            self.assertEqual(len(names), 2, names)

    def test_a_name_fits_a_label_value(self):
        """The Job controller puts the name in the job-name label of its pods."""
        for prefix in PREFIXES:
            for node in ZONE_A + ["worker-" + "x" * 80, "w" * 40 + "." * 3 + "x" * 40]:
                name = k8s_node._job_name(prefix, node)
                self.assertLessEqual(len(name), 63, name)
                self.assertRegex(name, LABEL)

    def test_a_name_that_fits_is_left_as_it_was(self):
        """Nothing changes for the node names that never collided, so a Job
        left over from before an upgrade is still found under its name."""
        self.assertEqual(k8s_node._job_name("snode-spdk-job-", "worker-1"), "snode-spdk-job-worker-1")
        self.assertEqual(k8s_node._job_name("p-", "w1"), "p-w1")

    def test_a_node_keeps_its_name_from_one_start_to_the_next(self):
        """The start looks for the Job of the attempt before it by name."""
        node = ZONE_A[0]
        self.assertEqual(k8s_node._job_name("snode-spdk-enable-cpu-topology-", node),
                         k8s_node._job_name("snode-spdk-enable-cpu-topology-", node))

    def test_the_spdk_start_names_its_jobs_in_one_place(self):
        """The start built three of the names by hand, each with its own cut."""
        source = inspect.getsource(k8s_node.spdk_process_start)
        self.assertNotIn("-63:", source)
        self.assertGreaterEqual(source.count("_job_name("), 3)


class _Jobs:
    """The Jobs of a namespace, as far as a start uses them."""

    def __init__(self):
        self.created: list[str] = []
        self.bodies: list[dict] = []
        self.live: set[str] = set()
        self.host_of: dict[str, str] = {}

    def left_behind(self, name, host):
        """A Job a start before this one left in the namespace."""
        self.live.add(name)
        self.host_of[name] = host

    def create_namespaced_job(self, namespace, body):
        name = body["metadata"]["name"]
        self.created.append(name)
        self.bodies.append(body)
        self.live.add(name)
        self.host_of[name] = body["spec"]["template"]["spec"]["nodeSelector"]["kubernetes.io/hostname"]
        return SimpleNamespace(metadata=SimpleNamespace(name=name))

    def read_namespaced_job(self, name, namespace):
        if name not in self.live:
            raise ApiException(status=404)

    def delete_namespaced_job(self, name, namespace, body=None):
        if name not in self.live:
            raise ApiException(status=404)
        self.live.discard(name)

    def list_namespaced_job(self, namespace):
        return SimpleNamespace(items=[
            SimpleNamespace(
                metadata=SimpleNamespace(name=name),
                spec=SimpleNamespace(template=SimpleNamespace(spec=SimpleNamespace(
                    node_selector={"kubernetes.io/hostname": self.host_of[name]}))))
            for name in sorted(self.live)])


def _jobs_of_a_start_on(node_name):
    """The names of the Jobs spdk_process_start creates on an Ubuntu host that
    gets its kubelet's CPU topology configured: the three it names itself."""
    return _a_start_on(node_name, _Jobs()).created


def _a_start_on(node_name, jobs):
    """One spdk_process_start on such a host, against the given Jobs."""
    core = MagicMock()
    core.read_node.return_value.spec.unschedulable = False
    body = k8s_node.SPDKParams(
        server_ip="10.0.0.12", cluster_ip="10.0.0.2", rpc_port=4420, rpc_username="user",
        rpc_password="password", l_cores="2,3", namespace=None, cluster_mode="kubernetes",
        cluster_id="338f1821-85e2-4fef-89c0-c95432b62371")
    host = {"HOSTNAME": node_name, "UBUNTU_HOST": "true", "CPU_TOPOLOGY_ENABLED": "true",
            "OPENSHIFT_CLUSTER": "false", "SKIP_KUBELET_CONFIGURATION": "false"}
    with Flask(__name__).app_context(), \
            patch.dict(os.environ, host), \
            patch.object(k8s_node.node_utils_k8s, "get_namespace", return_value="simplyblock"), \
            patch.object(k8s_node.node_utils_k8s, "wait_for_job_completion"), \
            patch.object(k8s_node.core_utils, "get_k8s_batch_client", return_value=jobs), \
            patch.object(k8s_node.core_utils, "get_k8s_core_client", return_value=core), \
            patch.object(k8s_node, "_is_pod_up", return_value=False), \
            patch.object(k8s_node, "_is_pod_present", return_value=False), \
            patch.object(k8s_node, "_talos_host", return_value=False), \
            patch.object(k8s_node, "_read_kubelet_config", return_value=None):
        answer = k8s_node.spdk_process_start(body).get_json()
    assert answer["status"], answer
    return jobs


class TestAStartNamesItsJobsForItsNode(unittest.TestCase):
    """The names as the start itself hands them to Kubernetes. It cut three of
    them by hand, keeping the prefix and the end of the node name, and that
    cut is the one that gave a zone a single name."""

    def test_nodes_of_one_zone_starting_together_create_jobs_of_their_own(self):
        created = [_jobs_of_a_start_on(node) for node in ZONE_A]
        for names in created:
            self.assertEqual(len(names), 3, names)
        every_name = [name for names in created for name in names]
        self.assertEqual(len(set(every_name)), len(every_name), every_name)

    def test_a_start_creates_the_jobs_the_name_function_names(self):
        node = ZONE_A[0]
        self.assertEqual(_jobs_of_a_start_on(node), [
            k8s_node._job_name("snode-spdk-ubuntu-extra-", node),
            k8s_node._job_name("snode-spdk-job-", node),
            k8s_node._job_name("snode-spdk-enable-cpu-topology-", node),
        ])


class TestAStartClearsWhatEarlierStartsLeftOnItsNode(unittest.TestCase):
    """A Job that failed or timed out is left for the next start, which finds
    it by name. A Job under a name the start no longer uses was never found:
    the ones cut by hand before the names were per node, and the one of the
    other CPU preparation after that setting changed. One still running went
    on beside the new one, on the same node."""

    def setUp(self):
        self.node, self.other = ZONE_A[0], ZONE_A[1]
        self.jobs = _Jobs()
        self.old = "snode-spdk-enable-cpu-topology-" + "x" * 8 + "-" + self.node[:20]
        self.jobs.left_behind(self.old, self.node)
        self.jobs.left_behind("snode-spdk-core-isolate-" + self.node[:30], self.node)
        self.others = "snode-spdk-enable-cpu-topology-" + "y" * 8
        self.jobs.left_behind(self.others, self.other)
        self.jobs.left_behind("a-backup-job", self.node)
        _a_start_on(self.node, self.jobs)

    def test_a_job_of_its_node_under_a_name_it_no_longer_uses_is_deleted(self):
        self.assertNotIn(self.old, self.jobs.live)
        self.assertNotIn("snode-spdk-core-isolate-" + self.node[:30], self.jobs.live)

    def test_a_job_of_another_node_is_left_alone(self):
        self.assertIn(self.others, self.jobs.live)

    def test_a_job_that_is_not_a_preparation_job_is_left_alone(self):
        self.assertIn("a-backup-job", self.jobs.live)

    def test_the_names_a_zone_shared_are_the_ones_that_are_cleared(self):
        """Every node of a zone had this name, so the Job under it is cleared
        by the start of the node its pods were pinned to and by no other."""
        shared = "snode-spdk-enable-cpu-topology-us-central1-a.c.some-project.internal"[:63]
        jobs = _Jobs()
        jobs.left_behind(shared, self.other)
        _a_start_on(self.node, jobs)
        self.assertIn(shared, jobs.live)
        _a_start_on(self.other, jobs)
        self.assertNotIn(shared, jobs.live)


class TestAFinishedJobDoesNotStayForever(unittest.TestCase):
    """A Job that fails with no start after it was never deleted by anyone."""

    def test_every_job_a_start_creates_is_removed_some_time_after_it_finishes(self):
        jobs = _a_start_on(ZONE_A[0], _Jobs())
        self.assertEqual(len(jobs.bodies), 3)
        for body in jobs.bodies:
            with self.subTest(job=body["metadata"]["name"]):
                self.assertEqual(body["spec"]["ttlSecondsAfterFinished"],
                                 k8s_node._FINISHED_JOB_TTL_S)

    def test_a_job_that_replaces_a_stale_one_is_removed_after_it_finishes_too(self):
        """The Talos steps create their Jobs through this alone."""
        jobs = _Jobs()
        body = {"metadata": {"name": "snode-talos-hugepages-w1"},
                "spec": {"template": {"spec": {"nodeSelector": {"kubernetes.io/hostname": "w1"}}}}}
        k8s_node._create_job_replacing_stale(jobs, "simplyblock", body)
        self.assertEqual(jobs.bodies[0]["spec"]["ttlSecondsAfterFinished"], k8s_node._FINISHED_JOB_TTL_S)

    def test_a_time_a_template_states_is_kept(self):
        jobs = _Jobs()
        body = {"metadata": {"name": "snode-spdk-job-w1"},
                "spec": {"ttlSecondsAfterFinished": 60,
                         "template": {"spec": {"nodeSelector": {"kubernetes.io/hostname": "w1"}}}}}
        k8s_node._create_job_replacing_stale(jobs, "simplyblock", body)
        self.assertEqual(jobs.bodies[0]["spec"]["ttlSecondsAfterFinished"], 60)


if __name__ == "__main__":
    unittest.main()
