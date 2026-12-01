"""A preparation Job belongs to one node, and its name says which.

The names were the prefix and the node name cut to their last 63 characters.
With a long prefix that leaves the end of the node name alone, and on a cloud
whose node names are fully qualified the end is the zone and the domain: every
node of a zone got the same name. Two nodes of a zone starting SPDK together
then shared one Job, and each deleted the other's as a stale one. With three
nodes, a whole failure domain restarting at once, the starts never finished.
"""
import inspect
import re
import unittest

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


if __name__ == "__main__":
    unittest.main()
