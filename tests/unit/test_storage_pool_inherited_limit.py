"""The storage pool does not lift a limit its workers were already under.

Before simplyblock is deployed the storage workers sit in a MachineConfigPool
of the cluster's own, and that pool may state a maxUnavailable. Moving the
workers into the storage pool must not let more of them go at once than that
pool let go. A pool that states no maxUnavailable states no limit: one at a
time is then only what OpenShift does by default, and nobody asked for it.
"""

import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import yaml
from jinja2 import Environment, FileSystemLoader

from simplyblock_core import utils
from simplyblock_core.utils import storage_mco_names

TEMPLATE_DIR = Path(__file__).resolve().parents[2] / "simplyblock_web" / "templates"
NAMES = storage_mco_names("cluster1")
RENDER_HASH = "0123456789abcdef0123456789abcdef"


def _script(max_unavailable=8) -> str:
    env = Environment(loader=FileSystemLoader(str(TEMPLATE_DIR)), trim_blocks=True, lstrip_blocks=True)
    job = yaml.safe_load(env.get_template("oc_storage_cpu_topology.yaml.j2").render(
        CLUSTER_ID="cluster1", CORE_JOBNAME="core-job", HOSTNAME="node-a",
        MCP_MAX_UNAVAILABLE=max_unavailable, NAMESPACE="simplyblock", NSOCKET=0,
        OPENSHIFT_MCP="worker", RESERVED_SYSTEM_CPUS="0-1", STORAGE_MCO=NAMES._asdict()))
    return job["spec"]["template"]["spec"]["containers"][0]["args"][0]


class _InheritedLimit(unittest.TestCase):
    """The Job's inherited_limit, run against a kubectl that answers from the
    environment."""

    def _inherited(self, *, config, stated, machines="", annotations="", worker_stated=""):
        function = re.search(r"^inherited_limit\(\) \{\n.*?^\}\n", _script(), re.DOTALL | re.MULTILINE)
        self.assertIsNotNone(function, "the Job defines no inherited_limit")
        stub = (
            'kubectl() { case "$*" in\n'
            '  *"get node"*) printf %s "$NODE_CONFIG" ;;\n'
            '  *"{.metadata.annotations}"*) [ "$3" = "$EXPECTED_POOL" ] && printf %s "$POOL_ANNOTATIONS" ;;\n'
            '  *spec.maxUnavailable*)\n'
            '    if [ "$3" = "$EXPECTED_POOL" ]; then printf %s "$POOL_STATED"\n'
            '    elif [ "$3" = worker ]; then printf %s "$WORKER_STATED"; fi ;;\n'
            '  *status.machineCount*) printf %s "$POOL_MACHINES" ;;\n'
            'esac; }\n'
        )
        script = (f'set -e\nHOSTNAME=node-a\nMCP_NAME={NAMES.pool}\n{stub}'
                  f'{function.group(0)}inherited_limit\n')
        result = subprocess.run(
            ["sh", "-c", script], capture_output=True, text=True, check=True,
            env={"PATH": os.environ["PATH"], "NODE_CONFIG": config,
                 "POOL_STATED": stated, "POOL_MACHINES": machines,
                 "POOL_ANNOTATIONS": annotations, "WORKER_STATED": worker_stated,
                 "EXPECTED_POOL": self.expected_pool})
        return result.stdout.strip()


@unittest.skipUnless(shutil.which("sh"), "needs a POSIX shell")
class TestInheritedLimit(_InheritedLimit):

    def setUp(self):
        self.expected_pool = "worker"

    def test_a_pool_that_states_no_limit_hands_none_on(self):
        self.assertEqual(self._inherited(config=f"rendered-worker-{RENDER_HASH}", stated=""), "")

    def test_a_stated_limit_is_handed_on(self):
        self.assertEqual(self._inherited(config=f"rendered-worker-{RENDER_HASH}", stated="5"), "5")

    def test_a_stated_limit_of_one_is_a_limit(self):
        """One somebody wrote down is a decision, unlike the default of one."""
        self.assertEqual(self._inherited(config=f"rendered-worker-{RENDER_HASH}", stated="1"), "1")

    def test_a_percentage_is_of_the_pool_it_was_stated_on(self):
        value = self._inherited(config=f"rendered-worker-{RENDER_HASH}", stated="10%", machines="40")
        self.assertEqual(value, "4")

    def test_a_percentage_is_never_below_one(self):
        value = self._inherited(config=f"rendered-worker-{RENDER_HASH}", stated="10%", machines="4")
        self.assertEqual(value, "1")

    def test_the_limit_is_read_from_the_pool_the_host_is_in(self):
        """A host of a custom pool is under that pool's limit, whatever the
        worker pool says."""
        self.expected_pool = "infra-storage"
        value = self._inherited(config=f"rendered-infra-storage-{RENDER_HASH}", stated="2")
        self.assertEqual(value, "2")

    def test_a_host_with_no_rendered_config_is_read_as_a_worker(self):
        self.assertEqual(self._inherited(config="", stated="3"), "3")

    def test_a_host_already_in_the_storage_pool_inherits_nothing_from_it(self):
        """Its limit is the one this code wrote, which is not the customer's."""
        self.expected_pool = NAMES.pool
        value = self._inherited(config=f"rendered-{NAMES.pool}-{RENDER_HASH}", stated="8")
        self.assertEqual(value, "")


@unittest.skipUnless(shutil.which("sh"), "needs a POSIX shell")
class TestAHostOfAnEarlierDeployment(_InheritedLimit):
    """A cluster deployed again finds its hosts in the storage pool of the
    deployment before it. That pool's maxUnavailable is a number this code
    wrote, sized for that cluster, and reading it as the customer's limit
    handed a redeployed cluster the last one's rack size. What the customer
    stated is what that pool recorded when it was created."""

    EARLIER = "storage-0a1b2c"

    def setUp(self):
        self.expected_pool = self.EARLIER

    def _record(self, value):
        return ('{"machineconfiguration.openshift.io/x":"y",'
                f'"{NAMES.inherited_limit_annotation}":"{value}"' '}')

    def _from_earlier(self, **kwargs):
        kwargs.setdefault("stated", "3")
        return self._inherited(config=f"rendered-{self.EARLIER}-{RENDER_HASH}", **kwargs)

    def test_the_limit_the_earlier_pool_recorded_is_handed_on(self):
        self.assertEqual(self._from_earlier(annotations=self._record("5")), "5")

    def test_an_earlier_pool_that_inherited_nothing_hands_nothing_on(self):
        """Its own maxUnavailable of 3 is not a limit anybody stated."""
        self.assertEqual(self._from_earlier(annotations=self._record("")), "")

    def test_a_record_that_is_not_a_number_hands_nothing_on(self):
        self.assertEqual(self._from_earlier(annotations=self._record("many")), "")

    def test_an_earlier_pool_with_no_record_is_read_as_the_worker_pool(self):
        """A pool created before the record existed says nothing about where
        its hosts came from, and storage hosts come from the worker pool."""
        self.assertEqual(self._from_earlier(annotations="", worker_stated="2"), "2")
        self.assertEqual(self._from_earlier(annotations='{"some/other":"1"}', worker_stated=""), "")

    def test_a_pool_of_the_customers_own_keeps_its_stated_limit(self):
        """Only a pool named as this code names them is taken for one of its
        own; an annotation of somebody else's changes nothing."""
        self.expected_pool = "storage-fast"
        value = self._inherited(config=f"rendered-storage-fast-{RENDER_HASH}", stated="4",
                                annotations='{"some/other":"1"}', worker_stated="1")
        self.assertEqual(value, "4")


@unittest.skipUnless(shutil.which("sh"), "needs a POSIX shell")
class TestAHostJoiningAPoolThatExists(unittest.TestCase):
    """The pool records the limit of the host whose Job created it. Storage
    hosts can come from pools with different limits, and which Job creates the
    pool is a race when nodes are added together, so a host that joins a pool
    that exists lowers the record, and the pool's maxUnavailable with it, when
    the limit it was under is the stricter one. The strictest of the hosts'
    limits is then the pool's, whatever the order."""

    def _join(self, *, own, recorded, current="8", record_present=True):
        function = re.search(r"^keep_to_stricter_limit\(\) \{\n.*?^\}\n", _script(),
                             re.DOTALL | re.MULTILINE)
        self.assertIsNotNone(function, "the Job defines no keep_to_stricter_limit")
        key = NAMES.inherited_limit_annotation
        stub = (
            'kubectl() { case "$*" in\n'
            '  *"{.metadata.annotations}"*) cat "$STATE/annotations" ;;\n'
            '  *spec.maxUnavailable*) cat "$STATE/max" ;;\n'
            '  annotate*) echo "$*" >> "$STATE/calls"\n'
            f'    for a in "$@"; do case "$a" in {key}=*) printf \'{{"{key}":"%s"}}\' "${{a#*=}}" > "$STATE/annotations" ;; esac; done ;;\n'
            '  patch*) echo "$*" >> "$STATE/calls"\n'
            '    for a in "$@"; do case "$a" in *maxUnavailable*) v=${a##*:}; printf %s "${v%%\\}*}" > "$STATE/max" ;; esac; done ;;\n'
            'esac; }\n'
        )
        with tempfile.TemporaryDirectory() as state:
            annotations = f'{{"{key}":"{recorded}"}}' if record_present else '{"some/other":"1"}'
            Path(state, "annotations").write_text(annotations)
            Path(state, "max").write_text(current)
            Path(state, "calls").write_text("")
            script = (f'set -e\nMCP_NAME={NAMES.pool}\nINHERITED={own}\n{stub}'
                      f'{function.group(0)}keep_to_stricter_limit\n')
            subprocess.run(["sh", "-c", script], capture_output=True, text=True, check=True,
                           env={"PATH": os.environ["PATH"], "STATE": state.replace("\\", "/")})
            recorded_now = Path(state, "annotations").read_text()
            return (recorded_now.split(f'"{key}":"')[-1].split('"')[0] if key in recorded_now else None,
                    Path(state, "max").read_text(),
                    Path(state, "calls").read_text())

    def test_a_stricter_limit_lowers_the_record_and_the_pool(self):
        self.assertEqual(self._join(own="1", recorded="5", current="5")[:2], ("1", "1"))

    def test_a_looser_limit_changes_nothing(self):
        recorded, current, calls = self._join(own="5", recorded="1", current="1")
        self.assertEqual((recorded, current, calls), ("1", "1", ""))

    def test_a_host_under_a_limit_joins_a_pool_that_inherited_none(self):
        self.assertEqual(self._join(own="2", recorded="", current="8")[:2], ("2", "2"))

    def test_a_host_under_a_limit_joins_a_pool_with_no_record(self):
        self.assertEqual(self._join(own="2", recorded="", current="8", record_present=False)[:2],
                         ("2", "2"))

    def test_a_host_under_no_limit_changes_nothing(self):
        recorded, current, calls = self._join(own="", recorded="3", current="3")
        self.assertEqual((recorded, current, calls), ("3", "3", ""))

    def test_a_pool_already_narrower_keeps_its_value(self):
        """The record is lowered and the pool is not widened to it."""
        self.assertEqual(self._join(own="3", recorded="5", current="2")[:2], ("3", "2"))

    def test_the_job_keeps_to_the_stricter_limit_when_the_pool_exists(self):
        script = _script()
        exists = script.index("*AlreadyExists*)")
        self.assertIn("keep_to_stricter_limit", script[exists:exists + 200])


class TestThePoolIsCreatedUnderTheInheritedLimit(unittest.TestCase):

    def test_the_pool_records_what_it_inherited(self):
        self.assertIn(f'{NAMES.inherited_limit_annotation}: "$INHERITED"', _script())

    def test_the_bring_up_value_is_narrowed_to_it(self):
        script = _script(max_unavailable=8)
        self.assertIn("MAX_UNAVAILABLE=8", script)
        self.assertIn('[ "$INHERITED" -lt "$MAX_UNAVAILABLE" ]', script)
        self.assertIn("maxUnavailable: $MAX_UNAVAILABLE", script)


class TestEveryLaterValueStaysUnderIt(unittest.TestCase):
    """set_storage_mcp_max_unavailable is the one writer after the pool exists."""

    def _set(self, wanted, annotations):
        api = MagicMock()
        api.get_cluster_custom_object.return_value = {"metadata": {"annotations": annotations}}
        with patch.object(utils, "load_kube_config_with_fallback"), \
                patch.object(utils.client, "CustomObjectsApi", return_value=api):
            self.assertTrue(utils.set_storage_mcp_max_unavailable("cluster1", wanted))
        return api.patch_cluster_custom_object.call_args.kwargs["body"]["spec"]["maxUnavailable"]

    def test_a_pool_that_could_not_be_read_at_first_is_read_again(self):
        """One refused read must not leave the pool at its bring-up width for
        good: activation happens once."""
        from kubernetes.client.rest import ApiException
        api = MagicMock()
        api.get_cluster_custom_object.side_effect = [
            ApiException(status=503, reason="Service Unavailable"),
            {"metadata": {"annotations": {NAMES.inherited_limit_annotation: "5"}}},
        ]
        with patch.object(utils, "load_kube_config_with_fallback"), \
                patch.object(utils.client, "CustomObjectsApi", return_value=api), \
                patch.object(utils.time, "sleep"):
            self.assertTrue(utils.set_storage_mcp_max_unavailable("cluster1", 10))
        self.assertEqual(
            api.patch_cluster_custom_object.call_args.kwargs["body"]["spec"]["maxUnavailable"], 5)

    def test_a_pool_that_cannot_be_read_is_not_written_blind(self):
        """Without the read the limit the pool inherited is not known, and a
        value written without it could lift that limit. Nothing but this code
        keeps to it, so the pool is left as the Job created it, which was
        under the limit."""
        from kubernetes.client.rest import ApiException
        api = MagicMock()
        api.get_cluster_custom_object.side_effect = ApiException(status=503, reason="Service Unavailable")
        with patch.object(utils, "load_kube_config_with_fallback"), \
                patch.object(utils.client, "CustomObjectsApi", return_value=api), \
                patch.object(utils.time, "sleep"):
            self.assertFalse(utils.set_storage_mcp_max_unavailable("cluster1", 10))
        api.patch_cluster_custom_object.assert_not_called()
        self.assertGreater(api.get_cluster_custom_object.call_count, 1)

    def test_a_pool_that_does_not_exist_is_not_asked_for_twice(self):
        from kubernetes.client.rest import ApiException
        api = MagicMock()
        api.get_cluster_custom_object.side_effect = ApiException(status=404, reason="Not Found")
        with patch.object(utils, "load_kube_config_with_fallback"), \
                patch.object(utils.client, "CustomObjectsApi", return_value=api), \
                patch.object(utils.time, "sleep"):
            self.assertFalse(utils.set_storage_mcp_max_unavailable("cluster1", 10))
        self.assertEqual(api.get_cluster_custom_object.call_count, 1)

    def test_a_wider_value_is_narrowed_to_the_inherited_limit(self):
        self.assertEqual(self._set(10, {NAMES.inherited_limit_annotation: "5"}), 5)

    def test_a_narrower_value_is_kept(self):
        self.assertEqual(self._set(3, {NAMES.inherited_limit_annotation: "5"}), 3)

    def test_a_pool_that_inherited_nothing_takes_the_value(self):
        self.assertEqual(self._set(10, {NAMES.inherited_limit_annotation: ""}), 10)
        self.assertEqual(self._set(10, {}), 10)
        self.assertEqual(self._set(10, None), 10)


if __name__ == "__main__":
    unittest.main()
