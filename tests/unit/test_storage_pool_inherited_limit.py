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


def _script(max_unavailable=8, openshift_mcp="worker") -> str:
    env = Environment(loader=FileSystemLoader(str(TEMPLATE_DIR)), trim_blocks=True, lstrip_blocks=True)
    job = yaml.safe_load(env.get_template("oc_storage_cpu_topology.yaml.j2").render(
        CLUSTER_ID="cluster1", CORE_JOBNAME="core-job", HOSTNAME="node-a",
        MCP_MAX_UNAVAILABLE=max_unavailable, NAMESPACE="simplyblock", NSOCKET=0,
        OPENSHIFT_MCP=openshift_mcp, RESERVED_SYSTEM_CPUS="0-1", STORAGE_MCO=NAMES._asdict()))
    return job["spec"]["template"]["spec"]["containers"][0]["args"][0]


class _InheritedLimit(unittest.TestCase):
    """The Job's inherited_limit, run against a kubectl that answers from the
    environment."""

    # The node read and the pool reads can each be refused a number of times,
    # counted in a file because a read runs in a subshell. A pool that is not
    # the expected one or the one workers are in does not exist. The file a
    # refused read leaves its reason in is the test's own.
    STUB = r'''
sleep() { :; }
kubectl() {
  case "$*" in *"get node"*) what=node ;; *) what=pool ;; esac
  n=$(cat "$STATE/fail_$what")
  if [ "$n" -gt 0 ]; then
    echo $((n - 1)) > "$STATE/fail_$what"
    echo 'Error from server (InternalError): an error on the server ("") has prevented the request' >&2
    return 1
  fi
  if [ "$what" = node ]; then printf %s "$NODE_CONFIG"; return 0; fi
  case "$*" in *status.machineCount*) printf %s "$POOL_MACHINES"; return 0 ;; esac
  if [ "$3" = "$EXPECTED_POOL" ] && [ -z "$POOL_MISSING" ]; then
    printf '%s|%s' "$POOL_STATED" "$POOL_ANNOTATIONS"
  elif [ "$3" = "${OPENSHIFT_MCP:-worker}" ] && [ "$EXPECTED_POOL" != "$3" ]; then
    printf '%s|' "$WORKER_STATED"
  else
    echo "Error from server (NotFound): machineconfigpools.machineconfiguration.openshift.io \"$3\" not found" >&2
    return 1
  fi
}
'''

    def _run_inherited(self, *, config, stated, machines="", annotations="", worker_stated="",
                       fail_node=0, fail_pool=0, missing=False, openshift_mcp="", is_master=""):
        script = _script()
        functions = [re.search(rf"^{name}\(\) \{{\n.*?^\}}\n", script, re.DOTALL | re.MULTILINE)
                     for name in ("read_or_fail", "recorded", "inherited_limit")]
        self.assertTrue(all(functions), "the Job defines no inherited_limit")
        with tempfile.TemporaryDirectory() as state:
            Path(state, "fail_node").write_text(f"{fail_node}\n", newline="\n")
            Path(state, "fail_pool").write_text(f"{fail_pool}\n", newline="\n")
            body = "".join(f.group(0) for f in functions)
            return subprocess.run(
                ["sh", "-c", f'set -e\nHOSTNAME=node-a\nMCP_NAME={NAMES.pool}\n{self.STUB}{body}inherited_limit\n'],
                capture_output=True, text=True,
                env={"PATH": os.environ["PATH"], "NODE_CONFIG": config, "POOL_STATED": stated,
                     "POOL_MACHINES": machines,
                     "POOL_ANNOTATIONS": annotations, "WORKER_STATED": worker_stated,
                     "POOL_MISSING": "1" if missing else "",
                     "OPENSHIFT_MCP": openshift_mcp, "IS_MASTER": is_master,
                     "TMPDIR": state.replace("\\", "/"),
                     "EXPECTED_POOL": self.expected_pool, "STATE": state.replace("\\", "/")})

    def _inherited(self, **kwargs):
        result = self._run_inherited(**kwargs)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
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

    def test_a_percentage_is_handed_on_as_stated(self):
        value = self._inherited(config=f"rendered-worker-{RENDER_HASH}", stated="10%", machines="40")
        self.assertEqual(value, "10%")

    def test_a_percentage_does_not_depend_on_how_many_machines_are_left(self):
        """Twelve workers under 25%. Resolved by each host's Job against the
        machines its pool still had, the first host was under 3 and a host
        that left when four remained under 1, and the pool kept the lower:
        what it recorded depended on the order the hosts joined in."""
        first = self._inherited(config=f"rendered-worker-{RENDER_HASH}", stated="25%", machines="12")
        late = self._inherited(config=f"rendered-worker-{RENDER_HASH}", stated="25%", machines="4")
        self.assertEqual((first, late), ("25%", "25%"))

    def test_the_limit_is_read_from_the_pool_the_host_is_in(self):
        """A host of a custom pool is under that pool's limit, whatever the
        worker pool says."""
        self.expected_pool = "infra-storage"
        value = self._inherited(config=f"rendered-infra-storage-{RENDER_HASH}", stated="2")
        self.assertEqual(value, "2")

    def test_a_host_with_no_rendered_config_is_read_as_a_worker(self):
        self.assertEqual(self._inherited(config="", stated="3"), "3")

    def test_a_host_with_no_rendered_config_is_read_as_the_pool_the_job_was_given(self):
        """Where the workers sit in a pool of the customer's own, the Job is
        handed its name, and the worker pool's limit is not theirs."""
        self.expected_pool = "infra-storage"
        value = self._inherited(config="", stated="2", openshift_mcp="infra-storage")
        self.assertEqual(value, "2")

    def test_a_master_inherits_nothing(self):
        """A master joins no storage pool. The master pool's one at a time
        keeps etcd quorum and says nothing about storage workers; handed on,
        it held the storage pool of a cluster with masters and workers to
        one."""
        self.expected_pool = "master"
        value = self._inherited(config=f"rendered-master-{RENDER_HASH}", stated="1",
                                is_master="node/node-a")
        self.assertEqual(value, "")

    def test_the_job_knows_a_master_before_it_reads_the_limit(self):
        script = _script()
        self.assertLess(script.index("IS_MASTER=$(kubectl get nodes"), script.index("LIMITS=$(inherited_limit)"))

    def test_the_job_is_given_the_pool_its_workers_are_in(self):
        self.assertIn('OPENSHIFT_MCP="infra-storage"\n', _script(openshift_mcp="infra-storage"))
        self.assertIn('OPENSHIFT_MCP=""\n', _script(openshift_mcp=None))

    def test_a_refused_read_leaves_its_reason_in_a_directory_that_can_be_given(self):
        """One fixed path is shared by every script run on a host at the same
        time, as these tests are."""
        script = _script()
        self.assertIn("${TMPDIR:-/tmp}/kubectl-read.err", script)
        self.assertNotIn(" /tmp/kubectl-read.err", script)
        self.assertNotIn(">/tmp/kubectl-read.err", script)

    def test_a_host_already_in_the_storage_pool_inherits_nothing_from_it(self):
        """Its limit is the one this code wrote, which is not the customer's."""
        self.expected_pool = NAMES.pool
        value = self._inherited(config=f"rendered-{NAMES.pool}-{RENDER_HASH}", stated="8")
        self.assertEqual(value, "")

    def test_a_pool_that_does_not_exist_hands_nothing_on(self):
        """The API server answered: there is no such pool, so no limit."""
        self.assertEqual(self._inherited(config=f"rendered-worker-{RENDER_HASH}", stated="5", missing=True), "")

    def test_a_value_nobody_can_read_as_a_number_is_one_at_a_time(self):
        self.assertEqual(self._inherited(config=f"rendered-worker-{RENDER_HASH}", stated="many"), "1")
        self.assertEqual(self._inherited(config=f"rendered-worker-{RENDER_HASH}", stated="0"), "1")
        self.assertEqual(self._inherited(config=f"rendered-worker-{RENDER_HASH}", stated="some%"), "1")
        self.assertEqual(self._inherited(config=f"rendered-worker-{RENDER_HASH}", stated="%"), "1")


@unittest.skipUnless(shutil.which("sh"), "needs a POSIX shell")
class TestALimitThatCouldNotBeRead(_InheritedLimit):
    """A read the API server refused says nothing about the limit. Taken for
    a pool that states none, it created the storage pool with an empty record,
    and activation then widened it to the size of a rack on a cluster whose
    workers had been held to one at a time. The read is made again, and a
    limit that still cannot be read stops the node add."""

    def setUp(self):
        self.expected_pool = "worker"

    def test_a_refused_read_of_the_pool_is_made_again(self):
        value = self._inherited(config=f"rendered-worker-{RENDER_HASH}", stated="1", fail_pool=2)
        self.assertEqual(value, "1")

    def test_a_pool_that_cannot_be_read_is_not_a_pool_without_a_limit(self):
        result = self._run_inherited(config=f"rendered-worker-{RENDER_HASH}", stated="1", fail_pool=99)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout.strip(), "")
        self.assertIn("InternalError", result.stderr)

    def test_a_refused_read_of_the_host_does_not_make_it_a_worker(self):
        """Read as a worker, a host of a custom pool lost that pool's limit."""
        self.expected_pool = "infra-storage"
        value = self._inherited(config=f"rendered-infra-storage-{RENDER_HASH}", stated="2", fail_node=1)
        self.assertEqual(value, "2")

    def test_a_host_that_cannot_be_read_stops_the_node_add(self):
        self.expected_pool = "infra-storage"
        result = self._run_inherited(config=f"rendered-infra-storage-{RENDER_HASH}", stated="2",
                                     fail_node=99)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout.strip(), "")

    def test_a_refused_read_of_the_worker_pool_behind_an_earlier_pool_is_made_again(self):
        self.expected_pool = "storage-0a1b2c"
        value = self._inherited(config=f"rendered-storage-0a1b2c-{RENDER_HASH}", stated="3",
                                worker_stated="2", fail_pool=1)
        self.assertEqual(value, "2")

    def test_the_job_stops_when_the_limit_could_not_be_read(self):
        """The function's failure must reach the Job: it runs in a command
        substitution, whose exit status is all that says it failed."""
        script = _script()
        call = script.index("LIMITS=$(inherited_limit)")
        create = script.index("kubectl create -f /tmp/mcp.yaml")
        self.assertLess(call, create)
        self.assertRegex(script[call - 20:call + 400], r"if ! LIMITS=\$\(inherited_limit\); then\n.*\[ERROR\].*\n\s*exit 1")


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

    def _record(self, value, percent=""):
        return ('{"machineconfiguration.openshift.io/x":"y",'
                f'"{NAMES.inherited_limit_annotation}":"{value}",'
                f'"{NAMES.inherited_percent_annotation}":"{percent}"' '}')

    def _from_earlier(self, **kwargs):
        kwargs.setdefault("stated", "3")
        return self._inherited(config=f"rendered-{self.EARLIER}-{RENDER_HASH}", **kwargs)

    def test_the_limit_the_earlier_pool_recorded_is_handed_on(self):
        self.assertEqual(self._from_earlier(annotations=self._record("5")), "5")

    def test_the_percentage_the_earlier_pool_recorded_is_handed_on(self):
        self.assertEqual(self._from_earlier(annotations=self._record("", "25")), "25%")

    def test_an_earlier_pool_hands_on_both_kinds_of_limit(self):
        """Its hosts came from a pool under a number and a pool under a
        percentage, and neither can be told to be the stricter before the
        new pool has its machines."""
        value = self._from_earlier(annotations=self._record("5", "25"))
        self.assertEqual(value.split(), ["5", "25%"])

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

    def test_an_earlier_pool_with_no_record_is_read_as_the_pool_the_job_was_given(self):
        value = self._from_earlier(annotations="", worker_stated="2", openshift_mcp="infra-storage")
        self.assertEqual(value, "2")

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
    limits is then the pool's, whatever the order.

    The function runs against a kubectl that keeps the pool in files: it can
    refuse a read or a write, and it refuses a write made from a stale read,
    as the API server does."""

    STUB = r'''
sleep() { :; }
kubectl() {
  case "$1" in
    get)
      n=$(cat "$STATE/fail_get")
      if [ "$n" -gt 0 ]; then echo $((n - 1)) > "$STATE/fail_get"; return 1; fi
      printf '%s|%s|%s|%s' "$(cat "$STATE/version")" "$(cat "$STATE/max")" "$(cat "$STATE/machines")" "$(cat "$STATE/annotations")" ;;
    patch)
      for a in "$@"; do body=$a; done
      echo "$body" >> "$STATE/calls"
      n=$(cat "$STATE/fail_patch")
      if [ "$n" -gt 0 ]; then echo $((n - 1)) > "$STATE/fail_patch"; return 1; fi
      if [ -s "$STATE/race" ]; then
        # Another Job wrote between this one's read and its write.
        read -r their_record their_max < "$STATE/race"
        printf '{"KEY":"%s","PERCENT":"%s"}' "$their_record" "$(cat "$STATE/percent")" > "$STATE/annotations"
        printf %s "$their_record" > "$STATE/record"
        printf %s "$their_max" > "$STATE/max"
        echo $(( $(cat "$STATE/version") + 1 )) > "$STATE/version"
        : > "$STATE/race"
      fi
      sent=${body#*'"resourceVersion":"'}; sent=${sent%%'"'*}
      [ "$sent" = "$(cat "$STATE/version")" ] || { echo conflict >> "$STATE/calls"; return 1; }
      case "$body" in *'"KEY":"'*)
        v=${body#*'"KEY":"'}; printf %s "${v%%'"'*}" > "$STATE/record" ;;
      esac
      case "$body" in *'"PERCENT":"'*)
        v=${body#*'"PERCENT":"'}; printf %s "${v%%'"'*}" > "$STATE/percent" ;;
      esac
      printf '{"KEY":"%s","PERCENT":"%s"}' "$(cat "$STATE/record")" "$(cat "$STATE/percent")" > "$STATE/annotations"
      case "$body" in *'"maxUnavailable":'*)
        v=${body##*'"maxUnavailable":'}; printf %s "${v%%[!0-9]*}" > "$STATE/max" ;;
      esac
      echo $(( $(cat "$STATE/version") + 1 )) > "$STATE/version" ;;
  esac
}
'''

    def _join(self, *, own, recorded, current="8", record_present=True,
              fail_get=0, fail_patch=0, race="", check=True,
              own_percent="", recorded_percent="", machines=""):
        function = re.search(r"^keep_to_stricter_limit\(\) \{\n.*?^\}\n", _script(),
                             re.DOTALL | re.MULTILINE)
        self.assertIsNotNone(function, "the Job defines no keep_to_stricter_limit")
        key, percent_key = NAMES.inherited_limit_annotation, NAMES.inherited_percent_annotation
        with tempfile.TemporaryDirectory() as state:
            files = {
                "annotations": (f'{{"{key}":"{recorded}","{percent_key}":"{recorded_percent}"}}'
                                if record_present else '{"some/other":"1"}'),
                "record": recorded, "percent": recorded_percent, "machines": machines,
                "max": current, "version": "7\n", "calls": "",
                "fail_get": f"{fail_get}\n", "fail_patch": f"{fail_patch}\n",
                "race": f"{race}\n" if race else "",
            }
            for name, content in files.items():
                Path(state, name).write_text(content, newline="\n")
            helper = re.search(r"^recorded\(\) \{\n.*?^\}\n", _script(), re.DOTALL | re.MULTILINE)
            script = (f'set -e\nMCP_NAME={NAMES.pool}\nINHERITED={own}\nINHERITED_PERCENT={own_percent}\n'
                      f'{self.STUB.replace("PERCENT", percent_key).replace("KEY", key)}'
                      f'{helper.group(0)}{function.group(0)}keep_to_stricter_limit\n')
            result = subprocess.run(
                ["sh", "-c", script], capture_output=True, text=True, check=check,
                env={"PATH": os.environ["PATH"], "STATE": state.replace("\\", "/")})
            annotations = Path(state, "annotations").read_text()
            record = annotations.split(f'"{key}":"')[-1].split('"')[0] if key in annotations else None
            self.percent = Path(state, "percent").read_text()
            return record, Path(state, "max").read_text(), Path(state, "calls").read_text(), result

    def test_a_stricter_limit_lowers_the_record_and_the_pool(self):
        self.assertEqual(self._join(own="1", recorded="5", current="5")[:2], ("1", "1"))

    def test_a_looser_limit_changes_nothing(self):
        self.assertEqual(self._join(own="5", recorded="1", current="1")[:3], ("1", "1", ""))

    def test_a_host_under_a_limit_joins_a_pool_that_inherited_none(self):
        self.assertEqual(self._join(own="2", recorded="", current="8")[:2], ("2", "2"))

    def test_a_host_under_a_limit_joins_a_pool_with_no_record(self):
        self.assertEqual(self._join(own="2", recorded="", current="8", record_present=False)[:2],
                         ("2", "2"))

    def test_a_host_under_no_limit_changes_nothing(self):
        self.assertEqual(self._join(own="", recorded="3", current="3")[:3], ("3", "3", ""))

    def test_a_pool_already_narrower_keeps_its_value(self):
        """The record is lowered and the pool is not widened to it."""
        self.assertEqual(self._join(own="3", recorded="5", current="2")[:2], ("3", "2"))

    def test_a_read_that_failed_does_not_widen_the_pool(self):
        """A pool whose value could not be read is not one whose value is
        unset. Written on that reading, a pool at 1 went to 3."""
        self.assertEqual(self._join(own="3", recorded="5", current="1", fail_get=1)[:2], ("3", "1"))

    def test_a_pool_that_states_no_value_is_left_at_the_default(self):
        """Unset is OpenShift's one at a time, which no limit is stricter than."""
        self.assertEqual(self._join(own="3", recorded="5", current="")[:2], ("3", ""))

    def test_a_percentage_somebody_set_is_left_alone(self):
        self.assertEqual(self._join(own="3", recorded="5", current="10%")[:2], ("3", "10%"))

    def test_a_write_that_failed_is_made_again(self):
        self.assertEqual(self._join(own="1", recorded="5", current="5", fail_patch=1)[:2], ("1", "1"))

    def test_a_record_already_lowered_does_not_excuse_a_pool_still_wide(self):
        """A sibling Job that recorded the limit and died before it narrowed
        the pool left a record that looked finished."""
        self.assertEqual(self._join(own="1", recorded="1", current="5")[:2], ("1", "1"))

    def test_a_stricter_limit_written_meanwhile_is_not_overwritten(self):
        """Another Job writes a limit of 1 after this one read 5. This one's
        write is refused for the stale read, and on reading again it finds
        nothing left to do: a limit of 2 must not be the last word."""
        record, current, calls, _ = self._join(own="2", recorded="5", current="5", race="1 1")
        self.assertEqual((record, current), ("1", "1"))
        self.assertIn("conflict", calls)

    def test_a_looser_limit_written_meanwhile_is_lowered(self):
        record, current, _, _ = self._join(own="2", recorded="5", current="5", race="4 4")
        self.assertEqual((record, current), ("2", "2"))

    def test_a_limit_that_cannot_be_recorded_stops_the_node_add(self):
        """Going on would leave the pool recording a looser limit than this
        host was under, and activation then treats that record as the
        customer's. The Job fails as it does when it cannot join the pool."""
        record, current, _, result = self._join(own="1", recorded="5", current="5",
                                                fail_get=99, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("[ERROR]", result.stdout)
        self.assertEqual((record, current), ("5", "5"))

    # ---- A host under a percentage ------------------------------------

    def test_a_stricter_percentage_lowers_the_recorded_percentage(self):
        record, _, _, _ = self._join(own="", own_percent="25", recorded="", recorded_percent="50",
                                     current="1")
        self.assertEqual((record, self.percent), ("", "25"))

    def test_a_looser_percentage_changes_nothing(self):
        record, current, calls, _ = self._join(own="", own_percent="50", recorded="", recorded_percent="25",
                                               current="1", machines="12")
        self.assertEqual((record, self.percent, current, calls), ("", "25", "1", ""))

    def test_a_percentage_is_recorded_beside_a_number_not_instead_of_it(self):
        """Which of 3 workers and 25% is the stricter depends on how many
        machines the pool ends up with, so the pool keeps the strictest of
        each kind and activation takes the lower of the two."""
        record, _, _, _ = self._join(own="", own_percent="25", recorded="3", current="1")
        self.assertEqual((record, self.percent), ("3", "25"))
        record, _, _, _ = self._join(own="3", recorded="", recorded_percent="25", current="1")
        self.assertEqual((record, self.percent), ("3", "25"))

    def test_a_percentage_narrows_the_pool_to_its_share_of_the_machines_it_has(self):
        self.assertEqual(self._join(own="", own_percent="25", recorded="", current="8", machines="12")[1], "3")
        self.assertEqual(self._join(own="", own_percent="25", recorded="", current="2", machines="12")[1], "2")

    def test_a_share_of_a_pool_with_few_machines_is_one(self):
        """Never zero, and a count that could not be read is no machines."""
        self.assertEqual(self._join(own="", own_percent="25", recorded="", current="8", machines="2")[1], "1")
        self.assertEqual(self._join(own="", own_percent="25", recorded="", current="8", machines="")[1], "1")

    def test_the_stricter_of_a_hosts_number_and_percentage_narrows_the_pool(self):
        current = self._join(own="2", own_percent="50", recorded="", current="8", machines="12")[1]
        self.assertEqual(current, "2")
        current = self._join(own="5", own_percent="25", recorded="", current="8", machines="12")[1]
        self.assertEqual(current, "3")

    def test_the_job_keeps_to_the_stricter_limit_when_the_pool_exists(self):
        script = _script()
        exists = script.index("*AlreadyExists*)")
        self.assertIn("keep_to_stricter_limit", script[exists:exists + 200])


class TestThePoolIsCreatedUnderTheInheritedLimit(unittest.TestCase):

    def test_the_pool_records_what_it_inherited(self):
        self.assertIn(f'{NAMES.inherited_limit_annotation}: "$INHERITED"', _script())
        self.assertIn(f'{NAMES.inherited_percent_annotation}: "$INHERITED_PERCENT"', _script())

    def test_a_percentage_is_never_resolved_against_the_pool_the_host_leaves(self):
        """A percentage on a pool is a share of that pool's machines. The
        pool the host leaves shrinks as its hosts move out, so the Job reads
        no machine count from it."""
        function = re.search(r"^inherited_limit\(\) \{\n.*?^\}\n", _script(), re.DOTALL | re.MULTILINE)
        self.assertNotIn("machineCount", function.group(0))

    def test_a_pool_created_under_a_percentage_takes_one_worker_at_a_time(self):
        """It has no machines yet, and a share of none is one."""
        script = _script(max_unavailable=8)
        self.assertRegex(script, r'if \[ -n "\$INHERITED_PERCENT" \]; then\n(\s*echo .*\n)?\s*MAX_UNAVAILABLE=1\n')

    def test_the_bring_up_value_is_narrowed_to_it(self):
        script = _script(max_unavailable=8)
        self.assertIn("MAX_UNAVAILABLE=8", script)
        self.assertIn('[ "$INHERITED" -lt "$MAX_UNAVAILABLE" ]', script)
        self.assertIn("maxUnavailable: $MAX_UNAVAILABLE", script)


class TestEveryLaterValueStaysUnderIt(unittest.TestCase):
    """set_storage_mcp_max_unavailable is the one writer after the pool exists."""

    def _set(self, wanted, annotations, machines=None, stated=None):
        api = MagicMock()
        api.get_cluster_custom_object.return_value = {
            "metadata": {"annotations": annotations},
            "spec": {} if stated is None else {"maxUnavailable": stated},
            "status": {} if machines is None else {"machineCount": machines}}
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

    def test_a_percentage_is_a_share_of_the_storage_pools_own_machines(self):
        """25% on a pool is a quarter of that pool, rounded down as OpenShift
        rounds it. The storage pool has its machines by activation."""
        self.assertEqual(self._set(10, {NAMES.inherited_percent_annotation: "25"}, machines=12), 3)
        self.assertEqual(self._set(10, {NAMES.inherited_percent_annotation: "25"}, machines=9), 2)

    def test_a_share_below_one_worker_is_one(self):
        self.assertEqual(self._set(10, {NAMES.inherited_percent_annotation: "25"}, machines=3), 1)
        self.assertEqual(self._set(10, {NAMES.inherited_percent_annotation: "0"}, machines=12), 1)

    def test_a_share_of_machines_that_cannot_be_counted_is_one(self):
        """No count is no ground to widen on."""
        self.assertEqual(self._set(10, {NAMES.inherited_percent_annotation: "25"}), 1)
        self.assertEqual(self._set(10, {NAMES.inherited_percent_annotation: "25"}, machines="many"), 1)

    def test_a_wide_percentage_does_not_widen_the_value(self):
        self.assertEqual(self._set(3, {NAMES.inherited_percent_annotation: "50"}, machines=12), 3)

    def test_the_stricter_of_the_number_and_the_percentage_wins(self):
        both = {NAMES.inherited_limit_annotation: "2", NAMES.inherited_percent_annotation: "50"}
        self.assertEqual(self._set(10, both, machines=12), 2)
        both = {NAMES.inherited_limit_annotation: "5", NAMES.inherited_percent_annotation: "25"}
        self.assertEqual(self._set(10, both, machines=12), 3)

    def test_a_percentage_record_that_is_not_a_number_hands_nothing_on(self):
        self.assertEqual(self._set(10, {NAMES.inherited_percent_annotation: "many"}, machines=12), 10)
        self.assertEqual(self._set(10, {NAMES.inherited_percent_annotation: ""}, machines=12), 10)

    def test_a_pool_that_inherited_nothing_takes_the_value(self):
        """The Job records an empty limit on a pool whose hosts were under
        none, so the record is there and says so."""
        self.assertEqual(self._set(10, {NAMES.inherited_limit_annotation: ""}), 10)
        self.assertEqual(self._set(10, {NAMES.inherited_percent_annotation: ""}), 10)

    def test_a_pool_with_no_record_is_not_widened(self):
        """A pool an earlier version created carries no record of the limit
        its hosts were under, which is not a record of none. Activating the
        cluster again took such a pool from one worker at a time to a rack."""
        self.assertEqual(self._set(10, {}, stated=1), 1)
        self.assertEqual(self._set(10, None, stated=2), 2)
        self.assertEqual(self._set(10, {"another/annotation": "x"}, stated=2), 2)

    def test_a_pool_with_no_record_is_still_narrowed(self):
        self.assertEqual(self._set(1, {}, stated=3), 1)

    def test_a_pool_with_no_record_and_no_number_takes_one_worker_at_a_time(self):
        """A pool that states nothing takes one at a time on OpenShift, and a
        percentage of an earlier pool is nothing this code wrote."""
        self.assertEqual(self._set(10, {}), 1)
        self.assertEqual(self._set(10, {}, stated="50%"), 1)
        self.assertEqual(self._set(10, {}, stated=0), 1)
        self.assertEqual(self._set(10, {}, stated=True), 1)


if __name__ == "__main__":
    unittest.main()
