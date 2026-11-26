"""
test_failure_domain.py – unit tests for the failure-domain feature.

Failure domains are an operator-defined, deploy-time-only grouping of storage
nodes (rack/cabinet/DC), identified by a 32-bit integer id (default -1 = unset;
a value >= 0 activates the feature for the node). When the cluster has
enable_failure_domain set, every node carries a failure_domain id and placement
spreads data/parity chunks, HA journal copies and secondary/tertiary nodes
across distinct domains, with a best-effort fallback to host-disjoint placement.

The data plane consumes the id at node level inside the distrib cluster map
(map_cluster[node]["failure_domain"]) via distr_send_cluster_map /
distr_add_nodes.

Tests cover:
  - model defaults (Cluster / StorageNode)
  - get_secondary_nodes domain-disjoint preference + fallback (incl. domain 0)
  - get_secondary_nodes_2 domain-disjoint preference (incl. secondary's
    domain) + fallback
  - get_sorted_ha_jms domain-disjoint preference + fallback + host invariant
  - get_distr_cluster_map emits the node-level int only when enabled

All external dependencies (FDB, RPC) are mocked.
"""

import random
import unittest
from unittest.mock import MagicMock, patch

from simplyblock_core.models.cluster import Cluster
from simplyblock_core.models.nvme_device import JMDevice, NVMeDevice
from simplyblock_core.models.storage_node import StorageNode

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _cluster(enable_failure_domain=False, distr_npcs=2, cluster_id="cluster-1"):
    c = Cluster()
    c.uuid = cluster_id
    c.ha_type = "ha"
    c.distr_ndcs = 1
    c.distr_npcs = distr_npcs
    c.enable_failure_domain = enable_failure_domain
    return c


def _node(uuid, mgmt_ip, failure_domain=-1, status=StorageNode.STATUS_ONLINE,
          cluster_id="cluster-1", is_secondary_node=False,
          lvstore_stack_secondary="", lvstore_stack_tertiary="",
          jm_device=None, jm_ids=None, ha_jm_count=3, physical_label=0):
    n = StorageNode()
    n.uuid = uuid
    n.status = status
    n.cluster_id = cluster_id
    n.mgmt_ip = mgmt_ip
    n.failure_domain = failure_domain
    n.is_secondary_node = is_secondary_node
    n.lvstore_stack_secondary = lvstore_stack_secondary
    n.lvstore_stack_tertiary = lvstore_stack_tertiary
    n.jm_device = jm_device
    n.jm_ids = jm_ids or []
    n.ha_jm_count = ha_jm_count
    n.physical_label = physical_label
    return n


def _jm(uuid):
    j = JMDevice()
    j.uuid = uuid
    j.status = JMDevice.STATUS_ONLINE
    j.jm_bdev = f"jm_{uuid}"
    return j


def _dev(status=NVMeDevice.STATUS_ONLINE):
    d = NVMeDevice()
    d.status = status
    return d


# ===========================================================================
# 1. Model defaults
# ===========================================================================

class TestModelDefaults(unittest.TestCase):

    def test_cluster_default_disabled(self):
        assert Cluster().enable_failure_domain is False

    def test_storage_node_default_unset(self):
        assert StorageNode().failure_domain == -1

    def test_values_round_trip(self):
        c = _cluster(enable_failure_domain=True)
        assert c.to_dict()["enable_failure_domain"] is True
        n = _node("n1", "10.0.0.1", failure_domain=0)
        assert n.to_dict()["failure_domain"] == 0


# ===========================================================================
# 2. get_secondary_nodes
# ===========================================================================

class TestGetSecondaryNodes(unittest.TestCase):

    def _mock_db(self, cluster, nodes):
        mock_db = MagicMock()
        mock_db.get_cluster_by_id.return_value = cluster
        mock_db.get_storage_nodes_by_cluster_id.return_value = nodes
        return mock_db

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_disabled_ignores_failure_domain(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        primary = _node("primary", "10.0.0.1", failure_domain=0)
        # Same domain as primary; with the feature OFF this is still eligible.
        sec = _node("sec-1", "10.0.0.2", failure_domain=0, is_secondary_node=True)
        MockDBCtrl.return_value = self._mock_db(_cluster(False), [primary, sec])

        result = ops.get_secondary_nodes(primary)
        assert "sec-1" in result

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_enabled_prefers_other_domain(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        # Domain 0 must behave like any other id (regression guard against
        # truthiness checks that would treat 0 as "unset").
        primary = _node("primary", "10.0.0.1", failure_domain=0)
        same = _node("same", "10.0.0.2", failure_domain=0, is_secondary_node=True)
        other = _node("other", "10.0.0.3", failure_domain=1, is_secondary_node=True)
        MockDBCtrl.return_value = self._mock_db(_cluster(True), [primary, same, other])

        result = ops.get_secondary_nodes(primary)
        assert "other" in result
        assert "same" not in result

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_enabled_falls_back_when_no_other_domain(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        # Three nodes (avoids the 2-node early-return shortcut), all in the
        # same domain as the primary, so no domain-disjoint candidate exists.
        primary = _node("primary", "10.0.0.1", failure_domain=0)
        cand1 = _node("cand1", "10.0.0.2", failure_domain=0)
        cand2 = _node("cand2", "10.0.0.3", failure_domain=0)
        MockDBCtrl.return_value = self._mock_db(_cluster(True), [primary, cand1, cand2])

        with self.assertLogs("root.simplyblock_core.storage_node_ops", level="WARNING") as cm:
            result = ops.get_secondary_nodes(primary)
        assert result  # fallback offers a same-domain (host-disjoint) candidate
        assert any("falling back" in m for m in cm.output)


# ===========================================================================
# 2b. splice_stranded_secondary
#
# get_secondary_nodes()'s greedy walk can close a pairing cycle over a strict
# subset of online nodes and strand the rest with zero candidates, even though
# a perfect pairing exists (observed 2026-08-03: 12 nodes / 3 domains formed
# an 11-node cycle, aborting activation for the 12th). splice_stranded_secondary
# repairs this by inserting the stranded node into an already-formed edge.
# ===========================================================================

class TestSpliceStrandedSecondary(unittest.TestCase):

    def _mock_db(self, cluster, nodes):
        mock_db = MagicMock()
        by_id = {n.get_id(): n for n in nodes}
        mock_db.get_cluster_by_id.return_value = cluster
        mock_db.get_storage_nodes_by_cluster_id.return_value = nodes
        mock_db.get_storage_node_by_id.side_effect = lambda nid: by_id.get(nid)
        return mock_db

    @staticmethod
    def _stub_writes(*nodes):
        for n in nodes:
            n.write_to_db = MagicMock()

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_splices_into_existing_edge(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        # p -> x is an existing pairing from earlier in the activation pass.
        p = _node("p", "10.0.0.1", failure_domain=0)
        x = _node("x", "10.0.0.2", failure_domain=1)
        p.secondary_node_id = x.get_id()
        s = _node("s", "10.0.0.3", failure_domain=2)
        MockDBCtrl.return_value = self._mock_db(_cluster(True), [p, x, s])
        self._stub_writes(p, x, s)

        assert ops.splice_stranded_secondary(s) is True
        # p -> s -> x: p now points at s, s sits between p and x.
        assert p.secondary_node_id == "s"
        assert s.lvstore_stack_secondary == "p"
        assert s.secondary_node_id == "x"
        assert x.lvstore_stack_secondary == "s"

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_prefers_edge_domain_disjoint_on_both_ends(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        s = _node("s", "10.0.0.9", failure_domain=0)

        # Same-domain edge (worse fit: 0/2 mismatch against s's domain).
        bad_p = _node("bad_p", "10.0.0.1", failure_domain=0)
        bad_x = _node("bad_x", "10.0.0.2", failure_domain=0)
        bad_p.secondary_node_id = bad_x.get_id()

        # Domain-disjoint-on-both-ends edge (best fit: 2/2 mismatch).
        good_p = _node("good_p", "10.0.0.3", failure_domain=1)
        good_x = _node("good_x", "10.0.0.4", failure_domain=2)
        good_p.secondary_node_id = good_x.get_id()

        nodes = [s, bad_p, bad_x, good_p, good_x]
        MockDBCtrl.return_value = self._mock_db(_cluster(True), nodes)
        self._stub_writes(*nodes)

        assert ops.splice_stranded_secondary(s) is True
        assert good_p.secondary_node_id == "s"
        assert s.secondary_node_id == "good_x"
        assert bad_p.secondary_node_id == "bad_x"  # untouched

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_returns_false_when_no_edge_exists_yet(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        s = _node("s", "10.0.0.9", failure_domain=0)
        other = _node("other", "10.0.0.1", failure_domain=1)  # no pairing yet
        MockDBCtrl.return_value = self._mock_db(_cluster(True), [s, other])
        self._stub_writes(s, other)

        assert ops.splice_stranded_secondary(s) is False

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_skips_edge_not_host_disjoint_from_stranded(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        # x shares mgmt_ip with the stranded node -- splicing there would
        # violate host-disjointness, so this edge must be skipped entirely.
        s = _node("s", "10.0.0.5", failure_domain=0)
        p = _node("p", "10.0.0.1", failure_domain=1)
        x = _node("x", "10.0.0.5", failure_domain=2)
        p.secondary_node_id = x.get_id()
        MockDBCtrl.return_value = self._mock_db(_cluster(True), [s, p, x])
        self._stub_writes(s, p, x)

        assert ops.splice_stranded_secondary(s) is False


# ===========================================================================
# 3. get_secondary_nodes_2 (tertiary)
# ===========================================================================

class TestGetSecondaryNodes2(unittest.TestCase):

    def _mock_db(self, cluster, nodes):
        mock_db = MagicMock()
        mock_db.get_cluster_by_id.return_value = cluster
        mock_db.get_storage_nodes_by_cluster_id.return_value = nodes
        return mock_db

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_excludes_primary_and_secondary_domains(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        primary = _node("primary", "10.0.0.1", failure_domain=0)
        # secondary is domain 1; caller passes it via exclude_failure_domains
        in_sec_domain = _node("c1", "10.0.0.3", failure_domain=1)
        in_prim_domain = _node("c2", "10.0.0.4", failure_domain=0)
        fresh = _node("c3", "10.0.0.5", failure_domain=2)
        MockDBCtrl.return_value = self._mock_db(
            _cluster(True), [primary, in_sec_domain, in_prim_domain, fresh])

        result = ops.get_secondary_nodes_2(
            primary, exclude_mgmt_ips=["10.0.0.2"], exclude_failure_domains=[1])
        assert "c3" in result
        assert "c1" not in result  # secondary's domain
        assert "c2" not in result  # primary's domain

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_falls_back_when_only_shared_domains(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        # Three nodes (avoids the 2-node early-return shortcut). Every candidate
        # is in either the primary's (0) or the secondary's (1) domain, so the
        # domain-disjoint pass finds nothing and falls back.
        primary = _node("primary", "10.0.0.1", failure_domain=0)
        n_b = _node("n_b", "10.0.0.4", failure_domain=1)
        n_a = _node("n_a", "10.0.0.5", failure_domain=0)
        MockDBCtrl.return_value = self._mock_db(_cluster(True), [primary, n_b, n_a])

        with self.assertLogs("root.simplyblock_core.storage_node_ops", level="WARNING") as cm:
            result = ops.get_secondary_nodes_2(
                primary, exclude_mgmt_ips=["10.0.0.2"], exclude_failure_domains=[1])
        assert result
        assert any("falling back" in m for m in cm.output)


# ===========================================================================
# 3b. splice_stranded_tertiary
#
# get_secondary_nodes_2() has the identical greedy-walk dead-end risk as
# get_secondary_nodes() (see TestSpliceStrandedSecondary above), reachable on
# any cluster with max_fault_tolerance >= 2 (e.g. a 2+2 layout). The extra
# wrinkle: a tertiary must be host-disjoint from both a primary and that
# primary's OWN secondary, so a valid splice must be re-checked against each
# side's current secondary_node_id, not just against each other.
# ===========================================================================

class TestSpliceStrandedTertiary(unittest.TestCase):

    def _mock_db(self, cluster, nodes):
        mock_db = MagicMock()
        by_id = {n.get_id(): n for n in nodes}
        mock_db.get_cluster_by_id.return_value = cluster
        mock_db.get_storage_nodes_by_cluster_id.return_value = nodes
        mock_db.get_storage_node_by_id.side_effect = lambda nid: by_id.get(nid)
        return mock_db

    @staticmethod
    def _stub_writes(*nodes):
        for n in nodes:
            n.write_to_db = MagicMock()

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_splices_into_existing_tertiary_edge(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        # p -> x is an existing tertiary edge. s is stranded, with its own
        # secondary (s_sec) on a distinct host from everyone else involved.
        p_sec = _node("p_sec", "10.0.0.10", failure_domain=1)
        p = _node("p", "10.0.0.1", failure_domain=0)
        p.secondary_node_id = "p_sec"
        x = _node("x", "10.0.0.2", failure_domain=1)
        p.tertiary_node_id = "x"

        s_sec = _node("s_sec", "10.0.0.20", failure_domain=1)
        s = _node("s", "10.0.0.3", failure_domain=2)
        s.secondary_node_id = "s_sec"

        nodes = [p, p_sec, x, s, s_sec]
        MockDBCtrl.return_value = self._mock_db(_cluster(True), nodes)
        self._stub_writes(*nodes)

        assert ops.splice_stranded_tertiary(s) is True
        # p -> s -> x: p now points at s, s sits between p and x.
        assert p.tertiary_node_id == "s"
        assert s.lvstore_stack_tertiary == "p"
        assert s.tertiary_node_id == "x"
        assert x.lvstore_stack_tertiary == "s"

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_returns_false_when_no_edge_exists_yet(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        s = _node("s", "10.0.0.3", failure_domain=0)
        other = _node("other", "10.0.0.1", failure_domain=1)  # no tertiary edge yet
        MockDBCtrl.return_value = self._mock_db(_cluster(True), [s, other])
        self._stub_writes(s, other)

        assert ops.splice_stranded_tertiary(s) is False

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_rejects_edge_when_stranded_shares_host_with_primarys_secondary(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        # s sits on the same host as p's secondary (p_sec) -- s can never
        # become p's tertiary, so the only existing edge must be rejected.
        p_sec = _node("p_sec", "10.0.0.9", failure_domain=1)
        p = _node("p", "10.0.0.1", failure_domain=0)
        p.secondary_node_id = "p_sec"
        x = _node("x", "10.0.0.2", failure_domain=1)
        p.tertiary_node_id = "x"

        s = _node("s", "10.0.0.9", failure_domain=2)  # same mgmt_ip as p_sec
        s_sec = _node("s_sec", "10.0.0.20", failure_domain=1)
        s.secondary_node_id = "s_sec"

        nodes = [p, p_sec, x, s, s_sec]
        MockDBCtrl.return_value = self._mock_db(_cluster(True), nodes)
        self._stub_writes(*nodes)

        assert ops.splice_stranded_tertiary(s) is False

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_rejects_edge_when_x_shares_host_with_stranded_secondary(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        # x sits on the same host as s's secondary (s_sec) -- x can never
        # become s's tertiary, so the only existing edge must be rejected.
        p_sec = _node("p_sec", "10.0.0.9", failure_domain=1)
        p = _node("p", "10.0.0.1", failure_domain=0)
        p.secondary_node_id = "p_sec"
        x = _node("x", "10.0.0.30", failure_domain=1)
        p.tertiary_node_id = "x"

        s_sec = _node("s_sec", "10.0.0.30", failure_domain=1)  # same mgmt_ip as x
        s = _node("s", "10.0.0.3", failure_domain=2)
        s.secondary_node_id = "s_sec"

        nodes = [p, p_sec, x, s, s_sec]
        MockDBCtrl.return_value = self._mock_db(_cluster(True), nodes)
        self._stub_writes(*nodes)

        assert ops.splice_stranded_tertiary(s) is False

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_prefers_edge_domain_disjoint_on_both_ends(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        s_sec = _node("s_sec", "10.0.0.90", failure_domain=9)
        s = _node("s", "10.0.0.9", failure_domain=0)
        s.secondary_node_id = "s_sec"

        # Same-domain edge (worse fit: 0/2 mismatch against s's domain).
        bad_p_sec = _node("bad_p_sec", "10.0.0.11", failure_domain=9)
        bad_p = _node("bad_p", "10.0.0.1", failure_domain=0)
        bad_p.secondary_node_id = "bad_p_sec"
        bad_x = _node("bad_x", "10.0.0.2", failure_domain=0)
        bad_p.tertiary_node_id = "bad_x"

        # Domain-disjoint-on-both-ends edge (best fit: 2/2 mismatch).
        good_p_sec = _node("good_p_sec", "10.0.0.13", failure_domain=9)
        good_p = _node("good_p", "10.0.0.3", failure_domain=1)
        good_p.secondary_node_id = "good_p_sec"
        good_x = _node("good_x", "10.0.0.4", failure_domain=2)
        good_p.tertiary_node_id = "good_x"

        nodes = [s, s_sec, bad_p, bad_p_sec, bad_x, good_p, good_p_sec, good_x]
        MockDBCtrl.return_value = self._mock_db(_cluster(True), nodes)
        self._stub_writes(*nodes)

        assert ops.splice_stranded_tertiary(s) is True
        assert good_p.tertiary_node_id == "s"
        assert s.tertiary_node_id == "good_x"
        assert bad_p.tertiary_node_id == "bad_x"  # untouched


# ===========================================================================
# 4. get_sorted_ha_jms
# ===========================================================================

class TestGetSortedHaJms(unittest.TestCase):

    def _mock_db(self, cluster, nodes):
        mock_db = MagicMock()
        mock_db.get_cluster_by_id.return_value = cluster
        mock_db.get_storage_nodes_by_cluster_id.return_value = nodes
        return mock_db

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_prefers_distinct_domains(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        current = _node("current", "10.0.0.1", failure_domain=0, ha_jm_count=3)
        b = _node("b", "10.0.0.2", failure_domain=1, jm_device=_jm("jb"))
        c = _node("c", "10.0.0.3", failure_domain=2, jm_device=_jm("jc"))
        d = _node("d", "10.0.0.4", failure_domain=1, jm_device=_jm("jd"))
        MockDBCtrl.return_value = self._mock_db(_cluster(True), [current, b, c, d])

        result = ops.get_sorted_ha_jms(current)
        # target = ha_jm_count - 1 = 2; should pick one per distinct domain.
        assert result == ["jb", "jc"]

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_falls_back_to_host_disjoint(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        current = _node("current", "10.0.0.1", failure_domain=0, ha_jm_count=3)
        # current's own domain (0) is skipped on the first pass; only one other
        # domain (1) exists, so the second copy needs the fallback.
        b = _node("b", "10.0.0.2", failure_domain=0, jm_device=_jm("jb"))
        c = _node("c", "10.0.0.3", failure_domain=1, jm_device=_jm("jc"))
        MockDBCtrl.return_value = self._mock_db(_cluster(True), [current, b, c])

        with self.assertLogs("root.simplyblock_core.storage_node_ops", level="WARNING") as cm:
            result = ops.get_sorted_ha_jms(current)
        assert set(result) == {"jb", "jc"}
        assert len(result) == 2
        assert any("failure" in m for m in cm.output)

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_never_two_copies_on_same_host(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        current = _node("current", "10.0.0.1", failure_domain=0, ha_jm_count=3)
        # Two JMs on the SAME host (mgmt_ip) but different domains — host
        # disjointness is a hard invariant, so only one may be selected.
        b = _node("b", "10.0.0.2", failure_domain=1, jm_device=_jm("jb"))
        c = _node("c", "10.0.0.2", failure_domain=2, jm_device=_jm("jc"))
        MockDBCtrl.return_value = self._mock_db(_cluster(True), [current, b, c])

        result = ops.get_sorted_ha_jms(current)
        assert len(result) == 1


# ---------------------------------------------------------------------------
# the pick of journal copies (_pick_ha_jms)
# ---------------------------------------------------------------------------

def _jm_cand(ip, fd=-1, label=0):
    import simplyblock_core.storage_node_ops as ops
    return ops._JMCandidate(ip, fd, label, "")


def _pick_jms(candidates, total, target, taken, fd_enabled=False, local_fd=-1):
    import simplyblock_core.storage_node_ops as ops
    jm_count = dict.fromkeys(candidates, 0)
    return ops._pick_ha_jms(candidates, jm_count, total, target, taken, fd_enabled, local_fd, "n")


def test_pick_never_puts_two_copies_on_one_host():
    candidates = {"j1": _jm_cand("h1"), "j2": _jm_cand("h1"), "j3": _jm_cand("h2")}
    assert _pick_jms(candidates, 3, 3, []) == ["j1", "j3"]


def test_pick_skips_hosts_already_holding_copy():
    candidates = {"j1": _jm_cand("h1"), "j2": _jm_cand("h2")}
    assert _pick_jms(candidates, 3, 2, [("h1", -1, 0)]) == ["j2"]


def test_pick_balances_domains_with_the_local_jm():
    # An ha_jm_count=4 journal: the local JM is in domain 0, so the three
    # copies picked here must end 2-2 across the two domains.
    candidates = {"a0": _jm_cand("h1", fd=0), "a1": _jm_cand("h2", fd=0),
                  "b0": _jm_cand("h3", fd=1), "b1": _jm_cand("h4", fd=1), "b2": _jm_cand("h5", fd=1)}
    picked = _pick_jms(candidates, 4, 3, [("h0", 0, 0)], fd_enabled=True, local_fd=0)
    fds = [candidates[j].fd for j in picked] + [0]
    assert len(picked) == 3
    assert fds.count(0) == 2 and fds.count(1) == 2


# ---------------------------------------------------------------------------
# the replacement of a removed journal copy on a node with a site
# (_pick_site_replacement_jm)
# ---------------------------------------------------------------------------

def _site_jm_node(node_id, site, host, fd=-1, jm=True, jm_ids=(), ha_jm_count=6,
                  status=StorageNode.STATUS_ONLINE):
    node = StorageNode()
    node.uuid = node_id
    node.cluster_id = "c1"
    node.status = status
    node.site = site
    node.mgmt_ip = host
    node.failure_domain = fd
    node.ha_jm_count = ha_jm_count
    node.jm_ids = list(jm_ids)
    if jm:
        dev = JMDevice()
        dev.uuid = f"jm-{node_id}"
        dev.node_id = node_id
        dev.jm_bdev = f"jm_{node_id}"
        dev.status = JMDevice.STATUS_ONLINE
        node.jm_device = dev
    return node


def _replacement_setup(extra_b=()):
    """Owner a1 journals on a2, a3 (site a) and b1, b2, b3 (site b); b1 goes away."""
    owner = _site_jm_node("a1", "a", "ha1", jm_ids=["jm-a2", "jm-a3", "jm-b1", "jm-b2", "jm-b3"])
    nodes = [owner, _site_jm_node("a2", "a", "ha2"), _site_jm_node("a3", "a", "ha3"),
             _site_jm_node("a4", "a", "ha4"), _site_jm_node("b1", "b", "hb1"),
             _site_jm_node("b2", "b", "hb2"), _site_jm_node("b3", "b", "hb3"), *extra_b]
    return owner, nodes


def test_replacement_comes_from_removed_jms_site_only():
    import simplyblock_core.storage_node_ops as ops
    owner, nodes = _replacement_setup()
    # a4 is free on the other site; site b has no free JM -> nothing, never a4.
    assert ops._pick_site_replacement_jm(owner, "jm-b1", "b", nodes, False) is None
    owner, nodes = _replacement_setup(extra_b=[_site_jm_node("b4", "b", "hb4")])
    assert ops._pick_site_replacement_jm(owner, "jm-b1", "b", nodes, False) == "jm-b4"


def test_replacement_avoids_surviving_members_host():
    import simplyblock_core.storage_node_ops as ops
    # b4 shares b2's host; b5 is on a host of its own.
    owner, nodes = _replacement_setup(extra_b=[_site_jm_node("b4", "b", "hb2"),
                                               _site_jm_node("b5", "b", "hb5")])
    assert ops._pick_site_replacement_jm(owner, "jm-b1", "b", nodes, False) == "jm-b5"


def test_replacement_restores_sites_domain_balance():
    import simplyblock_core.storage_node_ops as ops
    # Site b holds b2 (fd 0), b3, b4 (fd 1) after losing b1 (fd 0).
    owner = _site_jm_node("a1", "a", "ha1", ha_jm_count=8,
                          jm_ids=["jm-a2", "jm-a3", "jm-a4", "jm-b1", "jm-b2", "jm-b3", "jm-b4"])
    nodes = [owner, _site_jm_node("a2", "a", "ha2"), _site_jm_node("a3", "a", "ha3"),
             _site_jm_node("a4", "a", "ha4"),
             _site_jm_node("b1", "b", "hb1", fd=0), _site_jm_node("b2", "b", "hb2", fd=0),
             _site_jm_node("b3", "b", "hb3", fd=1), _site_jm_node("b4", "b", "hb4", fd=1),
             _site_jm_node("b5", "b", "hb5", fd=1), _site_jm_node("b6", "b", "hb6", fd=0)]
    assert ops._pick_site_replacement_jm(owner, "jm-b1", "b", nodes, True) == "jm-b6"


def test_replacement_avoids_owners_host():
    import simplyblock_core.storage_node_ops as ops
    owner, nodes = _replacement_setup()
    nodes.append(_site_jm_node("a5", "a", "ha1"))   # shares the owner's host
    nodes.append(_site_jm_node("a6", "a", "ha6"))
    nodes.remove(next(n for n in nodes if n.get_id() == "a4"))
    # a2 goes away: a5 comes first but sits on the owner's host; a6 qualifies.
    assert ops._pick_site_replacement_jm(owner, "jm-a2", "a", nodes, False) == "jm-a6"


def test_replacement_skips_jm_of_offline_node():
    import simplyblock_core.storage_node_ops as ops
    # a forced shutdown leaves b4 offline with its JM status still ONLINE
    owner, nodes = _replacement_setup(extra_b=[
        _site_jm_node("b4", "b", "hb4", status=StorageNode.STATUS_OFFLINE),
        _site_jm_node("b5", "b", "hb5")])
    assert ops._pick_site_replacement_jm(owner, "jm-b1", "b", nodes, False) == "jm-b5"


# ===========================================================================
# 5. get_distr_cluster_map
# ===========================================================================

class TestDistrClusterMap(unittest.TestCase):

    def _target_node(self, failure_domain=0):
        node = _node("tnode", "10.0.0.1", failure_domain=failure_domain)
        dev = NVMeDevice()
        dev.uuid = "dev-1"
        dev.status = NVMeDevice.STATUS_ONLINE
        dev.cluster_device_order = 0
        dev.alceml_bdev = "alceml_0"
        dev.size = 1073741824  # 1 GiB
        dev.physical_label = 1
        node.nvme_devices = [dev]
        node.remote_devices = []
        return node

    @patch("simplyblock_core.distr_controller.DBController")
    def test_emits_node_level_int_when_enabled(self, MockDBCtrl):
        import simplyblock_core.distr_controller as dc
        node = self._target_node(failure_domain=0)  # domain 0 must be emitted
        mock_db = MagicMock()
        mock_db.get_cluster_by_id.return_value = _cluster(True)
        MockDBCtrl.return_value = mock_db

        cl_map = dc.get_distr_cluster_map([node], node)
        node_entry = cl_map["map_cluster"]["tnode"]
        assert node_entry["failure_domain"] == 0
        # The tag is node-level, not inside the per-device entries.
        assert "failure_domain" not in node_entry["devices"][0]

    @patch("simplyblock_core.distr_controller.DBController")
    def test_omits_tag_when_disabled(self, MockDBCtrl):
        import simplyblock_core.distr_controller as dc
        node = self._target_node(failure_domain=0)
        mock_db = MagicMock()
        mock_db.get_cluster_by_id.return_value = _cluster(False)
        MockDBCtrl.return_value = mock_db

        cl_map = dc.get_distr_cluster_map([node], node)
        assert "failure_domain" not in cl_map["map_cluster"]["tnode"]

    @patch("simplyblock_core.distr_controller.DBController")
    def test_parse_node_line_ignores_failure_domain_suffix(self, MockDBCtrl):
        """Regression: the data plane appends a trailing 'failure_domain=N' to
        node lines in the distr cluster map. The node-status regex must capture
        ONLY the status token, not greedily swallow the suffix — otherwise the
        parsed status ('online  failure_domain=0') never equals the DB's
        'online' and Health flips False cluster-wide (incident 2026-06-25)."""
        import simplyblock_core.distr_controller as dc

        snode = _node("n1", "10.0.0.1", failure_domain=0)
        snode.status = StorageNode.STATUS_ONLINE
        nodes = {"n1": snode}
        # Non-empty so parse_distr_cluster_map does not fall back to a DB
        # rebuild (it does that only when nodes OR devices is empty).
        devices = {"ignored": MagicMock()}
        # New data-plane format carries the failure_domain suffix.
        map_string = "uuid_node=n1  status=online  failure_domain=0"
        results, passed = dc.parse_distr_cluster_map(map_string, nodes, devices)
        assert passed is True, results
        assert results[0]["Found Status"] == "online"

        # Legacy format (no suffix) must still parse.
        results, passed = dc.parse_distr_cluster_map(
            "uuid_node=n1  status=online", nodes, devices)
        assert passed is True, results

        # A genuine status mismatch must still be detected.
        snode.status = StorageNode.STATUS_OFFLINE
        _, passed = dc.parse_distr_cluster_map(map_string, nodes, devices)
        assert passed is False

    @patch("simplyblock_core.distr_controller.DBController")
    def test_parse_tolerates_not_serving_node_and_its_devices(self, MockDBCtrl):
        """Regression: a node that is not serving IO (unreachable/offline/...)
        legitimately appears offline in peers' cluster maps, and its devices
        appear `unavailable` there even while the CP DB still shows them
        `online` (until escalation reconciles). Neither is a real mismatch — if
        it were, one transiently-down node would flip Storage-node Health=False
        cluster-wide (incident 2026-06-30: a node's SPDK died and a device left
        `online` in the DB failed the distr-map check ~350x)."""
        import simplyblock_core.distr_controller as dc

        snode = _node("n1", "10.0.0.1")
        snode.status = StorageNode.STATUS_UNREACHABLE
        nodes = {"n1": snode}

        dev = _dev(status=NVMeDevice.STATUS_ONLINE)  # CP DB still says online
        dev.uuid = "dev-2"
        dev.node_id = "n1"
        devices = {"dev-2": dev}

        # Data-plane map: the dead node shows offline; its device unavailable.
        not_serving_map = (
            "uuid_node=n1  status=offline  failure_domain=-1\n"
            "storage_ID=2  status=unavailable  uuid_device=dev-2  "
            "storage_bdev_name=alceml_dev-2"
        )
        results, passed = dc.parse_distr_cluster_map(not_serving_map, nodes, devices)
        assert passed is True, results

        # Sanity: the SAME device mismatch when the owning node is online (in
        # both the DB and the map) is a genuine failure and must still be caught.
        snode.status = StorageNode.STATUS_ONLINE
        online_map = (
            "uuid_node=n1  status=online  failure_domain=-1\n"
            "storage_ID=2  status=unavailable  uuid_device=dev-2  "
            "storage_bdev_name=alceml_dev-2"
        )
        _, passed = dc.parse_distr_cluster_map(online_map, nodes, devices)
        assert passed is False, results


# ===========================================================================
# 5. FD-aware cluster suspend criteria (storage_node_monitor)
#
# Contract for clusters created with --enable-failure-domain:
#   (A) losing a whole failure domain (any nodes/devices) -> DEGRADED, never
#       SUSPENDED;
#   (B) a whole domain + one extra node on one other domain -> DEGRADED, but
#       only when FTT (distr_npcs) == 2 AND there are >= ndcs domains;
#   anything broader -> SUSPENDED.
# With --enable-failure-domain off, the flat per-node logic is unchanged.
# Failure-domain ids are 32-bit ints (-1 = unset, >= 0 a real domain; 0 valid).
# ===========================================================================
class TestFDAwareClusterStatus(unittest.TestCase):

    def setUp(self):
        with patch("simplyblock_core.db_controller.DBController"):
            from simplyblock_core.services import storage_node_monitor as snm
        self.snm = snm
        self._patches = [
            patch.object(snm, "is_new_migrated_node", return_value=False),
            # These 2-domain layouts test the FD suspend contract; they sit
            # below the n+k failure-domain floor, which adds DEGRADED on its
            # own (covered in test_cluster_floors).
            patch.object(snm.floors, "evaluate", return_value=[]),
        ]
        for p in self._patches:
            p.start()

    def tearDown(self):
        for p in self._patches:
            p.stop()

    def _fd_cluster(self, enable=True, npcs=2, ndcs=2):
        c = _cluster(enable_failure_domain=enable, distr_npcs=npcs)
        c.distr_ndcs = ndcs
        return c

    def _on(self, uuid, ip, fd):
        n = _node(uuid, ip, failure_domain=fd, status=StorageNode.STATUS_ONLINE)
        n.nvme_devices = [_dev(NVMeDevice.STATUS_ONLINE)]
        # online nodes hit rpc_client for the JM-replication probe; stub it to
        # report "no lvstore" so the probe is skipped (no jm_replication_tasks).
        n.rpc_client = MagicMock()
        n.rpc_client.return_value.get_lvstore.return_value = None
        return n

    def _off(self, uuid, ip, fd):
        # An abrupt host loss (host_reboot): node flips OFFLINE while its
        # devices are still flagged ONLINE in the DB.
        n = _node(uuid, ip, failure_domain=fd, status=StorageNode.STATUS_OFFLINE)
        n.nvme_devices = [_dev(NVMeDevice.STATUS_ONLINE)]
        return n

    def _status(self, cluster, nodes):
        mock_db = MagicMock()
        mock_db.get_cluster_by_id.return_value = cluster
        mock_db.get_primary_storage_nodes_by_cluster_id.return_value = nodes
        self.snm.db = mock_db
        return self.snm.get_next_cluster_status(cluster.get_id())

    def _two_domain_nodes(self, off_a=0, off_b=0):
        """3 nodes in domain 0, 3 in domain 1; first off_a / off_b offline."""
        nodes = []
        for i in range(3):
            mk = self._off if i < off_a else self._on
            nodes.append(mk(f"a{i}", f"10.0.0.{i}", 0))
        for i in range(3):
            mk = self._off if i < off_b else self._on
            nodes.append(mk(f"b{i}", f"10.0.1.{i}", 1))
        return nodes

    # --- (A) whole-domain loss is tolerated ---------------------------------
    def test_whole_domain_reboot_degraded_not_suspended(self):
        # The exact soak scenario: reboot all 3 nodes of domain 0.
        cluster = self._fd_cluster(npcs=2, ndcs=2)
        status = self._status(cluster, self._two_domain_nodes(off_a=3))
        assert status == Cluster.STATUS_DEGRADED

    def test_whole_domain_tolerated_even_with_npcs1(self):
        # Case (A) is unconditional — single-domain loss never suspends.
        cluster = self._fd_cluster(npcs=1, ndcs=2)
        status = self._status(cluster, self._two_domain_nodes(off_a=3))
        assert status == Cluster.STATUS_DEGRADED

    # --- (B) whole domain + one extra node ----------------------------------
    def test_whole_domain_plus_one_node_degraded(self):
        cluster = self._fd_cluster(npcs=2, ndcs=2)
        status = self._status(cluster, self._two_domain_nodes(off_a=3, off_b=1))
        assert status == Cluster.STATUS_DEGRADED

    def test_one_per_domain_degraded(self):
        cluster = self._fd_cluster(npcs=2, ndcs=2)
        status = self._status(cluster, self._two_domain_nodes(off_a=1, off_b=1))
        assert status == Cluster.STATUS_DEGRADED

    # --- beyond the contract -> SUSPENDED -----------------------------------
    def test_whole_domain_plus_two_nodes_suspended(self):
        cluster = self._fd_cluster(npcs=2, ndcs=2)
        status = self._status(cluster, self._two_domain_nodes(off_a=3, off_b=2))
        assert status == Cluster.STATUS_SUSPENDED

    def test_case_b_blocked_when_npcs_not_two(self):
        # FTT != 2: the "+1 node on another domain" allowance does not apply.
        cluster = self._fd_cluster(npcs=1, ndcs=2)
        status = self._status(cluster, self._two_domain_nodes(off_a=3, off_b=1))
        assert status == Cluster.STATUS_SUSPENDED

    # --- no damage / disabled / single-domain layouts -----------------------
    def test_all_online_active(self):
        cluster = self._fd_cluster(npcs=2, ndcs=2)
        status = self._status(cluster, self._two_domain_nodes())
        assert status == Cluster.STATUS_ACTIVE

    def test_disabled_falls_back_to_legacy_suspend(self):
        # enable_failure_domain off: 3 offline nodes (> npcs) -> legacy SUSPEND.
        cluster = self._fd_cluster(enable=False, npcs=2, ndcs=2)
        status = self._status(cluster, self._two_domain_nodes(off_a=3))
        assert status == Cluster.STATUS_SUSPENDED

    def test_single_domain_layout_falls_back_to_legacy(self):
        # FD enabled but every node tagged the same domain: not a usable FD
        # layout, so the helper defers and the legacy logic suspends.
        cluster = self._fd_cluster(npcs=2, ndcs=2)
        nodes = [self._off(f"a{i}", f"10.0.0.{i}", 0) for i in range(3)]
        nodes += [self._on(f"b{i}", f"10.0.1.{i}", 0) for i in range(3)]
        status = self._status(cluster, nodes)
        assert status == Cluster.STATUS_SUSPENDED


# ===========================================================================
# 6. HA-JM count requirement (req #4: FTT=1 + failure domains needs 4 JMs)
# ===========================================================================
class TestRequiredHaJmCount(unittest.TestCase):

    def setUp(self):
        import simplyblock_core.storage_node_ops as ops
        self.ops = ops

    def _cl(self, ftt, fd):
        c = Cluster()
        c.max_fault_tolerance = ftt
        c.enable_failure_domain = fd
        return c

    def test_ftt2_always_four(self):
        assert self.ops.get_required_ha_jm_count(self._cl(2, False)) == 4
        assert self.ops.get_required_ha_jm_count(self._cl(2, True)) == 4

    def test_ftt1_no_fd_three(self):
        assert self.ops.get_required_ha_jm_count(self._cl(1, False)) == 3

    def test_ftt1_with_fd_four(self):
        # The reverse-quorum fix: 3 journals across 2 domains can lose 2-of-3.
        assert self.ops.get_required_ha_jm_count(self._cl(1, True)) == 4


# ===========================================================================
# 7. HA-JM domain balance (req #2: <=2 JMs per domain for 2 domains; spread)
# ===========================================================================
class TestJmDomainBalance(unittest.TestCase):

    def _mock_db(self, cluster, nodes):
        mock_db = MagicMock()
        mock_db.get_cluster_by_id.return_value = cluster
        mock_db.get_storage_nodes_by_cluster_id.return_value = nodes
        return mock_db

    def _fd_of(self, nodes):
        return {n.jm_device.get_id(): n.failure_domain for n in nodes if n.jm_device}

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_two_domains_four_jms_split_2_2(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        # current is in fd0 (its local JM occupies fd0). 4-JM set => at most 2
        # per domain, so exactly one more in fd0 and two in fd1.
        current = _node("current", "10.0.0.1", failure_domain=0, ha_jm_count=4)
        nodes = [current,
                 _node("a", "10.0.0.2", failure_domain=0, jm_device=_jm("ja")),
                 _node("b", "10.0.0.3", failure_domain=0, jm_device=_jm("jb")),
                 _node("c", "10.0.0.4", failure_domain=1, jm_device=_jm("jc")),
                 _node("d", "10.0.0.5", failure_domain=1, jm_device=_jm("jd"))]
        MockDBCtrl.return_value = self._mock_db(_cluster(True), nodes)
        result = ops.get_sorted_ha_jms(current)
        fd_of = self._fd_of(nodes)
        # full journal set = local (fd0) + selected remotes
        fd_tally = {0: 1}  # local
        for jm in result:
            fd_tally[fd_of[jm]] = fd_tally.get(fd_of[jm], 0) + 1
        assert len(result) == 3
        assert max(fd_tally.values()) <= 2, fd_tally
        assert fd_tally == {0: 2, 1: 2}, fd_tally

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_local_domain_reservation_is_deterministic_not_tie_broken(self, MockDBCtrl):
        # 3 domains, ha_jm_count=4 (target=3). Local's own domain (0) has
        # only ONE other candidate; domains 1 and 2 each have TWO. Without a
        # deliberate reservation, the plain greedy "always take the emptiest
        # domain first" pass would prefer domains 1/2 on every early pick
        # (they start emptier than domain 0, which already holds the local
        # JM) and could fill its target from them alone, landing on domain
        # 0's sole candidate only by luck of the tie-break -- even though
        # per_fd_cap (2 here) allows a second copy in domain 0. The
        # reservation pass makes that pick unconditional instead of
        # incidental.
        import simplyblock_core.storage_node_ops as ops
        current = _node("current", "10.0.0.1", failure_domain=0, ha_jm_count=4)
        nodes = [current,
                 _node("x0", "10.0.0.2", failure_domain=0, jm_device=_jm("jx0")),
                 _node("a1", "10.0.0.3", failure_domain=1, jm_device=_jm("ja1")),
                 _node("b1", "10.0.0.4", failure_domain=1, jm_device=_jm("jb1")),
                 _node("a2", "10.0.0.5", failure_domain=2, jm_device=_jm("ja2")),
                 _node("b2", "10.0.0.6", failure_domain=2, jm_device=_jm("jb2"))]
        MockDBCtrl.return_value = self._mock_db(_cluster(True), nodes)
        result = ops.get_sorted_ha_jms(current)
        fd_of = self._fd_of(nodes)
        fd_tally = {0: 1}  # local
        for jm in result:
            fd_tally[fd_of[jm]] = fd_tally.get(fd_of[jm], 0) + 1
        assert "jx0" in result, result
        assert fd_tally == {0: 2, 1: 1, 2: 1}, fd_tally

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_local_domain_reservation_skipped_when_cap_is_one_per_domain(self, MockDBCtrl):
        # Same shape as test_four_domains_one_per_domain (4 domains, 4 total
        # JMs) but pinning specifically that the reservation pass itself
        # does not fire when per_fd_cap == 1 -- there is no room for a
        # second copy in the local domain, so even-spread must win outright
        # rather than the reservation forcing an over-cap placement.
        import simplyblock_core.storage_node_ops as ops
        current = _node("current", "10.0.0.1", failure_domain=0, ha_jm_count=4)
        nodes = [current,
                 _node("x0", "10.0.0.2", failure_domain=0, jm_device=_jm("jx0")),
                 _node("a", "10.0.0.3", failure_domain=1, jm_device=_jm("ja")),
                 _node("b", "10.0.0.4", failure_domain=2, jm_device=_jm("jb")),
                 _node("c", "10.0.0.5", failure_domain=3, jm_device=_jm("jc"))]
        MockDBCtrl.return_value = self._mock_db(_cluster(True), nodes)
        result = ops.get_sorted_ha_jms(current)
        fd_of = self._fd_of(nodes)
        fd_tally = {0: 1}  # local
        for jm in result:
            fd_tally[fd_of[jm]] = fd_tally.get(fd_of[jm], 0) + 1
        assert max(fd_tally.values()) == 1, fd_tally
        assert "jx0" not in result, result

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_four_domains_one_per_domain(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        current = _node("current", "10.0.0.1", failure_domain=0, ha_jm_count=4)
        nodes = [current,
                 _node("a", "10.0.0.2", failure_domain=1, jm_device=_jm("ja")),
                 _node("b", "10.0.0.3", failure_domain=2, jm_device=_jm("jb")),
                 _node("c", "10.0.0.4", failure_domain=3, jm_device=_jm("jc")),
                 _node("d", "10.0.0.5", failure_domain=1, jm_device=_jm("jd"))]
        MockDBCtrl.return_value = self._mock_db(_cluster(True), nodes)
        result = ops.get_sorted_ha_jms(current)
        fd_of = self._fd_of(nodes)
        chosen_fds = sorted(fd_of[jm] for jm in result)
        # spread across the three other domains, one each
        assert chosen_fds == [1, 2, 3], chosen_fds

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_no_domain_exceeds_quorum_cap(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        # 3 in fd0, 3 in fd1; the OLD code produced 3-1 splits. Verify the new
        # code never lets the lost-domain side exceed 2 (so >=2 JMs survive).
        current = _node("current", "10.0.0.1", failure_domain=1, ha_jm_count=4)
        nodes = [current,
                 _node("a", "10.0.0.2", failure_domain=0, jm_device=_jm("ja")),
                 _node("b", "10.0.0.3", failure_domain=0, jm_device=_jm("jb")),
                 _node("e", "10.0.0.6", failure_domain=0, jm_device=_jm("je")),
                 _node("c", "10.0.0.4", failure_domain=1, jm_device=_jm("jc")),
                 _node("d", "10.0.0.5", failure_domain=1, jm_device=_jm("jd"))]
        MockDBCtrl.return_value = self._mock_db(_cluster(True), nodes)
        result = ops.get_sorted_ha_jms(current)
        fd_of = self._fd_of(nodes)
        fd_tally = {1: 1}  # local in fd1
        for jm in result:
            fd_tally[fd_of[jm]] = fd_tally.get(fd_of[jm], 0) + 1
        assert max(fd_tally.values()) <= 2, fd_tally


# ===========================================================================
# 8. Secondary/tertiary physical-label anti-affinity (req #1)
# ===========================================================================
class TestPlacementPhysicalLabel(unittest.TestCase):

    def _mock_db(self, cluster, nodes):
        mock_db = MagicMock()
        mock_db.get_cluster_by_id.return_value = cluster
        mock_db.get_storage_nodes_by_cluster_id.return_value = nodes
        return mock_db

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_secondary_prefers_distinct_label(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        # FD disabled so only the physical label distinguishes candidates.
        primary = _node("primary", "10.0.0.1", physical_label=5)
        same = _node("same", "10.0.0.2", physical_label=5)        # same label
        other = _node("other", "10.0.0.3", physical_label=7)      # distinct
        MockDBCtrl.return_value = self._mock_db(_cluster(False), [primary, same, other])
        result = ops.get_secondary_nodes(primary)
        assert "other" in result
        assert "same" not in result

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_secondary_falls_back_when_only_same_label(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        primary = _node("primary", "10.0.0.1", physical_label=5)
        c1 = _node("c1", "10.0.0.2", physical_label=5)
        c2 = _node("c2", "10.0.0.3", physical_label=5)
        MockDBCtrl.return_value = self._mock_db(_cluster(False), [primary, c1, c2])
        result = ops.get_secondary_nodes(primary)
        assert result  # best-effort: returns same-label host-disjoint candidates

    @patch("simplyblock_core.storage_node_ops.DBController")
    def test_tertiary_excludes_secondary_label(self, MockDBCtrl):
        import simplyblock_core.storage_node_ops as ops
        primary = _node("primary", "10.0.0.1", physical_label=1)
        # secondary has label 2 (passed via exclude_physical_labels)
        in_sec_label = _node("c1", "10.0.0.3", physical_label=2)
        in_prim_label = _node("c2", "10.0.0.4", physical_label=1)
        fresh = _node("c3", "10.0.0.5", physical_label=3)
        MockDBCtrl.return_value = self._mock_db(
            _cluster(False), [primary, in_sec_label, in_prim_label, fresh])
        result = ops.get_secondary_nodes_2(
            primary, exclude_mgmt_ips=["10.0.0.2"], exclude_physical_labels=[2])
        assert "c3" in result
        assert "c1" not in result  # secondary's label
        assert "c2" not in result  # primary's label


# ===========================================================================
# 9. Domain-grouped ordering eliminates pairing order-sensitivity
#
# Two independent things had to be fixed for the pairing loop to stop being
# order-sensitive:
#
#   1. get_secondary_nodes/get_secondary_nodes_2/splice_stranded_secondary/
#      splice_stranded_tertiary each fetch their own candidate list fresh via
#      db_controller.get_storage_nodes_by_cluster_id() and scan/score it in
#      that order -- so their domain-disjointness used to depend on whatever
#      order the DB happened to return nodes in, regardless of caller. All
#      four now sort their fetched node list by failure_domain first.
#   2. Even with (1) fixed, _cluster_activate's own pairing loop still
#      determines which primary is processed first, and once a domain-size
#      imbalance forces splice-repair, the repair works off whatever partial
#      assignment already exists -- so the CALLER's processing order still
#      changes the outcome. _cluster_activate now also sorts its local
#      `snodes` by failure_domain before the loop.
#
# Verified here by running the full secondary+tertiary pairing sequence with
# the DB mock returning nodes in an arbitrary (shuffled) order -- proving (1)
# -- while the caller-side loop mirrors _cluster_activate's own domain sort
# -- proving (1)+(2) together give a fully order-independent result.
# ===========================================================================

class TestDomainGroupedCandidateScanOrderIndependence(unittest.TestCase):

    def _mock_db(self, cluster, nodes):
        mock_db = MagicMock()
        by_id = {n.get_id(): n for n in nodes}
        mock_db.get_cluster_by_id.return_value = cluster
        mock_db.get_storage_nodes_by_cluster_id.return_value = nodes
        mock_db.get_storage_node_by_id.side_effect = lambda nid: by_id.get(nid)
        return mock_db

    @staticmethod
    def _build_nodes(domain_sizes):
        nodes = []
        idx = 0
        for fd, size in enumerate(domain_sizes, start=1):
            for _ in range(size):
                idx += 1
                nodes.append(_node(f"n{idx}", f"10.0.0.{idx}", failure_domain=fd))
        return nodes

    def _run_pairing(self, db_order_nodes, cluster):
        """Mirrors _cluster_activate's secondary+tertiary pairing loop
        (cluster_ops.py), including its own failure_domain sort of the
        processing order. `db_order_nodes` is deliberately left in an
        arbitrary order to represent whatever get_storage_nodes_by_cluster_id
        naturally returns -- proving get_secondary_nodes/_2's own internal
        sort is what keeps candidate scanning domain-grouped regardless."""
        import simplyblock_core.storage_node_ops as ops
        by_id = {n.get_id(): n for n in db_order_nodes}
        for n in db_order_nodes:
            n.write_to_db = MagicMock()

        processing_order = sorted(db_order_nodes, key=lambda n: n.failure_domain)

        with patch("simplyblock_core.storage_node_ops.DBController",
                   return_value=self._mock_db(cluster, db_order_nodes)):
            for snode in processing_order:
                secs = ops.get_secondary_nodes(snode)
                if secs:
                    snode.secondary_node_id = secs[0]
                    by_id[secs[0]].lvstore_stack_secondary = snode.get_id()
                else:
                    assert ops.splice_stranded_secondary(snode), f"{snode.get_id()} stranded on secondary"

            used_tertiary = []
            for snode in processing_order:
                sec = by_id[snode.secondary_node_id]
                t2 = ops.get_secondary_nodes_2(
                    snode,
                    exclude_ids=[snode.secondary_node_id] + used_tertiary,
                    exclude_mgmt_ips=[sec.mgmt_ip],
                    exclude_failure_domains=[sec.failure_domain],
                    exclude_physical_labels=[sec.physical_label],
                )
                if t2:
                    snode.tertiary_node_id = t2[0]
                    by_id[t2[0]].lvstore_stack_tertiary = snode.get_id()
                    used_tertiary.append(t2[0])
                else:
                    assert ops.splice_stranded_tertiary(snode), f"{snode.get_id()} stranded on tertiary"
                    used_tertiary.append(snode.tertiary_node_id)

        conflicts = 0
        for n in db_order_nodes:
            sec = by_id[n.secondary_node_id]
            ter = by_id[n.tertiary_node_id]
            if len({n.failure_domain, sec.failure_domain, ter.failure_domain}) != 3:
                conflicts += 1
        return conflicts

    def test_equal_domains_conflict_free_across_many_arbitrary_db_orders(self):
        cluster = _cluster(True, distr_npcs=2)
        cluster.distr_ndcs = 2
        for seed in range(50):
            nodes = self._build_nodes([4, 4, 4])
            random.Random(seed).shuffle(nodes)  # arbitrary "DB return" order
            conflicts = self._run_pairing(nodes, cluster)
            assert conflicts == 0, f"seed={seed} produced {conflicts} conflicts"

    def test_unequal_domains_conflict_count_is_deterministic(self):
        # 4/5/4: a full zero-conflict assignment is mathematically impossible
        # (domains aren't equal size), but the combined sort (candidate scan
        # + processing order) makes the resulting conflict count the same
        # regardless of the arbitrary DB return order.
        cluster = _cluster(True, distr_npcs=2)
        cluster.distr_ndcs = 2
        counts = set()
        for seed in range(20):
            nodes = self._build_nodes([4, 5, 4])
            random.Random(seed).shuffle(nodes)
            counts.add(self._run_pairing(nodes, cluster))
        assert len(counts) == 1, f"expected one consistent conflict count, got {counts}"


if __name__ == "__main__":
    unittest.main()
