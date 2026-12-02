"""A JM raid rebuild empties the JM. It may only do that when every journal
on the JM has another copy, by the rule a restart applies before it wipes a
corrupt JM (storage_node_ops.jm_wipe_safety).

Review, 2026-11-30: the rebuild had no such rule. On a single-node cluster,
or with HA JM off, it formatted the only copy of the journal.
"""

import unittest
from unittest.mock import patch

from simplyblock_core import storage_node_ops
from simplyblock_core.controllers import device_controller
from simplyblock_core.models.storage_node import StorageNode


def _node(ha=True, count=3):
    node = StorageNode()
    node.uuid = "node-1"
    node.cluster_id = "cluster-1"
    node.enable_ha_jm = ha
    node.ha_jm_count = count
    return node


class TestJmRaidReshapeUnsafe(unittest.TestCase):

    def test_a_jm_whose_journals_have_another_online_copy_may_be_rebuilt(self):
        with patch.object(storage_node_ops, "jm_wipe_safety", return_value=(True, "")):
            self.assertEqual(device_controller.jm_raid_reshape_unsafe(_node()), ("", False))

    def test_without_ha_jm_there_is_no_other_copy_and_waiting_does_not_bring_one(self):
        # The real rule: it answers before it reads anything for such a node.
        reason, permanent = device_controller.jm_raid_reshape_unsafe(_node(ha=False))
        self.assertIn("HA JM is not enabled", reason)
        self.assertTrue(permanent)

    def test_a_single_journal_copy_is_permanent_too(self):
        reason, permanent = device_controller.jm_raid_reshape_unsafe(_node(count=1))
        self.assertTrue(reason)
        self.assertTrue(permanent)

    def test_a_copy_that_is_offline_now_is_waited_for(self):
        why = "no remote JM of this node's journal is online (remote JMs: ['jm-b'])"
        with patch.object(storage_node_ops, "jm_wipe_safety", return_value=(False, why)):
            self.assertEqual(device_controller.jm_raid_reshape_unsafe(_node()), (why, False))


if __name__ == "__main__":
    unittest.main()
