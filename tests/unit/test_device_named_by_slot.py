"""A device recorded by its /dev/disk/by-path link is created with a warning.

A by-path link names the slot and not the disk: a disk replaced in that slot is
opened as the one recorded. It is the only name a virtio-blk disk without a
serial has, so such a device is accepted, and its creation raises a WARN-level
cluster event and a log line saying what the name rests on. A device recorded
by any other name raises neither.
"""

import unittest
from unittest.mock import MagicMock, patch

from simplyblock_core.controllers import device_events
from simplyblock_core.models.events import EventObj
from simplyblock_core.models.nvme_device import NVMeDevice

SLOT = "/dev/disk/by-path/pci-0000:00:08.0"


def _device(path):
    device = NVMeDevice()
    device.uuid = "dev-1"
    device.node_id = "node-1"
    device.by_id_path = path
    device.device_path = "/dev/vdb"
    device.cluster_device_order = 3
    return device


class TestADeviceNamedByItsSlot(unittest.TestCase):

    def _create(self, device):
        snode = MagicMock(cluster_id="cluster-1", nvme_devices=[device])
        db = MagicMock()
        db.get_storage_node_by_id.return_value = snode
        db.get_cluster_by_id.return_value = MagicMock(mode="docker")
        with patch.object(device_events, "DBController", return_value=db), \
                patch.object(device_events.ec, "log_event_cluster") as logged, \
                self.assertLogs(level="WARNING") as captured:
            device_events.logger.warning("sentinel")
            device_events.device_create(device)
        warnings = [c.kwargs for c in logged.call_args_list
                    if c.kwargs.get("event_level") == EventObj.LEVEL_WARN]
        lines = [line for line in captured.output if "sentinel" not in line]
        return warnings, lines

    def test_a_slot_raises_a_warning_event_and_a_log_line(self):
        warnings, lines = self._create(_device(SLOT))
        self.assertEqual(len(warnings), 1)
        self.assertIn(SLOT, warnings[0]["message"])
        self.assertIn("serial", warnings[0]["message"])
        self.assertTrue(any(SLOT in line for line in lines), lines)

    def test_a_device_with_a_name_of_its_own_raises_neither(self):
        warnings, lines = self._create(_device("/dev/disk/by-id/virtio-data01"))
        self.assertEqual(warnings, [])
        self.assertEqual(lines, [])


if __name__ == "__main__":
    unittest.main()
