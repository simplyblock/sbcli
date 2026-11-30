"""What an lblk selection may name, and what a dedicated journal device is.

Covered:
  - detect_lblk_devices refuses whole disks together with partitions;
  - it refuses two partitions of one drive, and takes the journal and the
    data partition of an earlier split as the one partition they were;
  - neither refusal applies to the devices an existing node of the host
    already runs on (a configure runs again at every pod start);
  - previous_lblk_serials: those devices, read from the node config file;
  - --lblk-journal-device on a node of partitions: the journal is the one
    whole disk selected beside them, the only whole disk such a selection
    may name; a partition is never the dedicated journal device.
"""

import json
import os
import tempfile
import unittest
from unittest.mock import patch

from simplyblock_core import utils

GIB = 1024 ** 3


def _by_id(name):
    return f"/dev/disk/by-id/acme-{name}"


def _disk(name, size=100 * GIB, parts=False):
    return {"name": name, "device_path": f"/dev/{name}", "type": "disk", "size": size,
            "serial": f"SER-{name}", "serial_synthetic": False, "wwn": "", "model": "LUN",
            "vendor": "ARRAY", "rota": False, "ro": False, "has_partitions": parts,
            "mounted_in_subtree": False, "holders": [], "is_root_disk": False,
            "by_id_path": _by_id(name), "by_id_paths": [_by_id(name)], "numa_node": 0}


def _part(name, parent, size=50 * GIB):
    dev = _disk(name, size=size)
    dev.update(type="part", parent_name=parent, parent_serial=f"SER-{parent}",
               partuuid=f"uuid-{name}", serial=f"SER-{parent}-part-uuid-{name}")
    return dev


def _detect(devices, names, pairs=None, **kwargs):
    """detect_lblk_devices over ``devices``, selecting ``names``. ``pairs``
    maps a partition name to the (journal, data) partitions of the split it
    belongs to."""
    by_name = {d["name"]: d for d in devices}

    def partner(part, _devices):
        pair = (pairs or {}).get(part["name"])
        return (by_name[pair[0]], by_name[pair[1]]) if pair else None

    with patch.object(utils.node_utils, "get_block_devices_info", return_value=devices), \
            patch.object(utils.node_utils, "journal_split_partitions", return_value=None), \
            patch.object(utils.node_utils, "split_partition_partner", side_effect=partner), \
            patch.object(utils.node_utils, "is_journal_raid_member", return_value=True):
        return utils.detect_lblk_devices(
            include_names=[_by_id(n) for n in names], min_units=1, **kwargs)


class TestWholeDisksOrPartitions(unittest.TestCase):

    def test_whole_disks_with_partitions_are_refused(self):
        devices = [_disk("sdb"), _disk("sdc", parts=True), _part("sdc1", "sdc")]
        with self.assertRaises(ValueError) as ctx:
            _detect(devices, ["sdb", "sdc1"])
        self.assertIn("whole disks or partitions, never both", str(ctx.exception))

    def test_whole_disks_alone_are_taken(self):
        devices = [_disk("sdb"), _disk("sdc")]
        self.assertEqual(sorted(_detect(devices, ["sdb", "sdc"])), ["sdb", "sdc"])

    def test_a_journal_disk_beside_partitions_is_taken(self):
        devices = [_disk("sdb", size=20 * GIB), _disk("sdc", parts=True), _part("sdc1", "sdc"),
                   _disk("sdd", parts=True), _part("sdd1", "sdd")]
        result = _detect(devices, ["sdb", "sdc1", "sdd1"], journal_device=True)
        self.assertEqual(sorted(result), ["sdb", "sdc1", "sdd1"])

    def test_one_partition_of_each_drive_is_taken(self):
        devices = [_disk("sdb", parts=True), _part("sdb1", "sdb"),
                   _disk("sdc", parts=True), _part("sdc1", "sdc")]
        self.assertEqual(sorted(_detect(devices, ["sdb1", "sdc1"])), ["sdb1", "sdc1"])


class TestOnePartitionOfADrive(unittest.TestCase):

    def test_two_partitions_of_one_drive_are_refused(self):
        devices = [_disk("sdb", parts=True), _part("sdb1", "sdb"), _part("sdb2", "sdb"),
                   _disk("sdc", parts=True), _part("sdc1", "sdc")]
        with self.assertRaises(ValueError) as ctx:
            _detect(devices, ["sdb1", "sdb2", "sdc1"])
        self.assertIn("more than one partition of the same drive", str(ctx.exception))
        self.assertIn("sdb1", str(ctx.exception))
        self.assertNotIn("sdc1", str(ctx.exception))

    def test_journal_and_data_partition_of_a_split_are_one_partition(self):
        # sdb1 was selected and split into sdb1 (journal) and sdb3 (data); a
        # later selection names both.
        devices = [_disk("sdb", parts=True), _part("sdb1", "sdb"), _part("sdb3", "sdb"),
                   _disk("sdc", parts=True), _part("sdc1", "sdc")]
        pairs = {"sdb1": ("sdb1", "sdb3"), "sdb3": ("sdb1", "sdb3")}
        result = _detect(devices, ["sdb1", "sdb3", "sdc1"], pairs=pairs)
        self.assertEqual(sorted(result), ["sdb1", "sdb3", "sdc1"])

    def test_a_split_and_another_partition_of_its_drive_are_refused(self):
        devices = [_disk("sdb", parts=True), _part("sdb1", "sdb"), _part("sdb2", "sdb"),
                   _part("sdb3", "sdb")]
        pairs = {"sdb1": ("sdb1", "sdb3"), "sdb3": ("sdb1", "sdb3")}
        with self.assertRaises(ValueError):
            _detect(devices, ["sdb1", "sdb2"], pairs=pairs)


class TestDevicesOfAnExistingNodeAreKept(unittest.TestCase):

    def test_a_mixed_selection_an_existing_node_runs_on_is_taken(self):
        devices = [_disk("sdb"), _disk("sdc", parts=True), _part("sdc1", "sdc")]
        known = {"SER-sdb", "SER-sdc-part-uuid-sdc1"}
        result = _detect(devices, ["sdb", "sdc1"], known_serials=known)
        self.assertEqual(sorted(result), ["sdb", "sdc1"])

    def test_two_partitions_of_a_drive_an_existing_node_runs_on_are_taken(self):
        devices = [_disk("sdb", parts=True), _part("sdb1", "sdb"), _part("sdb2", "sdb")]
        known = {"SER-sdb-part-uuid-sdb1", "SER-sdb-part-uuid-sdb2"}
        result = _detect(devices, ["sdb1", "sdb2"], known_serials=known)
        self.assertEqual(sorted(result), ["sdb1", "sdb2"])

    def test_a_partition_recorded_under_its_former_id_is_known(self):
        devices = [_disk("sdb", parts=True), _part("sdb1", "sdb"), _part("sdb2", "sdb")]
        devices[1]["legacy_serial"] = "SYN-1"
        devices[2]["legacy_serial"] = "SYN-2"
        result = _detect(devices, ["sdb1", "sdb2"], known_serials={"SYN-1", "SYN-2"})
        self.assertEqual(sorted(result), ["sdb1", "sdb2"])

    def test_a_device_added_to_such_a_selection_is_held_to_the_rules(self):
        devices = [_disk("sdb", parts=True), _part("sdb1", "sdb"), _part("sdb2", "sdb"),
                   _part("sdb3", "sdb")]
        known = {"SER-sdb-part-uuid-sdb1", "SER-sdb-part-uuid-sdb2"}
        with self.assertRaises(ValueError):
            _detect(devices, ["sdb1", "sdb2", "sdb3"], known_serials=known)

    def test_previous_serials_are_read_from_the_node_config(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "nodes.json")
            with open(path, "w") as handle:
                json.dump({"nodes": [
                    {"lblk_devices": [
                        {"name": "sdb1", "serial": "SYN-1", "type": "part",
                         "parent_serial": "SER-sdb", "partuuid": "UUID-1"},
                        {"name": "sdc", "serial": "SER-sdc"}]},
                    {"ssd_pcis": ["0000:00:04.0"]},
                ]}, handle)
            serials = utils.previous_lblk_serials([path, path + "_missing"])
        self.assertEqual(serials, {"SYN-1", "SER-sdb-part-uuid-1", "SER-sdc"})


class TestDedicatedJournalDeviceBesidePartitions(unittest.TestCase):

    def _layout(self, entries, **kwargs):
        calls = []

        def split(name):
            def fake(*args, **_kwargs):
                calls.append(name)
                return {"split": name}
            return fake

        with patch.object(utils, "split_lblk_journal_disk", side_effect=split("disk")), \
                patch.object(utils, "split_lblk_journal_partition", side_effect=split("part")), \
                patch.object(utils, "split_lblk_journal_raid", side_effect=split("raid")), \
                patch.object(utils.node_utils, "simplyblock_data_signature", return_value=False):
            return utils.lblk_node_journal_layout(entries, **kwargs), calls

    @staticmethod
    def _entries(*disks):
        entries = {name: {"name": name, "serial": f"SER-{name}", "size": 100 * GIB, "numa": 0,
                          "type": "part", "partuuid": f"uuid-{name}",
                          "parent_serial": f"SER-{name[:3]}"}
                   for name in ("sdb1", "sdc1")}
        for name, size in disks:
            entries[name] = {"name": name, "serial": f"SER-{name}", "size": size, "numa": 0}
        return entries

    def test_partitions_are_split_by_default(self):
        _, calls = self._layout(self._entries())
        self.assertEqual(calls, ["raid"])

    def test_the_whole_disk_is_the_journal_and_no_partition_is_split(self):
        result, calls = self._layout(self._entries(("sdd", 20 * GIB)), journal_device=True)
        self.assertEqual(calls, [])
        self.assertEqual([n for n, e in result.items() if e.get("journal")], ["sdd"])
        self.assertNotIn("journal_raid", result["sdd"])
        self.assertEqual(sorted(result), ["sdb1", "sdc1", "sdd"])

    def test_a_disk_as_large_as_the_smallest_partition_is_taken(self):
        result, _ = self._layout(self._entries(("sdd", 100 * GIB)), journal_device=True)
        self.assertTrue(result["sdd"]["journal"])

    def test_a_partition_is_never_the_dedicated_journal_device(self):
        with self.assertRaises(ValueError) as ctx:
            self._layout(self._entries(), journal_device=True)
        self.assertIn("one whole disk", str(ctx.exception))

    def test_two_whole_disks_beside_partitions_are_refused(self):
        with self.assertRaises(ValueError) as ctx:
            self._layout(self._entries(("sdd", 20 * GIB), ("sde", 20 * GIB)), journal_device=True)
        self.assertIn("one whole disk", str(ctx.exception))

    def test_a_journal_disk_larger_than_a_partition_is_refused(self):
        with self.assertRaises(ValueError) as ctx:
            self._layout(self._entries(("sdd", 200 * GIB)), journal_device=True)
        self.assertIn("smallest device", str(ctx.exception))

    def test_whole_disks_alone_keep_the_smallest_disk_layout(self):
        entries = {name: {"name": name, "serial": f"SER-{name}", "size": size, "numa": 0}
                   for name, size in (("sdb", 100 * GIB), ("sdc", 20 * GIB))}
        result, calls = self._layout(entries, journal_device=True)
        self.assertEqual(calls, [])
        self.assertEqual(result, entries)


if __name__ == "__main__":
    unittest.main()
