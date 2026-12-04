#!/usr/bin/env python

import argparse
import logging
import sys
import traceback

from pydantic import SecretStr

from simplyblock_cli.clibase import CLIWrapperBase, range_type, size_type, list_type
from simplyblock_core import utils, constants

class CLIWrapper(CLIWrapperBase):

    def __init__(self):
        self.developer_mode = True if "--dev" in sys.argv else False
        if self.developer_mode:
            idx = sys.argv.index("--dev")
            args = sys.argv[0:idx]
            for i in range(idx + 1, len(sys.argv)):
                args.append(sys.argv[i])
            sys.argv = args

        self.logger = utils.get_logger()
        self.init_parser()
        self.init_storage_node()
        self.init_cluster()
        self.init_volume()
        self.init_control_plane()
        self.init_storage_pool()
        self.init_snapshot()
        self.init_consistency_group()
        self.init_backup()
        self.init_group_backup()
        self.init_qos()
        self.init_db_backup()
        super().__init__()

    def init_storage_node(self):
        subparser = self.add_command('storage-node', 'Storage Node Commands', aliases=['sn',])
        self.init_storage_node__deploy(subparser)
        self.init_storage_node__configure(subparser)
        self.init_storage_node__configure_upgrade(subparser)
        self.init_storage_node__deploy_cleaner(subparser)
        self.init_storage_node__clean_devices(subparser)
        self.init_storage_node__add_node(subparser)
        self.init_storage_node__delete(subparser)
        self.init_storage_node__remove(subparser)
        self.init_storage_node__list(subparser)
        self.init_storage_node__get(subparser)
        self.init_storage_node__restart(subparser)
        self.init_storage_node__suspend(subparser)
        self.init_storage_node__shutdown(subparser)
        self.init_storage_node__get_io_stats(subparser)
        self.init_storage_node__get_capacity(subparser)
        self.init_storage_node__list_devices(subparser)
        if self.developer_mode:
            self.init_storage_node__device_testing_mode(subparser)
        if self.developer_mode:
            self.init_storage_node__device_hang(subparser)
        self.init_storage_node__get_device(subparser)
        self.init_storage_node__restart_device(subparser)
        self.init_storage_node__add_device(subparser)
        self.init_storage_node__remove_device(subparser)
        self.init_storage_node__set_failed_device(subparser)
        self.init_storage_node__get_capacity_device(subparser)
        self.init_storage_node__get_io_stats_device(subparser)
        self.init_storage_node__port_list(subparser)
        self.init_storage_node__port_io_stats(subparser)
        self.init_storage_node__check(subparser)
        self.init_storage_node__check_device(subparser)
        self.init_storage_node__info(subparser)
        if self.developer_mode:
            self.init_storage_node__info_spdk(subparser)
        if self.developer_mode:
            self.init_storage_node__remove_jm_device(subparser)
        self.init_storage_node__restart_jm_device(subparser)
        if self.developer_mode:
            self.init_storage_node__send_cluster_map(subparser)
        if self.developer_mode:
            self.init_storage_node__get_cluster_map(subparser)
        self.init_storage_node__make_primary(subparser)
        if self.developer_mode:
            self.init_storage_node__dump_lvstore(subparser)
        if self.developer_mode:
            self.init_storage_node__set(subparser)
        self.init_storage_node__new_device_from_failed(subparser)
        self.init_storage_node__list_snapshots(subparser)
        self.init_storage_node__list_lvols(subparser)
        self.init_storage_node__repair_lvstore(subparser)
        if self.developer_mode:
            self.init_storage_node__lvs_dump_tree(subparser)
        self.init_storage_node__get_device_health_info(subparser)


    def init_storage_node__deploy(self, subparser):
        subcommand = self.add_sub_command(subparser, 'deploy', 'Prepares a host to be used as a storage node.')
        subcommand.add_argument('--ifname', help='Management interface name, e.g. eth0.', type=str, dest='ifname')
        subcommand.add_argument('--isolate-cores', help='Isolates cores in kernel args for the provided CPU mask. Default: `false`.', default=False, dest='isolate_cores', action='store_true')
        subcommand.add_argument('--container-image-prefix', help='Registry/proxy prefix for the images pulled on this host, e.g. `registry-1.docker.io`.', type=str, dest='container_image_prefix')

    def init_storage_node__configure(self, subparser):
        subcommand = self.add_sub_command(subparser, 'configure', 'Prepare a configuration file to be used when adding the storage node.')
        subcommand.add_argument('--nodes-per-socket', help='The number of each node to be added per each socket. Default: `1`.', type=int, default=1, dest='nodes_per_socket')
        subcommand.add_argument('--sockets-to-use', help='The system socket to use when adding the storage nodes. Default: `0`.', type=str, default='0', dest='sockets_to_use')
        subcommand.add_argument('--pci-allowed', help='Comma separated list of PCI addresses of Nvme devices to use for storage devices.', type=str, default='', dest='pci_allowed', required=False)
        subcommand.add_argument('--pci-blocked', help='Comma separated list of PCI addresses of Nvme devices to not use for storage devices.', type=str, default='', dest='pci_blocked', required=False)
        subcommand.add_argument('--device-model', help='NVMe SSD model string, example: --model PM1628. Can be used alone to filter by model, or combined with --size-range to further filter by size.', type=str, default='', dest='device_model', required=False)
        subcommand.add_argument('--size-range', help='NVMe SSD device size range separated by -, can be X(m,g,t) or bytes as integer, example: --size-range 50G-1T or --size-range 1232345-67823987. Can be used alone to filter by size, or combined with --device-model to further filter by model.', type=str, default='', dest='size_range', required=False)
        subcommand.add_argument('--nvme-names', help='Comma separated list of nvme namespace names like nvme0n1,nvme1n1.', type=str, default='', dest='nvme_names', required=False)
        subcommand.add_argument('--lblk', help='Configure the node with Linux block devices (lblk cluster mode) instead of NVMe PCIe devices: eligible whole disks or partitions (unmounted, unheld; disks additionally unpartitioned) are wrapped in SPDK AIO bdevs. Select devices with --blk-names, --blk-names-exclude or --blk-serials; without a selector, every eligible whole disk is used (partitions must be selected explicitly). Each storage node gets its journal from its own devices: every selected partition is split in two, and every whole disk is partitioned, into a journal partition and a data partition. The journal partitions of a node are all the same size, --jm-percent of the smallest device, and are mirrored (RAID 0+1), so the journal survives the loss of a device. A node of a single device carries one journal partition. A device that carries simplyblock data is never partitioned; a node on such disks keeps the journal layout it has. Use --lblk-journal-device for a dedicated journal device. A selection names whole disks or partitions, never both (but for that journal disk), and at most one partition of a drive. Minimum 2 partitions or SSDs per node, or a single whole disk.', dest='lblk', action='store_true')
        subcommand.add_argument('--blk-names', help='Comma separated list of block devices to use (requires --lblk). Each entry is a persistent /dev/disk name, such as /dev/disk/by-id/scsi-0QEMU_QEMU_HARDDISK_drive-scsi0 or /dev/disk/by-partuuid/28427de0-1916-4c05-895f-0829cd8790ba, or the by-path link (/dev/disk/by-path/pci-0000:00:08.0) of a disk that publishes no other, such as a virtio-blk disk without a serial. A kernel name (sdb) or kernel path (/dev/sdb) is refused: it states a position in this boot\'s enumeration order, and it would name another disk after a reboot that probes the controllers in another order. The path is taken as given: the node records it, and add-node and every restart open the device by that path alone, never by serial or kernel name. A path that no longer exists is a missing device. Use --blk-serials for a device udev published no persistent name for. Requested devices must be eligible; a busy device is an error.', type=str, default='', dest='blk_names', required=False)
        subcommand.add_argument('--blk-names-exclude', help='Comma separated list of block devices to exclude (requires --lblk), spelled the way --blk-names takes them. All other eligible disks are used.', type=str, default='', dest='blk_names_exclude', required=False)
        subcommand.add_argument('--blk-serials', help='Comma separated list of block device serial numbers (or WWNs) to use (requires --lblk).', type=str, default='', dest='blk_serials', required=False)
        subcommand.add_argument('--lblk-journal-only', help='With --lblk on a multi-attach cluster whose array plugin creates each node\'s data LUN at add-node and keeps its journal locally: the one selected disk or partition is the node\'s journal and nothing else. It is used whole (a disk is never partitioned), and the node has no local data device; its data device is the array LUN. Needs exactly one disk or partition, named with --blk-names or --blk-serials.', dest='lblk_journal_only', action='store_true')
        subcommand.add_argument('--lblk-array-only', help='With --lblk on a multi-attach cluster whose array plugin creates each node\'s LUNs at add-node and keeps its journal on a LUN: the node uses no local device. Its journal LUN and data LUN are created on the array when the node is added. Not with --blk-names, --blk-names-exclude, --blk-serials, --lblk-journal-only or --lblk-journal-device.', dest='lblk_array_only', action='store_true')
        subcommand.add_argument('--lblk-journal-device', help='With --lblk: dedicate a whole disk of each node to the journal instead of splitting every device into a journal partition and a data partition (the default). On a node of whole disks it is the smallest disk, and the node needs at least two. On a node of partitions it is the one whole disk selected beside them, which must not be larger than the smallest partition; a partition is never the dedicated journal device.', dest='lblk_journal_device', action='store_true')
        subcommand.add_argument('--jm-percent', help='Size of the journal partition each device gives, in percent of the node\'s smallest selected device, when the journal is carved from the selected partitions or disks (requires --lblk, not with --lblk-journal-device). On a node of several devices the journal is mirrored, so the journal the node can use is about half of what its devices give. Default: `3`.', type=int, default=3, dest='jm_percent', required=False)
        subcommand.add_argument('--force', help='Force format detected or passed nvme pci address to 4K and clean partitions. With --lblk: mark partitioned disks eligible; the partition wipe happens at add-node with --force-format.', dest='force', action='store_true')
        subcommand.add_argument('--enable-inline-checksum', help='When formatting (with --force), prefer an LBAF that supports >=8 bytes of NVMe metadata per block, so alceml can run inline checksum validation in md-on-device mode. Drives with no md-capable LBAF still format to plain 4K and will use the fallback layout.', dest='inline_checksum', action='store_true')
        subcommand.add_argument('--calculate-hp-only', help='Calculate the minimum required huge pages, it depends on the following params: --sockets-to-use, --nodes-per-socket, --number-of-devices. Subsystem count and the vCPU budget are cluster-level settings.', dest='calculate_hp_only', action='store_true')
        subcommand.add_argument('--number-of-devices', help='Number of devices that will be used on this host. For calculating huge pages memory only.', type=int, dest='number_of_devices')

    def init_storage_node__configure_upgrade(self, subparser):
        subcommand = self.add_sub_command(subparser, 'configure-upgrade', 'Upgrade the automated configuration file with new changes of cpu mask or storage devices.')

    def init_storage_node__deploy_cleaner(self, subparser):
        subcommand = self.add_sub_command(subparser, 'deploy-cleaner', 'Cleans a previous simplyblock deploy (local run).')

    def init_storage_node__clean_devices(self, subparser):
        subcommand = self.add_sub_command(subparser, 'clean-devices', 'Clean devices stored in /etc/simplyblock/sn_config_file (local run)')
        subcommand.add_argument('--config-path', help='The config path to read stored nvme devices from. Default: `/etc/simplyblock/sn_config_file`.', type=str, default='/etc/simplyblock/sn_config_file', dest='config_path', required=False)
        subcommand.add_argument('--format-4k', help='Force format nvme devices with 4K.', dest='format_4k', action='store_true')

    def init_storage_node__add_node(self, subparser):
        subcommand = self.add_sub_command(subparser, 'add-node', 'Adds a storage node by its IP address.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str)
        subcommand.add_argument('node_addr', help='Address of storage node api to add, like <node-ip>:5000.', type=str)
        subcommand.add_argument('ifname', help='The management interface name.', type=str)
        subcommand.add_argument('--journal-partition', help='**Deprecated since: 26.1** Replaced by: --enable-journal-device\n\n1: Auto-create small partitions for journal on nvme devices. 0: use a separate (the smallest) nvme device of the node for journal. The journal needs a maximum of 3 percent of total available raw disk space. Default: `1`.', type=int, dest='partitions', choices=[0,1,])
        subcommand.add_argument('--enable-journal-device', help='Enables the use of a separate (the smallest) NVMe device of the node for the journal. Otherwise, the journal uses a maximum of 3%% of total available raw disk space across all NVMe devices.', default=False, dest='enable_journal_device', action='store_true')
        subcommand.add_argument('--force-format', help='lblk cluster mode only: wipe partition tables and filesystem signatures from configured block devices that carry partitions (wipefs). Without this flag, partitioned devices are not eligible.', default=False, dest='force_format', action='store_true')
        subcommand.add_argument('--format-4k', help='Force format nvme devices with 4K.', dest='format_4k', action='store_true')
        if self.developer_mode:
            subcommand.add_argument('--jm-percent', help='Number in percent to use for JM from each device. Default: `3`.', type=int, default=3, dest='jm_percent')
        subcommand.add_argument('--data-nics', help='The storage network interface names. Currently, one interface is supported.', type=list_type(), dest='data_nics')
        if self.developer_mode:
            subcommand.add_argument('--size-of-device', help='The size of device per storage node.', type=str, dest='partition_size')
        if self.developer_mode:
            subcommand.add_argument('--spdk-image', help='The SPDK image URI.', type=str, dest='spdk_image')
        if self.developer_mode:
            subcommand.add_argument('--spdk-debug', help='Enable spdk debug logs.', dest='spdk_debug', action='store_true')
        if self.developer_mode:
            subcommand.add_argument('--iobuf_small_bufsize', help='Bdev_set_options param. Default: `0`.', type=int, default=0, dest='small_bufsize')
        if self.developer_mode:
            subcommand.add_argument('--iobuf_large_bufsize', help='Bdev_set_options param. Default: `0`.', type=int, default=0, dest='large_bufsize')
        if self.developer_mode:
            subcommand.add_argument('--enable-test-device', help='Enable creation of test device.', dest='enable_test_device', action='store_true')
        if self.developer_mode:
            subcommand.add_argument('--disable-ha-jm', help='Disable HA JM for distrib creation. Default: `true`. Ignored on sync-replication clusters, which always use HA JM.', dest='enable_ha_jm', action='store_false')
        subcommand.add_argument('--ha-jm-count', help='HA JM count. Defaults to 4 for FT=2 clusters or with failure domains, otherwise 3. On sync-replication clusters the count covers both sites: an even number up to 8, default 8 for FT=2 clusters or with failure domains, otherwise 6.', type=int, dest='ha_jm_count')
        subcommand.add_argument('--failure-domain', help='The failure-domain id (a non-negative integer identifying the rack/cabinet/DC) this node belongs to. Required when the cluster was created with --enable-failure-domain; must be omitted otherwise.', type=int, dest='failure_domain')
        subcommand.add_argument('--site', help='The sync-replication site this node belongs to (1-63 characters from [A-Za-z0-9._-]). Required when the cluster was created with --sync-replication; must be omitted otherwise. All nodes of one host belong to the same site.', type=str, dest='site')
        subcommand.add_argument('--namespace', help='The Kubernetes namespace to deploy on.', type=str, dest='namespace')
        if self.developer_mode:
            subcommand.add_argument('--id-device-by-nqn', help='Use the device NQN instead of the serial number for identification. Default: `false`.', dest='id_device_by_nqn', action='store_true')
        if self.developer_mode:
            subcommand.add_argument('--max-snap', help='The max snapshot per storage node. Default: `5000`.', type=int, default=5000, dest='max_snap')
        subcommand.add_argument('--spdk-sys-mem', help='System memory reserved for non-SPDK use (e.g. 2G, 4096M). Overrides the auto-calculated minimum_sys_memory. If not set, the value is derived from the node configuration.', type=str, dest='spdk_sys_mem')
        if self.developer_mode:
            subcommand.add_argument('--spdk-proxy-image', help='The SPDK proxy image URI.', type=str, dest='spdk_proxy_image')
        subcommand.add_argument('--expansion', help='After adding the node, integrate it into the cluster by re-homing existing secondary/tertiary roles. Use this to add a single node to an FTT2 cluster instead of staging FTT+1 nodes at once.', default=False, dest='expansion', action='store_true')

    def init_storage_node__delete(self, subparser):
        subcommand = self.add_sub_command(subparser, 'delete', 'Deletes a storage node object from the state database.')
        subcommand.add_argument('node_id', help='Storage node id', type=str).completer = self._completer_get_sn_list
        subcommand.add_argument('--force', help='Force delete storage node from DB. Ensure you know what you\'re doing.', dest='force_remove', action='store_true')

    def init_storage_node__remove(self, subparser):
        subcommand = self.add_sub_command(subparser, 'remove', 'Removes a storage node from the cluster (inverse of cluster expansion). The node must be ONLINE and all other nodes ONLINE; it must host no logical volumes or snapshots (migrate those first). Runs as a background task: shuts the node down, rewires LVS replicas onto other nodes, then removes, fails and migrates its devices before marking the node removed.')
        subcommand.add_argument('node_id', help='Storage node id', type=str).completer = self._completer_get_sn_list
        subcommand.add_argument('--force-remove', help='Cancel any active tasks on the node before starting removal.', dest='force_remove', action='store_true')

    def init_storage_node__list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'list', 'Lists all storage nodes.')
        subcommand.add_argument('--cluster-id', help='The cluster id.', type=str, dest='cluster_id')
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')

    def init_storage_node__get(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get', 'Gets a storage node\'s information.')
        subcommand.add_argument('node_id', help='Storage node id', type=str).completer = self._completer_get_sn_list

    def init_storage_node__restart(self, subparser):
        subcommand = self.add_sub_command(subparser, 'restart', 'Restarts a storage node.')
        subcommand.add_argument('node_id', help='Storage node id', type=str).completer = self._completer_get_sn_list
        if self.developer_mode:
            subcommand.add_argument('--max-snap', help='The max snapshot per storage node. Default: `5000`.', type=int, default=5000, dest='max_snap')
        subcommand.add_argument('--node-addr', '--node-ip', help='Restart Node on new node.', type=str, dest='node_ip')
        if self.developer_mode:
            subcommand.add_argument('--spdk-image', help='The SPDK image URI.', type=str, dest='spdk_image')
        if self.developer_mode:
            subcommand.add_argument('--reattach-volume', help='Reattach volume to new instance.', dest='reattach_volume', action='store_true')
        if self.developer_mode:
            subcommand.add_argument('--spdk-debug', help='Enable spdk debug logs.', dest='spdk_debug', action='store_true')
        if self.developer_mode:
            subcommand.add_argument('--iobuf_small_bufsize', help='Bdev_set_options param. Default: `0`.', type=int, default=0, dest='small_bufsize')
        if self.developer_mode:
            subcommand.add_argument('--iobuf_large_bufsize', help='Bdev_set_options param. Default: `0`.', type=int, default=0, dest='large_bufsize')
        subcommand.add_argument('--force', help='Force restart.', dest='force', action='store_true')
        subcommand.add_argument('--ssd-pcie', help='New Nvme PCIe address to add to the storage node. Can be more than one.', type=str, default='', dest='ssd_pcie', required=False, nargs='+')
        subcommand.add_argument('--force-lvol-recreate', help='Force logical volume recreation on node restart even if the logical volume bdev was not recovered. Default: `False`.', default=False, dest='force_lvol_recreate', action='store_true')
        if self.developer_mode:
            subcommand.add_argument('--spdk-proxy-image', help='The SPDK proxy image URI.', type=str, dest='spdk_proxy_image')

    def init_storage_node__suspend(self, subparser):
        subcommand = self.add_sub_command(subparser, 'suspend', 'Exclude node from lvol allocation.')
        subcommand.add_argument('node_id', help='Storage node id', type=str).completer = self._completer_get_sn_list
        subcommand.add_argument('--force', help='Force suspend', default=False, dest='force', action='store_true')

    def init_storage_node__shutdown(self, subparser):
        subcommand = self.add_sub_command(subparser, 'shutdown', 'Initiates a storage node shutdown.')
        subcommand.add_argument('node_id', help='Storage node id', type=str).completer = self._completer_get_sn_list
        subcommand.add_argument('--force', help='Force node shutdown.', dest='force', action='store_true')

    def init_storage_node__get_io_stats(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-io-stats', 'Gets storage node IO statistics.')
        subcommand.add_argument('node_id', help='Storage node id', type=str).completer = self._completer_get_sn_list
        subcommand.add_argument('--history', help='List history records -one for every 15 minutes- for XX days and YY hours -up to 10 days in total-, format: XXdYYh.', type=str, dest='history')
        subcommand.add_argument('--records', help='The number of records. Default: `20`.', type=int, default=20, dest='records')

    def init_storage_node__get_capacity(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-capacity', 'Gets a storage node\'s capacity statistics.')
        subcommand.add_argument('node_id', help='Storage node id', type=str).completer = self._completer_get_sn_list
        subcommand.add_argument('--history', help='List history records -one for every 15 minutes- for XX days and YY hours -up to 10 days in total-, format: XXdYYh.', type=str, dest='history')

    def init_storage_node__list_devices(self, subparser):
        subcommand = self.add_sub_command(subparser, 'list-devices', 'Lists storage devices.')
        subcommand.add_argument('node_id', help='Storage node id', type=str).completer = self._completer_get_sn_list
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')

    def init_storage_node__device_testing_mode(self, subparser):
        subcommand = self.add_sub_command(subparser, 'device-testing-mode', 'Sets a device to testing mode.')
        subcommand.add_argument('device_id', help='The storage device id.', type=str)
        subcommand.add_argument('mode', help='The testing mode. Default: `full_pass_through`.', type=str, default='full_pass_through', choices=['full_pass_through','io_error_on_write','io_error_on_all','hotplug_removal','discard_io_all','io_error_on_unmap','io_error_on_read',])

    def init_storage_node__device_hang(self, subparser):
        subcommand = self.add_sub_command(subparser, 'device-hang', 'Make a device hang for N seconds (0 to release). Requires --enable-hang-device at cluster create.')
        subcommand.add_argument('device_id', help='The storage device id.', type=str)
        subcommand.add_argument('seconds', help='Hang duration in seconds (0 disarms).', type=int)

    def init_storage_node__get_device(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-device', 'Gets storage device by its id.')
        subcommand.add_argument('device_id', help='The storage device id.', type=str)

    def init_storage_node__restart_device(self, subparser):
        subcommand = self.add_sub_command(subparser, 'restart-device', 'Restarts a storage device.')
        subcommand.add_argument('device_id', help='The storage device id.', type=str)
        subcommand.add_argument('--force', help='Force restart.', dest='force', action='store_true')

    def init_storage_node__add_device(self, subparser):
        subcommand = self.add_sub_command(subparser, 'add-device', 'Adds a new storage device.')
        subcommand.add_argument('device_id', help='The storage device id.', type=str)

    def init_storage_node__remove_device(self, subparser):
        subcommand = self.add_sub_command(subparser, 'remove-device', 'Logically removes a storage device.')
        subcommand.add_argument('device_id', help='The storage device id.', type=str)
        subcommand.add_argument('--force', help='Force device remove.', dest='force', action='store_true')

    def init_storage_node__set_failed_device(self, subparser):
        subcommand = self.add_sub_command(subparser, 'set-failed-device', 'Sets storage device to failed state.')
        subcommand.add_argument('device_id', help='The storage device id.', type=str)

    def init_storage_node__get_capacity_device(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-capacity-device', 'Gets a device\'s capacity.')
        subcommand.add_argument('device_id', help='The storage device id.', type=str)
        subcommand.add_argument('--history', help='List history records -one for every 15 minutes- for XX days and YY hours -up to 10 days in total-, format: XXdYYh.', type=str, dest='history')

    def init_storage_node__get_io_stats_device(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-io-stats-device', 'Gets a device\'s IO statistics.')
        subcommand.add_argument('device_id', help='The storage device id.', type=str)
        subcommand.add_argument('--history', help='List history records -one for every 15 minutes- for XX days and YY hours -up to 10 days in total-, format: XXdYYh.', type=str, dest='history')
        subcommand.add_argument('--records', help='The number of records. Default: `20`.', type=int, default=20, dest='records')

    def init_storage_node__port_list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'port-list', 'Gets the data interfaces list of a storage node.')
        subcommand.add_argument('node_id', help='The storage node id.', type=str).completer = self._completer_get_sn_list

    def init_storage_node__port_io_stats(self, subparser):
        subcommand = self.add_sub_command(subparser, 'port-io-stats', 'Gets the data interfaces\' IO stats.')
        subcommand.add_argument('port_id', help='The data port id.', type=str)
        subcommand.add_argument('--history', help='List history records -one for every 15 minutes- for XX days and YY hours -up to 10 days in total, format: XXdYYh.', type=str, dest='history')

    def init_storage_node__check(self, subparser):
        subcommand = self.add_sub_command(subparser, 'check', 'Checks the health status of a storage node.')
        subcommand.add_argument('node_id', help='The storage node id.', type=str).completer = self._completer_get_sn_list

    def init_storage_node__check_device(self, subparser):
        subcommand = self.add_sub_command(subparser, 'check-device', 'Checks the health status of a device.')
        subcommand.add_argument('device_id', help='The storage device id.', type=str)

    def init_storage_node__info(self, subparser):
        subcommand = self.add_sub_command(subparser, 'info', 'Gets the node\'s information.')
        subcommand.add_argument('node_id', help='The storage node id.', type=str).completer = self._completer_get_sn_list

    def init_storage_node__info_spdk(self, subparser):
        subcommand = self.add_sub_command(subparser, 'info-spdk', 'Gets the SPDK memory information.')
        subcommand.add_argument('node_id', help='The storage node id.', type=str).completer = self._completer_get_sn_list

    def init_storage_node__remove_jm_device(self, subparser):
        subcommand = self.add_sub_command(subparser, 'remove-jm-device', 'Removes a journaling device.')
        subcommand.add_argument('jm_device_id', help='The journaling device id.', type=str)
        subcommand.add_argument('--force', help='Force device remove.', dest='force', action='store_true')

    def init_storage_node__restart_jm_device(self, subparser):
        subcommand = self.add_sub_command(subparser, 'restart-jm-device', 'Restarts a journaling device.')
        subcommand.add_argument('jm_device_id', help='The journaling device id.', type=str)
        subcommand.add_argument('--force', help='Force device remove.', dest='force', action='store_true')
        subcommand.add_argument('--format', help='Format the Alceml device used for JM device.', dest='format', action='store_true')

    def init_storage_node__send_cluster_map(self, subparser):
        subcommand = self.add_sub_command(subparser, 'send-cluster-map', 'Sends a new cluster map.')
        subcommand.add_argument('node_id', help='The storage node id.', type=str).completer = self._completer_get_sn_list

    def init_storage_node__get_cluster_map(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-cluster-map', 'Get the current cluster map.')
        subcommand.add_argument('node_id', help='The storage node id.', type=str).completer = self._completer_get_sn_list

    def init_storage_node__make_primary(self, subparser):
        subcommand = self.add_sub_command(subparser, 'make-primary', 'Forces to make the provided node id primary.')
        subcommand.add_argument('node_id', help='The storage node id.', type=str).completer = self._completer_get_sn_list

    def init_storage_node__dump_lvstore(self, subparser):
        subcommand = self.add_sub_command(subparser, 'dump-lvstore', 'Dump lvstore data.')
        subcommand.add_argument('node_id', help='The storage node id.', type=str).completer = self._completer_get_sn_list

    def init_storage_node__set(self, subparser):
        subcommand = self.add_sub_command(subparser, 'set', 'Set storage node db value.')
        subcommand.add_argument('node_id', help='The storage node id.', type=str)
        subcommand.add_argument('attr_name', help='The new or existing attribute name.', type=str)
        subcommand.add_argument('attr_value', help='The new attribute value.', type=str)

    def init_storage_node__new_device_from_failed(self, subparser):
        subcommand = self.add_sub_command(subparser, 'new-device-from-failed', 'Adds a new device to from failed device information.')
        subcommand.add_argument('device_id', help='The storage device id.', type=str)

    def init_storage_node__list_snapshots(self, subparser):
        subcommand = self.add_sub_command(subparser, 'list-snapshots', 'List snapshots on a storage node.')
        subcommand.add_argument('node_id', help='The storage node id.', type=str)
        subcommand.add_argument('--json', help='Print json output.', dest='json', action='store_true')

    def init_storage_node__list_lvols(self, subparser):
        subcommand = self.add_sub_command(subparser, 'list-lvols', 'List logical volumes on a storage node.')
        subcommand.add_argument('node_id', help='The storage node id.', type=str)
        subcommand.add_argument('--json', help='Print json output.', dest='json', action='store_true')

    def init_storage_node__repair_lvstore(self, subparser):
        subcommand = self.add_sub_command(subparser, 'repair-lvstore', 'Try repair any inconsistencies in lvstore on a storage node.')
        subcommand.add_argument('node_id', help='The storage node id.', type=str)
        subcommand.add_argument('--validate-only', help='Validate only, do not perform any repair actions.', dest='validate_only', action='store_true')
        subcommand.add_argument('--force-remove-inconsistent', help='Force remove any inconsistent logical volumes or snapshots.', dest='force_remove_inconsistent', action='store_true')
        subcommand.add_argument('--force_remove_wrong_ref', help='Force remove logical volumes or snapshots with wrong reference count.', dest='force_remove_wrong_ref', action='store_true')

    def init_storage_node__lvs_dump_tree(self, subparser):
        subcommand = self.add_sub_command(subparser, 'lvs-dump-tree', 'Dump lvstore tree for debugging.')
        subcommand.add_argument('node_id', help='The storage node id.', type=str)

    def init_storage_node__get_device_health_info(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-device-health-info', 'Returns the device health information from SPDK.')
        subcommand.add_argument('device_id', help='The device node id.', type=str)


    def init_cluster(self):
        subparser = self.add_command('cluster', 'Cluster Commands')
        self.init_cluster__create(subparser)
        self.init_cluster__add(subparser)
        self.init_cluster__op_stop(subparser)
        self.init_cluster__op_start(subparser)
        self.init_cluster__activate(subparser)
        self.init_cluster__list(subparser)
        self.init_cluster__status(subparser)
        self.init_cluster__complete_expand(subparser)
        self.init_cluster__grow_devices(subparser)
        self.init_cluster__set_array(subparser)
        self.init_cluster__get_array(subparser)
        self.init_cluster__remove_array(subparser)
        self.init_cluster__show(subparser)
        self.init_cluster__get(subparser)
        if self.developer_mode:
            self.init_cluster__suspend(subparser)
        self.init_cluster__get_capacity(subparser)
        self.init_cluster__get_io_stats(subparser)
        self.init_cluster__get_logs(subparser)
        self.init_cluster__get_secret(subparser)
        self.init_cluster__update_secret(subparser)
        self.init_cluster__update_fabric(subparser)
        self.init_cluster__check(subparser)
        self.init_cluster__update(subparser)
        self.init_cluster__upgrade_complete(subparser)
        self.init_cluster__build_indices(subparser)
        self.init_cluster__index_state(subparser)
        self.init_cluster__check_indices(subparser)
        self.init_cluster__check_backups(subparser)
        self.init_cluster__graceful_shutdown(subparser)
        self.init_cluster__restart(subparser)
        self.init_cluster__graceful_startup(subparser)
        self.init_cluster__list_tasks(subparser)
        self.init_cluster__cancel_task(subparser)
        self.init_cluster__get_subtasks(subparser)
        self.init_cluster__delete(subparser)
        if self.developer_mode:
            self.init_cluster__set(subparser)
        self.init_cluster__set_shared_placement(subparser)
        self.init_cluster__set_lvol_geometry(subparser)
        self.init_cluster__event_alerts(subparser)
        self.init_cluster__switch_write_protection(subparser)
        self.init_cluster__change_name(subparser)
        self.init_cluster__migrate(subparser)
        self.init_cluster__migrate_status(subparser)
        self.init_cluster__migrate_list(subparser)
        self.init_cluster__migrate_cancel(subparser)
        self.init_cluster__add_replication(subparser)
        self.init_cluster__replication_target_add(subparser)
        self.init_cluster__replication_target_list(subparser)
        self.init_cluster__replication_target_remove(subparser)
        self.init_cluster__replication_target_failover(subparser)
        self.init_cluster__replication_policy_add(subparser)
        self.init_cluster__replication_policy_list(subparser)
        self.init_cluster__replication_policy_remove(subparser)
        self.init_cluster__replication_policy_failover(subparser)
        self.init_cluster__replication_policy_snapshot(subparser)
        self.init_cluster__sync_status(subparser)


    def init_cluster__create(self, subparser):
        subcommand = self.add_sub_command(subparser, 'create', 'Creates a new cluster.')
        if self.developer_mode:
            subcommand.add_argument('--page_size', help='The size of a data page in bytes. Default: `2097152`.', type=int, default=2097152, dest='page_size')
        if self.developer_mode:
            subcommand.add_argument('--CLI_PASS', help='The password for CLI SSH connection.', type=SecretStr, dest='CLI_PASS')
        subcommand.add_argument('--cap-warn', help='The capacity warning level in percent. Default: `89`.', type=int, default=89, dest='cap_warn')
        subcommand.add_argument('--cap-crit', help='The capacity critical level in percent. Default: `98`.', type=int, default=98, dest='cap_crit')
        subcommand.add_argument('--prov-cap-warn', help='The capacity warning level in percent. Default: `250`.', type=int, default=250, dest='prov_cap_warn')
        subcommand.add_argument('--prov-cap-crit', help='The capacity critical level in percent. Default: `500`.', type=int, default=500, dest='prov_cap_crit')
        subcommand.add_argument('--ifname', help='Management interface name, e.g. eth0.', type=str, dest='ifname')
        subcommand.add_argument('--mgmt-ip', help='Management IP address to use for the node (e.g., 192.168.1.10).', type=str, dest='mgmt_ip')
        subcommand.add_argument('--tls-secret-name', help='Name of the Kubernetes TLS Secret to be used by the Ingress for HTTPS termination (e.g., my-tls-secret).', type=str, dest='tls_secret')
        subcommand.add_argument('--log-del-interval', help='The logging retention policy. Default: `3d`.', type=str, default='3d', dest='log_del_interval')
        subcommand.add_argument('--metrics-retention-period', help='Retention period for I/O statistics (Prometheus). Default: `7d`.', type=str, default='7d', dest='metrics_retention_period')
        subcommand.add_argument('--contact-point', help='**Deprecated since: 26.3** Do not use this parameter: The alerting notification configuration got extended and uses --alerting-config-path\n\nThe email or slack webhook url to be used for alerting.', type=str, dest='contact_point')
        subcommand.add_argument('--grafana-endpoint', help='The endpoint url for Grafana.', type=str, default='', dest='grafana_endpoint')
        subcommand.add_argument('--data-chunks-per-stripe', help='The erasure coding schema parameter k (distributed raid). Default: `1`.', type=int, default=1, dest='distr_ndcs')
        subcommand.add_argument('--parity-chunks-per-stripe', help='The erasure coding schema parameter n (distributed raid). Default: `1`.', type=int, default=1, dest='distr_npcs')
        if self.developer_mode:
            subcommand.add_argument('--distr-bs', help='The (Dev) distrb bdev block size. Default: `4096`.', type=int, default=4096, dest='distr_bs')
        if self.developer_mode:
            subcommand.add_argument('--distr-chunk-bs', help='The (Dev) distrb bdev chunk block size. Default: `4096`.', type=int, default=4096, dest='distr_chunk_bs')
        subcommand.add_argument('--ha-type', help='Logical volume HA type (single, ha), default is cluster ha type. Default: `ha`.', type=str, default='ha', dest='ha_type', choices=['single','ha',])
        subcommand.add_argument('--is-single-node', help='For single-node clusters only. Default: `false`.', default=False, dest='is_single_node', action='store_true')
        subcommand.add_argument('--mode', help='The environment to deploy management services. Default: `docker`.', type=str, default='docker', dest='mode', choices=['docker','kubernetes',])
        subcommand.add_argument('--ingress-host-source', help='Ingress host source: \'hostip\' for node IP, \'loadbalancer\' for external LB, or \'dns\' for custom domain. Default: `hostip`.', type=str, default='hostip', dest='ingress_host_source', choices=['hostip','loadbalancer','dns',])
        subcommand.add_argument('--dns-name', help='Fully qualified DNS name to use as the Ingress host (required if --ingress-host-source=dns).', type=str, default='', dest='dns_name')
        subcommand.add_argument('--enable-node-affinity', help='Enable node affinity for storage nodes.', dest='enable_node_affinity', action='store_true')
        if self.developer_mode:
            subcommand.add_argument('--enable-hang-device', help='Insert a delay bdev per device for hang injection (chaos testing).', dest='enable_hang_device', action='store_true')
        subcommand.add_argument('--fabric', help='The NVMe fabric to use (specify: `tcp`, `rdma`, `tcp,rdma`). Default: `tcp`.', type=str, default='tcp', dest='fabric', choices=['tcp','rdma','tcp,rdma',])
        if self.developer_mode:
            subcommand.add_argument('--max-queue-size', help='The max size the queue will grow. Default: `128`.', type=int, default=128, dest='max_queue_size')
        if self.developer_mode:
            subcommand.add_argument('--inflight-io-threshold', help='The number of inflight IOs allowed before the IO queuing starts. Default: `4`.', type=int, default=4, dest='inflight_io_threshold')
        if self.developer_mode:
            subcommand.add_argument('--disable-monitoring', help='Disable monitoring stack, false by default. Default: `false`.', dest='disable_monitoring', action='store_true')
        subcommand.add_argument('--strict-node-anti-affinity', help='Enable strict node anti affinity for storage nodes. Never more than one chunk is placed on a node. The cluster needs the same node floor as every cluster (_data-chunks-per-stripe + 2 x parity-chunks-per-stripe_ nodes); the flag only affects status reporting.', dest='strict_node_anti_affinity', action='store_true')
        subcommand.add_argument('--raid-devices', help='Declare that every data device is protected below simplyblock (hardware RAID LUN, md or dm RAID). Lowers the data-device floor from n+2k to n+k and allows a stripe to place several chunks on one device when no other device is writable. Cannot be changed after cluster creation.', dest='raid_devices', action='store_true')
        subcommand.add_argument('--multi-attach', help='Multi-attach array LUN mode. Every data device is a LUN of an external array that already protects it and presents it to several storage nodes. The cluster runs 1+0 erasure coding (the data-chunks and parity-chunks settings are overridden); on a node failure the LUN is reopened on a standby node and reached over an additional NVMe-oF path. Requires --raid-devices, --ftt and --ha-type ha. Cannot be changed after cluster creation.', dest='multi_attach', action='store_true')
        subcommand.add_argument('--multi-attach-warm-standby', help='Multi-attach only: keep a warm standby instance of every LUN on each node it is attached to but not served by. A takeover then activates it on the first I/O instead of loading the LUN\'s page map cold (minutes on large LUNs). Each standby holds the LUN\'s page map in hugepages on its node.', dest='multi_attach_warm_standby', action='store_true')
        subcommand.add_argument('--ftt', help='Node failures to tolerate in multi-attach mode (1 or 2; 2 adds a tertiary LVS node and needs at least 3 storage nodes). Required with --multi-attach, refused without it.', type=int, dest='ftt', choices=[1,2,])
        subcommand.add_argument('--enable-failure-domain', help='Enable failure-domain anti-affinity. Each storage node must then be added with a --failure-domain tag (rack/cabinet/DC); data, journal and secondary/tertiary copies are spread across distinct failure domains (best-effort). Deploy-time only: a cluster cannot be upgraded into this feature, it must be redeployed.', dest='enable_failure_domain', action='store_true')
        subcommand.add_argument('--disable-lvol-geometry', help='Create new logical volumes with ndcs=npcs=0 instead of the cluster\'s erasure coding geometry. Enabled by default; can be changed later with `cluster set-lvol-geometry`.', dest='disable_lvol_geometry', action='store_true')
        subcommand.add_argument('--sync-replication', help='Enable site-level synchronous replication over exactly two sites. Each storage node must then be added with --site; every lvstore is replicated to the other site. Requires --ha-type ha. Deploy-time only: a cluster cannot be upgraded into this feature, it must be redeployed.', dest='sync_replication', action='store_true')
        subcommand.add_argument('--stretched-control-plane', help='Run a control plane on each of the cluster\'s two sites over one FoundationDB, one of them leading (docs/stretched-control-plane.md). Requires --ha-type ha and one of: --sync-replication (any n+k over two sites); --enable-failure-domain with 1+1 (two sites) or 1+2 (three storage sites), where a node\'s failure domain is its site. Deploy-time only.', dest='stretched_control_plane', action='store_true')
        subcommand.add_argument('--site', help='With --stretched-control-plane: the site this control plane runs in (1-63 characters from [A-Za-z0-9._-]).', type=str, dest='site')
        subcommand.add_argument('--site-api-endpoint', help='With --stretched-control-plane: this site\'s API endpoint (https://host:port), where the other site\'s standby control plane redirects mutating calls.', type=str, dest='site_api_endpoint')
        subcommand.add_argument('--leader-site', help='With --stretched-control-plane or --sync-replication: the site that leads (defaults to --site on a stretched control plane).', type=str, dest='leader_site')
        subcommand.add_argument('--device-mode', help='Storage-device mode for the whole cluster. \'nvme\' (default): NVMe PCIe devices auto-detected and attached via the SPDK nvme driver. \'lblk\': arbitrary Linux block devices wrapped in SPDK AIO bdevs; devices are selected at \'sn configure\' by name or serial number. Deploy-time only; inter-node fabric (nvme-tcp/rdma) is unaffected.', type=str, default='nvme', dest='device_mode', choices=['nvme','lblk',])
        subcommand.add_argument('--enable-inline-checksum', help='Enable inline CRC checksum validation on every IO for silent-data-error protection. Cannot be enabled or disabled after cluster creation. Per-device alceml mode (md-on-device vs fallback) is auto-detected at add-node.', dest='inline_checksum', action='store_true')
        subcommand.add_argument('--4k_atomic', help='Declare that devices guarantee 4K write atomicity even with a <4K logical block size (e.g. AWS NVMe is 512B but atomic at 4K). Allows fallback-mode inline checksum on such devices by skipping the data-plane 4K block-size requirement. Only meaningful with --enable-inline-checksum. Cannot be changed after cluster creation.', dest='atomic_4k', action='store_true')
        subcommand.add_argument('--flex-geometry', help='Create the lvstores with a fixed 8 MiB cluster (and raid0 strip) whatever the erasure-coding scheme, instead of one page per data chunk (1+x: 2 MiB, 2+x: 4 MiB, 4+x: 8 MiB). Cannot be changed after cluster creation.', dest='flex_geometry', action='store_true')
        subcommand.add_argument('--enable-page-copy', help='Do snapshot copy-on-write in the distribution layer as a metadata-only page copy instead of copying the cluster, and merge the copies back when a snapshot is deleted. Cannot be changed after cluster creation.', dest='page_copy', action='store_true')
        subcommand.add_argument('--disable-md-journal', help='Create the cluster without the metadata journal, which otherwise protects blobstore metadata pages against a write torn by a power loss. Safe only when every device completes a 4K write whole: a 4K format, or an atomic write unit covering 4K. Cannot be enabled or disabled after cluster creation.', default=True, dest='md_journal', action='store_false')
        subcommand.add_argument('--name', '-n', help='Assigns a name to the newly created cluster.', type=str, dest='name')
        subcommand.add_argument('--qpair-count', help='The NVMe/TCP transport qpair count per logical volume. Default: `32`.', type=range_type(0, 128), default=32, dest='qpair_count')
        subcommand.add_argument('--client-qpair-count', help='The default NVMe/TCP transport qpair count per logical volume for client. Default: `3`.', type=range_type(0, 128), default=3, dest='client_qpair_count')
        subcommand.add_argument('--client-data-nic', help='Network interface name from client to use for logical volume connection.', type=str, dest='client_data_nic')
        subcommand.add_argument('--use-backup', help='The path to JSON file with S3/MinIO backup configuration.', type=str, dest='use_backup')
        subcommand.add_argument('--nvmf-base-port', help='Base port for all NVMe-oF listeners (lvol, hublvol, device). Default: `4420`.', type=int, default=4420, dest='nvmf_base_port')
        subcommand.add_argument('--rpc-base-port', help='The base port for SPDK JSON-RPC. Default: `8080`.', type=int, default=8080, dest='rpc_base_port')
        subcommand.add_argument('--snode-api-port', help='The SNodeAPI/firewall port (one per host IP). Default: `50001`.', type=int, default=50001, dest='snode_api_port')
        subcommand.add_argument('--container-image-prefix', help='Registry/proxy prefix for every container image the cluster pulls, e.g. `registry-1.docker.io`.', type=str, dest='container_image_prefix')
        subcommand.add_argument('--max-subsys', help='Max number of nvmf subsystems per storage node. Cluster-wide; a node adopts it on its next restart.', type=int, default=0, dest='max_subsys')
        subcommand.add_argument('--hugepages-mem', help='Huge-page memory floor per storage node, e.g. 4G. Cluster-wide; a node adopts it on its next restart.', type=str, default='', dest='hugepages_mem')
        subcommand.add_argument('--vcpu-count', help='Absolute number of vCPUs SPDK gets on each storage node. A node with fewer than this + 1 cores is refused.', type=int, default=0, dest='vcpu_count')
        subcommand.add_argument('--hashicorp-vault-url', help='Hashicorp vault URL for storing encryption keys for this cluster', type=str, dest='hashicorp_vault_url')
        subcommand.add_argument('--kmip-server-url', help='KMIP server address (host:port) for storing encryption keys for this cluster', type=str, dest='kmip_server_url')
        subcommand.add_argument('--alerting-config-path', help='Path to the YAML alerting configuration file. Takes precedence over --contact-point.', type=str, dest='alerting_config_path')
        subcommand.add_argument('--cluster-vip', help='Cluster Virtual IP, this is the load balancer IP or domain, would be used for the cluster logging ingress.', type=str, dest='cluster_vip')

    def init_cluster__add(self, subparser):
        subcommand = self.add_sub_command(subparser, 'add', 'Adds a new cluster.')
        if self.developer_mode:
            subcommand.add_argument('--page_size', help='The size of a data page in bytes. Default: `2097152`.', type=int, default=2097152, dest='page_size')
        subcommand.add_argument('--cap-warn', help='The capacity warning level in percent. Default: `89`.', type=int, default=89, dest='cap_warn')
        subcommand.add_argument('--cap-crit', help='The capacity critical level in percent. Default: `98`.', type=int, default=98, dest='cap_crit')
        subcommand.add_argument('--prov-cap-warn', help='The capacity warning level in percent. Default: `250`.', type=int, default=250, dest='prov_cap_warn')
        subcommand.add_argument('--prov-cap-crit', help='The capacity critical level in percent. Default: `500`.', type=int, default=500, dest='prov_cap_crit')
        subcommand.add_argument('--data-chunks-per-stripe', help='The erasure coding schema parameter k (distributed raid). Default: `1`.', type=int, default=1, dest='distr_ndcs')
        subcommand.add_argument('--parity-chunks-per-stripe', help='The erasure coding schema parameter n (distributed raid). Default: `1`.', type=int, default=1, dest='distr_npcs')
        if self.developer_mode:
            subcommand.add_argument('--distr-bs', help='The (Dev) distrb bdev block size. Default: `4096`.', type=int, default=4096, dest='distr_bs')
        if self.developer_mode:
            subcommand.add_argument('--distr-chunk-bs', help='The (Dev) distrb bdev chunk block size. Default: `4096`.', type=int, default=4096, dest='distr_chunk_bs')
        subcommand.add_argument('--ha-type', help='Logical volume HA type (single, ha), default is cluster single type. Default: `ha`.', type=str, default='ha', dest='ha_type', choices=['single','ha',])
        subcommand.add_argument('--enable-node-affinity', help='Enables node affinity for storage nodes.', dest='enable_node_affinity', action='store_true')
        subcommand.add_argument('--fabric', help='Fabric: tcp, rdma or both (specify: tcp, rdma). Default: `tcp`.', type=str, default='tcp', dest='fabric', choices=['tcp','rdma','tcp,rdma',])
        subcommand.add_argument('--is-single-node', help='For single-node clusters only. Default: `false`.', default=False, dest='is_single_node', action='store_true')
        subcommand.add_argument('--qpair-count', help='The NVMe/TCP transport qpair count per logical volume. Default: `32`.', type=range_type(0, 128), default=32, dest='qpair_count')
        subcommand.add_argument('--client-qpair-count', help='The default NVMe/TCP transport qpair count per logical volume for client. Default: `3`.', type=range_type(0, 128), default=3, dest='client_qpair_count')
        if self.developer_mode:
            subcommand.add_argument('--max-queue-size', help='The max size the queue will grow. Default: `128`.', type=int, default=128, dest='max_queue_size')
        if self.developer_mode:
            subcommand.add_argument('--inflight-io-threshold', help='The number of inflight IOs allowed before the IO queuing starts. Default: `4`.', type=int, default=4, dest='inflight_io_threshold')
        subcommand.add_argument('--strict-node-anti-affinity', help='Enable strict node anti affinity for storage nodes. Never more than one chunk is placed on a node. The cluster needs the same node floor as every cluster (_data-chunks-per-stripe + 2 x parity-chunks-per-stripe_ nodes); the flag only affects status reporting.', dest='strict_node_anti_affinity', action='store_true')
        subcommand.add_argument('--raid-devices', help='Declare that every data device is protected below simplyblock (hardware RAID LUN, md or dm RAID). Lowers the data-device floor from n+2k to n+k and allows a stripe to place several chunks on one device when no other device is writable. Cannot be changed after cluster creation.', dest='raid_devices', action='store_true')
        subcommand.add_argument('--multi-attach', help='Multi-attach array LUN mode. Every data device is a LUN of an external array that already protects it and presents it to several storage nodes. The cluster runs 1+0 erasure coding (the data-chunks and parity-chunks settings are overridden); on a node failure the LUN is reopened on a standby node and reached over an additional NVMe-oF path. Requires --raid-devices, --ftt and --ha-type ha. Cannot be changed after cluster creation.', dest='multi_attach', action='store_true')
        subcommand.add_argument('--multi-attach-warm-standby', help='Multi-attach only: keep a warm standby instance of every LUN on each node it is attached to but not served by. A takeover then activates it on the first I/O instead of loading the LUN\'s page map cold (minutes on large LUNs). Each standby holds the LUN\'s page map in hugepages on its node.', dest='multi_attach_warm_standby', action='store_true')
        subcommand.add_argument('--ftt', help='Node failures to tolerate in multi-attach mode (1 or 2; 2 adds a tertiary LVS node and needs at least 3 storage nodes). Required with --multi-attach, refused without it.', type=int, dest='ftt', choices=[1,2,])
        subcommand.add_argument('--enable-failure-domain', help='Enable failure-domain anti-affinity. Each storage node must then be added with a --failure-domain tag (rack/cabinet/DC); data, journal and secondary/tertiary copies are spread across distinct failure domains (best-effort). Deploy-time only: a cluster cannot be upgraded into this feature, it must be redeployed.', dest='enable_failure_domain', action='store_true')
        subcommand.add_argument('--disable-lvol-geometry', help='Create new logical volumes with ndcs=npcs=0 instead of the cluster\'s erasure coding geometry. Enabled by default; can be changed later with `cluster set-lvol-geometry`.', dest='disable_lvol_geometry', action='store_true')
        subcommand.add_argument('--sync-replication', help='Enable site-level synchronous replication over exactly two sites. Each storage node must then be added with --site; every lvstore is replicated to the other site. Requires --ha-type ha. Deploy-time only: a cluster cannot be upgraded into this feature, it must be redeployed.', dest='sync_replication', action='store_true')
        subcommand.add_argument('--stretched-control-plane', help='Run a control plane on each of the cluster\'s two sites over one FoundationDB, one of them leading (docs/stretched-control-plane.md). Requires --ha-type ha and one of: --sync-replication (any n+k over two sites); --enable-failure-domain with 1+1 (two sites) or 1+2 (three storage sites), where a node\'s failure domain is its site. Deploy-time only.', dest='stretched_control_plane', action='store_true')
        subcommand.add_argument('--site', help='With --stretched-control-plane: the site this control plane runs in (1-63 characters from [A-Za-z0-9._-]).', type=str, dest='site')
        subcommand.add_argument('--site-api-endpoint', help='With --stretched-control-plane: this site\'s API endpoint (https://host:port), where the other site\'s standby control plane redirects mutating calls.', type=str, dest='site_api_endpoint')
        subcommand.add_argument('--leader-site', help='With --stretched-control-plane or --sync-replication: the site that leads (defaults to --site on a stretched control plane).', type=str, dest='leader_site')
        subcommand.add_argument('--device-mode', help='Storage-device mode for the whole cluster. \'nvme\' (default): NVMe PCIe devices auto-detected and attached via the SPDK nvme driver. \'lblk\': arbitrary Linux block devices wrapped in SPDK AIO bdevs; devices are selected at \'sn configure\' by name or serial number. Deploy-time only; inter-node fabric (nvme-tcp/rdma) is unaffected.', type=str, default='nvme', dest='device_mode', choices=['nvme','lblk',])
        subcommand.add_argument('--enable-inline-checksum', help='Enable inline CRC checksum validation on every IO for silent-data-error protection. Cannot be enabled or disabled after cluster creation.', dest='inline_checksum', action='store_true')
        subcommand.add_argument('--4k_atomic', help='Declare that devices guarantee 4K write atomicity even with a <4K logical block size (e.g. AWS NVMe is 512B but atomic at 4K). Allows fallback-mode inline checksum on such devices by skipping the data-plane 4K block-size requirement. Only meaningful with --enable-inline-checksum. Cannot be changed after cluster creation.', dest='atomic_4k', action='store_true')
        subcommand.add_argument('--flex-geometry', help='Create the lvstores with a fixed 8 MiB cluster (and raid0 strip) whatever the erasure-coding scheme, instead of one page per data chunk (1+x: 2 MiB, 2+x: 4 MiB, 4+x: 8 MiB). Cannot be changed after cluster creation.', dest='flex_geometry', action='store_true')
        subcommand.add_argument('--enable-page-copy', help='Do snapshot copy-on-write in the distribution layer as a metadata-only page copy instead of copying the cluster, and merge the copies back when a snapshot is deleted. Cannot be changed after cluster creation.', dest='page_copy', action='store_true')
        subcommand.add_argument('--disable-md-journal', help='Create the cluster without the metadata journal, which otherwise protects blobstore metadata pages against a write torn by a power loss. Safe only when every device completes a 4K write whole: a 4K format, or an atomic write unit covering 4K. Cannot be enabled or disabled after cluster creation.', default=True, dest='md_journal', action='store_false')
        subcommand.add_argument('--name', '-n', help='Assigns a name to the newly created cluster.', type=str, dest='name')
        subcommand.add_argument('--client-data-nic', help='Network interface name from client to use for logical volume connection.', type=str, dest='client_data_nic')
        subcommand.add_argument('--use-backup', help='The path to JSON file with S3/MinIO backup configuration.', type=str, dest='use_backup')
        subcommand.add_argument('--nvmf-base-port', help='Base port for all NVMe-oF listeners (lvol, hublvol, device). Default: `4420`.', type=int, default=4420, dest='nvmf_base_port')
        subcommand.add_argument('--rpc-base-port', help='The base port for SPDK JSON-RPC. Default: `8080`.', type=int, default=8080, dest='rpc_base_port')
        subcommand.add_argument('--snode-api-port', help='The SNodeAPI/firewall port (one per host IP). Default: `50001`.', type=int, default=50001, dest='snode_api_port')
        subcommand.add_argument('--container-image-prefix', help='Registry/proxy prefix for the images this cluster pulls. Default: the prefix of the existing cluster.', type=str, dest='container_image_prefix')
        subcommand.add_argument('--max-subsys', help='Max number of nvmf subsystems per storage node. Cluster-wide; a node adopts it on its next restart.', type=int, default=0, dest='max_subsys')
        subcommand.add_argument('--hugepages-mem', help='Huge-page memory floor per storage node, e.g. 4G. Cluster-wide; a node adopts it on its next restart.', type=str, default='', dest='hugepages_mem')
        subcommand.add_argument('--vcpu-count', help='Absolute number of vCPUs SPDK gets on each storage node. A node with fewer than this + 1 cores is refused.', type=int, default=0, dest='vcpu_count')
        subcommand.add_argument('--hashicorp-vault-url', help='Hashicorp vault URL for storing encryption keys for this cluster', type=str, dest='hashicorp_vault_url')
        subcommand.add_argument('--kmip-server-url', help='KMIP server address (host:port) for storing encryption keys for this cluster', type=str, dest='kmip_server_url')

    def init_cluster__op_stop(self, subparser):
        subcommand = self.add_sub_command(subparser, 'op-stop', 'Stops the cluster accepting object lifecycle operations: creation, deletion and modification of volumes, snapshots, clones and pools. Read paths and the cluster\'s own maintenance are unaffected.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list

    def init_cluster__op_start(self, subparser):
        subcommand = self.add_sub_command(subparser, 'op-start', 'Resumes object lifecycle operations on the cluster.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list

    def init_cluster__activate(self, subparser):
        subcommand = self.add_sub_command(subparser, 'activate', 'Activates a cluster.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--force', help='Force recreate distr and lv stores.', dest='force', action='store_true')
        subcommand.add_argument('--force-lvstore-create', help='Force recreate lv stores.', dest='force_lvstore_create', action='store_true').completer = self._completer_get_cluster_list

    def init_cluster__list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'list', 'Shows the cluster list.')
        subcommand.add_argument('--json', help='Print json output.', dest='json', action='store_true')

    def init_cluster__status(self, subparser):
        subcommand = self.add_sub_command(subparser, 'status', 'Shows a cluster\'s status.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list

    def init_cluster__complete_expand(self, subparser):
        subcommand = self.add_sub_command(subparser, 'complete-expand', 'Create lvstore on newly added nodes to the cluster.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list

    def init_cluster__grow_devices(self, subparser):
        subcommand = self.add_sub_command(subparser, 'grow-devices', 'Grows all Linux block devices (lblk) of the cluster online by the same factor.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--lun-factor', help='Multi-attach cluster with a registered array only: first grow every LUN the array plugin created by this factor (greater than 1, e.g. 1.5) at the array and wait until every node sees the new size.', type=str, dest='lun_factor')
        subcommand.add_argument('--lun-size', help='Multi-attach cluster with a registered array only, instead of --lun-factor: first grow every LUN the array plugin created to this size (e.g. `6T`); a LUN already that large is left alone, so the command can be repeated after a failure. Nodes added later get LUNs of this size.', type=size_type(), default='0', dest='lun_size')

    def init_cluster__set_array(self, subparser):
        subcommand = self.add_sub_command(subparser, 'set-array', 'Registers the storage array of a multi-attach cluster (or updates it, e.g. to rotate credentials).')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--plugin', help='The array plugin, e.g. `aws-ebs`.', type=str, dest='plugin', required=True)
        subcommand.add_argument('--endpoint', help='The array\'s management endpoint (for aws-ebs: an EC2 endpoint URL override, usually empty).', type=str, default='', dest='endpoint')
        subcommand.add_argument('--options', help='Plugin options as a JSON object, e.g. `{"az": "us-east-1a", "iops": 6000}`.', type=str, dest='options')
        subcommand.add_argument('--credentials-file', help='A JSON file with the array credentials as an object of strings (for aws-ebs: aws_access_key_id, aws_secret_access_key; omit to use the instance role).', type=str, dest='credentials_file')
        subcommand.add_argument('--credential-ref', help='Instead of --credentials-file: a secret kept outside simplyblock, as JSON, e.g. `{"kind": "vault-kv", "mount": "secret", "path": "arrays/pure01"}` or `{"kind": "kmip-secret", "uid": "42"}`.', type=str, dest='credential_ref')
        subcommand.add_argument('--lun-size', help='Size of the LUN created for each node added to the cluster, e.g. `1T`. Default: none.', type=size_type(), default='0', dest='lun_size')
        subcommand.add_argument('--journal', help='Where each node\'s journal is kept: `local` (a disk or partition of its host) or `lun` (a LUN of its own, created on the array next to the node\'s data LUN; needs --lun-size). Default: `local`.', type=str, default='local', dest='journal', choices=['local','lun',])
        subcommand.add_argument('--journal-lun-size', help='With --journal lun: size of each node\'s journal LUN, e.g. `64G`. Default: 3%% of --lun-size, at least 2 GiB.', type=size_type(), default='0', dest='journal_lun_size')
        subcommand.add_argument('--journal-options', help='With --journal lun: plugin options for the journal LUNs as a JSON object, applied over --options, e.g. `{"pool": "fast-pool"}` to create them in a pool of higher performance or priority.', type=str, dest='journal_options')

    def init_cluster__get_array(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-array', 'Shows the storage array registered for a multi-attach cluster (without its credentials).')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list

    def init_cluster__remove_array(self, subparser):
        subcommand = self.add_sub_command(subparser, 'remove-array', 'Removes the storage array registration of a multi-attach cluster and its credentials.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('array_id', help='The array id.', type=str)
        subcommand.add_argument('--force', help='Remove it even though LUNs created through it exist (they can then no longer be fenced).', default=False, dest='force', action='store_true')

    def init_cluster__show(self, subparser):
        subcommand = self.add_sub_command(subparser, 'show', 'Shows a cluster\'s statistics.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list

    def init_cluster__get(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get', 'Gets a cluster\'s information.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list

    def init_cluster__suspend(self, subparser):
        subcommand = self.add_sub_command(subparser, 'suspend', 'Put the cluster status to be suspended.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list

    def init_cluster__get_capacity(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-capacity', 'Gets a cluster\'s capacity.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--json', help='Print json output.', dest='json', action='store_true')
        subcommand.add_argument('--history', help='(XXdYYh), list history records (one for every 15 minutes) for XX days and YY hours (up to 10 days in total).', type=str, dest='history')

    def init_cluster__get_io_stats(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-io-stats', 'Gets a cluster\'s I/O statistics.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--records', help='The number of records. Default: `20`.', type=int, default=20, dest='records')
        subcommand.add_argument('--history', help='(XXdYYh), list history records (one for every 15 minutes) for XX days and YY hours (up to 10 days in total).', type=str, dest='history')

    def init_cluster__get_logs(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-logs', 'Returns a cluster\'s status logs.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--json', help='Return JSON formatted logs.', dest='json', action='store_true')
        subcommand.add_argument('--limit', help='Show last number of logs, default 50. Default: `50`.', type=int, default=50, dest='limit')

    def init_cluster__get_secret(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-secret', 'Gets a cluster\'s secret.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list

    def init_cluster__update_secret(self, subparser):
        subcommand = self.add_sub_command(subparser, 'update-secret', 'Updates a cluster\'s secret.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('secret', help='The new 20 characters password.', type=SecretStr)

    def init_cluster__update_fabric(self, subparser):
        subcommand = self.add_sub_command(subparser, 'update-fabric', 'Updates a cluster\'s fabric.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('fabric', help='Fabric: tcp, rdma or both (specify: tcp, rdma). Default: `tcp`.', type=str, default='tcp', choices=['tcp','rdma','tcp,rdma',])

    def init_cluster__check(self, subparser):
        subcommand = self.add_sub_command(subparser, 'check', 'Checks a cluster\'s health.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list

    def init_cluster__update(self, subparser):
        subcommand = self.add_sub_command(subparser, 'update', 'Updates a cluster to new version.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--cp-only', help='Update the control plane only. Default: `false`.', default=False, dest='mgmt_only', action=argparse.BooleanOptionalAction)
        subcommand.add_argument('--spdk-image', help='Restart the storage nodes using the provided image.', type=str, dest='spdk_image')
        subcommand.add_argument('--mgmt-image', help='Restart the management services using the provided image.', type=str, dest='mgmt_image')
        subcommand.add_argument('--max-subsys', help='Change the cluster-wide max nvmf subsystems per storage node. Applied by each node on its next restart. Given alone, no image update runs.', type=int, dest='max_subsys')
        subcommand.add_argument('--hugepages-mem', help='Change the cluster-wide huge-page memory floor per storage node, e.g. 4G. Applied by each node on its next restart. Given alone, no image update runs.', type=str, dest='hugepages_mem')

    def init_cluster__upgrade_complete(self, subparser):
        subcommand = self.add_sub_command(subparser, 'upgrade-complete', 'Completes a cluster upgrade.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list

    def init_cluster__build_indices(self, subparser):
        subcommand = self.add_sub_command(subparser, 'build-indices', 'Backfills the database\'s secondary indices.')

    def init_cluster__index_state(self, subparser):
        subcommand = self.add_sub_command(subparser, 'index-state', 'Shows or switches the state of the database\'s secondary indices.')
        subcommand.add_argument('index', help='The index to act on, as <Class>.<index> (e.g. LVol.node_id). Omit to list them all.', type=str, nargs='?')
        subcommand.add_argument('--set', help='Switch the named index to this state.', type=str, dest='state', choices=['building','disabled',])
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')

    def init_cluster__check_indices(self, subparser):
        subcommand = self.add_sub_command(subparser, 'check-indices', 'Verifies the database\'s secondary indices.')
        subcommand.add_argument('--repair', help='Write back the entries that can be derived from the records, and clear orphaned ones, instead of only reporting them.', dest='repair', action='store_true')

    def init_cluster__check_backups(self, subparser):
        subcommand = self.add_sub_command(subparser, 'check-backups', 'Verifies every backup\'s FDB record against its S3 manifest.')
        subcommand.add_argument('--cluster-id', help='Limit the check to one cluster. Omit to check every cluster.', type=str, dest='cluster_id')
        subcommand.add_argument('--repair', help='Rewrite manifests that are missing or disagree with their record, instead of only reporting them.', dest='repair', action='store_true')

    def init_cluster__graceful_shutdown(self, subparser):
        subcommand = self.add_sub_command(subparser, 'graceful-shutdown', 'Initiates a graceful shutdown of a cluster\'s storage nodes.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list

    def init_cluster__restart(self, subparser):
        subcommand = self.add_sub_command(subparser, 'restart', 'Performs a full cluster restart: shuts down every node that is not offline, restarts all nodes in parallel and reactivates the cluster.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list

    def init_cluster__graceful_startup(self, subparser):
        subcommand = self.add_sub_command(subparser, 'graceful-startup', 'Initiates a graceful startup of a cluster\'s storage nodes.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--clear-data', help='Clear Alceml data.', dest='clear_data', action='store_true')
        subcommand.add_argument('--spdk-image', help='The SPDK image URI.', type=str, dest='spdk_image')

    def init_cluster__list_tasks(self, subparser):
        subcommand = self.add_sub_command(subparser, 'list-tasks', 'Lists tasks of a cluster.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--limit', help='Show last number of tasks, default 50. Default: `50`.', type=int, default=50, dest='limit')

    def init_cluster__cancel_task(self, subparser):
        subcommand = self.add_sub_command(subparser, 'cancel-task', 'Cancels task by task id.')
        subcommand.add_argument('task_id', help='The cluster task id.', type=str)

    def init_cluster__get_subtasks(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-subtasks', 'Get rebalancing subtasks list.')
        subcommand.add_argument('task_id', help='The cluster task id.', type=str)

    def init_cluster__delete(self, subparser):
        subcommand = self.add_sub_command(subparser, 'delete', 'Deletes a cluster.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list

    def init_cluster__set(self, subparser):
        subcommand = self.add_sub_command(subparser, 'set', 'Set cluster db value.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str)
        subcommand.add_argument('attr_name', help='The new or existing attribute name.', type=str)
        subcommand.add_argument('attr_value', help='The new attribute value.', type=str)

    def init_cluster__set_shared_placement(self, subparser):
        subcommand = self.add_sub_command(subparser, 'set-shared-placement', 'Enable cluster-wide per-chunk data placement-binding for distrib bdevs (forward-only upgrade; --disable is reserved for debug).')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--disable', help='Reverse transition (per-chunk -> per-page). Debug only; only safe on a balanced or empty bdev. Requires --force.', dest='disable', action='store_true')
        subcommand.add_argument('--force', help='Bypass the rebalancing / non-online-node guards. Required when --disable is passed.', dest='force', action='store_true')

    def init_cluster__set_lvol_geometry(self, subparser):
        subcommand = self.add_sub_command(subparser, 'set-lvol-geometry', 'Enable or disable LVol geometry on the cluster.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--disable', help='Disable LVol geometry (default action is to enable it).', dest='disable', action='store_true')

    def init_cluster__event_alerts(self, subparser):
        subcommand = self.add_sub_command(subparser, 'event-alerts', 'Provisions the Grafana alert rules read from the cluster event log.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--disable', help='Remove the event log alert rules and the data source.', dest='disable', action='store_true')
        subcommand.add_argument('--log-limit', help='How many of the newest event log records each rule evaluation reads. Default: `1000`.', type=int, dest='log_limit')
        subcommand.add_argument('--interval', help='How often the rules run, as a Grafana duration. Default: `1m`.', type=str, dest='interval')
        subcommand.add_argument('--pending-period', help='How long a condition must hold before it notifies, as a Grafana duration. Default: `1m`.', type=str, dest='pending_period')
        subcommand.add_argument('--plugin-url', help='Where to fetch the Infinity data source plugin from.', type=str, dest='plugin_url')
        subcommand.add_argument('--plugin-preinstalled', help='The data source plugin is already in the Grafana image; do not download it.', dest='plugin_preinstalled', action='store_true')

    def init_cluster__switch_write_protection(self, subparser):
        subcommand = self.add_sub_command(subparser, 'switch-write-protection', 'Activate v2 distrib write protection cluster-wide.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list

    def init_cluster__change_name(self, subparser):
        subcommand = self.add_sub_command(subparser, 'change-name', 'Assigns or changes a name to a cluster')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('name', help='The new cluster name.', type=str)

    def init_cluster__migrate(self, subparser):
        subcommand = self.add_sub_command(subparser, 'migrate', 'Moves volumes online to another cluster in one step: migration-mode replication, then a short-freeze cutover per volume (a migration plan)')
        subcommand.add_argument('cluster_id', help='Source cluster id', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--target-cluster-id', help='Destination cluster id', type=str, dest='target_cluster_id', required=True).completer = self._completer_get_cluster_list
        subcommand.add_argument('--pool', help='Only the volumes of this pool (id). Default: every volume of the cluster.', type=str, dest='pool_id')
        subcommand.add_argument('--lvols', help='Only these volumes: comma-separated ids', type=str, dest='lvol_ids')
        subcommand.add_argument('--delete-source', help='Delete each source volume once its cutover completed', dest='delete_source', action='store_true')
        subcommand.add_argument('--interval-min', help='Replication cadence in minutes for volumes the plan starts. Default: `1`.', type=int, dest='interval_min')
        subcommand.add_argument('--dry-run', help='Show the selection, destination nodes and forecast without starting anything', dest='dry_run', action='store_true')
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')

    def init_cluster__migrate_status(self, subparser):
        subcommand = self.add_sub_command(subparser, 'migrate-status', 'Shows a migration plan\'s per-volume progress and completion forecast')
        subcommand.add_argument('plan_id', help='Migration plan id', type=str)
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')

    def init_cluster__migrate_list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'migrate-list', 'Lists the migration plans of a cluster')
        subcommand.add_argument('cluster_id', help='Source cluster id', type=str).completer = self._completer_get_cluster_list

    def init_cluster__migrate_cancel(self, subparser):
        subcommand = self.add_sub_command(subparser, 'migrate-cancel', 'Cancels a migration plan\'s cutovers that have not started freezing')
        subcommand.add_argument('plan_id', help='Migration plan id', type=str)

    def init_cluster__add_replication(self, subparser):
        subcommand = self.add_sub_command(subparser, 'add-replication', 'DEPRECATED: use replication-target-add and replication-policy-add. Assigns the single snapshot replication target cluster.')
        subcommand.add_argument('cluster_id', help='Cluster id', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('target_cluster_id', help='Target Cluster id', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--timeout', help='Snapshot replication network timeout', type=int, default=3600, dest='timeout')
        subcommand.add_argument('--target-pool', help='Target cluster pool ID or name', type=str, dest='target_pool')

    def init_cluster__replication_target_add(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-target-add', 'Adds a named replication destination to a cluster (several are allowed)')
        subcommand.add_argument('cluster_id', help='Source cluster id', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('name', help='Name of the replication target, unique per source cluster', type=str)
        subcommand.add_argument('target_cluster_id', help='Destination cluster id', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--target-pool', help='Pool on the destination cluster (ID or name). Stored as a UUID.', type=str, dest='target_pool')
        subcommand.add_argument('--timeout', help='Replication network timeout in seconds. Default: `600`.', type=int, dest='timeout')

    def init_cluster__replication_target_list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-target-list', 'Lists the replication targets of a cluster')
        subcommand.add_argument('--cluster-id', help='Source cluster id', type=str, dest='cluster_id').completer = self._completer_get_cluster_list
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')

    def init_cluster__replication_target_remove(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-target-remove', 'Removes a replication target. Refused while a policy still uses it.')
        subcommand.add_argument('target_id', help='Replication target id', type=str)

    def init_cluster__replication_target_failover(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-target-failover', 'Fails over EVERY volume replicating to this target (site loss)')
        subcommand.add_argument('target_id', help='Replication target id', type=str)
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')

    def init_cluster__replication_policy_add(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-policy-add', 'Adds a replication policy on a target, defining the replication cadence')
        subcommand.add_argument('cluster_id', help='Source cluster id', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('name', help='Name of the policy, unique per source cluster', type=str)
        subcommand.add_argument('--target', help='Replication target id or name', type=str, dest='target', required=True)
        subcommand.add_argument('--interval-min', help='Cadence: minutes between internal replication snapshots. 0 replicates user snapshots only. Default: `1`.', type=int, dest='interval_min')
        subcommand.add_argument('--mode', help='Replication mode. Default: `failover`.', type=str, dest='mode', choices=['failover','migration',])
        subcommand.add_argument('--keep', help='Replicated internal snapshots to retain on each side. Minimum (and default): `2`.', type=int, dest='keep_replicated')
        subcommand.add_argument('--retention-schedule', help='Tiered retention, e.g. `15m:2h,1h:11h,1d:7d` - one snapshot every 15 minutes for the last 2 hours, then hourly for 11 hours, then daily for 7 days. Snapshots older than the total span are pruned. Empty (default) keeps the flat --keep behaviour.', type=str, dest='retention_schedule')
        subcommand.add_argument('--rpo-target-sec', help='Declared recovery point objective in seconds. RPO compliance is computed against this target instead of the derived lag budget. Unset means no declared objective.', type=int, dest='rpo_target_seconds')
        subcommand.add_argument('--consistency-group', help='All volumes attached to this policy form ONE consistency group: they must share an LVS (creation pins them to it), cadence snapshots are taken as one frozen group, and fail-over generations resolve group-wide.', dest='consistency_group', action='store_true')

    def init_cluster__replication_policy_list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-policy-list', 'Lists the replication policies of a cluster')
        subcommand.add_argument('--cluster-id', help='Source cluster id', type=str, dest='cluster_id').completer = self._completer_get_cluster_list
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')

    def init_cluster__replication_policy_remove(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-policy-remove', 'Removes a replication policy. Refused while a volume still follows it.')
        subcommand.add_argument('policy_id', help='Replication policy id', type=str)

    def init_cluster__replication_policy_failover(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-policy-failover', 'Fails over EVERY volume following this policy')
        subcommand.add_argument('policy_id', help='Replication policy id', type=str)
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')

    def init_cluster__replication_policy_snapshot(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-policy-snapshot', 'Takes ONE crash-consistent snapshot of every volume in the policy\'s consistency group, as a new group generation')
        subcommand.add_argument('policy_id', help='Replication policy id (must be a consistency-group policy)', type=str)

    def init_cluster__sync_status(self, subparser):
        subcommand = self.add_sub_command(subparser, 'sync-status', 'Shows the sync-replication status of a sync-replication cluster: the aggregate (the worst over all lvstores) and one row per lvstore')
        subcommand.add_argument('cluster_id', help='Cluster id', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')


    def init_volume(self):
        subparser = self.add_command('volume', 'Logical Volume Commands', aliases=['lvol',])
        self.init_volume__add(subparser)
        self.init_volume__qos_set(subparser)
        self.init_volume__list(subparser)
        self.init_volume__get(subparser)
        self.init_volume__delete(subparser)
        self.init_volume__connect(subparser)
        self.init_volume__resize(subparser)
        self.init_volume__create_snapshot(subparser)
        self.init_volume__backup(subparser)
        self.init_volume__clone(subparser)
        if self.developer_mode:
            self.init_volume__move(subparser)
        self.init_volume__get_capacity(subparser)
        self.init_volume__get_io_stats(subparser)
        self.init_volume__check(subparser)
        self.init_volume__inflate(subparser)
        self.init_volume__replication_policy_set(subparser)
        self.init_volume__replication_policy_clear(subparser)
        self.init_volume__replication_relationship(subparser)
        self.init_volume__replication_start(subparser)
        self.init_volume__replication_commit(subparser)
        self.init_volume__replication_failback(subparser)
        self.init_volume__replication_stop(subparser)
        self.init_volume__replication_status(subparser)
        self.init_volume__replication_info(subparser)
        self.init_volume__replication_trigger(subparser)
        self.init_volume__sync_promote(subparser)
        self.init_volume__sync_demote(subparser)
        self.init_volume__sync_status(subparser)
        self.init_volume__suspend(subparser)
        self.init_volume__resume(subparser)
        self.init_volume__clone_lvol(subparser)
        self.init_volume__migrate(subparser)
        self.init_volume__migrate_continue(subparser)
        self.init_volume__migrate_list(subparser)
        self.init_volume__migrate_cancel(subparser)
        if self.developer_mode:
            self.init_volume__migrate_cleanup(subparser)
        self.init_volume__migrate_group_list(subparser)


    def init_volume__add(self, subparser):
        subcommand = self.add_sub_command(subparser, 'add', 'Adds a new logical volume.')
        subcommand.add_argument('name', help='The new logical volume name.', type=str)
        subcommand.add_argument('size', help='Logical volume size: 10M, 10G, 10(bytes).', type=size_type())
        subcommand.add_argument('pool', help='The storage pool id or name.', type=str)
        subcommand.add_argument('--snapshot', '-s', help='Make logical volume with snapshot capability. Default: `false`.', default=False, dest='snapshot', action='store_true')
        subcommand.add_argument('--max-size', help='The logical volume max size. Default: `1000T`.', type=size_type(), default='1000T', dest='max_size')
        subcommand.add_argument('--host-id', help='The primary storage node id or hostname.', type=str, dest='host_id')
        subcommand.add_argument('--encrypt', help='Use inline data encryption and decryption on the logical volume.', dest='encrypt', action='store_true')
        subcommand.add_argument('--crypto-key1', help='**Deprecated since: 26.2** Do not use this parameter: This has been replaced by internal or external KMS support. See https://docs.simplyblock.io/latest/usage/baremetal/encrypting/\n\nThe hex value of key1 to be used for logical volume encryption.', type=str, dest='crypto_key1')
        subcommand.add_argument('--crypto-key2', help='**Deprecated since: 26.2** Do not use this parameter: This has been replaced by internal or external KMS support. See https://docs.simplyblock.io/latest/usage/baremetal/encrypting/\n\nThe hex value of key2 to be used for logical volume encryption.', type=str, dest='crypto_key2')
        subcommand.add_argument('--max-rw-iops', help='Maximum Read Write IO Per Second.', type=int, dest='max_rw_iops')
        subcommand.add_argument('--max-rw-mbytes', help='Maximum Read Write Megabytes Per Second.', type=int, dest='max_rw_mbytes')
        subcommand.add_argument('--max-r-mbytes', help='Maximum Read Megabytes Per Second.', type=int, dest='max_r_mbytes')
        subcommand.add_argument('--max-w-mbytes', help='Maximum Write Megabytes Per Second.', type=int, dest='max_w_mbytes')
        subcommand.add_argument('--max-namespace-per-subsys', help='The maximum Namespace per subsystem. Default: `32`.', type=int, default=32, dest='max_namespace_per_subsys')
        if self.developer_mode:
            subcommand.add_argument('--distr-vuid', help='The (Dev) set vuid manually.', type=int, dest='distr_vuid')
        subcommand.add_argument('--ha-type', help='Logical volume HA type (single, ha), default is cluster HA type. Default: `default`.', type=str, default='default', dest='ha_type', choices=['single','default','ha',])
        subcommand.add_argument('--fabric', help='The transport fabric type (tcp or rdma). The cluster must support the chosen fabric. Default: `tcp`.', type=str, default='tcp', dest='fabric', choices=['tcp','rdma','tcp,rdma',])
        subcommand.add_argument('--lvol-priority-class', help='The logical volume priority class. Default: `0`.', type=int, default=0, dest='lvol_priority_class')
        subcommand.add_argument('--namespaced', help='Adds this LVol as a namespace on an existing subsystem of the same pool on the node (a subsystem is only ever shared by LVols of one pool and is filled up before the next one is opened); if none has a free namespace slot, a new subsystem is created. Default: `false`.', default=False, dest='namespaced', action=argparse.BooleanOptionalAction)
        if self.developer_mode:
            subcommand.add_argument('--uid', help='Set logical volume id.', type=str, dest='uid')
        subcommand.add_argument('--pvc-name', '--pvc_name', help='Set logical volume PVC name for k8s clients', type=str, dest='pvc_name')
        subcommand.add_argument('--data-chunks-per-stripe', help='The erasure coding schema parameter k (distributed raid). Default: `0`.', type=int, default=0, dest='ndcs')
        subcommand.add_argument('--parity-chunks-per-stripe', help='The erasure coding schema parameter n (distributed raid). Default: `0`.', type=int, default=0, dest='npcs')
        subcommand.add_argument('--replication-policy', help='Replication policy (id or name) to assign at create time. Configures replication for this volume.', type=str, dest='replication_policy')
        subcommand.add_argument('--consistency-group', help='Consistency group name to join at create time. The volume is pinned to the group\'s node/LVS; the first labeled volume pins the group.', type=str, dest='consistency_group')
        subcommand.add_argument('--replicate', help='Replicate LVol snapshot', dest='replicate', action='store_true')

    def init_volume__qos_set(self, subparser):
        subcommand = self.add_sub_command(subparser, 'qos-set', 'Changes QoS settings for an active logical volume.')
        subcommand.add_argument('volume_id', help='The logical volume id.', type=str)
        subcommand.add_argument('--max-rw-iops', help='Maximum Read Write IO Per Second.', type=int, dest='max_rw_iops')
        subcommand.add_argument('--max-rw-mbytes', help='Maximum Read Write Megabytes Per Second.', type=int, dest='max_rw_mbytes')
        subcommand.add_argument('--max-r-mbytes', help='Maximum Read Megabytes Per Second.', type=int, dest='max_r_mbytes')
        subcommand.add_argument('--max-w-mbytes', help='Maximum Write Megabytes Per Second.', type=int, dest='max_w_mbytes')

    def init_volume__list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'list', 'Lists logical volumes.')
        subcommand.add_argument('--cluster-id', help='List logical volumes in particular cluster.', type=str, dest='cluster_id')
        subcommand.add_argument('--pool', help='List logical volumes in particular pool id or name.', type=str, dest='pool')
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')
        subcommand.add_argument('--all', help='List soft deleted logical volumes.', dest='all', action='store_true')

    def init_volume__get(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get', 'Gets the logical volume details.')
        subcommand.add_argument('volume_id', help='The logical volume id or name.', type=str)
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')

    def init_volume__delete(self, subparser):
        subcommand = self.add_sub_command(subparser, 'delete', 'Deletes a logical volume.')
        subcommand.add_argument('volume_id', help='The logical volumes id.', type=str)
        subcommand.add_argument('--force', help='Force delete logical volume from the cluster.', dest='force', action='store_true')

    def init_volume__connect(self, subparser):
        subcommand = self.add_sub_command(subparser, 'connect', 'Gets the logical volume\'s NVMe/TCP connection string(s).')
        subcommand.add_argument('volume_id', help='The logical volume id.', type=str)
        subcommand.add_argument('--ctrl-loss-tmo', help='The control loss timeout for this volume.', type=int, dest='ctrl_loss_tmo')
        subcommand.add_argument('--host-nqn', help='Host NQN for DH-HMAC-CHAP authentication (required when volume has allowed hosts with secrets).', type=str, dest='host_nqn')
        subcommand.add_argument('--site', help='Site whose paths to print (sync-replication clusters only, optional): defaults to the site the volume\'s LVS is led from; only the paths of that site\'s triplet.', type=str, dest='site')

    def init_volume__resize(self, subparser):
        subcommand = self.add_sub_command(subparser, 'resize', 'Resizes a logical volume.')
        subcommand.add_argument('volume_id', help='The logical volume id.', type=str)
        subcommand.add_argument('size', help='New logical volume size size: 10M, 10G, 10(bytes).', type=size_type())

    def init_volume__create_snapshot(self, subparser):
        subcommand = self.add_sub_command(subparser, 'create-snapshot', 'Creates a snapshot from a logical volume.')
        subcommand.add_argument('volume_id', help='The logical volume id.', type=str)
        subcommand.add_argument('name', help='The snapshot name.', type=str)

    def init_volume__backup(self, subparser):
        subcommand = self.add_sub_command(subparser, 'backup', 'Creates a backup directly from a logical volume, snapshotting it first.')
        subcommand.add_argument('volume_id', help='The logical volume id.', type=str)

    def init_volume__clone(self, subparser):
        subcommand = self.add_sub_command(subparser, 'clone', 'Provisions a logical volumes from an existing snapshot.')
        subcommand.add_argument('snapshot_id', help='The snapshot id.', type=str)
        subcommand.add_argument('clone_name', help='The clone name.', type=str)
        subcommand.add_argument('--resize', help='New logical volume size: 10M, 10G, 10(bytes). Can only increase. Default: `0`.', type=size_type(), default='0', dest='resize')
        subcommand.add_argument('--namespaced', help='Adds this LVol as a namespace on an existing subsystem of the same pool on the node (a subsystem is only ever shared by LVols of one pool and is filled up before the next one is opened); if none has a free namespace slot, a new subsystem is created. Default: `true`.', default=True, dest='namespaced', action=argparse.BooleanOptionalAction)

    def init_volume__move(self, subparser):
        subcommand = self.add_sub_command(subparser, 'move', 'Moves a full copy of the logical volume between nodes.')
        subcommand.add_argument('volume_id', help='The logical volume id.', type=str)
        subcommand.add_argument('node_id', help='The destination node id.', type=str)
        subcommand.add_argument('--force', help='Force logical volume delete from source node.', dest='force', action='store_true')

    def init_volume__get_capacity(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-capacity', 'Gets a logical volume\'s capacity.')
        subcommand.add_argument('volume_id', help='The logical volume id.', type=str)
        subcommand.add_argument('--history', help='(XXdYYh), list history records (one for every 15 minutes) for XX days and YY hours (up to 10 days in total).', type=str, dest='history')

    def init_volume__get_io_stats(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-io-stats', 'Gets a logical volume\'s I/O statistics.')
        subcommand.add_argument('volume_id', help='The logical volume id.', type=str)
        subcommand.add_argument('--history', help='(XXdYYh), list history records (one for every 15 minutes) for XX days and YY hours (up to 10 days in total).', type=str, dest='history')
        subcommand.add_argument('--records', help='The number of records. Default: `20`.', type=int, default=20, dest='records')

    def init_volume__check(self, subparser):
        subcommand = self.add_sub_command(subparser, 'check', 'Checks a logical volume\'s health.')
        subcommand.add_argument('volume_id', help='The logical volume id.', type=str)

    def init_volume__inflate(self, subparser):
        subcommand = self.add_sub_command(subparser, 'inflate', 'Inflate a logical volume.')
        subcommand.add_argument('volume_id', help='The logical volume id.', type=str)

    def init_volume__replication_policy_set(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-policy-set', 'Puts a volume under a replication policy, or changes it (a change re-replicates in full)')
        subcommand.add_argument('volume_id', help='Logical volume id', type=str)
        subcommand.add_argument('policy', help='Replication policy id or name', type=str)

    def init_volume__replication_policy_clear(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-policy-clear', 'Takes a volume out of its replication policy, stopping replication and deleting the internal replication snapshots on both sides')
        subcommand.add_argument('volume_id', help='Logical volume id', type=str)

    def init_volume__replication_relationship(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-relationship', 'Shows the volume\'s counterpart on the other cluster (source to target volume id, and the reverse)')
        subcommand.add_argument('volume_id', help='Logical volume id', type=str)
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')

    def init_volume__replication_start(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-start', 'Start snapshot replication taken from lvol')
        subcommand.add_argument('lvol_id', help='Logical volume id', type=str)
        subcommand.add_argument('--replication-cluster-id', help='Cluster ID of the replication target cluster', type=str, dest='replication_cluster_id')
        subcommand.add_argument('--mode', help='Replication mode: \'failover\' (async DR, default) or \'migration\' (planned cutover)', type=str, dest='mode', choices=['failover','migration',])
        subcommand.add_argument('--interval-min', help='Interval in minutes for automatic internal snapshots (0 = none)', type=int, dest='interval_min')

    def init_volume__replication_commit(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-commit', 'Commit a migration/fail-back cutover: minimize delta then fail the client over to the target')
        subcommand.add_argument('lvol_id', help='Logical volume id', type=str)
        subcommand.add_argument('--delete-source', help='Delete the source volume once the cutover has completed (migration semantics)', dest='delete_source', action='store_true')

    def init_volume__replication_failback(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-failback', 'Configure fail-back of a failed-over volume to a source cluster (recovered = delta only; fresh = full). Cut over with replication-commit.')
        subcommand.add_argument('lvol_id', help='Failed-over logical volume id (currently on the target cluster)', type=str)
        subcommand.add_argument('--source-cluster-id', help='Fresh source cluster id. Omit to fail back (delta) to the recovered original source.', type=str, dest='source_cluster_id')

    def init_volume__replication_stop(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-stop', 'Stop snapshot replication taken from lvol')
        subcommand.add_argument('lvol_id', help='Logical volume id', type=str)

    def init_volume__replication_status(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-status', 'Lists replication status')
        subcommand.add_argument('cluster_id', help='Cluster UUID', type=str)

    def init_volume__replication_info(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-info', 'Show replication progress (time lag and outstanding data) for a volume')
        subcommand.add_argument('volume_id', help='Logical volume id or name', type=str)

    def init_volume__replication_trigger(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-trigger', 'Start replication for lvol')
        subcommand.add_argument('lvol_id', help='Logical volume id', type=str)

    def init_volume__sync_promote(self, subparser):
        subcommand = self.add_sub_command(subparser, 'sync-promote', 'Sync-replication clusters: promotes a volume on a site (planned leadership move, or a disaster fail-over with --force); prints the connection strings of that site once done')
        subcommand.add_argument('volume_id', help='The logical volume id.', type=str)
        subcommand.add_argument('--site', help='The site to promote the volume on.', type=str, dest='site', required=True)
        subcommand.add_argument('--force', help='Disaster fail-over: the site the volume is served from is lost.', dest='force', action='store_true')

    def init_volume__sync_demote(self, subparser):
        subcommand = self.add_sub_command(subparser, 'sync-demote', 'Sync-replication clusters: demotes (fences) a volume on a site. A no-op when the volume is not served there; refused while the replicas are not in sync.')
        subcommand.add_argument('volume_id', help='The logical volume id.', type=str)
        subcommand.add_argument('--site', help='The site to demote the volume on.', type=str, dest='site', required=True)

    def init_volume__sync_status(self, subparser):
        subcommand = self.add_sub_command(subparser, 'sync-status', 'Sync-replication clusters: shows the sync-replication status of a volume seen from a site (its role there and the cluster-wide state)')
        subcommand.add_argument('volume_id', help='The logical volume id.', type=str)
        subcommand.add_argument('--site', help='The site to look from.', type=str, dest='site', required=True)
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')

    def init_volume__suspend(self, subparser):
        subcommand = self.add_sub_command(subparser, 'suspend', 'Suspend lvol subsystems')
        subcommand.add_argument('lvol_id', help='Logical volume id', type=str)

    def init_volume__resume(self, subparser):
        subcommand = self.add_sub_command(subparser, 'resume', 'Resume lvol subsystems')
        subcommand.add_argument('lvol_id', help='Logical volume id', type=str)

    def init_volume__clone_lvol(self, subparser):
        subcommand = self.add_sub_command(subparser, 'clone-lvol', 'Create logical volume clone by taking a snapshot and then cloning it.')
        subcommand.add_argument('volume_id', help='The logical volume id.', type=str)
        subcommand.add_argument('clone_name', help='The new logical volume clone name.', type=str)

    def init_volume__migrate(self, subparser):
        subcommand = self.add_sub_command(subparser, 'migrate', 'Pre-create the target NVMe-oF subsystem for a volume migration. Returns a migration ID (or group ID with --batch) and NVMe connect strings (inaccessible ANA state). Connect the client, then run migrate-continue.')
        subcommand.add_argument('volume_id', help='The volume ID to migrate. With --batch, any member of the shared-namespace subsystem.', type=str)
        subcommand.add_argument('target_node_id', help='The target storage node ID.', type=str)
        subcommand.add_argument('--ctrl-loss-tmo', help='NVMe ctrl-loss-tmo in seconds. Default: `3600`.', type=int, default=3600, dest='ctrl_loss_tmo')
        subcommand.add_argument('--host-nqn', help='Host NQN for DH-HMAC-CHAP authentication (required when volume has allowed hosts).', type=str, dest='host_nqn')
        subcommand.add_argument('--batch', help='Migrate all lvols sharing the same NVMe-oF subsystem as a coordinated group.', dest='batch', action='store_true')

    def init_volume__migrate_continue(self, subparser):
        subcommand = self.add_sub_command(subparser, 'migrate-continue', 'Advance a pre-created migration to the snapshot-copy phase and launch the task runner.')
        subcommand.add_argument('migration_id', help='The migration ID returned by migrate (or group ID with --batch).', type=str)
        subcommand.add_argument('--max-retries', help='Maximum retry attempts before aborting. Default: `10`.', type=int, default=10, dest='max_retries')
        subcommand.add_argument('--deadline', help='Migration deadline in seconds (0 = no deadline). Default: `14400`.', type=int, default=14400, dest='deadline_seconds')
        subcommand.add_argument('--batch', help='ID is a batch migration group ID.', dest='batch', action='store_true')
        subcommand.add_argument('--retry-on-failure', help='If this migration ends in failure, automatically start a brand-new migration (full precreate + start) for the same volume/target once preconditions are met again (no rebalancing, source and target both online).', dest='retry_on_failure', action='store_true')

    def init_volume__migrate_list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'migrate-list', 'List volume migrations.')
        subcommand.add_argument('--cluster-id', help='Filter by cluster id.', type=str, dest='cluster_id')
        subcommand.add_argument('--json', help='Print output in json format.', dest='json', action='store_true')

    def init_volume__migrate_cancel(self, subparser):
        subcommand = self.add_sub_command(subparser, 'migrate-cancel', 'Cancel an active volume migration.')
        subcommand.add_argument('migration_id', help='The migration id (or group ID with --batch).', type=str)
        subcommand.add_argument('--batch', help='ID is a batch migration group ID.', dest='batch', action='store_true')

    def init_volume__migrate_cleanup(self, subparser):
        subcommand = self.add_sub_command(subparser, 'migrate-cleanup', 'Idempotently remove all objects a migration created on the target. Safe to run at any time; already-removed objects are reported as not_found.')
        subcommand.add_argument('migration_id', help='The migration id.', type=str)

    def init_volume__migrate_group_list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'migrate-group-list', 'List batch (shared-namespace) migration groups.')
        subcommand.add_argument('--cluster-id', help='Filter by cluster ID.', type=str, dest='cluster_id')
        subcommand.add_argument('--json', help='Print output in JSON format.', dest='json', action='store_true')


    def init_control_plane(self):
        subparser = self.add_command('control-plane', 'Control Plane Commands', aliases=['cp','mgmt',])
        self.init_control_plane__add(subparser)
        self.init_control_plane__status(subparser)
        self.init_control_plane__set_leader_site(subparser)
        self.init_control_plane__takeover(subparser)
        self.init_control_plane__list(subparser)
        self.init_control_plane__remove(subparser)


    def init_control_plane__add(self, subparser):
        subcommand = self.add_sub_command(subparser, 'add', 'Adds a control plane to the cluster (local run).')
        subcommand.add_argument('cluster_ip', help='The cluster IP address.', type=str)
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str)
        subcommand.add_argument('cluster_secret', help='The cluster secret.', type=SecretStr)
        subcommand.add_argument('--ifname', help='The management interface name.', type=str, dest='ifname')
        subcommand.add_argument('--mgmt-ip', help='Management IP address to use for the node (e.g., 192.168.1.10).', type=str, dest='mgmt_ip')
        subcommand.add_argument('--mode', help='The environment to deploy management services. Default: `docker`.', type=str, default='docker', dest='mode', choices=['docker','kubernetes',])
        subcommand.add_argument('--alerting-config-path', help='Path to the YAML alerting configuration file. Takes precedence over --contact-point.', type=str, dest='alerting_config_path')
        subcommand.add_argument('--site', help='Stretched control plane: the site this control plane runs in (required on a cluster created with --stretched-control-plane, refused otherwise).', type=str, dest='site')
        subcommand.add_argument('--api-endpoint', help='Stretched control plane: this site\'s API endpoint (https://host:port), where the other site\'s standby control plane redirects mutating calls.', type=str, dest='api_endpoint')

    def init_control_plane__status(self, subparser):
        subcommand = self.add_sub_command(subparser, 'status', 'Stretched control plane: the mode of this control plane, the lease, and the readiness of every site for a leadership move.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')

    def init_control_plane__set_leader_site(self, subparser):
        subcommand = self.add_sub_command(subparser, 'set-leader-site', 'Stretched control plane: the planned leadership move. Refused while a readiness gate of the site is red (FoundationDB region lag, nodes not online, the site recorded lost, a site activation, sync replication not settled, tasks running) unless --force.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('site', help='The site whose control plane should lead.', type=str)
        subcommand.add_argument('--force', help='Move even while a readiness gate is red (audited).', dest='force', action='store_true')

    def init_control_plane__takeover(self, subparser):
        subcommand = self.add_sub_command(subparser, 'takeover', 'Stretched control plane: the unplanned leadership move after the leading site is down. Probes the site declared down and refuses while anything there answers. FoundationDB must answer on the surviving site (after the FDB recovery when the coordinator majority was lost with the leader).')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str).completer = self._completer_get_cluster_list
        subcommand.add_argument('--site', help='The surviving site, which takes the lead.', type=str, dest='site', required=True)
        subcommand.add_argument('--confirm-site-down', help='The leading site confirmed down out of band (power, console, provider status).', type=str, dest='confirm_site_down', required=True)

    def init_control_plane__list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'list', 'Lists all control plane nodes.')
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')

    def init_control_plane__remove(self, subparser):
        subcommand = self.add_sub_command(subparser, 'remove', 'Removes a control plane node.')
        subcommand.add_argument('node_id', help='The control plane node id.', type=str)


    def init_storage_pool(self):
        subparser = self.add_command('storage-pool', 'Storage Pool Commands', aliases=['pool',])
        self.init_storage_pool__add(subparser)
        self.init_storage_pool__set(subparser)
        self.init_storage_pool__list(subparser)
        self.init_storage_pool__get(subparser)
        self.init_storage_pool__delete(subparser)
        self.init_storage_pool__enable(subparser)
        self.init_storage_pool__disable(subparser)
        self.init_storage_pool__get_capacity(subparser)
        self.init_storage_pool__get_io_stats(subparser)
        self.init_storage_pool__add_host(subparser)
        self.init_storage_pool__remove_host(subparser)


    def init_storage_pool__add(self, subparser):
        subcommand = self.add_sub_command(subparser, 'add', 'Adds a new storage pool.')
        subcommand.add_argument('name', help='The new pool name.', type=str)
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str)
        subcommand.add_argument('--pool-max', help='Pool maximum size: 20M, 20G, 0. Default: `0`.', type=size_type(), default='0', dest='pool_max')
        subcommand.add_argument('--lvol-max', help='Logical volume maximum size: 20M, 20G, 0. Default: `0`.', type=size_type(), default='0', dest='lvol_max')
        subcommand.add_argument('--max-rw-iops', help='Maximum Read Write IO Per Second.', type=int, dest='max_rw_iops')
        subcommand.add_argument('--max-rw-mbytes', help='Maximum Read Write Megabytes Per Second.', type=int, dest='max_rw_mbytes')
        subcommand.add_argument('--max-r-mbytes', help='Maximum Read Megabytes Per Second.', type=int, dest='max_r_mbytes')
        subcommand.add_argument('--max-w-mbytes', help='Maximum Write Megabytes Per Second.', type=int, dest='max_w_mbytes')
        subcommand.add_argument('--qos-host', help='The node id for QoS pool.', type=str, dest='qos_host', required=False)
        subcommand.add_argument('--dhchap', help='Enable DH-HMAC-CHAP authentication for all volumes in the pool.', default=False, dest='dhchap', action='store_true')

    def init_storage_pool__set(self, subparser):
        subcommand = self.add_sub_command(subparser, 'set', 'Sets a storage pool\'s attributes.')
        subcommand.add_argument('pool_id', help='The storage pool id.', type=str)
        subcommand.add_argument('--pool-max', help='Pool maximum size: 20M, 20G.', type=size_type(), dest='pool_max')
        subcommand.add_argument('--lvol-max', help='Logical volume maximum size: 20M, 20G.', type=size_type(), dest='lvol_max')
        subcommand.add_argument('--max-rw-iops', help='Maximum Read Write IO Per Second.', type=int, dest='max_rw_iops')
        subcommand.add_argument('--max-rw-mbytes', help='Maximum Read Write Megabytes Per Second.', type=int, dest='max_rw_mbytes')
        subcommand.add_argument('--max-r-mbytes', help='Maximum Read Megabytes Per Second.', type=int, dest='max_r_mbytes')
        subcommand.add_argument('--max-w-mbytes', help='Maximum Write Megabytes Per Second.', type=int, dest='max_w_mbytes')

    def init_storage_pool__list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'list', 'Lists all storage pools.')
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')
        subcommand.add_argument('--cluster-id', help='The cluster id.', type=str, dest='cluster_id')

    def init_storage_pool__get(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get', 'Gets a storage pool\'s details.')
        subcommand.add_argument('pool_id', help='The storage pool id.', type=str)
        subcommand.add_argument('--json', help='Print outputs in json format.', dest='json', action='store_true')

    def init_storage_pool__delete(self, subparser):
        subcommand = self.add_sub_command(subparser, 'delete', 'Deletes a storage pool.')
        subcommand.add_argument('pool_id', help='The storage pool id.', type=str)

    def init_storage_pool__enable(self, subparser):
        subcommand = self.add_sub_command(subparser, 'enable', 'Set a storage pool\'s status to Active.')
        subcommand.add_argument('pool_id', help='The storage pool id.', type=str)

    def init_storage_pool__disable(self, subparser):
        subcommand = self.add_sub_command(subparser, 'disable', 'Sets a storage pool\'s status to Inactive.')
        subcommand.add_argument('pool_id', help='The storage pool id.', type=str)

    def init_storage_pool__get_capacity(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-capacity', 'Gets a storage pool\'s capacity.')
        subcommand.add_argument('pool_id', help='The storage pool id.', type=str)

    def init_storage_pool__get_io_stats(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get-io-stats', 'Gets a storage pool\'s I/O statistics.')
        subcommand.add_argument('pool_id', help='The storage pool id.', type=str)
        subcommand.add_argument('--history', help='(XXdYYh), list history records (one for every 15 minutes) for XX days and YY hours (up to 10 days in total).', type=str, dest='history')
        subcommand.add_argument('--records', help='The number of records. Default: `20`.', type=int, default=20, dest='records')

    def init_storage_pool__add_host(self, subparser):
        subcommand = self.add_sub_command(subparser, 'add-host', 'Add an allowed host NQN to a storage pool.')
        subcommand.add_argument('pool_id', help='The storage pool id.', type=str)
        subcommand.add_argument('host_nqn', help='The host NQN to allow access.', type=str)

    def init_storage_pool__remove_host(self, subparser):
        subcommand = self.add_sub_command(subparser, 'remove-host', 'Remove an allowed host NQN from a storage pool.')
        subcommand.add_argument('pool_id', help='The storage pool id.', type=str)
        subcommand.add_argument('host_nqn', help='The host NQN to remove.', type=str)


    def init_snapshot(self):
        subparser = self.add_command('snapshot', 'Snapshot Commands')
        self.init_snapshot__add(subparser)
        self.init_snapshot__list(subparser)
        self.init_snapshot__delete(subparser)
        self.init_snapshot__check(subparser)
        self.init_snapshot__clone(subparser)
        self.init_snapshot__replication_status(subparser)
        self.init_snapshot__delete_replication_only(subparser)
        self.init_snapshot__get(subparser)
        if self.developer_mode:
            self.init_snapshot__set(subparser)
        self.init_snapshot__backup(subparser)


    def init_snapshot__add(self, subparser):
        subcommand = self.add_sub_command(subparser, 'add', 'Creates a new snapshot.')
        subcommand.add_argument('volume_id', help='The logical volume id.', type=str)
        subcommand.add_argument('name', help='The new snapshot name.', type=str)

    def init_snapshot__list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'list', 'Lists all snapshots.')
        subcommand.add_argument('--lvol-id', '-l', help='List snapshots for a specific logical volume.', type=str, dest='lvol_id', required=False)
        subcommand.add_argument('--node-id', '-n', help='List snapshots for a specific node uuid', type=str, dest='node_id', required=False)
        subcommand.add_argument('--pool', '-p', help='List snapshots in particular pool id or name.', type=str, dest='pool')
        subcommand.add_argument('--cluster-id', '-c', help='Filter snapshots by cluster UUID', type=str, dest='cluster_id', required=False)
        subcommand.add_argument('--consistency-group', '-g', help='Filter snapshots to one consistency group (id or uuid).', type=str, dest='consistency_group', required=False)
        subcommand.add_argument('--with-details', '-w', help='List snapshots with replicate and chaining details', dest='with_details', action='store_true')
        subcommand.add_argument('--json', '-j', help='List snapshots in JSON format', dest='json', action='store_true')

    def init_snapshot__delete(self, subparser):
        subcommand = self.add_sub_command(subparser, 'delete', 'Deletes a snapshot.')
        subcommand.add_argument('snapshot_id', help='The snapshot id.', type=str)
        subcommand.add_argument('--force', help='Force remove.', dest='force', action='store_true')

    def init_snapshot__check(self, subparser):
        subcommand = self.add_sub_command(subparser, 'check', 'Check a snapshot health')
        subcommand.add_argument('snapshot_id', help='Snapshot id', type=str)

    def init_snapshot__clone(self, subparser):
        subcommand = self.add_sub_command(subparser, 'clone', 'Provisions a new logical volume from an existing snapshot.')
        subcommand.add_argument('snapshot_id', help='The snapshot id.', type=str)
        subcommand.add_argument('lvol_name', help='The logical volume name.', type=str)
        subcommand.add_argument('--resize', help='New logical volume size: 10M, 10G, 10(bytes). Can only increase. Default: `0`.', type=size_type(), default='0', dest='resize')
        subcommand.add_argument('--namespaced', help='Adds this LVol as a namespace on an existing subsystem of the same pool on the node (a subsystem is only ever shared by LVols of one pool and is filled up before the next one is opened); if none has a free namespace slot, a new subsystem is created. Default: `true`.', default=True, dest='namespaced', action=argparse.BooleanOptionalAction)

    def init_snapshot__replication_status(self, subparser):
        subcommand = self.add_sub_command(subparser, 'replication-status', 'Lists snapshots replication status')
        subcommand.add_argument('cluster_id', help='Cluster UUID', type=str)

    def init_snapshot__delete_replication_only(self, subparser):
        subcommand = self.add_sub_command(subparser, 'delete-replication-only', 'Delete replicated version of a snapshot')
        subcommand.add_argument('snapshot_id', help='Snapshot UUID', type=str)

    def init_snapshot__get(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get', 'Gets a snapshot information')
        subcommand.add_argument('snapshot_id', help='Snapshot UUID', type=str)

    def init_snapshot__set(self, subparser):
        subcommand = self.add_sub_command(subparser, 'set', 'set snapshot db value')
        subcommand.add_argument('snapshot_id', help='snapshot id', type=str)
        subcommand.add_argument('attr_name', help='attr_name', type=str)
        subcommand.add_argument('attr_value', help='attr_value', type=str)

    def init_snapshot__backup(self, subparser):
        subcommand = self.add_sub_command(subparser, 'backup', 'Create an S3 backup of an existing snapshot.')
        subcommand.add_argument('snapshot_id', help='The snapshot id.', type=str)


    def init_consistency_group(self):
        subparser = self.add_command('consistency-group', 'Consistency Group Commands', aliases=['cg',])
        self.init_consistency_group__list(subparser)
        self.init_consistency_group__members(subparser)
        self.init_consistency_group__delete(subparser)
        self.init_consistency_group__add_member(subparser)
        self.init_consistency_group__remove_member(subparser)
        self.init_consistency_group__snapshot_take(subparser)
        self.init_consistency_group__snapshot_list(subparser)
        self.init_consistency_group__snapshot_delete(subparser)
        self.init_consistency_group__clone(subparser)
        self.init_consistency_group__backup_create(subparser)


    def init_consistency_group__list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'list', 'List the cluster\'s consistency groups.')
        subcommand.add_argument('cluster_id', help='Cluster UUID.', type=str)
        subcommand.add_argument('--json', '-j', help='Print output in JSON format.', dest='json', action='store_true')

    def init_consistency_group__members(self, subparser):
        subcommand = self.add_sub_command(subparser, 'members', 'List the current members of a consistency group.')
        subcommand.add_argument('group_id', help='Consistency group id (or uuid).', type=str)
        subcommand.add_argument('--json', '-j', help='Print output in JSON format.', dest='json', action='store_true')

    def init_consistency_group__delete(self, subparser):
        subcommand = self.add_sub_command(subparser, 'delete', 'Delete an EMPTY consistency group (refused while it still has a current member). Frees the name so the next fail-over/fail-back hand-off mints a fresh, correctly node-pinned group instead of reusing a stale record.')
        subcommand.add_argument('group_id', help='Consistency group id (or uuid).', type=str)

    def init_consistency_group__add_member(self, subparser):
        subcommand = self.add_sub_command(subparser, 'add-member', 'Join an EXISTING volume to a consistency group. The volume must live on the group\'s pinned node/LVS and in the members\' storage pool; a volume that once left the group cannot rejoin (membership is one-way).')
        subcommand.add_argument('group_id', help='Consistency group id (or uuid).', type=str)
        subcommand.add_argument('lvol_id', help='The logical volume id to join.', type=str)

    def init_consistency_group__remove_member(self, subparser):
        subcommand = self.add_sub_command(subparser, 'remove-member', 'Detach a member from a consistency group: closes its epoch one-way, preserving its snapshots in prior generations. The volume itself is untouched.')
        subcommand.add_argument('group_id', help='Consistency group id (or uuid).', type=str)
        subcommand.add_argument('lvol_id', help='The logical volume id to detach.', type=str)

    def init_consistency_group__snapshot_take(self, subparser):
        subcommand = self.add_sub_command(subparser, 'snapshot-take', 'Take ONE crash-consistent snapshot generation across every current member.')
        subcommand.add_argument('group_id', help='Consistency group id (or uuid).', type=str)

    def init_consistency_group__snapshot_list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'snapshot-list', 'List a consistency group\'s snapshot generations with expected-versus-present member counts.')
        subcommand.add_argument('group_id', help='Consistency group id (or uuid).', type=str)
        subcommand.add_argument('--json', '-j', help='Print output in JSON format.', dest='json', action='store_true')

    def init_consistency_group__snapshot_delete(self, subparser):
        subcommand = self.add_sub_command(subparser, 'snapshot-delete', 'Delete one generation and all its member snapshots; never the group.')
        subcommand.add_argument('group_id', help='Consistency group id (or uuid).', type=str)
        subcommand.add_argument('seq', help='The generation number (group_seq) to delete.', type=int)

    def init_consistency_group__clone(self, subparser):
        subcommand = self.add_sub_command(subparser, 'clone', 'Clone every member snapshot of a generation into a new volume, optionally forming a new group.')
        subcommand.add_argument('group_id', help='Consistency group id (or uuid).', type=str)
        subcommand.add_argument('seq', help='The generation number (group_seq) to clone.', type=int)
        subcommand.add_argument('--into', help='Name of the new consistency group to form from the clones. When omitted, the clones are independent volumes.', type=str, dest='into', required=False)

    def init_consistency_group__backup_create(self, subparser):
        subcommand = self.add_sub_command(subparser, 'backup-create', 'Back up one generation of a consistency group to S3 as one all-or-nothing unit. Takes a fresh crash-consistent generation unless --group-seq names an existing one.')
        subcommand.add_argument('group_id', help='Consistency group id (or uuid).', type=str)
        subcommand.add_argument('--group-seq', help='Back up an existing generation by its sequence number. Omit to take a fresh generation.', type=int, dest='group_seq')


    def init_backup(self):
        subparser = self.add_command('backup', 'Backup Commands')
        self.init_backup__list(subparser)
        self.init_backup__delete(subparser)
        self.init_backup__delete_backup(subparser)
        self.init_backup__restore(subparser)
        self.init_backup__export(subparser)
        self.init_backup__discover(subparser)
        self.init_backup__import(subparser)
        self.init_backup__policy_add(subparser)
        self.init_backup__policy_remove(subparser)
        self.init_backup__policy_list(subparser)
        self.init_backup__policy_attach(subparser)
        self.init_backup__policy_detach(subparser)


    def init_backup__list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'list', 'List all backups.')
        subcommand.add_argument('--cluster-id', help='The cluster id.', type=str, dest='cluster_id')
        subcommand.add_argument('--all', help='Also show merged backups, hidden by default.', dest='all', action='store_true')

    def init_backup__delete(self, subparser):
        subcommand = self.add_sub_command(subparser, 'delete', 'Delete all backups for a logical volume.')
        subcommand.add_argument('lvol_id', help='The logical volume id.', type=str)

    def init_backup__delete_backup(self, subparser):
        subcommand = self.add_sub_command(subparser, 'delete-backup', 'Delete one backup. A backup nothing chains against is deleted; one something chains against is merged into that successor instead.')
        subcommand.add_argument('backup_id', help='The backup id.', type=str)

    def init_backup__restore(self, subparser):
        subcommand = self.add_sub_command(subparser, 'restore', 'Restore a backup to a new logical volume.')
        subcommand.add_argument('backup_id', help='The volume backup id.', type=str)
        subcommand.add_argument('--lvol', help='The new logical volume name.', type=str, dest='lvol_name', required=True)
        subcommand.add_argument('--pool', help='The target pool name or id.', type=str, dest='pool', required=True)
        subcommand.add_argument('--node', help='The target storage node id.', type=str, dest='node')
        subcommand.add_argument('--access-key-id', help='Access key for the backup\'s bucket, when it is not this cluster\'s own.', type=SecretStr, dest='access_key_id')
        subcommand.add_argument('--secret-access-key', help='Secret key for the backup\'s bucket, when it is not this cluster\'s own.', type=SecretStr, dest='secret_access_key')

    def init_backup__export(self, subparser):
        subcommand = self.add_sub_command(subparser, 'export', 'Export backup metadata to a JSON file for cross-cluster restore.')
        subcommand.add_argument('--cluster-id', help='The cluster id.', type=str, dest='cluster_id')
        subcommand.add_argument('--backup-id', help='Export the chain ending at this backup and nothing else, which is the unit a restore needs.', type=str, dest='backup_id')
        subcommand.add_argument('--lvol', help='Filter exports to a specific logical volume name.', type=str, dest='lvol_name')
        subcommand.add_argument('-o', '--output', help='The output file path.', type=str, dest='output')

    def init_backup__discover(self, subparser):
        subcommand = self.add_sub_command(subparser, 'discover', 'List the backups a bucket contains, reading its manifests. Needs no cluster.')
        subcommand.add_argument('--bucket', help='The bucket holding the backups.', type=str, dest='bucket', required=True)
        subcommand.add_argument('--region', help='The bucket\'s region. Omit to let the AWS SDK resolve it.', type=str, dest='region')
        subcommand.add_argument('--endpoint', help='Endpoint of an S3-compatible store, e.g. http://minio:9000. Omit for AWS.', type=str, dest='endpoint')
        subcommand.add_argument('--access-key-id', help='Access key for the bucket. Omit to use the node\'s instance role.', type=SecretStr, dest='access_key_id')
        subcommand.add_argument('--secret-access-key', help='Secret key for the bucket. Omit to use the node\'s instance role.', type=SecretStr, dest='secret_access_key')
        subcommand.add_argument('--no-verify-tls', help='Skip certificate verification for the endpoint.', dest='no_verify_tls', action='store_true')
        subcommand.add_argument('--path-style', help='Use path-style addressing, as MinIO and most S3-compatible stores need.', dest='path_style', action='store_true')

    def init_backup__import(self, subparser):
        subcommand = self.add_sub_command(subparser, 'import', 'Register the backups held in a bucket into this cluster.')
        subcommand.add_argument('--cluster-id', help='The target cluster to import into (required for cross-cluster restore).', type=str, dest='cluster_id')
        subcommand.add_argument('--bucket', help='Import every backup in this bucket. Give this or --from-file, not both.', type=str, dest='bucket')
        subcommand.add_argument('--from-file', help='Import the backups in this file, from \'backup export\'. It records which bucket each one lives in, so --bucket is neither needed nor accepted.', type=str, dest='from_file')
        subcommand.add_argument('--region', help='The bucket\'s region. Omit to let the AWS SDK resolve it.', type=str, dest='region')
        subcommand.add_argument('--endpoint', help='Endpoint of an S3-compatible store, e.g. http://minio:9000. Omit for AWS.', type=str, dest='endpoint')
        subcommand.add_argument('--access-key-id', help='Access key for the bucket. Omit to use the node\'s instance role.', type=SecretStr, dest='access_key_id')
        subcommand.add_argument('--secret-access-key', help='Secret key for the bucket. Omit to use the node\'s instance role.', type=SecretStr, dest='secret_access_key')
        subcommand.add_argument('--no-verify-tls', help='Skip certificate verification for the endpoint.', dest='no_verify_tls', action='store_true')
        subcommand.add_argument('--path-style', help='Use path-style addressing, as MinIO and most S3-compatible stores need.', dest='path_style', action='store_true')

    def init_backup__policy_add(self, subparser):
        subcommand = self.add_sub_command(subparser, 'policy-add', 'Create a new backup policy.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str)
        subcommand.add_argument('name', help='The policy name.', type=str)
        subcommand.add_argument('--versions', help='The maximum number of backup versions.', type=int, dest='versions')
        subcommand.add_argument('--age', help='Maximum backup age (e.g. 2d, 12h, 1w).', type=str, dest='age')
        subcommand.add_argument('--schedule', help='Auto-backup schedule as space-separated tiers: "15m,4 60m,11 24h,7" (interval,keep_count per tier).', type=str, dest='schedule')

    def init_backup__policy_remove(self, subparser):
        subcommand = self.add_sub_command(subparser, 'policy-remove', 'Remove a backup policy.')
        subcommand.add_argument('policy_id', help='The backup policy id.', type=str)

    def init_backup__policy_list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'policy-list', 'List all backup policies.')
        subcommand.add_argument('--cluster-id', help='The cluster id.', type=str, dest='cluster_id')

    def init_backup__policy_attach(self, subparser):
        subcommand = self.add_sub_command(subparser, 'policy-attach', 'Attach a backup policy to a storage pool or logical volume.')
        subcommand.add_argument('policy_id', help='The backup policy id.', type=str)
        subcommand.add_argument('target_type', help='The target type.', type=str, choices=['pool','lvol',])
        subcommand.add_argument('target_id', help='The target id (storage pool or logical volume id).', type=str)

    def init_backup__policy_detach(self, subparser):
        subcommand = self.add_sub_command(subparser, 'policy-detach', 'Detach a backup policy from a storage pool or logical volume.')
        subcommand.add_argument('policy_id', help='The backup policy id.', type=str)
        subcommand.add_argument('target_type', help='The target type.', type=str, choices=['pool','lvol',])
        subcommand.add_argument('target_id', help='The target id (storage pool or logical volume id).', type=str)


    def init_group_backup(self):
        subparser = self.add_command('group-backup', 'Consistency-group backup commands', aliases=['gb',])
        self.init_group_backup__list(subparser)
        self.init_group_backup__get(subparser)
        self.init_group_backup__restore(subparser)
        self.init_group_backup__delete(subparser)
        self.init_group_backup__export(subparser)
        self.init_group_backup__discover(subparser)
        self.init_group_backup__import(subparser)


    def init_group_backup__list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'list', 'List the cluster\'s consistency-group backups.')
        subcommand.add_argument('cluster_id', help='Cluster UUID.', type=str)
        subcommand.add_argument('--json', '-j', help='Print output in JSON format.', dest='json', action='store_true')

    def init_group_backup__get(self, subparser):
        subcommand = self.add_sub_command(subparser, 'get', 'Show one consistency-group backup and its members.')
        subcommand.add_argument('group_backup_id', help='Group backup id (or uuid).', type=str)
        subcommand.add_argument('--json', '-j', help='Print output in JSON format.', dest='json', action='store_true')

    def init_group_backup__restore(self, subparser):
        subcommand = self.add_sub_command(subparser, 'restore', 'Restore a consistency-group backup into a NEW consistency group, all-or-nothing. Each member volume recovers asynchronously.')
        subcommand.add_argument('group_backup_id', help='Group backup id (or uuid).', type=str)
        subcommand.add_argument('--name', help='Name of the NEW consistency group to form from the restored volumes. Must not already exist.', type=str, dest='into_group_name', required=True)
        subcommand.add_argument('--pool', help='The target pool name or id.', type=str, dest='pool', required=True)
        subcommand.add_argument('--node', help='The target storage node id. Omit to auto-select; every member is pinned to one store.', type=str, dest='node')
        subcommand.add_argument('--access-key-id', help='Access key for the backup\'s bucket, when it is not this cluster\'s own.', type=SecretStr, dest='access_key_id')
        subcommand.add_argument('--secret-access-key', help='Secret key for the backup\'s bucket, when it is not this cluster\'s own.', type=SecretStr, dest='secret_access_key')

    def init_group_backup__delete(self, subparser):
        subcommand = self.add_sub_command(subparser, 'delete', 'Delete a consistency-group backup: its group manifest and record. Its member backups are retired: merged into the copy of the next generation while that chains against them, deleted once nothing does.')
        subcommand.add_argument('group_backup_id', help='Group backup id (or uuid).', type=str)

    def init_group_backup__export(self, subparser):
        subcommand = self.add_sub_command(subparser, 'export', 'Export a consistency-group backup\'s manifests as a unit, to a JSON file for cross-cluster restore.')
        subcommand.add_argument('group_backup_id', help='Group backup id (or uuid).', type=str)
        subcommand.add_argument('--cluster-id', help='The cluster id.', type=str, dest='cluster_id')
        subcommand.add_argument('-o', '--output', help='The output file path.', type=str, dest='output')

    def init_group_backup__discover(self, subparser):
        subcommand = self.add_sub_command(subparser, 'discover', 'List the consistency-group backups a bucket contains, reading its group manifests. Needs no cluster.')
        subcommand.add_argument('--bucket', help='The bucket holding the group backups.', type=str, dest='bucket', required=True)
        subcommand.add_argument('--region', help='The bucket\'s region. Omit to let the AWS SDK resolve it.', type=str, dest='region')
        subcommand.add_argument('--endpoint', help='Endpoint of an S3-compatible store, e.g. http://minio:9000. Omit for AWS.', type=str, dest='endpoint')
        subcommand.add_argument('--access-key-id', help='Access key for the bucket. Omit to use the node\'s instance role.', type=SecretStr, dest='access_key_id')
        subcommand.add_argument('--secret-access-key', help='Secret key for the bucket. Omit to use the node\'s instance role.', type=SecretStr, dest='secret_access_key')
        subcommand.add_argument('--no-verify-tls', help='Skip certificate verification for the endpoint.', dest='no_verify_tls', action='store_true')
        subcommand.add_argument('--path-style', help='Use path-style addressing, as MinIO and most S3-compatible stores need.', dest='path_style', action='store_true')

    def init_group_backup__import(self, subparser):
        subcommand = self.add_sub_command(subparser, 'import', 'Register the consistency-group backups held in a bucket, or in an export file, into this cluster.')
        subcommand.add_argument('--cluster-id', help='The target cluster to import into (required for cross-cluster restore).', type=str, dest='cluster_id')
        subcommand.add_argument('--bucket', help='Import every group backup in this bucket. Give this or --from-file, not both.', type=str, dest='bucket')
        subcommand.add_argument('--from-file', help='Import the group backup in this file, from \'group-backup export\'. It records which bucket its members live in, so --bucket is neither needed nor accepted.', type=str, dest='from_file')
        subcommand.add_argument('--region', help='The bucket\'s region. Omit to let the AWS SDK resolve it.', type=str, dest='region')
        subcommand.add_argument('--endpoint', help='Endpoint of an S3-compatible store, e.g. http://minio:9000. Omit for AWS.', type=str, dest='endpoint')
        subcommand.add_argument('--access-key-id', help='Access key for the bucket. Omit to use the node\'s instance role.', type=SecretStr, dest='access_key_id')
        subcommand.add_argument('--secret-access-key', help='Secret key for the bucket. Omit to use the node\'s instance role.', type=SecretStr, dest='secret_access_key')
        subcommand.add_argument('--no-verify-tls', help='Skip certificate verification for the endpoint.', dest='no_verify_tls', action='store_true')
        subcommand.add_argument('--path-style', help='Use path-style addressing, as MinIO and most S3-compatible stores need.', dest='path_style', action='store_true')


    def init_qos(self):
        subparser = self.add_command('qos', 'QoS Commands')
        self.init_qos__add(subparser)
        self.init_qos__list(subparser)
        self.init_qos__delete(subparser)


    def init_qos__add(self, subparser):
        subcommand = self.add_sub_command(subparser, 'add', 'Creates a new QoS class')
        subcommand.add_argument('name', help='QoS class name', type=str)
        subcommand.add_argument('weight', help='QoS class weight', type=int)
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str, default='')

    def init_qos__list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'list', 'Lists all qos classes.')
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str, default='')
        subcommand.add_argument('--json', help='Print json output.', dest='json', action='store_true')

    def init_qos__delete(self, subparser):
        subcommand = self.add_sub_command(subparser, 'delete', 'Delete a class.')
        subcommand.add_argument('name', help='QoS class name', type=str)
        subcommand.add_argument('cluster_id', help='The cluster id.', type=str, default='')


    def init_db_backup(self):
        subparser = self.add_command('db-backup', 'FDB Backup operations')
        self.init_db_backup__create(subparser)
        self.init_db_backup__list(subparser)
        self.init_db_backup__status(subparser)
        self.init_db_backup__restore(subparser)
        self.init_db_backup__config(subparser)


    def init_db_backup__create(self, subparser):
        subcommand = self.add_sub_command(subparser, 'create', 'Creates an fdb backup')
        subcommand.add_argument('cluster_id', help='Cluster ID to create db backup for', type=str)

    def init_db_backup__list(self, subparser):
        subcommand = self.add_sub_command(subparser, 'list', 'Lists all fdb backups')
        subcommand.add_argument('cluster_id', help='Cluster ID to restore db backup to', type=str)

    def init_db_backup__status(self, subparser):
        subcommand = self.add_sub_command(subparser, 'status', 'get backup status')

    def init_db_backup__restore(self, subparser):
        subcommand = self.add_sub_command(subparser, 'restore', 'restore a backup')
        subcommand.add_argument('name', help='backup class name', type=str)
        subcommand.add_argument('cluster_id', help='Cluster ID to restore db backup to', type=str)

    def init_db_backup__config(self, subparser):
        subcommand = self.add_sub_command(subparser, 'config', 'Set backup configuration')
        subcommand.add_argument('cluster_id', help='Cluster ID to configure db backup for', type=str)
        subcommand.add_argument('--backup-path', help='local backup path, defaults to /etc/foundationdb/backup', type=str, dest='backup_path')
        subcommand.add_argument('--backup-frequency', help='backup frequency, can be 3h, 1d', type=str, dest='backup_frequency')
        subcommand.add_argument('--s3-bucket', help='AWS S3 bucket name', type=str, dest='bucket_name')
        subcommand.add_argument('--s3-region', help='AWS S3 region', type=str, dest='region_name')
        subcommand.add_argument('--s3-credentials', help='AWS S3 API key and secret, should be supplied like this: [API_KEY]:[API_SECRET]', type=str, dest='backup_credentials')


    def run(self):
        args = self.parser.parse_args()
        if args.debug:
            self.logger.setLevel(logging.DEBUG)
        else:
            self.logger.setLevel(logging.INFO)

        if args.version:
            print(f"simplyblock version: {constants.SIMPLY_BLOCK_VERSION}")
            return True

        logging.getLogger("urllib3.connectionpool").setLevel(logging.WARNING)

        ret = False
        args_dict = args.__dict__

        try:
            if args.command in ['storage-node', 'sn']:
                sub_command = args_dict['storage-node']
                if sub_command in ['deploy']:
                    ret = self.storage_node__deploy(sub_command, args)
                elif sub_command in ['configure']:
                    ret = self.storage_node__configure(sub_command, args)
                elif sub_command in ['configure-upgrade']:
                    ret = self.storage_node__configure_upgrade(sub_command, args)
                elif sub_command in ['deploy-cleaner']:
                    ret = self.storage_node__deploy_cleaner(sub_command, args)
                elif sub_command in ['clean-devices']:
                    ret = self.storage_node__clean_devices(sub_command, args)
                elif sub_command in ['add-node']:
                    if not self.developer_mode:
                        args.jm_percent = 3
                        args.partition_size = None
                        args.spdk_image = None
                        args.spdk_debug = None
                        args.small_bufsize = 0
                        args.large_bufsize = 0
                        args.enable_test_device = None
                        args.enable_ha_jm = True
                        args.id_device_by_nqn = False
                        args.max_snap = 5000
                        args.spdk_proxy_image = None
                    if getattr(args, 'partitions', None) is not None:
                        args = self.migrate_journal_partition(args)
                    ret = self.storage_node__add_node(sub_command, args)
                elif sub_command in ['delete']:
                    ret = self.storage_node__delete(sub_command, args)
                elif sub_command in ['remove']:
                    ret = self.storage_node__remove(sub_command, args)
                elif sub_command in ['list']:
                    ret = self.storage_node__list(sub_command, args)
                elif sub_command in ['get']:
                    ret = self.storage_node__get(sub_command, args)
                elif sub_command in ['restart']:
                    if not self.developer_mode:
                        args.max_snap = 5000
                        args.spdk_image = None
                        args.reattach_volume = None
                        args.spdk_debug = None
                        args.small_bufsize = 0
                        args.large_bufsize = 0
                        args.spdk_proxy_image = None
                    ret = self.storage_node__restart(sub_command, args)
                elif sub_command in ['suspend']:
                    ret = self.storage_node__suspend(sub_command, args)
                elif sub_command in ['shutdown']:
                    ret = self.storage_node__shutdown(sub_command, args)
                elif sub_command in ['get-io-stats']:
                    ret = self.storage_node__get_io_stats(sub_command, args)
                elif sub_command in ['get-capacity']:
                    ret = self.storage_node__get_capacity(sub_command, args)
                elif sub_command in ['list-devices']:
                    ret = self.storage_node__list_devices(sub_command, args)
                elif sub_command in ['device-testing-mode']:
                    if not self.developer_mode:
                        print("This command is private.")
                        ret = False
                    else:
                        ret = self.storage_node__device_testing_mode(sub_command, args)
                elif sub_command in ['device-hang']:
                    if not self.developer_mode:
                        print("This command is private.")
                        ret = False
                    else:
                        ret = self.storage_node__device_hang(sub_command, args)
                elif sub_command in ['get-device']:
                    ret = self.storage_node__get_device(sub_command, args)
                elif sub_command in ['restart-device']:
                    ret = self.storage_node__restart_device(sub_command, args)
                elif sub_command in ['add-device']:
                    ret = self.storage_node__add_device(sub_command, args)
                elif sub_command in ['remove-device']:
                    ret = self.storage_node__remove_device(sub_command, args)
                elif sub_command in ['set-failed-device']:
                    ret = self.storage_node__set_failed_device(sub_command, args)
                elif sub_command in ['get-capacity-device']:
                    ret = self.storage_node__get_capacity_device(sub_command, args)
                elif sub_command in ['get-io-stats-device']:
                    ret = self.storage_node__get_io_stats_device(sub_command, args)
                elif sub_command in ['port-list']:
                    ret = self.storage_node__port_list(sub_command, args)
                elif sub_command in ['port-io-stats']:
                    ret = self.storage_node__port_io_stats(sub_command, args)
                elif sub_command in ['check']:
                    ret = self.storage_node__check(sub_command, args)
                elif sub_command in ['check-device']:
                    ret = self.storage_node__check_device(sub_command, args)
                elif sub_command in ['info']:
                    ret = self.storage_node__info(sub_command, args)
                elif sub_command in ['info-spdk']:
                    if not self.developer_mode:
                        print("This command is private.")
                        ret = False
                    else:
                        ret = self.storage_node__info_spdk(sub_command, args)
                elif sub_command in ['remove-jm-device']:
                    if not self.developer_mode:
                        print("This command is private.")
                        ret = False
                    else:
                        ret = self.storage_node__remove_jm_device(sub_command, args)
                elif sub_command in ['restart-jm-device']:
                    ret = self.storage_node__restart_jm_device(sub_command, args)
                elif sub_command in ['send-cluster-map']:
                    if not self.developer_mode:
                        print("This command is private.")
                        ret = False
                    else:
                        ret = self.storage_node__send_cluster_map(sub_command, args)
                elif sub_command in ['get-cluster-map']:
                    if not self.developer_mode:
                        print("This command is private.")
                        ret = False
                    else:
                        ret = self.storage_node__get_cluster_map(sub_command, args)
                elif sub_command in ['make-primary']:
                    ret = self.storage_node__make_primary(sub_command, args)
                elif sub_command in ['dump-lvstore']:
                    if not self.developer_mode:
                        print("This command is private.")
                        ret = False
                    else:
                        ret = self.storage_node__dump_lvstore(sub_command, args)
                elif sub_command in ['set']:
                    if not self.developer_mode:
                        print("This command is private.")
                        ret = False
                    else:
                        ret = self.storage_node__set(sub_command, args)
                elif sub_command in ['new-device-from-failed']:
                    ret = self.storage_node__new_device_from_failed(sub_command, args)
                elif sub_command in ['list-snapshots']:
                    ret = self.storage_node__list_snapshots(sub_command, args)
                elif sub_command in ['list-lvols']:
                    ret = self.storage_node__list_lvols(sub_command, args)
                elif sub_command in ['repair-lvstore']:
                    ret = self.storage_node__repair_lvstore(sub_command, args)
                elif sub_command in ['lvs-dump-tree']:
                    if not self.developer_mode:
                        print("This command is private.")
                        ret = False
                    else:
                        ret = self.storage_node__lvs_dump_tree(sub_command, args)
                elif sub_command in ['get-device-health-info']:
                    ret = self.storage_node__get_device_health_info(sub_command, args)
                else:
                    self.parser.print_help()

            elif args.command in ['cluster']:
                sub_command = args_dict['cluster']
                if sub_command in ['create']:
                    if not self.developer_mode:
                        args.page_size = 2097152
                        args.CLI_PASS = None
                        args.distr_bs = 4096
                        args.distr_chunk_bs = 4096
                        args.enable_hang_device = None
                        args.max_queue_size = 128
                        args.inflight_io_threshold = 4
                        args.disable_monitoring = False
                    if getattr(args, 'contact_point', None) is not None:
                        raise ValueError("Deprecated parameter '--contact-point' cannot be used: The alerting notification configuration got extended and uses --alerting-config-path")
                    ret = self.cluster__create(sub_command, args)
                elif sub_command in ['add']:
                    if not self.developer_mode:
                        args.page_size = 2097152
                        args.distr_bs = 4096
                        args.distr_chunk_bs = 4096
                        args.max_queue_size = 128
                        args.inflight_io_threshold = 4
                    ret = self.cluster__add(sub_command, args)
                elif sub_command in ['op-stop']:
                    ret = self.cluster__op_stop(sub_command, args)
                elif sub_command in ['op-start']:
                    ret = self.cluster__op_start(sub_command, args)
                elif sub_command in ['activate']:
                    ret = self.cluster__activate(sub_command, args)
                elif sub_command in ['list']:
                    ret = self.cluster__list(sub_command, args)
                elif sub_command in ['status']:
                    ret = self.cluster__status(sub_command, args)
                elif sub_command in ['complete-expand']:
                    ret = self.cluster__complete_expand(sub_command, args)
                elif sub_command in ['grow-devices']:
                    ret = self.cluster__grow_devices(sub_command, args)
                elif sub_command in ['set-array']:
                    ret = self.cluster__set_array(sub_command, args)
                elif sub_command in ['get-array']:
                    ret = self.cluster__get_array(sub_command, args)
                elif sub_command in ['remove-array']:
                    ret = self.cluster__remove_array(sub_command, args)
                elif sub_command in ['show']:
                    ret = self.cluster__show(sub_command, args)
                elif sub_command in ['get']:
                    ret = self.cluster__get(sub_command, args)
                elif sub_command in ['suspend']:
                    if not self.developer_mode:
                        print("This command is private.")
                        ret = False
                    else:
                        ret = self.cluster__suspend(sub_command, args)
                elif sub_command in ['get-capacity']:
                    ret = self.cluster__get_capacity(sub_command, args)
                elif sub_command in ['get-io-stats']:
                    ret = self.cluster__get_io_stats(sub_command, args)
                elif sub_command in ['get-logs']:
                    ret = self.cluster__get_logs(sub_command, args)
                elif sub_command in ['get-secret']:
                    ret = self.cluster__get_secret(sub_command, args)
                elif sub_command in ['update-secret']:
                    ret = self.cluster__update_secret(sub_command, args)
                elif sub_command in ['update-fabric']:
                    ret = self.cluster__update_fabric(sub_command, args)
                elif sub_command in ['check']:
                    ret = self.cluster__check(sub_command, args)
                elif sub_command in ['update']:
                    ret = self.cluster__update(sub_command, args)
                elif sub_command in ['upgrade-complete']:
                    ret = self.cluster__upgrade_complete(sub_command, args)
                elif sub_command in ['build-indices']:
                    ret = self.cluster__build_indices(sub_command, args)
                elif sub_command in ['index-state']:
                    ret = self.cluster__index_state(sub_command, args)
                elif sub_command in ['check-indices']:
                    ret = self.cluster__check_indices(sub_command, args)
                elif sub_command in ['check-backups']:
                    ret = self.cluster__check_backups(sub_command, args)
                elif sub_command in ['graceful-shutdown']:
                    ret = self.cluster__graceful_shutdown(sub_command, args)
                elif sub_command in ['restart']:
                    ret = self.cluster__restart(sub_command, args)
                elif sub_command in ['graceful-startup']:
                    ret = self.cluster__graceful_startup(sub_command, args)
                elif sub_command in ['list-tasks']:
                    ret = self.cluster__list_tasks(sub_command, args)
                elif sub_command in ['cancel-task']:
                    ret = self.cluster__cancel_task(sub_command, args)
                elif sub_command in ['get-subtasks']:
                    ret = self.cluster__get_subtasks(sub_command, args)
                elif sub_command in ['delete']:
                    ret = self.cluster__delete(sub_command, args)
                elif sub_command in ['set']:
                    if not self.developer_mode:
                        print("This command is private.")
                        ret = False
                    else:
                        ret = self.cluster__set(sub_command, args)
                elif sub_command in ['set-shared-placement']:
                    ret = self.cluster__set_shared_placement(sub_command, args)
                elif sub_command in ['set-lvol-geometry']:
                    ret = self.cluster__set_lvol_geometry(sub_command, args)
                elif sub_command in ['event-alerts']:
                    ret = self.cluster__event_alerts(sub_command, args)
                elif sub_command in ['switch-write-protection']:
                    ret = self.cluster__switch_write_protection(sub_command, args)
                elif sub_command in ['change-name']:
                    ret = self.cluster__change_name(sub_command, args)
                elif sub_command in ['migrate']:
                    ret = self.cluster__migrate(sub_command, args)
                elif sub_command in ['migrate-status']:
                    ret = self.cluster__migrate_status(sub_command, args)
                elif sub_command in ['migrate-list']:
                    ret = self.cluster__migrate_list(sub_command, args)
                elif sub_command in ['migrate-cancel']:
                    ret = self.cluster__migrate_cancel(sub_command, args)
                elif sub_command in ['add-replication']:
                    ret = self.cluster__add_replication(sub_command, args)
                elif sub_command in ['replication-target-add']:
                    args.target_name = args.name
                    ret = self.cluster__replication_target_add(sub_command, args)
                elif sub_command in ['replication-target-list']:
                    ret = self.cluster__replication_target_list(sub_command, args)
                elif sub_command in ['replication-target-remove']:
                    ret = self.cluster__replication_target_remove(sub_command, args)
                elif sub_command in ['replication-target-failover']:
                    ret = self.cluster__replication_target_failover(sub_command, args)
                elif sub_command in ['replication-policy-add']:
                    args.policy_name = args.name
                    ret = self.cluster__replication_policy_add(sub_command, args)
                elif sub_command in ['replication-policy-list']:
                    ret = self.cluster__replication_policy_list(sub_command, args)
                elif sub_command in ['replication-policy-remove']:
                    ret = self.cluster__replication_policy_remove(sub_command, args)
                elif sub_command in ['replication-policy-failover']:
                    ret = self.cluster__replication_policy_failover(sub_command, args)
                elif sub_command in ['replication-policy-snapshot']:
                    ret = self.cluster__replication_policy_snapshot(sub_command, args)
                elif sub_command in ['sync-status']:
                    ret = self.cluster__sync_status(sub_command, args)
                else:
                    self.parser.print_help()

            elif args.command in ['volume', 'lvol']:
                sub_command = args_dict['volume']
                if sub_command in ['add']:
                    if not self.developer_mode:
                        args.distr_vuid = None
                        args.uid = None
                    if getattr(args, 'crypto_key1', None) is not None:
                        raise ValueError("Deprecated parameter '--crypto-key1' cannot be used: This has been replaced by internal or external KMS support. See https://docs.simplyblock.io/latest/usage/baremetal/encrypting/")
                    if getattr(args, 'crypto_key2', None) is not None:
                        raise ValueError("Deprecated parameter '--crypto-key2' cannot be used: This has been replaced by internal or external KMS support. See https://docs.simplyblock.io/latest/usage/baremetal/encrypting/")
                    ret = self.volume__add(sub_command, args)
                elif sub_command in ['qos-set']:
                    ret = self.volume__qos_set(sub_command, args)
                elif sub_command in ['list']:
                    ret = self.volume__list(sub_command, args)
                elif sub_command in ['get']:
                    ret = self.volume__get(sub_command, args)
                elif sub_command in ['delete']:
                    ret = self.volume__delete(sub_command, args)
                elif sub_command in ['connect']:
                    ret = self.volume__connect(sub_command, args)
                elif sub_command in ['resize']:
                    ret = self.volume__resize(sub_command, args)
                elif sub_command in ['create-snapshot']:
                    ret = self.volume__create_snapshot(sub_command, args)
                elif sub_command in ['backup']:
                    ret = self.volume__backup(sub_command, args)
                elif sub_command in ['clone']:
                    ret = self.volume__clone(sub_command, args)
                elif sub_command in ['move']:
                    if not self.developer_mode:
                        print("This command is private.")
                        ret = False
                    else:
                        ret = self.volume__move(sub_command, args)
                elif sub_command in ['get-capacity']:
                    ret = self.volume__get_capacity(sub_command, args)
                elif sub_command in ['get-io-stats']:
                    ret = self.volume__get_io_stats(sub_command, args)
                elif sub_command in ['check']:
                    ret = self.volume__check(sub_command, args)
                elif sub_command in ['inflate']:
                    ret = self.volume__inflate(sub_command, args)
                elif sub_command in ['replication-policy-set']:
                    ret = self.volume__replication_policy_set(sub_command, args)
                elif sub_command in ['replication-policy-clear']:
                    ret = self.volume__replication_policy_clear(sub_command, args)
                elif sub_command in ['replication-relationship']:
                    ret = self.volume__replication_relationship(sub_command, args)
                elif sub_command in ['replication-start']:
                    ret = self.volume__replication_start(sub_command, args)
                elif sub_command in ['replication-commit']:
                    ret = self.volume__replication_commit(sub_command, args)
                elif sub_command in ['replication-failback']:
                    ret = self.volume__replication_failback(sub_command, args)
                elif sub_command in ['replication-stop']:
                    ret = self.volume__replication_stop(sub_command, args)
                elif sub_command in ['replication-status']:
                    ret = self.volume__replication_status(sub_command, args)
                elif sub_command in ['replication-info']:
                    ret = self.volume__replication_info(sub_command, args)
                elif sub_command in ['replication-trigger']:
                    ret = self.volume__replication_trigger(sub_command, args)
                elif sub_command in ['sync-promote']:
                    ret = self.volume__sync_promote(sub_command, args)
                elif sub_command in ['sync-demote']:
                    ret = self.volume__sync_demote(sub_command, args)
                elif sub_command in ['sync-status']:
                    ret = self.volume__sync_status(sub_command, args)
                elif sub_command in ['suspend']:
                    ret = self.volume__suspend(sub_command, args)
                elif sub_command in ['resume']:
                    ret = self.volume__resume(sub_command, args)
                elif sub_command in ['clone-lvol']:
                    ret = self.volume__clone_lvol(sub_command, args)
                elif sub_command in ['migrate']:
                    ret = self.volume__migrate(sub_command, args)
                elif sub_command in ['migrate-continue']:
                    ret = self.volume__migrate_continue(sub_command, args)
                elif sub_command in ['migrate-list']:
                    ret = self.volume__migrate_list(sub_command, args)
                elif sub_command in ['migrate-cancel']:
                    ret = self.volume__migrate_cancel(sub_command, args)
                elif sub_command in ['migrate-cleanup']:
                    if not self.developer_mode:
                        print("This command is private.")
                        ret = False
                    else:
                        ret = self.volume__migrate_cleanup(sub_command, args)
                elif sub_command in ['migrate-group-list']:
                    ret = self.volume__migrate_group_list(sub_command, args)
                else:
                    self.parser.print_help()

            elif args.command in ['control-plane', 'cp', 'mgmt']:
                sub_command = args_dict['control-plane']
                if sub_command in ['add']:
                    ret = self.control_plane__add(sub_command, args)
                elif sub_command in ['status']:
                    ret = self.control_plane__status(sub_command, args)
                elif sub_command in ['set-leader-site']:
                    ret = self.control_plane__set_leader_site(sub_command, args)
                elif sub_command in ['takeover']:
                    ret = self.control_plane__takeover(sub_command, args)
                elif sub_command in ['list']:
                    ret = self.control_plane__list(sub_command, args)
                elif sub_command in ['remove']:
                    ret = self.control_plane__remove(sub_command, args)
                else:
                    self.parser.print_help()

            elif args.command in ['storage-pool', 'pool']:
                sub_command = args_dict['storage-pool']
                if sub_command in ['add']:
                    ret = self.storage_pool__add(sub_command, args)
                elif sub_command in ['set']:
                    ret = self.storage_pool__set(sub_command, args)
                elif sub_command in ['list']:
                    ret = self.storage_pool__list(sub_command, args)
                elif sub_command in ['get']:
                    ret = self.storage_pool__get(sub_command, args)
                elif sub_command in ['delete']:
                    ret = self.storage_pool__delete(sub_command, args)
                elif sub_command in ['enable']:
                    ret = self.storage_pool__enable(sub_command, args)
                elif sub_command in ['disable']:
                    ret = self.storage_pool__disable(sub_command, args)
                elif sub_command in ['get-capacity']:
                    ret = self.storage_pool__get_capacity(sub_command, args)
                elif sub_command in ['get-io-stats']:
                    ret = self.storage_pool__get_io_stats(sub_command, args)
                elif sub_command in ['add-host']:
                    ret = self.storage_pool__add_host(sub_command, args)
                elif sub_command in ['remove-host']:
                    ret = self.storage_pool__remove_host(sub_command, args)
                else:
                    self.parser.print_help()

            elif args.command in ['snapshot']:
                sub_command = args_dict['snapshot']
                if sub_command in ['add']:
                    ret = self.snapshot__add(sub_command, args)
                elif sub_command in ['list']:
                    ret = self.snapshot__list(sub_command, args)
                elif sub_command in ['delete']:
                    ret = self.snapshot__delete(sub_command, args)
                elif sub_command in ['check']:
                    ret = self.snapshot__check(sub_command, args)
                elif sub_command in ['clone']:
                    ret = self.snapshot__clone(sub_command, args)
                elif sub_command in ['replication-status']:
                    ret = self.snapshot__replication_status(sub_command, args)
                elif sub_command in ['delete-replication-only']:
                    ret = self.snapshot__delete_replication_only(sub_command, args)
                elif sub_command in ['get']:
                    ret = self.snapshot__get(sub_command, args)
                elif sub_command in ['set']:
                    if not self.developer_mode:
                        print("This command is private.")
                        ret = False
                    else:
                        ret = self.snapshot__set(sub_command, args)
                elif sub_command in ['backup']:
                    ret = self.snapshot__backup(sub_command, args)
                else:
                    self.parser.print_help()

            elif args.command in ['consistency-group', 'cg']:
                sub_command = args_dict['consistency-group']
                if sub_command in ['list']:
                    ret = self.consistency_group__list(sub_command, args)
                elif sub_command in ['members']:
                    ret = self.consistency_group__members(sub_command, args)
                elif sub_command in ['delete']:
                    ret = self.consistency_group__delete(sub_command, args)
                elif sub_command in ['add-member']:
                    ret = self.consistency_group__add_member(sub_command, args)
                elif sub_command in ['remove-member']:
                    ret = self.consistency_group__remove_member(sub_command, args)
                elif sub_command in ['snapshot-take']:
                    ret = self.consistency_group__snapshot_take(sub_command, args)
                elif sub_command in ['snapshot-list']:
                    ret = self.consistency_group__snapshot_list(sub_command, args)
                elif sub_command in ['snapshot-delete']:
                    ret = self.consistency_group__snapshot_delete(sub_command, args)
                elif sub_command in ['clone']:
                    ret = self.consistency_group__clone(sub_command, args)
                elif sub_command in ['backup-create']:
                    ret = self.consistency_group__backup_create(sub_command, args)
                else:
                    self.parser.print_help()

            elif args.command in ['backup']:
                sub_command = args_dict['backup']
                if sub_command in ['list']:
                    ret = self.backup__list(sub_command, args)
                elif sub_command in ['delete']:
                    ret = self.backup__delete(sub_command, args)
                elif sub_command in ['delete-backup']:
                    ret = self.backup__delete_backup(sub_command, args)
                elif sub_command in ['restore']:
                    ret = self.backup__restore(sub_command, args)
                elif sub_command in ['export']:
                    ret = self.backup__export(sub_command, args)
                elif sub_command in ['discover']:
                    ret = self.backup__discover(sub_command, args)
                elif sub_command in ['import']:
                    ret = self.backup__import(sub_command, args)
                elif sub_command in ['policy-add']:
                    ret = self.backup__policy_add(sub_command, args)
                elif sub_command in ['policy-remove']:
                    ret = self.backup__policy_remove(sub_command, args)
                elif sub_command in ['policy-list']:
                    ret = self.backup__policy_list(sub_command, args)
                elif sub_command in ['policy-attach']:
                    ret = self.backup__policy_attach(sub_command, args)
                elif sub_command in ['policy-detach']:
                    ret = self.backup__policy_detach(sub_command, args)
                else:
                    self.parser.print_help()

            elif args.command in ['group-backup', 'gb']:
                sub_command = args_dict['group-backup']
                if sub_command in ['list']:
                    ret = self.group_backup__list(sub_command, args)
                elif sub_command in ['get']:
                    ret = self.group_backup__get(sub_command, args)
                elif sub_command in ['restore']:
                    ret = self.group_backup__restore(sub_command, args)
                elif sub_command in ['delete']:
                    ret = self.group_backup__delete(sub_command, args)
                elif sub_command in ['export']:
                    ret = self.group_backup__export(sub_command, args)
                elif sub_command in ['discover']:
                    ret = self.group_backup__discover(sub_command, args)
                elif sub_command in ['import']:
                    ret = self.group_backup__import(sub_command, args)
                else:
                    self.parser.print_help()

            elif args.command in ['qos']:
                sub_command = args_dict['qos']
                if sub_command in ['add']:
                    ret = self.qos__add(sub_command, args)
                elif sub_command in ['list']:
                    ret = self.qos__list(sub_command, args)
                elif sub_command in ['delete']:
                    ret = self.qos__delete(sub_command, args)
                else:
                    self.parser.print_help()

            elif args.command in ['db-backup']:
                sub_command = args_dict['db-backup']
                if sub_command in ['create']:
                    ret = self.db_backup__create(sub_command, args)
                elif sub_command in ['list']:
                    ret = self.db_backup__list(sub_command, args)
                elif sub_command in ['status']:
                    ret = self.db_backup__status(sub_command, args)
                elif sub_command in ['restore']:
                    ret = self.db_backup__restore(sub_command, args)
                elif sub_command in ['config']:
                    ret = self.db_backup__config(sub_command, args)
                else:
                    self.parser.print_help()

            else:
                self.parser.print_help()

        except Exception as exc:
            print('Operation failed: ', exc)
            if args.debug:
                traceback.print_exception(None, exc, exc.__traceback__)
            exit(1)

        if not ret:
            exit(1)

        print(ret)


def main():
    utils.init_sentry_sdk()
    cli = CLIWrapper()
    cli.run()