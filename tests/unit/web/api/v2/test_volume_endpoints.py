"""Unit tests for /api/v2/.../volumes endpoints (lvol/snapshot controllers mocked)."""

import pytest

from simplyblock_core import utils as core_utils
from simplyblock_core.exceptions import (
    SubsystemMoveInProgressError,
    SyncReplicationSiteError,
    SyncReplicationUnsupportedError,
    SyncSiteConflictError,
)
from simplyblock_core.models.lvol_model import LVol
from tests.unit.web.api.v2._factories import (
    CLUSTER_ID,
    POOL_ID,
    SNAPSHOT_ID,
    STORAGE_NODE_ID,
    VOLUME_ID,
)

BASE = f'/api/v2/clusters/{CLUSTER_ID}/storage-pools/{POOL_ID}/volumes'


class TestListVolumes:

    def test_returns_volumes_of_pool(self, client, db, volume):
        response = client.get(f'{BASE}/')

        assert response.status_code == 200
        (body,) = response.json()
        assert body['id'] == VOLUME_ID
        assert body['name'] == 'volume-1'
        assert body['storage_node_id'] == STORAGE_NODE_ID
        assert body['pool_uuid'] == POOL_ID
        db.get_lvols_by_pool_id.assert_called_once_with(POOL_ID)


class TestCreateVolume:

    def test_calls_add_lvol_ha(self, client, db, pool, lvol_controller):
        db.get_lvol_by_name.side_effect = KeyError('LVol not found')
        lvol_controller.add_lvol_ha.return_value = (VOLUME_ID, None)

        response = client.post(f'{BASE}/', json={'name': 'volume-1', 'size': '10G'})

        assert response.status_code == 201
        lvol_controller.add_lvol_ha.assert_called_once_with(
            name='volume-1',
            size=core_utils.parse_size('10G'),
            pool_id_or_name=POOL_ID,
            use_crypto=False,
            max_size=0,
            max_rw_iops=0,
            max_rw_mbytes=0,
            max_r_mbytes=0,
            max_w_mbytes=0,
            host_id_or_name=None,
            ha_type='default',
            use_comp=False,
            distr_vuid=0,
            lvol_priority_class=0,
            namespaced=False,
            pvc_name=None,
            ndcs=0,
            npcs=0,
            allowed_hosts=None,
            fabric='tcp',
            max_namespace_per_subsys=None,
            do_replicate=False,
            replication_cluster_id=None,
            replication_policy=None,
            consistency_group=None,
            site=None,
        )
        assert response.headers['Location'].endswith(f'/volumes/{VOLUME_ID}/')

    def test_clone_parameters_call_snapshot_clone(self, client, db, pool, lvol_controller, snapshot_controller):
        db.get_lvol_by_name.side_effect = KeyError('LVol not found')
        snapshot_controller.clone.return_value = (VOLUME_ID, None)

        response = client.post(f'{BASE}/', json={'name': 'clone-1', 'snapshot_id': SNAPSHOT_ID})

        assert response.status_code == 201
        snapshot_controller.clone.assert_called_once_with(
            SNAPSHOT_ID, 'clone-1', 0,
            pvc_name=None, pvc_namespace=None, delete_snap_on_lvol_delete=False,
            consistency_group=None,
        )
        lvol_controller.add_lvol_ha.assert_not_called()

    def test_clone_forwards_consistency_group(self, client, db, pool, lvol_controller, snapshot_controller):
        """A group-forming restore (design §7.2): the clone body's
        consistency_group reaches snapshot_controller.clone unchanged."""
        db.get_lvol_by_name.side_effect = KeyError('LVol not found')
        snapshot_controller.clone.return_value = (VOLUME_ID, None)

        response = client.post(f'{BASE}/', json={
            'name': 'clone-1', 'snapshot_id': SNAPSHOT_ID,
            'consistency_group': 'db-restored',
        })

        assert response.status_code == 201
        assert snapshot_controller.clone.call_args.kwargs['consistency_group'] == 'db-restored'

    def test_controller_refusal_surfaces_as_422_with_the_reason(
            self, client, db, pool, lvol_controller, snapshot_controller):
        """Regression (2026-09-11): a controller refusal (here the 21st
        consistency-group member) surfaced as an opaque 500 through the CSI
        provisioner. The refusal reason is the user's only actionable message,
        so it must ride a 422 detail."""
        db.get_lvol_by_name.side_effect = KeyError('LVol not found')
        lvol_controller.add_lvol_ha.return_value = (
            False, 'consistency group vgs-group already has the maximum 20 members')

        response = client.post(f'{BASE}/', json={'name': 'vol-21', 'size': '2G'})

        assert response.status_code == 422
        assert 'maximum 20 members' in response.json()['detail']

    def test_existing_name_returns_409(self, client, db, pool, volume, lvol_controller):
        db.get_lvol_by_name.return_value = volume

        response = client.post(f'{BASE}/', json={'name': 'volume-1', 'size': '10G'})

        assert response.status_code == 409
        lvol_controller.add_lvol_ha.assert_not_called()


class TestCreateVolumeSite:
    """``site`` on the create body (stretched sync replication, design
    §9.5): forwarded to add_lvol_ha, which restricts the owner-node choice to
    that site; its refusals answer as the other sync-replication refusals do."""

    def test_site_is_forwarded(self, client, db, pool, lvol_controller):
        db.get_lvol_by_name.side_effect = KeyError('LVol not found')
        lvol_controller.add_lvol_ha.return_value = (VOLUME_ID, None)

        response = client.post(f'{BASE}/', json={'name': 'volume-1', 'size': '10G', 'site': 'site-a'})

        assert response.status_code == 201
        assert lvol_controller.add_lvol_ha.call_args.kwargs['site'] == 'site-a'

    def test_an_empty_site_is_no_site(self, client, db, pool, lvol_controller):
        db.get_lvol_by_name.side_effect = KeyError('LVol not found')
        lvol_controller.add_lvol_ha.return_value = (VOLUME_ID, None)

        response = client.post(f'{BASE}/', json={'name': 'volume-1', 'size': '10G', 'site': ''})

        assert response.status_code == 201
        assert lvol_controller.add_lvol_ha.call_args.kwargs['site'] is None

    @pytest.mark.parametrize('error', [
        SyncReplicationSiteError("site 'site-x' is not a site of cluster c (sites: ['site-a', 'site-b'])"),
        SyncReplicationUnsupportedError('cluster c is not a sync-replication cluster; a site applies only there'),
    ], ids=['unknown-site', 'not-a-sync-cluster'])
    def test_a_bad_site_is_400(self, client, db, pool, lvol_controller, error):
        db.get_lvol_by_name.side_effect = KeyError('LVol not found')
        lvol_controller.add_lvol_ha.side_effect = error

        response = client.post(f'{BASE}/', json={'name': 'volume-1', 'size': '10G', 'site': 'site-x'})

        assert response.status_code == 400
        assert response.json()['detail']['message'] == str(error)

    def test_a_host_on_another_site_is_409_naming_both(self, client, db, pool, lvol_controller):
        db.get_lvol_by_name.side_effect = KeyError('LVol not found')
        lvol_controller.add_lvol_ha.side_effect = SyncSiteConflictError(
            'storage node n1 is on site site-b, the volume was requested on site site-a',
            node_id='n1', node_site='site-b', site='site-a')

        response = client.post(f'{BASE}/', json={
            'name': 'volume-1', 'size': '10G', 'site': 'site-a', 'host_id': 'n1'})

        assert response.status_code == 409
        detail = response.json()['detail']
        assert detail['node_id'] == 'n1'
        assert detail['node_site'] == 'site-b'
        assert detail['site'] == 'site-a'
        assert 'site-b' in detail['message'] and 'site-a' in detail['message']

    def test_an_existing_name_ignores_the_site(self, client, db, pool, volume, lvol_controller):
        db.get_lvol_by_name.return_value = volume

        response = client.post(f'{BASE}/', json={'name': 'volume-1', 'size': '10G', 'site': 'site-x'})

        assert response.status_code == 409
        assert response.json()['detail'] == 'Volume volume-1 exists'
        lvol_controller.add_lvol_ha.assert_not_called()


class TestGetVolume:

    def test_returns_volume_with_replication_info(self, client, db, volume, lvol_controller):
        lvol_controller.get_replication_info.return_value = {'source': True}

        response = client.get(f'{BASE}/{VOLUME_ID}/')

        assert response.status_code == 200
        body = response.json()
        assert body['id'] == VOLUME_ID
        assert body['rep_info'] == {'source': True}
        lvol_controller.get_replication_info.assert_called_once_with(VOLUME_ID)
        db.get_lvol_by_id.assert_called_once_with(VOLUME_ID)

    def test_volume_of_other_pool_returns_404(self, client, db, volume, lvol_controller):
        volume.pool_uuid = '22222222-2222-2222-2222-222222222223'

        response = client.get(f'{BASE}/{VOLUME_ID}/')

        assert response.status_code == 404


class TestUpdateVolume:

    def test_updates_qos_attributes_and_resizes(self, client, volume, lvol_controller):
        lvol_controller.set_lvol.return_value = True

        response = client.put(f'{BASE}/{VOLUME_ID}/', json={'name': 'renamed', 'size': '20G'})

        assert response.status_code == 204
        lvol_controller.set_lvol.assert_called_once_with(
            uuid=VOLUME_ID, name='renamed',
            max_rw_iops=0, max_rw_mbytes=0, max_r_mbytes=0, max_w_mbytes=0,
        )
        lvol_controller.resize_lvol.assert_called_once_with(
            VOLUME_ID, core_utils.parse_size('20G'))

    def test_size_only_update_skips_set_lvol(self, client, volume, lvol_controller):
        response = client.put(f'{BASE}/{VOLUME_ID}/', json={'size': '20G'})

        assert response.status_code == 204
        lvol_controller.set_lvol.assert_not_called()


class TestDeleteVolume:

    def test_deletes_volume(self, client, volume, lvol_controller):
        response = client.delete(f'{BASE}/{VOLUME_ID}/')

        assert response.status_code == 204
        lvol_controller.delete_lvol.assert_called_once_with(volume)

    def test_deleted_volume_returns_404(self, client, volume, lvol_controller):
        volume.status = LVol.STATUS_DELETED

        response = client.delete(f'{BASE}/{VOLUME_ID}/')

        assert response.status_code == 404
        lvol_controller.delete_lvol.assert_not_called()


class TestConnectVolume:

    def test_returns_connection_details(self, client, volume, lvol_controller):
        details = [{'connect': 'nvme connect ...'}]
        lvol_controller.connect_lvol.return_value = (details, None)

        response = client.get(f'{BASE}/{VOLUME_ID}/connect')

        assert response.status_code == 200
        assert response.json() == details
        lvol_controller.connect_lvol.assert_called_once_with(VOLUME_ID, host_nqn=None)

    def test_a_subsystem_mid_move_is_409_not_404(self, client, volume, lvol_controller):
        """The volume exists and the host is allowed, but its subsystem is held
        by a consistency-group move. A host that connected now would hold a
        path the move never suspends; the CSI node retries a 409 and reads a
        404 as a deleted volume."""
        lvol_controller.connect_lvol.side_effect = SubsystemMoveInProgressError(
            'volume v is in subsystem nqn.src, which a consistency-group subsystem move holds')

        response = client.get(f'{BASE}/{VOLUME_ID}/connect')

        assert response.status_code == 409
        assert 'subsystem move holds' in response.json()['detail']

    def test_a_volume_gone_underneath_returns_404(self, client, volume, lvol_controller):
        lvol_controller.connect_lvol.return_value = (None, 'Failed to find volume')

        response = client.get(f'{BASE}/{VOLUME_ID}/connect')

        assert response.status_code == 404

    def test_a_host_not_on_the_allowed_list_is_403_not_404(self, client, volume, lvol_controller):
        """The volume exists; the requester is not allowed. Answered as 404, the
        CSI driver read it as a deleted volume and pods on an unregistered node
        hung with "the control plane did not answer" (live 2026-10-20)."""
        volume.allowed_hosts = [{'nqn': 'nqn.2014-08.io.simplyblock:uuid:worker-0'}]

        response = client.get(f'{BASE}/{VOLUME_ID}/connect',
                              params={'host_nqn': 'nqn.2014-08.io.simplyblock:uuid:worker-4'})

        assert response.status_code == 403
        assert 'not found in allowed hosts' in response.json()['detail']
        lvol_controller.connect_lvol.assert_not_called()

    def test_a_missing_host_nqn_on_a_restricted_volume_is_400(self, client, volume, lvol_controller):
        volume.allowed_hosts = [{'nqn': 'nqn.2014-08.io.simplyblock:uuid:worker-0'}]

        response = client.get(f'{BASE}/{VOLUME_ID}/connect')

        assert response.status_code == 400
        assert 'host-nqn is required' in response.json()['detail']
        lvol_controller.connect_lvol.assert_not_called()

    def test_forwards_host_nqn(self, client, volume, lvol_controller):
        lvol_controller.connect_lvol.return_value = ([{'connect': 'nvme connect ...'}], None)

        response = client.get(f'{BASE}/{VOLUME_ID}/connect?host_nqn=nqn.host')

        assert response.status_code == 200
        lvol_controller.connect_lvol.assert_called_once_with(VOLUME_ID, host_nqn='nqn.host')


class TestVolumeStats:

    def test_capacity(self, client, volume, lvol_controller):
        lvol_controller.get_capacity.return_value = [{'date': 1}]

        response = client.get(f'{BASE}/{VOLUME_ID}/capacity', params={'history': '5'})

        assert response.status_code == 200
        lvol_controller.get_capacity.assert_called_once_with(VOLUME_ID, '5', parse_sizes=False)

    def test_iostats(self, client, volume, lvol_controller):
        lvol_controller.get_io_stats.return_value = [{'date': 1}]

        response = client.get(f'{BASE}/{VOLUME_ID}/iostats')

        assert response.status_code == 200
        lvol_controller.get_io_stats.assert_called_once_with(
            VOLUME_ID, None, parse_sizes=False, with_sizes=True)


class TestCreateVolumeSnapshot:

    def test_calls_snapshot_add(self, client, volume, snapshot_controller):
        snapshot_controller.add.return_value = (SNAPSHOT_ID, None)

        response = client.post(
            f'{BASE}/{VOLUME_ID}/snapshots', json={'name': 'snapshot-1'})

        assert response.status_code == 201
        snapshot_controller.add.assert_called_once_with(VOLUME_ID, 'snapshot-1')
        assert response.headers['Location'].endswith(f'/snapshots/{SNAPSHOT_ID}/')

    def test_duplicate_name_returns_409(self, client, volume, snapshot_controller):
        snapshot_controller.add.return_value = (None, 'Snapshot name must be unique')

        response = client.post(
            f'{BASE}/{VOLUME_ID}/snapshots', json={'name': 'snapshot-1'})

        assert response.status_code == 409

    def test_reserved_name_is_rejected_before_reaching_the_controller(
            self, client, volume, snapshot_controller):
        response = client.post(
            f'{BASE}/{VOLUME_ID}/snapshots', json={'name': '_backup_mine'})

        assert response.status_code == 422
        snapshot_controller.add.assert_not_called()


class TestCloneVolume:

    def test_calls_clone_lvol(self, client, volume, lvol_controller):
        lvol_controller.clone_lvol.return_value = (VOLUME_ID, None)

        response = client.post(
            f'{BASE}/{VOLUME_ID}/clone', params={'clone_name': 'clone-1'})

        assert response.status_code == 201
        lvol_controller.clone_lvol.assert_called_once_with(VOLUME_ID, 'clone-1', None, None)

    def test_reserved_clone_name_is_rejected_before_reaching_the_controller(
            self, client, volume, lvol_controller):
        response = client.post(
            f'{BASE}/{VOLUME_ID}/clone', params={'clone_name': 'auto_mine'})

        assert response.status_code == 422
        lvol_controller.clone_lvol.assert_not_called()


class TestVolumeHosts:

    def test_add_host(self, client, volume, lvol_controller):
        lvol_controller.add_host_to_lvol.return_value = ({'added': True}, None)

        response = client.post(
            f'{BASE}/{VOLUME_ID}/hosts',
            json={'host_nqn': 'nqn.2014-08.org.nvmexpress:host-1'},
        )

        assert response.status_code == 201
        lvol_controller.add_host_to_lvol.assert_called_once_with(
            VOLUME_ID, 'nqn.2014-08.org.nvmexpress:host-1')

    def test_remove_host(self, client, volume, lvol_controller):
        lvol_controller.remove_host_from_lvol.return_value = (True, None)

        response = client.delete(
            f'{BASE}/{VOLUME_ID}/hosts/nqn.2014-08.org.nvmexpress:host-1')

        assert response.status_code == 204
        lvol_controller.remove_host_from_lvol.assert_called_once_with(
            VOLUME_ID, 'nqn.2014-08.org.nvmexpress:host-1')


class TestWatchVolumes:

    def test_list_dispatches_watch_volumes(self, client, volume, lvol_controller, watch_stream):
        lvol_controller.watch_volumes.return_value = watch_stream([volume])

        response = client.get(f'{BASE}/?watch=true')

        assert response.status_code == 200
        assert response.headers['content-type'].startswith('text/event-stream')
        assert 'event: snapshot' in response.text
        assert VOLUME_ID in response.text
        lvol_controller.watch_volumes.assert_called_once_with(CLUSTER_ID, POOL_ID)

    def test_detail_dispatches_watch_volume(self, client, volume, lvol_controller, watch_stream):
        lvol_controller.watch_volume.return_value = watch_stream([volume])

        response = client.get(f'{BASE}/{VOLUME_ID}/?watch=true')

        assert response.status_code == 200
        assert response.headers['content-type'].startswith('text/event-stream')
        assert 'event: snapshot' in response.text
        assert VOLUME_ID in response.text
        lvol_controller.watch_volume.assert_called_once_with(CLUSTER_ID, POOL_ID, VOLUME_ID)
