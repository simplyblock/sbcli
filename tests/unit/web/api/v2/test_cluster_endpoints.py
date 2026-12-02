"""Unit tests for /api/v2/clusters endpoints (cluster_ops mocked)."""

import json

import pytest

from simplyblock_core import constants
from simplyblock_core.exceptions import BackupAlreadyConfiguredError
from simplyblock_core.models.cluster import Cluster
from tests.unit.web.api.v2._factories import CLUSTER_ID, EVENT_ID, make_event

# max_subsys and spdk_vcpu_count are capacity decisions with real
# consequences if silently defaulted, so every create body has to state
# them. hugepages_mem defaults to 0 -- "compute it" (calculate_minimum_hp_
# memory's own figure, from max_subsys/spdk_vcpu_count themselves); a
# nonzero value is only ever a floor add_node applies on top of that, never
# a replacement for it, so there's nothing to silently under-specify by
# leaving it unstated.
SIZING = {'max_subsys': 40, 'hugepages_mem': '4Gi', 'spdk_vcpu_count': 4}


class TestListClusters:

    def test_returns_clusters_from_db(self, client, db, cluster):
        response = client.get('/api/v2/clusters/')

        assert response.status_code == 200
        (body,) = response.json()
        assert body['id'] == CLUSTER_ID
        assert body['name'] == 'cluster-1'
        assert body['status'] == 'active'
        assert body['ha'] is True
        db.get_clusters.assert_called_once_with()

    def test_unwraps_secret_in_wire_response(self, client, db, cluster):
        (body,) = client.get('/api/v2/clusters/').json()

        assert body['secret'] == 'cluster-secret'


# ClusterDTO.status is a hand-listed Literal; every persisted status must serialize.
ALL_CLUSTER_STATUSES = [
    getattr(Cluster, name) for name in dir(Cluster)
    if name.startswith('STATUS_') and isinstance(getattr(Cluster, name), str)
    and name != 'STATUS_CODE_MAP'
]


class TestClusterStatusSerialization:

    @pytest.mark.parametrize('status', ALL_CLUSTER_STATUSES)
    def test_every_core_status_serializes(self, client, db, cluster, status):
        cluster.status = status

        response = client.get('/api/v2/clusters/')

        assert response.status_code == 200
        (body,) = response.json()
        assert body['status'] == status


class TestCreateCluster:

    def test_calls_add_cluster_with_parameters(self, client, db, cluster, cluster_ops):
        cluster_ops.add_cluster.return_value = CLUSTER_ID

        response = client.post(
            '/api/v2/clusters/',
            json={'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING})
        response.raise_for_status()
        assert response.status_code == 201

        kwargs = cluster_ops.add_cluster.call_args.kwargs
        assert kwargs['name'] == 'cluster-1'
        assert kwargs['distr_ndcs'] == 1
        assert kwargs['distr_npcs'] == 2
        assert kwargs['blk_size'] == 512
        assert kwargs['ha_type'] == 'ha'
        assert kwargs['max_subsys'] == 40
        assert kwargs['hugepages_mem'] == 4 * 1024 ** 3
        assert kwargs['spdk_vcpu_count'] == 4
        assert response.json()['id'] == CLUSTER_ID
        assert response.headers['Location'].endswith(f'/clusters/{CLUSTER_ID}/')
        db.get_cluster_by_id.assert_called_once_with(CLUSTER_ID)

    def test_conflict_maps_to_409(self, client, db, cluster_ops):
        cluster_ops.add_cluster.side_effect = ValueError('cluster exists')

        response = client.post(
            '/api/v2/clusters/',
            json={'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING})

        assert response.status_code == 409

    @pytest.mark.parametrize('ndcs,npcs', [(3, 2), (1, 5), (-1, 2)])
    def test_invalid_erasure_coding_scheme_caught(self, client, db, cluster_ops, ndcs, npcs):
        response = client.post(
            '/api/v2/clusters/',
            json={'name': 'cluster-1', 'distr_ndcs': ndcs, 'distr_npcs': npcs, **SIZING})
        assert response.status_code == 422

    @pytest.mark.parametrize('field', ['max_subsys', 'spdk_vcpu_count'])
    def test_capacity_sizing_is_required(self, client, db, cluster_ops, field):
        """max_subsys/spdk_vcpu_count have real consequences if silently
        defaulted, so omitting either must be rejected outright."""
        body = {'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING}
        del body[field]

        response = client.post('/api/v2/clusters/', json=body)

        assert response.status_code == 422
        cluster_ops.add_cluster.assert_not_called()

    def test_backup_config_without_a_bucket_is_accepted(self, client, db, cluster, cluster_ops):
        """The bucket is derived from the id of the cluster this request is
        asking to create, so no caller can name one: the operator's
        ``StorageCluster.spec.backup`` has no field for it at all. Requiring it
        here rejected every backup-enabled create with a 422 before any of
        Cluster's resolution ran."""
        cluster_ops.add_cluster.return_value = CLUSTER_ID
        body = {
            'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING,
            'backup_config': {
                'access_key_id': 'minioadmin',
                'secret_access_key': 'minioadmin',
                'local_endpoint': 'http://minio:9000',
                'local_testing': True,
            },
        }

        response = client.post('/api/v2/clusters/', json=body)

        assert response.status_code == 201
        # Absent rather than derived: what keeps Cluster.get_backup_config's
        # derivation live instead of frozen into the record.
        assert 'bucket_name' not in cluster_ops.add_cluster.call_args.kwargs['backup_config']

    def test_backup_config_credentials_reach_add_cluster_unmasked(self, client, db, cluster, cluster_ops):
        """model_dump(mode="json") masks SecretStr to "**********" -- a real
        regression here, since add_cluster persists whatever it is handed.
        The wrap-early-unwrap-late convention means this layer must still see
        the actual secret, wrapped, not pydantic's own masked literal."""
        cluster_ops.add_cluster.return_value = CLUSTER_ID
        body = {
            'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING,
            'backup_config': {
                'bucket_name': 'chosen',
                'access_key_id': 'minioadmin',
                'secret_access_key': 'topsecret',
            },
        }

        response = client.post('/api/v2/clusters/', json=body)

        assert response.status_code == 201
        credentials = cluster_ops.add_cluster.call_args.kwargs['backup_config']['credentials']
        assert credentials['access_key_id'].get_secret_value() == 'minioadmin'
        assert credentials['secret_access_key'].get_secret_value() == 'topsecret'

    def test_a_named_backup_bucket_is_passed_through(self, client, db, cluster, cluster_ops):
        cluster_ops.add_cluster.return_value = CLUSTER_ID
        body = {
            'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING,
            'backup_config': {'bucket_name': 'chosen', 'region': 'eu-central-1'},
        }

        response = client.post('/api/v2/clusters/', json=body)

        assert response.status_code == 201
        assert cluster_ops.add_cluster.call_args.kwargs['backup_config']['bucket_name'] == 'chosen'

    def test_vault_kms_settings_reach_add_cluster_as_json(self, client, db, cluster, cluster_ops):
        """The record stores kms_settings as given and write_to_db json-encodes
        it, so a pydantic AnyUrl in base_url failed every KMS-enabled create."""
        cluster_ops.add_cluster.return_value = CLUSTER_ID
        body = {
            'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING,
            'kms_settings': {'provider': 'vault', 'base_url': 'https://openbao.simplyblock.svc:8200'},
        }

        response = client.post('/api/v2/clusters/', json=body)

        assert response.status_code == 201
        kms_settings = cluster_ops.add_cluster.call_args.kwargs['kms_settings']
        assert isinstance(kms_settings['base_url'], str)
        json.dumps(kms_settings)

    def test_an_invalid_backup_config_is_still_rejected(self, client, db, cluster_ops):
        """Dropping the bucket requirement must not drop the rest of them."""
        body = {
            'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING,
            'backup_config': {'buckt_name': 'typo'},
        }

        response = client.post('/api/v2/clusters/', json=body)

        assert response.status_code == 422
        cluster_ops.add_cluster.assert_not_called()

    def test_omitted_hugepages_mem_defaults_to_computed(self, client, db, cluster, cluster_ops):
        """Unlike max_subsys/spdk_vcpu_count, hugepages_mem is only ever a
        floor on top of a figure computed from the other two -- 0 means
        "compute it", not "invalid"."""
        cluster_ops.add_cluster.return_value = CLUSTER_ID
        body = {'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING}
        del body['hugepages_mem']

        response = client.post('/api/v2/clusters/', json=body)

        assert response.status_code == 201
        assert cluster_ops.add_cluster.call_args.kwargs['hugepages_mem'] == 0

    def test_passes_inline_checksum_atomic_4k_and_md_journal(self, client, db, cluster, cluster_ops):
        cluster_ops.add_cluster.return_value = CLUSTER_ID

        response = client.post('/api/v2/clusters/', json={
            'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING,
            'inline_checksum': True, 'atomic_4k': True, 'md_journal': True,
        })
        response.raise_for_status()

        kwargs = cluster_ops.add_cluster.call_args.kwargs
        assert kwargs['inline_checksum'] is True
        assert kwargs['atomic_4k'] is True
        assert kwargs['md_journal'] is True

    def test_refuses_atomic_4k_without_inline_checksum(self, client, db, cluster, cluster_ops):
        response = client.post('/api/v2/clusters/', json={
            'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING,
            'atomic_4k': True,
        })

        assert response.status_code == 422
        assert 'atomic_4k requires inline_checksum' in response.text
        cluster_ops.add_cluster.assert_not_called()

    def test_integrity_defaults(self, client, db, cluster, cluster_ops):
        cluster_ops.add_cluster.return_value = CLUSTER_ID

        response = client.post('/api/v2/clusters/', json={'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING})
        response.raise_for_status()

        kwargs = cluster_ops.add_cluster.call_args.kwargs
        assert kwargs['inline_checksum'] is False
        assert kwargs['atomic_4k'] is False
        assert kwargs['md_journal'] is True

    def test_md_journal_can_be_turned_off(self, client, db, cluster, cluster_ops):
        cluster_ops.add_cluster.return_value = CLUSTER_ID

        response = client.post('/api/v2/clusters/', json={
            'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING, 'md_journal': False,
        })
        response.raise_for_status()

        assert cluster_ops.add_cluster.call_args.kwargs['md_journal'] is False


    def test_workload_names_are_passed_through(self, client, db, cluster, cluster_ops):
        """A second cluster in a namespace, and a supercluster's members, are
        reached through Services other than the constant ones, so the
        operator names them at creation."""
        cluster_ops.add_cluster.return_value = CLUSTER_ID
        names = {
            'snode_api_service': 'sb-prod-node-api',
            'spdk_proxy_service': 'sb-prod-spdk-proxy',
            'spdk_proxy_tls_secret': 'sb-prod-spdk-proxy-tls',
            'node_label_suffix': '-abc',
        }

        response = client.post('/api/v2/clusters/', json={
            'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING, **names})
        response.raise_for_status()

        kwargs = cluster_ops.add_cluster.call_args.kwargs
        for field, value in names.items():
            assert kwargs[field] == value

    def test_omitted_workload_names_are_the_constant_names(self, client, db, cluster, cluster_ops):
        cluster_ops.add_cluster.return_value = CLUSTER_ID

        response = client.post('/api/v2/clusters/', json={
            'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING})
        response.raise_for_status()

        kwargs = cluster_ops.add_cluster.call_args.kwargs
        assert kwargs['snode_api_service'] == 'simplyblock-storage-node-api'
        assert kwargs['spdk_proxy_service'] == 'simplyblock-spdk-proxy'
        assert kwargs['spdk_proxy_tls_secret'] == 'simplyblock-spdk-proxy-tls'
        assert kwargs['node_label_suffix'] == ''

    @pytest.mark.parametrize('field,value', [
        ('snode_api_service', 'Not_A_Service'),
        ('snode_api_service', 'a' * 64),
        ('spdk_proxy_service', ''),
        ('spdk_proxy_tls_secret', 'has space'),
        ('node_label_suffix', 'abc'),
        ('node_label_suffix', '-abcd'),
    ])
    def test_an_invalid_workload_name_is_rejected(self, client, db, cluster_ops, field, value):
        response = client.post('/api/v2/clusters/', json={
            'name': 'cluster-1', 'distr_ndcs': 1, 'distr_npcs': 2, **SIZING, field: value})

        assert response.status_code == 422
        cluster_ops.add_cluster.assert_not_called()

class TestGetCluster:

    def test_returns_cluster(self, client, db, cluster):
        response = client.get(f'/api/v2/clusters/{CLUSTER_ID}/')

        assert response.status_code == 200
        assert response.json()['id'] == CLUSTER_ID
        db.get_cluster_by_id.assert_called_once_with(CLUSTER_ID)

    def test_returns_the_recorded_workload_names(self, client, db, cluster):
        """The operator reads the record back: a control plane that predates
        the fields ignores them in the create body, and a cluster recorded
        with the constant names must not be taken for one with its own."""
        cluster.snode_api_service = 'sb-prod-node-api'
        cluster.node_label_suffix = '-abc'

        body = client.get(f'/api/v2/clusters/{CLUSTER_ID}/').json()

        assert body['snode_api_service'] == 'sb-prod-node-api'
        assert body['spdk_proxy_service'] == 'simplyblock-spdk-proxy'
        assert body['spdk_proxy_tls_secret'] == 'simplyblock-spdk-proxy-tls'
        assert body['node_label_suffix'] == '-abc'

    def test_unknown_cluster_returns_404(self, client, db):
        db.get_cluster_by_id.side_effect = KeyError('Cluster not found')

        response = client.get(f'/api/v2/clusters/{CLUSTER_ID}/')

        assert response.status_code == 404

    def test_reports_the_sync_replication_site_record(self, client, db, cluster):
        """Regression: 2026-10-22-cluster-dto-hides-site-record. The operators of
        a stretched cluster project the monitor's site record (lost_site,
        lost_site_state) and whether the cluster is a sync cluster into their
        StorageCluster status; the model carried all three and the DTO dropped
        them, so neither site could see a site being drained or fenced."""
        cluster.sync_replication = True
        cluster.lost_site = 'b'
        cluster.lost_site_state = 'fencing'

        body = client.get(f'/api/v2/clusters/{CLUSTER_ID}/').json()

        assert body['sync_replication'] is True
        assert body['lost_site'] == 'b'
        assert body['lost_site_state'] == 'fencing'

    def test_a_cluster_with_no_site_record_reports_empty_strings(self, client, db, cluster):
        body = client.get(f'/api/v2/clusters/{CLUSTER_ID}/').json()

        assert body['sync_replication'] is False
        assert body['lost_site'] == ''
        assert body['lost_site_state'] == ''


class TestUpdateCluster:

    def test_sets_name(self, client, cluster, cluster_ops):
        response = client.put(f'/api/v2/clusters/{CLUSTER_ID}/', json={'name': 'renamed'})

        assert response.status_code == 204
        cluster_ops.set_name.assert_called_once_with(CLUSTER_ID, 'renamed')

    def test_omitted_name_is_not_set(self, client, cluster, cluster_ops):
        response = client.put(f'/api/v2/clusters/{CLUSTER_ID}/', json={})

        assert response.status_code == 204
        cluster_ops.set_name.assert_not_called()

    def test_sets_backup_config_when_cluster_has_none(self, client, cluster, cluster_ops):
        response = client.put(
            f'/api/v2/clusters/{CLUSTER_ID}/',
            json={'backup_config': {'bucket_name': 'chosen', 'region': 'eu-central-1'}})

        assert response.status_code == 204
        cluster_ops.check_backup_config.assert_called_once_with(cluster)
        kwargs = cluster_ops.set_backup_config.call_args
        assert kwargs.args[0] == CLUSTER_ID
        assert kwargs.args[1]['bucket_name'] == 'chosen'

    def test_omitted_backup_config_is_not_set(self, client, cluster, cluster_ops):
        response = client.put(f'/api/v2/clusters/{CLUSTER_ID}/', json={})

        assert response.status_code == 204
        cluster_ops.check_backup_config.assert_not_called()
        cluster_ops.set_backup_config.assert_not_called()

    def test_refuses_a_backup_config_change_once_one_is_already_set(self, client, cluster, cluster_ops):
        """check_backup_config refuses before anything else in the request is
        applied -- the cluster already has a backup configuration. This is a
        state conflict (409), distinct from an invalid configuration (400):
        the operator relies on the status code alone to tell the two apart,
        with no message parsing."""
        cluster_ops.check_backup_config.side_effect = BackupAlreadyConfiguredError('already configured')

        response = client.put(
            f'/api/v2/clusters/{CLUSTER_ID}/',
            json={'name': 'renamed', 'backup_config': {'bucket_name': 'other'}})

        assert response.status_code == 409
        cluster_ops.set_name.assert_not_called()
        cluster_ops.set_backup_config.assert_not_called()

    def test_refuses_an_invalid_backup_config_with_400(self, client, cluster, cluster_ops):
        """Distinct from the 409 above: an invalid configuration is a 400,
        never confused with "already configured" by status code alone."""
        cluster_ops.set_backup_config.side_effect = ValueError('bucket_name is required')

        response = client.put(
            f'/api/v2/clusters/{CLUSTER_ID}/',
            json={'backup_config': {'endpoint': 'https://s3.example.com'}})

        assert response.status_code == 400


class TestDeleteCluster:

    def test_deletes_cluster(self, client, cluster, cluster_ops):
        response = client.delete(f'/api/v2/clusters/{CLUSTER_ID}/')

        assert response.status_code == 204
        cluster_ops.delete_cluster.assert_called_once_with(CLUSTER_ID, force=False)

    def test_force_brings_the_cluster_down(self, client, cluster, cluster_ops):
        response = client.delete(f'/api/v2/clusters/{CLUSTER_ID}/?force=true')

        assert response.status_code == 204
        cluster_ops.delete_cluster.assert_called_once_with(CLUSTER_ID, force=True)

    def test_conflict_maps_to_409(self, client, cluster, cluster_ops):
        cluster_ops.delete_cluster.side_effect = ValueError('cluster is not empty')

        response = client.delete(f'/api/v2/clusters/{CLUSTER_ID}/')

        assert response.status_code == 409


class TestClusterLifecycleActions:

    @pytest.mark.parametrize('action,operation', [
        ('start', 'cluster_grace_startup'),
        ('shutdown', 'cluster_grace_shutdown'),
        ('activate', 'cluster_activate'),
        ('expand', 'cluster_expand'),
    ])
    def test_runs_operation_on_cluster(self, client, cluster, cluster_ops, action, operation):
        response = client.post(f'/api/v2/clusters/{CLUSTER_ID}/{action}')

        assert response.status_code == 202
        getattr(cluster_ops, operation).assert_called_once_with(CLUSTER_ID)


class TestClusterStats:

    def test_capacity_passes_history(self, client, cluster, cluster_ops):
        cluster_ops.get_capacity.return_value = [{'date': 1}]

        response = client.get(f'/api/v2/clusters/{CLUSTER_ID}/capacity', params={'history': '10'})

        assert response.status_code == 200
        assert response.json() == [{'date': 1}]
        cluster_ops.get_capacity.assert_called_once_with(CLUSTER_ID, '10')

    def test_iostats(self, client, cluster, cluster_ops):
        cluster_ops.get_iostats_history.return_value = [{'date': 1}]

        response = client.get(f'/api/v2/clusters/{CLUSTER_ID}/iostats')

        assert response.status_code == 200
        cluster_ops.get_iostats_history.assert_called_once_with(CLUSTER_ID, None, with_sizes=True)

    def test_logs_pass_limit(self, client, cluster, cluster_ops):
        cluster_ops.get_log_events.return_value = [make_event()]

        response = client.get(f'/api/v2/clusters/{CLUSTER_ID}/logs', params={'limit': 10})

        assert response.status_code == 200
        (body,) = response.json()
        assert body['id'] == EVENT_ID
        assert body['message'] == 'started'
        cluster_ops.get_log_events.assert_called_once_with(CLUSTER_ID, 10)

    def test_logs_report_an_unassigned_storage_id_as_null(self, client, cluster, cluster_ops):
        cluster_ops.get_log_events.return_value = [
            make_event(storage_id=-1, object_dict={'cluster_device_order': -1}),
            make_event(storage_id=-1, object_dict={'cluster_device_order': 3}),
            make_event(storage_id=7),
        ]

        response = client.get(f'/api/v2/clusters/{CLUSTER_ID}/logs')

        assert response.status_code == 200
        assert [entry['storage_id'] for entry in response.json()] == [None, 3, 7]

    def test_logs_dispatches_watch_events(self, client, cluster, cluster_ops, watch_stream):
        cluster_ops.watch_events.return_value = watch_stream([make_event()])

        response = client.get(f'/api/v2/clusters/{CLUSTER_ID}/logs?watch=true')

        assert response.status_code == 200
        assert response.headers['content-type'].startswith('text/event-stream')
        assert 'event: snapshot' in response.text
        assert EVENT_ID in response.text
        cluster_ops.watch_events.assert_called_once_with(CLUSTER_ID)


class TestUpgradeCluster:

    def test_management_only_update(self, client, cluster, cluster_ops):
        response = client.post(
            f'/api/v2/clusters/{CLUSTER_ID}/update',
            json={'management_image': 'simplyblock/mgmt:2', 'spdk_image': None},
        )

        assert response.status_code == 204
        cluster_ops.update_cluster.assert_called_once_with(
            cluster_id=CLUSTER_ID,
            mgmt_image='simplyblock/mgmt:2',
            mgmt_only=True,
            spdk_image=None,
            restart=False,
        )

    def test_spdk_update_disables_mgmt_only(self, client, cluster, cluster_ops):
        client.post(
            f'/api/v2/clusters/{CLUSTER_ID}/update',
            json={'management_image': None, 'spdk_image': 'simplyblock/spdk:2', 'restart': True},
        )

        cluster_ops.update_cluster.assert_called_once_with(
            cluster_id=CLUSTER_ID,
            mgmt_image=None,
            mgmt_only=False,
            spdk_image='simplyblock/spdk:2',
            restart=True,
        )


class TestAddReplication:

    def test_calls_add_replication(self, client, cluster, cluster_ops):
        target = '11111111-1111-1111-1111-111111111112'

        response = client.post(
            f'/api/v2/clusters/{CLUSTER_ID}/addreplication',
            json={
                'snapshot_replication_target_cluster': target,
                'snapshot_replication_timeout': 30,
                'target_pool': 'pool-1',
            },
        )

        assert response.status_code == 202
        cluster_ops.add_replication.assert_called_once_with(
            source_cl_id=CLUSTER_ID,
            target_cl_id=target,
            timeout=30,
            target_pool='pool-1',
        )


class TestWatchClusters:

    def test_list_dispatches_watch_clusters(self, client, cluster, cluster_ops, watch_stream):
        cluster_ops.watch_clusters.return_value = watch_stream([cluster])

        response = client.get('/api/v2/clusters/?watch=true')

        assert response.status_code == 200
        assert response.headers['content-type'].startswith('text/event-stream')
        assert 'event: snapshot' in response.text
        assert CLUSTER_ID in response.text
        cluster_ops.watch_clusters.assert_called_once_with()

    def test_detail_dispatches_watch_cluster(self, client, cluster, cluster_ops, watch_stream):
        cluster_ops.watch_cluster.return_value = watch_stream([cluster])

        response = client.get(f'/api/v2/clusters/{CLUSTER_ID}/?watch=true')

        assert response.status_code == 200
        assert response.headers['content-type'].startswith('text/event-stream')
        assert 'event: snapshot' in response.text
        assert CLUSTER_ID in response.text
        cluster_ops.watch_cluster.assert_called_once_with(CLUSTER_ID)


class TestImagesAndWriteProtection:
    """What a Kubernetes rollout needs from the cluster record: the images the
    control plane starts a node with when nobody names one, and whether the
    cluster's distribs have been moved to v2 write protection. The operator
    resolves a node's desired SPDK image to the default when neither the node
    nor its cluster states one, and drives the write-protection switch as an
    operation of its own (operator design-release-upgrade.md, P0-3 and P0-4)."""

    def test_reports_the_default_spdk_images_behind_the_image_prefix(self, client, db, cluster):
        cluster.container_image_prefix = 'mirror.example.com'

        body = client.get(f'/api/v2/clusters/{CLUSTER_ID}/').json()

        assert body['default_spdk_image'] == cluster.prefixed_image(constants.SIMPLY_BLOCK_SPDK_ULTRA_IMAGE)
        assert body['default_spdk_proxy_image'] == cluster.prefixed_image(constants.SIMPLY_BLOCK_DOCKER_IMAGE)
        assert body['default_spdk_image'].split('/', 1)[0] == 'mirror.example.com'

    @pytest.mark.parametrize('v2', [True, False])
    def test_reports_the_write_protection_generation(self, client, db, cluster, v2):
        cluster.write_protection_v2 = v2

        assert client.get(f'/api/v2/clusters/{CLUSTER_ID}/').json()['write_protection_v2'] is v2

    def test_switch_write_protection_runs_the_switch(self, client, db, cluster, cluster_ops):
        cluster_ops.switch_write_protection.return_value = True

        response = client.post(f'/api/v2/clusters/{CLUSTER_ID}/switch-write-protection')

        assert response.status_code == 204
        cluster_ops.switch_write_protection.assert_called_once_with(CLUSTER_ID)

    def test_a_switch_that_did_not_complete_is_a_conflict(self, client, db, cluster, cluster_ops):
        """switch_write_protection returns False when no node is online or a
        node rejected the RPC, and leaves the cluster on v1. The caller retries
        once the nodes are back, so it is told the switch did not happen."""
        cluster_ops.switch_write_protection.return_value = False

        response = client.post(f'/api/v2/clusters/{CLUSTER_ID}/switch-write-protection')

        assert response.status_code == 409
