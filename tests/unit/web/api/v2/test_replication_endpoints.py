"""Unit tests for /api/v2/clusters/{id}/replication endpoints."""

from typing import ClassVar

from pydantic import SecretStr

from simplyblock_core.controllers.replication_policy_controller import (
    PeerConnection,
    ReplicationConfigError,
)
from simplyblock_core.peer.client import PeerUnreachableError
from simplyblock_core.utils.nvme import NvmeConnectEntry
from tests.unit.web.api.v2 import _factories as factories
from tests.unit.web.api.v2._factories import (
    CLUSTER_ID,
    REPLICATION_POLICY_ID,
    REPLICATION_TARGET_ID,
    STORAGE_NODE_ID,
    TARGET_CLUSTER_ID,
    TARGET_POOL_ID,
    VOLUME_ID,
)

TARGETS_URL = f'/api/v2/clusters/{CLUSTER_ID}/replication/targets/'
POLICIES_URL = f'/api/v2/clusters/{CLUSTER_ID}/replication/policies/'
RELATIONSHIPS_URL = f'/api/v2/clusters/{CLUSTER_ID}/replication/relationships/'


class TestListTargets:

    def test_returns_targets_from_controller(self, client, db, cluster, replication_target,
                                             replication_policy_controller):
        replication_policy_controller.list_targets.return_value = [replication_target]

        response = client.get(TARGETS_URL)

        assert response.status_code == 200
        (body,) = response.json()
        assert body['id'] == REPLICATION_TARGET_ID
        assert body['cluster_id'] == CLUSTER_ID
        assert body['target_name'] == 'site-b'
        assert body['target_cluster_id'] == TARGET_CLUSTER_ID
        assert body['target_pool_uuid'] == TARGET_POOL_ID
        replication_policy_controller.list_targets.assert_called_once_with(CLUSTER_ID)

    def test_unset_target_pool_serializes_as_null(self, client, db, cluster, replication_target,
                                                  replication_policy_controller):
        replication_target.target_pool_uuid = ''
        replication_policy_controller.list_targets.return_value = [replication_target]

        (body,) = client.get(TARGETS_URL).json()

        assert body['target_pool_uuid'] is None


class TestCreateTarget:

    def test_creates_target_and_links_to_it(self, client, db, cluster, replication_target,
                                            replication_policy_controller):
        replication_policy_controller.add_target.return_value = \
            f'{CLUSTER_ID}/{REPLICATION_TARGET_ID}'

        response = client.post(TARGETS_URL, json={
            'target_name': 'site-b',
            'target_cluster_id': TARGET_CLUSTER_ID,
            'target_pool_id': TARGET_POOL_ID,
            'timeout_sec': 600,
        })

        assert response.status_code == 201
        assert response.json()['id'] == REPLICATION_TARGET_ID
        assert response.headers['Location'].endswith(
            f'/clusters/{CLUSTER_ID}/replication/targets/{REPLICATION_TARGET_ID}/')
        args, kwargs = replication_policy_controller.add_target.call_args
        assert args == (CLUSTER_ID, 'site-b', TARGET_CLUSTER_ID)
        assert kwargs == {'target_pool': TARGET_POOL_ID, 'timeout_sec': 600, 'peer': None}

    def test_identifier_response_format(self, client, db, cluster, replication_target,
                                        replication_policy_controller):
        replication_policy_controller.add_target.return_value = \
            f'{CLUSTER_ID}/{REPLICATION_TARGET_ID}'

        response = client.post(TARGETS_URL + '?response-format=identifier', json={
            'target_name': 'site-b',
            'target_cluster_id': TARGET_CLUSTER_ID,
        })

        assert response.status_code == 201
        assert response.json() == REPLICATION_TARGET_ID

    def test_non_uuid_cluster_rejected(self, client, db, cluster, replication_policy_controller):
        response = client.post(TARGETS_URL, json={
            'target_name': 'site-b',
            'target_cluster_id': 'not-a-uuid',
        })

        assert response.status_code == 422
        replication_policy_controller.add_target.assert_not_called()

    def test_config_error_maps_to_400(self, client, db, cluster, replication_policy_controller):
        replication_policy_controller.add_target.side_effect = \
            ReplicationConfigError('A cluster cannot replicate to itself')

        response = client.post(TARGETS_URL, json={
            'target_name': 'site-b',
            'target_cluster_id': TARGET_CLUSTER_ID,
        })

        assert response.status_code == 400

    def test_unknown_cluster_maps_to_404(self, client, db, cluster, replication_policy_controller):
        replication_policy_controller.add_target.side_effect = KeyError('Cluster not found')

        response = client.post(TARGETS_URL, json={
            'target_name': 'site-b',
            'target_cluster_id': TARGET_CLUSTER_ID,
        })

        assert response.status_code == 404


class TestCreatePeerTarget:

    BODY: ClassVar[dict] = {
        'target_name': 'site-b',
        'target_cluster_id': TARGET_CLUSTER_ID,
        'peer_endpoint': 'https://cp-b.example:8443',
        'peer_secret': 'peer-plaintext',
        'peer_ca_cert': '-----BEGIN CERTIFICATE-----\n...\n-----END CERTIFICATE-----\n',
    }

    def test_passes_the_peer_connection_to_the_controller(self, client, db, cluster,
                                                         replication_target,
                                                         replication_policy_controller):
        replication_policy_controller.add_target.return_value =             f'{CLUSTER_ID}/{REPLICATION_TARGET_ID}'

        response = client.post(TARGETS_URL, json=self.BODY)

        assert response.status_code == 201
        peer = replication_policy_controller.add_target.call_args.kwargs['peer']
        assert isinstance(peer, PeerConnection)
        assert peer.endpoint == 'https://cp-b.example:8443'
        assert peer.secret.get_secret_value() == 'peer-plaintext'
        assert peer.ca_cert == self.BODY['peer_ca_cert']

    def test_detail_shows_the_endpoint_and_never_the_secret(self, client, db, cluster,
                                                           replication_target,
                                                           replication_policy_controller):
        replication_target.peer_endpoint = 'https://cp-b.example:8443'
        replication_target.peer_secret = SecretStr('peer-plaintext')
        replication_policy_controller.list_targets.return_value = [replication_target]

        response = client.get(TARGETS_URL)

        (body,) = response.json()
        assert body['peer_endpoint'] == 'https://cp-b.example:8443'
        assert 'peer-plaintext' not in response.text

    def test_a_local_target_has_no_peer_endpoint(self, client, db, cluster, replication_target,
                                                 replication_policy_controller):
        replication_policy_controller.list_targets.return_value = [replication_target]

        (body,) = client.get(TARGETS_URL).json()

        assert body['peer_endpoint'] is None

    def test_an_endpoint_without_a_secret_is_rejected(self, client, db, cluster,
                                                      replication_policy_controller):
        body = {k: v for k, v in self.BODY.items() if k != 'peer_secret'}

        response = client.post(TARGETS_URL, json=body)

        assert response.status_code == 422
        replication_policy_controller.add_target.assert_not_called()

    def test_a_secret_without_an_endpoint_is_rejected(self, client, db, cluster,
                                                      replication_policy_controller):
        body = {k: v for k, v in self.BODY.items() if k != 'peer_endpoint'}

        response = client.post(TARGETS_URL, json=body)

        assert response.status_code == 422
        replication_policy_controller.add_target.assert_not_called()

    def test_a_non_http_endpoint_is_rejected(self, client, db, cluster,
                                             replication_policy_controller):
        response = client.post(TARGETS_URL, json={**self.BODY, 'peer_endpoint': 'ftp://cp-b'})

        assert response.status_code == 422

    def test_an_unreachable_peer_maps_to_502(self, client, db, cluster,
                                             replication_policy_controller):
        replication_policy_controller.add_target.side_effect = PeerUnreachableError('refused')

        response = client.post(TARGETS_URL, json=self.BODY)

        assert response.status_code == 502
        assert 'peer-plaintext' not in response.text


class TestTargetInstance:

    def test_detail(self, client, db, cluster, replication_target):
        response = client.get(TARGETS_URL + f'{REPLICATION_TARGET_ID}/')

        assert response.status_code == 200
        assert response.json()['id'] == REPLICATION_TARGET_ID

    def test_target_of_another_cluster_is_not_found(self, client, db, cluster, replication_target):
        replication_target.cluster_id = TARGET_CLUSTER_ID

        response = client.get(TARGETS_URL + f'{REPLICATION_TARGET_ID}/')

        assert response.status_code == 404

    def test_delete(self, client, db, cluster, replication_target,
                    replication_policy_controller):
        response = client.delete(TARGETS_URL + f'{REPLICATION_TARGET_ID}/')

        assert response.status_code == 204
        replication_policy_controller.remove_target.assert_called_once_with(
            f'{CLUSTER_ID}/{REPLICATION_TARGET_ID}')

    def test_delete_of_used_target_maps_to_400(self, client, db, cluster, replication_target,
                                               replication_policy_controller):
        replication_policy_controller.remove_target.side_effect = \
            ReplicationConfigError('still used by 1 policy(ies)')

        response = client.delete(TARGETS_URL + f'{REPLICATION_TARGET_ID}/')

        assert response.status_code == 400

    def test_failover_reports_per_volume_results(self, client, db, cluster, replication_target,
                                                 replication_policy_controller):
        entry = NvmeConnectEntry(
            transport='tcp', ip='10.0.0.9', port=4420, nqn=f'nqn.orig:lvol:{VOLUME_ID}',
            reconnect_delay=2, ctrl_loss_tmo=60, fast_io_fail_tmo=15, nr_io_queues=8,
            keep_alive_tmo=5, connect='sudo nvme connect …', ns_id=7,
            target_lvol_id=VOLUME_ID,
        ).model_dump(by_alias=True)
        replication_policy_controller.failover_target.return_value = [
            {'lvol_id': VOLUME_ID, 'status': 'failed_over',
             'target_lvol_id': VOLUME_ID, 'connection_strings': [entry]},
            {'lvol_id': VOLUME_ID, 'status': 'skipped',
             'detail': 'already failed_over', 'target_lvol_id': ''},
        ]

        response = client.post(TARGETS_URL + f'{REPLICATION_TARGET_ID}/failover')

        assert response.status_code == 200
        done, skipped = response.json()
        assert done['status'] == 'failed_over'
        assert done['connection_strings'] == [entry]
        assert done['connection_strings'][0]['target-lvol-id'] == VOLUME_ID
        assert skipped['status'] == 'skipped'
        assert skipped['target_lvol_id'] is None


class TestListPolicies:

    def test_returns_policies_from_controller(self, client, db, cluster, replication_policy,
                                              replication_policy_controller):
        replication_policy_controller.list_policies.return_value = [replication_policy]

        response = client.get(POLICIES_URL)

        assert response.status_code == 200
        (body,) = response.json()
        assert body['id'] == REPLICATION_POLICY_ID
        assert body['policy_name'] == 'nightly'
        assert body['target_id'] == REPLICATION_TARGET_ID
        assert body['mode'] == 'failover'
        assert body['consistency_group'] is False
        assert body['group_node_id'] is None
        replication_policy_controller.list_policies.assert_called_once_with(CLUSTER_ID)

    def test_consistency_group_policy_reports_the_pinned_placement(
            self, client, db, cluster, replication_policy,
            replication_policy_controller):
        """The pinned node/LVS is what the operator needs to place new member
        volumes; without it in the DTO the placement rule is discoverable only
        through failed attaches."""
        from simplyblock_core.models.replication import ConsistencyGroup
        replication_policy.consistency_group = True
        group = ConsistencyGroup()
        group.uuid = '77777777-7777-7777-7777-777777777777'
        group.cluster_id = CLUSTER_ID
        group.policy_id = replication_policy.get_id()
        group.node_id = STORAGE_NODE_ID
        group.lvs_name = 'LVS_1'
        group.last_group_seq = 7
        db.get_consistency_group_for_policy.return_value = group
        replication_policy_controller.list_policies.return_value = [replication_policy]

        response = client.get(POLICIES_URL)

        assert response.status_code == 200
        (body,) = response.json()
        assert body['consistency_group'] is True
        assert body['group_node_id'] == STORAGE_NODE_ID
        assert body['group_lvs_name'] == 'LVS_1'
        assert body['group_last_seq'] == 7
        db.get_consistency_group_for_policy.assert_called_once_with(
            replication_policy.get_id())


class TestCreatePolicy:

    def test_creates_policy_and_links_to_it(self, client, db, cluster, replication_policy,
                                            replication_policy_controller):
        replication_policy_controller.add_policy.return_value = \
            f'{CLUSTER_ID}/{REPLICATION_POLICY_ID}'

        response = client.post(POLICIES_URL, json={
            'policy_name': 'nightly',
            'target_id': REPLICATION_TARGET_ID,
            'interval_min': 5,
            'mode': 'failover',
            'keep_replicated': 3,
        })

        assert response.status_code == 201
        assert response.json()['id'] == REPLICATION_POLICY_ID
        assert response.headers['Location'].endswith(
            f'/clusters/{CLUSTER_ID}/replication/policies/{REPLICATION_POLICY_ID}/')
        args, kwargs = replication_policy_controller.add_policy.call_args
        assert args == (CLUSTER_ID, 'nightly', REPLICATION_TARGET_ID)
        assert kwargs == {'interval_min': 5, 'mode': 'failover', 'keep_replicated': 3,
                          'consistency_group': False, 'rpo_target_seconds': None}

    def test_consistency_group_flag_reaches_the_controller(
            self, client, db, cluster, replication_policy,
            replication_policy_controller):
        """The operator (and any API client) opts a policy into a consistency
        group at creation; the flag must reach add_policy, which creates the
        group record — it cannot be added after the fact."""
        replication_policy_controller.add_policy.return_value = \
            f'{CLUSTER_ID}/{REPLICATION_POLICY_ID}'

        response = client.post(POLICIES_URL, json={
            'policy_name': 'nightly',
            'target_id': REPLICATION_TARGET_ID,
            'consistency_group': True,
        })

        assert response.status_code == 201
        _args, kwargs = replication_policy_controller.add_policy.call_args
        assert kwargs['consistency_group'] is True

    def test_rpo_target_reaches_the_controller(self, client, db, cluster, replication_policy,
                                               replication_policy_controller):
        """The declared RPO objective: RPO compliance is computed against
        this target, not the derived lag budget, so it must land on the
        policy record."""
        replication_policy_controller.add_policy.return_value = \
            f'{CLUSTER_ID}/{REPLICATION_POLICY_ID}'

        response = client.post(POLICIES_URL, json={
            'policy_name': 'nightly',
            'target_id': REPLICATION_TARGET_ID,
            'rpo_target_seconds': 600,
        })

        assert response.status_code == 201
        _args, kwargs = replication_policy_controller.add_policy.call_args
        assert kwargs['rpo_target_seconds'] == 600

    def test_negative_rpo_target_rejected(self, client, db, cluster,
                                          replication_policy_controller):
        response = client.post(POLICIES_URL, json={
            'policy_name': 'nightly',
            'target_id': REPLICATION_TARGET_ID,
            'rpo_target_seconds': -1,
        })

        assert response.status_code == 422
        replication_policy_controller.add_policy.assert_not_called()

    def test_unknown_mode_rejected(self, client, db, cluster, replication_policy_controller):
        response = client.post(POLICIES_URL, json={
            'policy_name': 'nightly',
            'target_id': REPLICATION_TARGET_ID,
            'mode': 'sideways',
        })

        assert response.status_code == 422
        replication_policy_controller.add_policy.assert_not_called()

    def test_keep_replicated_below_minimum_rejected(self, client, db, cluster,
                                                    replication_policy_controller):
        response = client.post(POLICIES_URL, json={
            'policy_name': 'nightly',
            'target_id': REPLICATION_TARGET_ID,
            'keep_replicated': 1,
        })

        assert response.status_code == 422
        replication_policy_controller.add_policy.assert_not_called()


class TestPolicyInstance:

    def test_detail(self, client, db, cluster, replication_policy):
        response = client.get(POLICIES_URL + f'{REPLICATION_POLICY_ID}/')

        assert response.status_code == 200
        assert response.json()['id'] == REPLICATION_POLICY_ID

    def test_detail_reports_the_rpo_target(self, client, db, cluster, replication_policy):
        replication_policy.rpo_target_seconds = 600

        body = client.get(POLICIES_URL + f'{REPLICATION_POLICY_ID}/').json()

        assert body['rpo_target_seconds'] == 600

    def test_unset_rpo_target_serializes_as_null(self, client, db, cluster, replication_policy):
        """0 on the record means "no declared objective" — the API reports
        that as null rather than a target of zero seconds."""
        body = client.get(POLICIES_URL + f'{REPLICATION_POLICY_ID}/').json()

        assert body['rpo_target_seconds'] is None

    def test_policy_of_another_cluster_is_not_found(self, client, db, cluster, replication_policy):
        replication_policy.cluster_id = TARGET_CLUSTER_ID

        response = client.get(POLICIES_URL + f'{REPLICATION_POLICY_ID}/')

        assert response.status_code == 404

    def test_delete(self, client, db, cluster, replication_policy,
                    replication_policy_controller):
        response = client.delete(POLICIES_URL + f'{REPLICATION_POLICY_ID}/')

        assert response.status_code == 204
        replication_policy_controller.remove_policy.assert_called_once_with(
            f'{CLUSTER_ID}/{REPLICATION_POLICY_ID}')

    def test_failover(self, client, db, cluster, replication_policy,
                      replication_policy_controller):
        replication_policy_controller.failover_policy.return_value = [
            {'lvol_id': VOLUME_ID, 'status': 'failed', 'detail': 'boom'},
        ]

        response = client.post(POLICIES_URL + f'{REPLICATION_POLICY_ID}/failover')

        assert response.status_code == 200
        (body,) = response.json()
        assert body['status'] == 'failed'
        assert body['detail'] == 'boom'
        replication_policy_controller.failover_policy.assert_called_once_with(
            f'{CLUSTER_ID}/{REPLICATION_POLICY_ID}')


class TestRelationshipOfVolume:

    def test_missing_relationship_is_404(self, client, db, cluster, replication_policy_controller):
        replication_policy_controller.get_relationship.return_value = None

        assert client.get(RELATIONSHIPS_URL + VOLUME_ID).status_code == 404
        replication_policy_controller.get_relationship.assert_called_once_with(VOLUME_ID)


class TestLatestReplicatedSnapshot:
    """The per-volume read: the newest fully replicated snapshot, on the
    secondary, as a cloneable object. A test-failover drill resolves its
    test point through this without touching real replication state."""

    def test_returns_the_target_side_snapshot(self, client, db, cluster, lvol_controller):
        snap = factories.make_snapshot(
            uuid='cccccccc-cccc-cccc-cccc-cccccccccccc',
            cluster_id=TARGET_CLUSTER_ID, pool_uuid=TARGET_POOL_ID,
            lvol=factories.make_volume(), group_id='', group_seq=0)
        lvol_controller.latest_replicated_snapshot.return_value = snap

        response = client.get(RELATIONSHIPS_URL + f'{VOLUME_ID}/latest-snapshot')

        assert response.status_code == 200
        body = response.json()
        assert body['snapshot_id'] == 'cccccccc-cccc-cccc-cccc-cccccccccccc'
        assert body['cluster_id'] == TARGET_CLUSTER_ID
        assert body['pool_id'] == TARGET_POOL_ID
        assert body['lvol_id'] == VOLUME_ID
        lvol_controller.latest_replicated_snapshot.assert_called_once_with(VOLUME_ID)

    def test_nothing_replicated_yet_is_a_404(self, client, db, cluster, lvol_controller):
        lvol_controller.latest_replicated_snapshot.return_value = None

        response = client.get(RELATIONSHIPS_URL + f'{VOLUME_ID}/latest-snapshot')

        assert response.status_code == 404

    def test_unknown_volume_is_a_404(self, client, db, cluster, lvol_controller):
        lvol_controller.latest_replicated_snapshot.side_effect = KeyError('LVol not found')

        response = client.get(RELATIONSHIPS_URL + f'{VOLUME_ID}/latest-snapshot')

        assert response.status_code == 404

    def test_unreachable_peer_is_a_502(self, client, db, cluster, lvol_controller):
        """Split control planes: the copies are on the peer's, which is down."""
        lvol_controller.latest_replicated_snapshot.side_effect = PeerUnreachableError('connection refused')

        response = client.get(RELATIONSHIPS_URL + f'{VOLUME_ID}/latest-snapshot')

        assert response.status_code == 502
        assert 'Peer control plane' in response.json()['detail']


class TestLatestReplicatedGeneration:
    """The consistency-group form of the latest-replicated-snapshot read:
    one complete generation, every member as a cloneable object on the
    secondary."""

    def test_returns_the_generation_and_its_members(self, client, db, cluster,
                                                     replication_policy,
                                                     replication_policy_controller):
        member = factories.make_snapshot(
            uuid='dddddddd-dddd-dddd-dddd-dddddddddddd',
            cluster_id=TARGET_CLUSTER_ID, pool_uuid=TARGET_POOL_ID,
            lvol=factories.make_volume(), group_id='some-group', group_seq=3)
        replication_policy_controller.latest_replicated_generation.return_value = (
            3, {VOLUME_ID: member})

        response = client.get(POLICIES_URL + f'{REPLICATION_POLICY_ID}/latest-generation')

        assert response.status_code == 200
        body = response.json()
        assert body['group_seq'] == 3
        assert len(body['members']) == 1
        assert body['members'][0]['snapshot_id'] == 'dddddddd-dddd-dddd-dddd-dddddddddddd'
        replication_policy_controller.latest_replicated_generation.assert_called_once_with(
            f'{CLUSTER_ID}/{REPLICATION_POLICY_ID}')

    def test_refusal_maps_to_400(self, client, db, cluster, replication_policy,
                                 replication_policy_controller):
        replication_policy_controller.latest_replicated_generation.side_effect = \
            ReplicationConfigError('no generation is fully replicated for every member yet')

        response = client.get(POLICIES_URL + f'{REPLICATION_POLICY_ID}/latest-generation')

        assert response.status_code == 400

    def test_unreachable_peer_is_a_502(self, client, db, cluster, replication_policy,
                                       replication_policy_controller):
        """Split control planes: the copies are on the peer's, which is down."""
        replication_policy_controller.latest_replicated_generation.side_effect = \
            PeerUnreachableError('connection refused')

        response = client.get(POLICIES_URL + f'{REPLICATION_POLICY_ID}/latest-generation')

        assert response.status_code == 502
        assert 'Peer control plane' in response.json()['detail']


SOURCE_GROUP = '11111111-2222-3333-4444-555555555555/66666666-7777-8888-9999-aaaaaaaaaaaa'
REPLICATED_GROUPS_URL = f'/api/v2/clusters/{CLUSTER_ID}/replication/replicated-groups/'


class TestFailoverReplicatedGroup:
    """The fail-over of a source cluster's group on this cluster, from the
    copies here, with no record of the group or the source cluster."""

    def test_returns_the_members_like_the_group_promote(self, client, db, cluster,
                                                        replication_policy_controller):
        replication_policy_controller.failover_replicated_group.return_value = [
            {"lvol_id": "M1", "status": "failed_over", "target_lvol_id": "C1",
             "connection_strings": [], "warnings": []}]

        response = client.post(REPLICATED_GROUPS_URL + f'{SOURCE_GROUP}/failover')

        assert response.status_code == 200
        assert response.json() == {"members": [
            {"lvol_id": "M1", "status": "failed_over", "target_lvol_id": "C1",
             "connection_strings": [], "warnings": []}]}
        replication_policy_controller.failover_replicated_group.assert_called_once_with(
            CLUSTER_ID, SOURCE_GROUP)

    def test_no_complete_generation_here_is_a_409(self, client, db, cluster,
                                                  replication_policy_controller):
        replication_policy_controller.failover_replicated_group.return_value = []

        response = client.post(REPLICATED_GROUPS_URL + f'{SOURCE_GROUP}/failover')

        assert response.status_code == 409
        assert 'no complete replicated generation' in response.json()['detail']

    def test_a_failed_member_is_a_409_without_its_detail(self, client, db, cluster,
                                                         replication_policy_controller):
        replication_policy_controller.failover_replicated_group.return_value = [
            {"lvol_id": "M1", "status": "failed", "detail": "node 10.0.0.7 offline"}]

        response = client.post(REPLICATED_GROUPS_URL + f'{SOURCE_GROUP}/failover')

        assert response.status_code == 409
        assert '10.0.0.7' not in response.text

    def test_a_group_id_that_is_not_a_uuid_is_a_422(self, client, db, cluster,
                                                    replication_policy_controller):
        response = client.post(REPLICATED_GROUPS_URL + 'not-a-cluster/g/failover')

        assert response.status_code == 422
        replication_policy_controller.failover_replicated_group.assert_not_called()


class TestResolveReplicatedGroup:
    """Where a source cluster's group lives now, answered by this control plane
    from its own records, for a VolumeGroupReplication that keeps the source's
    group handle after a fail-over with the source cut off."""

    def test_returns_the_group_here_and_each_members_volume(self, client, db, cluster,
                                                           replication_policy_controller):
        source_cluster, group = SOURCE_GROUP.split('/')
        replication_policy_controller.resolve_replicated_group.return_value = {
            "active_cluster_id": CLUSTER_ID, "active_group_id": "GB",
            "members": [{"origin_handle": f"{source_cluster}:P:M1",
                         "active_handle": f"{CLUSTER_ID}:P:C1"}]}

        response = client.get(REPLICATED_GROUPS_URL + f'{SOURCE_GROUP}/resolution')

        assert response.status_code == 200
        assert response.json() == {
            "cluster_id": source_cluster, "group_id": group,
            "active_cluster_id": CLUSTER_ID, "active_group_id": "GB",
            "members": [{"origin_handle": f"{source_cluster}:P:M1",
                         "active_handle": f"{CLUSTER_ID}:P:C1"}]}
        replication_policy_controller.resolve_replicated_group.assert_called_once_with(SOURCE_GROUP)

    def test_a_group_not_failed_over_here_is_not_a_404(self, client, db, cluster,
                                                       replication_policy_controller):
        replication_policy_controller.resolve_replicated_group.return_value = {
            "active_cluster_id": "", "active_group_id": "", "members": []}

        response = client.get(REPLICATED_GROUPS_URL + f'{SOURCE_GROUP}/resolution')

        assert response.status_code == 200
        assert response.json()["active_group_id"] == ""
