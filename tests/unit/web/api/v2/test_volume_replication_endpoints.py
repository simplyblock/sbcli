"""Unit tests for the volume replication endpoints and the policy assignment
folded into the volume PUT."""

from datetime import UTC, datetime

from simplyblock_core.controllers.replication_policy_controller import (
    ReplicationConfigError,
)
from simplyblock_core.models.lvol_model import LVol
from tests.unit.web.api.v2 import _factories as factories
from tests.unit.web.api.v2._factories import (
    CLUSTER_ID,
    POOL_ID,
    REPLICATION_POLICY_ID,
    TARGET_CLUSTER_ID,
    TASK_ID,
    VOLUME_ID,
)

VOLUME_URL = f'/api/v2/clusters/{CLUSTER_ID}/storage-pools/{POOL_ID}/volumes/{VOLUME_ID}/'
REPLICATION_URL = VOLUME_URL + 'replication/'
TARGET_VOLUME_ID = '33333333-3333-3333-3333-333333333334'
REPLICATION_ID = 'abababab-abab-abab-abab-abababababab'


def _relationship(**overrides):
    relationship = {
        'replication_id': REPLICATION_ID,
        'source_lvol_id': VOLUME_ID,
        'target_lvol_id': TARGET_VOLUME_ID,
        'source_cluster_id': CLUSTER_ID,
        'target_cluster_id': TARGET_CLUSTER_ID,
        'mode': 'failover',
        'state': 'replicating',
        'direction': 'to_target',
        'target_nqn': 'nqn.2023-02.io.simplyblock:volume-1',
        'target_ns_id': 1,
        'is_source': True,
    }
    relationship.update(overrides)
    return relationship


class TestAssignPolicyThroughUpdate:

    def test_setting_the_policy_attaches_it(self, client, db, volume, lvol_controller,
                                            replication_policy_controller):
        response = client.put(VOLUME_URL, json={'replication_policy_id': REPLICATION_POLICY_ID})

        assert response.status_code == 204
        replication_policy_controller.attach_policy.assert_called_once_with(
            VOLUME_ID, REPLICATION_POLICY_ID)

    def test_null_policy_detaches_it(self, client, db, volume, lvol_controller,
                                     replication_policy_controller):
        response = client.put(VOLUME_URL, json={'replication_policy_id': None})

        assert response.status_code == 204
        replication_policy_controller.detach_policy.assert_called_once_with(VOLUME_ID)

    def test_omitting_the_policy_leaves_it_alone(self, client, db, volume, lvol_controller,
                                                 replication_policy_controller):
        response = client.put(VOLUME_URL, json={'name': 'volume-renamed'})

        assert response.status_code == 204
        replication_policy_controller.attach_policy.assert_not_called()
        replication_policy_controller.detach_policy.assert_not_called()

    def test_non_uuid_policy_rejected(self, client, db, volume, lvol_controller,
                                      replication_policy_controller):
        response = client.put(VOLUME_URL, json={'replication_policy_id': 'nightly'})

        assert response.status_code == 422
        replication_policy_controller.attach_policy.assert_not_called()

    def test_attach_config_error_maps_to_400(self, client, db, volume, lvol_controller,
                                             replication_policy_controller):
        replication_policy_controller.attach_policy.side_effect = \
            ReplicationConfigError('Replication policy nightly is not active')

        response = client.put(VOLUME_URL, json={'replication_policy_id': REPLICATION_POLICY_ID})

        assert response.status_code == 400

    def test_unknown_policy_maps_to_404(self, client, db, volume, lvol_controller,
                                        replication_policy_controller):
        replication_policy_controller.attach_policy.side_effect = KeyError('policy not found')

        response = client.put(VOLUME_URL, json={'replication_policy_id': REPLICATION_POLICY_ID})

        assert response.status_code == 404

    def test_detach_during_cutover_maps_to_409(self, client, db, volume, lvol_controller,
                                               replication_policy_controller):
        replication_policy_controller.detach_policy.side_effect = \
            ReplicationConfigError('cutover in flight')

        response = client.put(VOLUME_URL, json={'replication_policy_id': None})

        assert response.status_code == 409

    def test_size_and_policy_are_applied_together(self, client, db, volume, lvol_controller,
                                                  replication_policy_controller):
        response = client.put(VOLUME_URL, json={
            'size': '20G',
            'replication_policy_id': REPLICATION_POLICY_ID,
        })

        assert response.status_code == 204
        lvol_controller.resize_lvol.assert_called_once()
        replication_policy_controller.attach_policy.assert_called_once()


class TestRelationship:

    def test_returns_the_relationship(self, client, db, volume, replication_policy_controller):
        replication_policy_controller.get_relationship.return_value = _relationship()

        response = client.get(REPLICATION_URL)

        assert response.status_code == 200
        body = response.json()
        assert body['replication_id'] == REPLICATION_ID
        assert body['source_lvol_id'] == VOLUME_ID
        assert body['target_lvol_id'] == TARGET_VOLUME_ID
        assert body['state'] == 'replicating'
        assert body['direction'] == 'to_target'
        assert body['is_source'] is True

    def test_blank_counterpart_serializes_as_null(self, client, db, volume,
                                                  replication_policy_controller):
        replication_policy_controller.get_relationship.return_value = \
            _relationship(target_lvol_id='')

        body = client.get(REPLICATION_URL).json()

        assert body['target_lvol_id'] is None

    def test_missing_relationship_maps_to_404(self, client, db, volume,
                                              replication_policy_controller):
        replication_policy_controller.get_relationship.return_value = None

        assert client.get(REPLICATION_URL).status_code == 404


def _status(**overrides):
    """A steady-state status dict as ``get_replication_info`` computes it."""
    status = {
        'role': 'source',
        'state': 'in_sync',
        'last_replicated_at': 1758000000,
        'lag_seconds': 42,
        'lag_budget_seconds': 900,
        'outstanding_count': 1,
        'outstanding_bytes': 1048576,
        'failing_count': 0,
        'max_retry_reached': 0,
        'last_cycle_bytes': 2097152,
        'last_cycle_seconds': 12,
        'resyncing': False,
    }
    status.update(overrides)
    return status


class TestStatus:
    """The typed steady-state status read.

    The endpoint exists for the volume's whole replicated life, unlike the
    relationship read, which only has cutover records to serve, so the
    csi-addons adapter can derive conditions and ``lastSyncTime`` from it on
    every reconcile.
    """

    def test_returns_the_typed_steady_state_status(self, client, db, volume, lvol_controller):
        lvol_controller.get_replication_info.return_value = _status()

        response = client.get(REPLICATION_URL + 'status')

        assert response.status_code == 200
        body = response.json()
        assert body['role'] == 'source'
        assert body['state'] == 'in_sync'
        assert (datetime.fromisoformat(body['last_replicated_at'])
                == datetime.fromtimestamp(1758000000, tz=UTC))
        assert body['lag_seconds'] == 42
        assert body['lag_budget_seconds'] == 900
        assert body['outstanding_count'] == 1
        assert body['outstanding_bytes'] == 1048576
        assert body['failing_count'] == 0
        assert body['max_retry_reached'] is False
        assert body['last_cycle_bytes'] == 2097152
        assert body['last_cycle_seconds'] == 12
        assert body['resyncing'] is False
        lvol_controller.get_replication_info.assert_called_once_with(VOLUME_ID)

    def test_a_volume_that_never_replicated_is_a_valid_answer(self, client, db, volume,
                                                              lvol_controller):
        """``state: not_replicating, role: none`` — never a 404 for a volume
        that exists, because Ramen polls the status for the volume's whole
        life, including before the first snapshot ships."""
        lvol_controller.get_replication_info.return_value = _status(
            role='none', state='not_replicating', last_replicated_at=None,
            lag_seconds=None, lag_budget_seconds=None, outstanding_count=0,
            outstanding_bytes=0, last_cycle_bytes=None, last_cycle_seconds=None)

        response = client.get(REPLICATION_URL + 'status')

        assert response.status_code == 200
        body = response.json()
        assert body['role'] == 'none'
        assert body['state'] == 'not_replicating'
        assert body['last_replicated_at'] is None
        assert body['lag_seconds'] is None
        assert body['lag_budget_seconds'] is None

    def test_exhausted_retries_surface_as_a_flag(self, client, db, volume, lvol_controller):
        """The DTO reports WHETHER a task gave up; the count is an internal."""
        lvol_controller.get_replication_info.return_value = _status(
            state='error', max_retry_reached=2)

        body = client.get(REPLICATION_URL + 'status').json()

        assert body['state'] == 'error'
        assert body['max_retry_reached'] is True

    def test_resync_in_flight_is_reported(self, client, db, volume, lvol_controller):
        lvol_controller.get_replication_info.return_value = _status(
            role='failed_over', state='replicating', resyncing=True)

        body = client.get(REPLICATION_URL + 'status').json()

        assert body['role'] == 'failed_over'
        assert body['resyncing'] is True


class TestStartStopTrigger:

    def test_start_passes_parameters(self, client, db, volume, lvol_controller):
        response = client.post(REPLICATION_URL + 'start', json={
            'replication_cluster_id': TARGET_CLUSTER_ID,
            'mode': 'migration',
            'interval_min': 15,
        })

        assert response.status_code == 204
        args, kwargs = lvol_controller.replication_start.call_args
        assert args == (VOLUME_ID,)
        assert kwargs == {
            'replication_cluster_id': TARGET_CLUSTER_ID,
            'replication_pool_id': None,
            'mode': 'migration',
            'interval_min': 15,
        }

    def test_start_passes_the_destination_pool(self, client, db, volume, lvol_controller):
        response = client.post(REPLICATION_URL + 'start', json={
            'replication_cluster_id': TARGET_CLUSTER_ID,
            'replication_pool_id': POOL_ID,
            'mode': 'migration',
        })

        assert response.status_code == 204
        assert lvol_controller.replication_start.call_args.kwargs['replication_pool_id'] == POOL_ID

    def test_a_refused_destination_is_400_with_the_reason(self, client, db, volume, lvol_controller):
        lvol_controller.replication_start_error.return_value = 'cluster X is the volume\'s own cluster'

        response = client.post(REPLICATION_URL + 'start', json={
            'replication_cluster_id': TARGET_CLUSTER_ID, 'mode': 'migration',
        })

        assert response.status_code == 400
        assert 'own cluster' in response.json()['detail']
        lvol_controller.replication_start.assert_not_called()

    def test_start_without_body_uses_cluster_default(self, client, db, volume, lvol_controller):
        response = client.post(REPLICATION_URL + 'start')

        assert response.status_code == 204
        assert lvol_controller.replication_start.call_args.kwargs == {
            'replication_cluster_id': None, 'replication_pool_id': None,
            'mode': None, 'interval_min': None,
        }

    def test_unknown_mode_rejected(self, client, db, volume, lvol_controller):
        response = client.post(REPLICATION_URL + 'start', json={'mode': 'sideways'})

        assert response.status_code == 422
        lvol_controller.replication_start.assert_not_called()

    def test_negative_interval_rejected(self, client, db, volume, lvol_controller):
        response = client.post(REPLICATION_URL + 'start', json={'interval_min': -1})

        assert response.status_code == 422
        lvol_controller.replication_start.assert_not_called()

    def test_stop(self, client, db, volume, lvol_controller):
        response = client.post(REPLICATION_URL + 'stop')

        assert response.status_code == 204
        lvol_controller.replication_stop.assert_called_once_with(VOLUME_ID)

    def test_trigger(self, client, db, volume, lvol_controller):
        response = client.post(REPLICATION_URL + 'trigger')

        assert response.status_code == 204
        lvol_controller.replication_trigger.assert_called_once_with(VOLUME_ID)


class TestCutover:

    def test_failover(self, client, db, volume, lvol_controller):
        lvol_controller.replicate_lvol_on_target_cluster.return_value = {
            'lvol_id': TARGET_VOLUME_ID, 'nqn': 'nqn.x', 'ns_id': 1, 'connection_strings': [],
        }

        response = client.post(REPLICATION_URL + 'failover')

        assert response.status_code == 204
        assert response.content == b''
        lvol_controller.replicate_lvol_on_target_cluster.assert_called_once_with(
            VOLUME_ID, generation=0)

    def test_failover_forwards_the_requested_generation(self, client, db, volume,
                                                        lvol_controller):
        """``generation`` selects which retained point-in-time to come up on.

        It has to reach the controller: dropping it silently fails the volume
        over to the NEWEST copy, which in the case this parameter exists for —
        recovering from a logical corruption — is the copy that faithfully
        replicated the corruption.
        """
        lvol_controller.replicate_lvol_on_target_cluster.return_value = {
            'lvol_id': TARGET_VOLUME_ID, 'nqn': 'nqn.x', 'ns_id': 1, 'connection_strings': [],
        }

        response = client.post(REPLICATION_URL + 'failover?generation=2')

        assert response.status_code == 204
        lvol_controller.replicate_lvol_on_target_cluster.assert_called_once_with(
            VOLUME_ID, generation=2)

    def test_negative_generation_rejected(self, client, db, volume, lvol_controller):
        response = client.post(REPLICATION_URL + 'failover?generation=-1')

        assert response.status_code == 400
        lvol_controller.replicate_lvol_on_target_cluster.assert_not_called()

    def test_failed_failover_is_an_error(self, client, db, volume, lvol_controller):
        lvol_controller.replicate_lvol_on_target_cluster.return_value = (False, 'node is not online')

        response = client.post(REPLICATION_URL + 'failover')

        assert response.status_code == 500
        assert response.json()['detail'] == 'node is not online'

    def test_failover_while_the_first_replicated_snapshot_is_in_flight_is_409(
            self, client, db, volume, lvol_controller):
        """Regression: 2026-09-24-failover-converging-500 — during a Ramen
        relocate-back, promote is (correctly) retried while the fail-back's
        first reverse-replicated snapshot is still transferring, and the volume
        being failed over actively replicates toward the target
        (do_replicate=True). Answering 500 made the csi driver map it to a
        generic UNAVAILABLE and the csi-addons controller log a full stack
        trace every few seconds for what is a normal, bounded wait; 409 is the
        route's own established code for "converging, retry" (see the planned
        demote gate above), which the driver maps to a clean retryable
        ABORTED."""
        volume.do_replicate = True
        lvol_controller.replicate_lvol_on_target_cluster.return_value = (
            False, 'No replicated snapshot on target yet')

        response = client.post(REPLICATION_URL + 'failover')

        assert response.status_code == 409

    def test_failover_with_no_snapshot_and_no_replication_configured_stays_500(
            self, client, db, volume, lvol_controller):
        """The twin of the 409 case: the same backend message on a volume that
        does NOT replicate toward anything is a genuine error — nothing is in
        flight, no retry will ever succeed — and must keep failing loudly."""
        volume.do_replicate = False
        lvol_controller.replicate_lvol_on_target_cluster.return_value = (
            False, 'No replicated snapshot on target yet')

        response = client.post(REPLICATION_URL + 'failover')

        assert response.status_code == 500

    def test_unplanned_failover_ignores_demote_state(self, client, db, volume, lvol_controller):
        """The default (unplanned) path is unconditional -- matches today's
        behavior, since an unplanned failover's whole premise is that the
        source may never have been reachable to demote."""
        lvol_controller.replicate_lvol_on_target_cluster.return_value = {
            'lvol_id': TARGET_VOLUME_ID, 'nqn': 'nqn.x', 'ns_id': 1, 'connection_strings': [],
        }

        response = client.post(REPLICATION_URL + 'failover')

        assert response.status_code == 204
        lvol_controller.replicate_lvol_on_target_cluster.assert_called_once_with(
            VOLUME_ID, generation=0)

    def test_planned_failover_proceeds_once_demoted(self, client, db, volume, lvol_controller):
        volume.replication_demote_state = LVol.REPLICATION_DEMOTE_DONE
        lvol_controller.replicate_lvol_on_target_cluster.return_value = {
            'lvol_id': TARGET_VOLUME_ID, 'nqn': 'nqn.x', 'ns_id': 1, 'connection_strings': [],
        }

        response = client.post(REPLICATION_URL + 'failover?planned=true')

        assert response.status_code == 204
        lvol_controller.replicate_lvol_on_target_cluster.assert_called_once_with(
            VOLUME_ID, generation=0)

    def test_planned_failover_while_demote_is_converging_is_409(self, client, db, volume,
                                                                lvol_controller):
        """Retryable, never FAILED_PRECONDITION: the vendored csi-addons
        controller auto-escalates ANY FAILED_PRECONDITION from a force=false
        promote to force=true on the very same reconcile (no wait-and-retry
        grace period upstream). Returning anything that maps to
        codes.FailedPrecondition here would silently force through a promote
        while demote is still converging and lose data."""
        volume.replication_demote_state = LVol.REPLICATION_DEMOTE_PENDING

        response = client.post(REPLICATION_URL + 'failover?planned=true')

        assert response.status_code == 409
        lvol_controller.replicate_lvol_on_target_cluster.assert_not_called()

    def test_planned_failover_without_any_demote_but_source_down_is_412(
            self, client, db, volume, lvol_controller):
        """No demote was ever requested, AND the source is not healthy: this
        is the case that SHOULD let the vendored controller's force-escalation
        take over, for a genuinely unplanned failover the caller only
        attempted as 'planned'."""
        lvol_controller.replication_source_online.return_value = False

        response = client.post(REPLICATION_URL + 'failover?planned=true')

        assert response.status_code == 412
        lvol_controller.replicate_lvol_on_target_cluster.assert_not_called()

    def test_planned_failover_without_any_demote_but_source_online_is_a_noop(
            self, client, db, volume, lvol_controller):
        """No demote was ever requested, but the source is genuinely healthy
        and still serving here: this is the vendored csi-addons controller's
        OWN first-ever reconcile of a VolumeReplication that has always lived
        at this cluster, not a disaster -- so this succeeds as the no-op it
        is, WITHOUT materializing a clone nothing will ever read."""
        lvol_controller.replication_source_online.return_value = True

        response = client.post(REPLICATION_URL + 'failover?planned=true')

        assert response.status_code == 204
        lvol_controller.replicate_lvol_on_target_cluster.assert_not_called()

    def test_commit_points_at_the_cutover_task(self, client, db, volume, lvol_controller):
        lvol_controller.replication_commit.return_value = {
            'cutover_task_queued': True, 'task_id': TASK_ID,
        }

        response = client.post(REPLICATION_URL + 'commit')

        assert response.status_code == 202
        assert response.content == b''
        assert response.headers['Location'].endswith(f'/clusters/{CLUSTER_ID}/tasks/{TASK_ID}/')
        lvol_controller.replication_commit.assert_called_once_with(VOLUME_ID, delete_source=False)

    def test_a_second_commit_is_409_naming_the_task(self, client, db, volume, lvol_controller):
        """A cutover already queued, running, or finished is reported as a
        conflict naming its task, so a caller resending the commit learns the
        task it is waiting on."""
        lvol_controller.replication_commit.return_value = {
            'cutover_task_queued': False, 'conflict': True, 'task_id': TASK_ID,
        }

        response = client.post(REPLICATION_URL + 'commit')

        assert response.status_code == 409
        assert response.headers['Location'].endswith(f'/clusters/{CLUSTER_ID}/tasks/{TASK_ID}/')
        assert response.json()['task_id'] == TASK_ID

    def test_unqueued_cutover_is_an_error(self, client, db, volume, lvol_controller):
        lvol_controller.replication_commit.return_value = False

        assert client.post(REPLICATION_URL + 'commit').status_code == 500

    def test_demote_not_yet_done_is_202(self, client, db, volume, lvol_controller):
        """Still waiting on the final snapshot to land -- the driver re-drives."""
        lvol_controller.demote_lvol.return_value = {'demoted': False}

        response = client.post(REPLICATION_URL + 'demote')

        assert response.status_code == 202
        assert response.json() == {'demoted': False}
        lvol_controller.demote_lvol.assert_called_once_with(VOLUME_ID, superseded=False)

    def test_demote_done_is_204(self, client, db, volume, lvol_controller):
        lvol_controller.demote_lvol.return_value = {'demoted': True}

        response = client.post(REPLICATION_URL + 'demote')

        assert response.status_code == 204
        assert response.content == b''

    def test_failed_demote_is_an_error(self, client, db, volume, lvol_controller):
        lvol_controller.demote_lvol.return_value = (False, 'no space')

        response = client.post(REPLICATION_URL + 'demote')

        assert response.status_code == 500
        # The internal error is logged server-side, never exposed to the caller
        # (CodeQL: information exposure through an exception).
        assert response.json()['detail'] == 'demote failed'
        assert 'no space' not in response.json()['detail']

    def test_a_superseded_demote_is_passed_on(self, client, db, volume, lvol_controller):
        """The fence order from the layer above: this volume was failed over
        elsewhere, so the demote fences it and takes no demote cut."""
        lvol_controller.demote_lvol.return_value = {'demoted': True}

        response = client.post(REPLICATION_URL + 'demote?superseded=true')

        assert response.status_code == 204
        lvol_controller.demote_lvol.assert_called_once_with(VOLUME_ID, superseded=True)

    def test_a_superseded_demote_on_a_sync_cluster_is_400(self, client, db, cluster, volume,
                                                          lvol_controller):
        """Sync replication has no failover record on another site to defer to."""
        cluster.sync_replication = True

        response = client.post(REPLICATION_URL + 'demote?superseded=true&site=a')

        assert response.status_code == 400
        lvol_controller.demote_lvol.assert_not_called()

    def test_failback(self, client, db, volume, lvol_controller):
        lvol_controller.replication_failback.return_value = True

        response = client.post(REPLICATION_URL + 'failback',
                               json={'source_cluster_id': TARGET_CLUSTER_ID})

        assert response.status_code == 204
        lvol_controller.replication_failback.assert_called_once_with(
            VOLUME_ID, source_cluster_id=TARGET_CLUSTER_ID)

    def test_failback_without_source_cluster(self, client, db, volume, lvol_controller):
        lvol_controller.replication_failback.return_value = True

        response = client.post(REPLICATION_URL + 'failback', json={})

        assert response.status_code == 204
        lvol_controller.replication_failback.assert_called_once_with(
            VOLUME_ID, source_cluster_id=None)

    def test_failed_failback_is_an_error(self, client, db, volume, lvol_controller):
        lvol_controller.replication_failback.return_value = False

        assert client.post(REPLICATION_URL + 'failback', json={}).status_code == 500

    def test_failover_warnings_are_200(self, client, db, volume, lvol_controller):
        lvol_controller.replicate_lvol_on_target_cluster.return_value = {'warnings': ['member x left']}

        response = client.post(REPLICATION_URL + 'failover')

        assert response.status_code == 200
        assert response.json() == {'warnings': ['member x left']}

    def test_failover_documents_the_warnings_body(self, client):
        path = (REPLICATION_URL.replace(VOLUME_ID, '{volume_id}').replace(CLUSTER_ID, '{cluster_id}')
                .replace(POOL_ID, '{pool_id}') + 'failover')
        responses = client.app.openapi()['paths'][path]['post']['responses']
        assert 'warnings' in responses['200']['description']


class TestTasks:

    def test_lists_replication_tasks(self, client, db, volume, lvol_controller):
        lvol_controller.list_replication_tasks.return_value = [factories.make_task()]

        response = client.get(REPLICATION_URL + 'tasks')

        assert response.status_code == 200
        (body,) = response.json()
        assert body['status'] == 'new'
        lvol_controller.list_replication_tasks.assert_called_once_with(VOLUME_ID)


class TestReplicateOnSourceCluster:

    def test_passes_the_volume_id(self, client, db, pool, lvol_controller):
        url = f'/api/v2/clusters/{CLUSTER_ID}/storage-pools/{POOL_ID}/volumes/replicate_lvol_on_source_cluster'

        response = client.post(url, json={'lvol_id': VOLUME_ID})

        assert response.status_code == 204
        lvol_controller.replicate_lvol_on_source_cluster.assert_called_once_with(
            VOLUME_ID, CLUSTER_ID, POOL_ID)

    def test_missing_volume_id_rejected(self, client, db, pool, lvol_controller):
        url = f'/api/v2/clusters/{CLUSTER_ID}/storage-pools/{POOL_ID}/volumes/replicate_lvol_on_source_cluster'

        response = client.post(url, json={})

        assert response.status_code == 422
        lvol_controller.replicate_lvol_on_source_cluster.assert_not_called()
