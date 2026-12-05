"""Unit tests for /api/v2/clusters/{id}/storage-nodes endpoints (storage_node_ops mocked)."""

import pytest

from simplyblock_core.models.storage_node import StorageNode
from tests.unit.web.api.v2._factories import CLUSTER_ID, STORAGE_NODE_ID, TASK_ID

BASE = f'/api/v2/clusters/{CLUSTER_ID}/storage-nodes'

# Every status a StorageNode can actually be persisted with (BaseNodeObject's
# STATUS_* constants, inherited). StorageNodeDTO.status is a Pydantic Literal
# hand-listing the subset it accepts -- nothing keeps the two in sync, so a
# core status added without updating the DTO passes silently until a node
# actually reaches it, at which point every v2 storage-nodes list/get 500s
# for as long as that node stays in it (caught live: STATUS_IN_REMOVAL and
# STATUS_PENDING_REMOVAL existed and were actively set by node removal, but
# were missing from the DTO's Literal, breaking /storage-nodes/ for the
# entire removal window -- 2026-08-26).
ALL_STORAGE_NODE_STATUSES = [
    getattr(StorageNode, name) for name in dir(StorageNode)
    if name.startswith('STATUS_') and isinstance(getattr(StorageNode, name), str)
]


class TestListStorageNodes:

    def test_returns_nodes_of_cluster(self, client, db, storage_node):
        response = client.get(f'{BASE}/')

        assert response.status_code == 200
        (body,) = response.json()
        assert body['id'] == STORAGE_NODE_ID
        assert body['cluster_id'] == CLUSTER_ID
        assert body['hostname'] == 'snode-1'
        assert body['status'] == 'online'
        db.get_storage_nodes_by_cluster_id.assert_called_once_with(CLUSTER_ID)


class TestCreateStorageNode:

    def test_creates_add_node_task(self, client, db, cluster, tasks_controller):
        tasks_controller.add_node_add_task.return_value = TASK_ID

        response = client.post(f'{BASE}/', json={
            'node_address': '10.0.0.10:5000',
            'interface_name': 'eth0',
        })

        assert response.status_code == 201
        tasks_controller.add_node_add_task.assert_called_once_with(CLUSTER_ID, {
            'cluster_id': CLUSTER_ID,
            'node_addr': '10.0.0.10:5000',
            'iface_name': 'eth0',
            'data_nics_list': [],
            'max_snap': 500,
            'spdk_image': '',
            'spdk_debug': False,
            'small_bufsize': 0,
            'large_bufsize': 0,
            'num_partitions_per_dev': 1,
            'jm_percent': 3,
            'enable_test_device': False,
            'namespace': 'default',
            'enable_ha_jm': True,
            'id_device_by_nqn': False,
            'cr_name': '',
            'cr_namespace': '',
            'cr_plural': '',
            'ha_jm_count': None,
            'format_4k': False,
            'spdk_proxy_image': None,
            'spdk_sys_mem': None,
            'failure_domain': None,
            'site': None,
            'expansion': False,
            'force_format': False,
        })
        # Default response format is 'identifier': body is the task id
        assert response.json() == TASK_ID
        assert response.headers['Location'].endswith(f'/tasks/{TASK_ID}/')

    def test_returns_the_existing_task_when_an_add_is_already_in_flight(
            self, client, db, cluster, tasks_controller):
        # add_node_add_task's anti-race guard (tasks_controller._validate_new_
        # task_node_add) returns False when a task for this node_addr is
        # already running, on purpose -- a retried request creating a SECOND
        # concurrent add-node task raced SPDK's config-slot classify-then-
        # create logic and produced 6 nodes for a 4-slot host (2026-07-23).
        # That is not a failure from this endpoint's point of view: a task
        # already exists and tracking it is exactly what the caller wants, so
        # the response must still be 201 with that task's id, not a 500 for
        # what the operator's own retry produced.
        tasks_controller.add_node_add_task.return_value = False
        tasks_controller.get_active_node_add_task.return_value = TASK_ID

        response = client.post(f'{BASE}/', json={
            'node_address': '10.0.0.10:5000',
            'interface_name': 'eth0',
        })

        assert response.status_code == 201
        tasks_controller.get_active_node_add_task.assert_called_once_with(
            CLUSTER_ID, '10.0.0.10:5000')
        assert response.json() == TASK_ID

    def test_raises_when_no_task_was_created_and_none_is_already_in_flight(
            self, client, db, cluster, tasks_controller):
        tasks_controller.add_node_add_task.return_value = False
        tasks_controller.get_active_node_add_task.return_value = False

        with pytest.raises(ValueError):
            client.post(f'{BASE}/', json={
                'node_address': '10.0.0.10:5000',
                'interface_name': 'eth0',
            })

    def test_expand_flag_forwarded(self, client, db, cluster, tasks_controller):
        tasks_controller.add_node_add_task.return_value = TASK_ID

        response = client.post(f'{BASE}/', json={
            'node_address': '10.0.0.10:5000',
            'interface_name': 'eth0',
            'expand': True,
        })

        assert response.status_code == 201
        (_, submitted_task), _ = tasks_controller.add_node_add_task.call_args
        assert submitted_task['expansion'] is True


class TestGetStorageNode:

    def test_returns_node(self, client, db, storage_node):
        response = client.get(f'{BASE}/{STORAGE_NODE_ID}/')

        assert response.status_code == 200
        assert response.json()['id'] == STORAGE_NODE_ID
        db.get_storage_node_by_id.assert_called_once_with(STORAGE_NODE_ID)

    def test_node_of_other_cluster_returns_404(self, client, db, storage_node):
        storage_node.cluster_id = '11111111-1111-1111-1111-111111111112'

        response = client.get(f'{BASE}/{STORAGE_NODE_ID}/')

        assert response.status_code == 404

    @pytest.mark.parametrize('status', ALL_STORAGE_NODE_STATUSES)
    def test_every_core_status_serializes(self, client, db, storage_node, status):
        """StorageNodeDTO.status must accept every status the core model can
        actually set -- a status missing from its Literal 500s the endpoint
        for as long as any node holds it (see ALL_STORAGE_NODE_STATUSES)."""
        storage_node.status = status

        response = client.get(f'{BASE}/{STORAGE_NODE_ID}/')

        assert response.status_code == 200
        assert response.json()['status'] == status

    def test_both_replica_ids_are_reported(self, client, db, storage_node):
        """The operator's drain avoids migration targets whose replica set
        includes the node being removed, so it needs both replica ids."""
        storage_node.secondary_node_id = '22222222-2222-2222-2222-222222222222'
        storage_node.tertiary_node_id = '33333333-3333-3333-3333-333333333333'

        body = client.get(f'{BASE}/{STORAGE_NODE_ID}/').json()

        assert body['secondary_node_id'] == '22222222-2222-2222-2222-222222222222'
        assert body['tertiary_node_id'] == '33333333-3333-3333-3333-333333333333'

    def test_no_tertiary_is_null(self, client, db, storage_node):
        storage_node.tertiary_node_id = ''

        assert client.get(f'{BASE}/{STORAGE_NODE_ID}/').json()['tertiary_node_id'] is None

    def test_the_node_site_is_reported(self, client, db, storage_node):
        """Regression: 2026-10-22-node-dto-hides-site. On a stretched cluster each
        site's operator lists the other site's nodes as remote records, and it
        can tell them apart only by the node's site; the model carried it and the
        DTO dropped it."""
        storage_node.site = 'b'

        assert client.get(f'{BASE}/{STORAGE_NODE_ID}/').json()['site'] == 'b'

    def test_a_node_without_a_site_reports_an_empty_string(self, client, db, storage_node):
        storage_node.site = ''

        assert client.get(f'{BASE}/{STORAGE_NODE_ID}/').json()['site'] == ''

    def test_the_node_socket_is_reported(self, client, db, storage_node):
        """Regression: simplyblock-operator#408. A multi-socket host runs one node
        per socket, and the operator told them apart by where each node's RPC
        port fell in the host's port-sorted list; a node missing on one socket,
        or re-added on a lower port, put another socket's node in its slot. The
        model carried the socket and the DTO dropped it."""
        storage_node.socket = 1

        assert client.get(f'{BASE}/{STORAGE_NODE_ID}/').json()['socket'] == 1

    def test_the_socket_is_in_the_node_list(self, client, db, storage_node):
        storage_node.socket = 1

        nodes = client.get(f'{BASE}/').json()
        assert [node['socket'] for node in nodes] == [1]
    def test_the_images_the_node_runs_are_reported(self, client, db, storage_node):
        """The operator compares them with the node's desired images to tell
        which nodes a rollout has not reached yet (operator
        design-release-upgrade.md, P0-2)."""
        storage_node.spdk_image = 'quay.io/simplyblock-io/ultra:26.5.0'
        storage_node.spdk_proxy_image = 'quay.io/simplyblock-io/simplyblock:26.5.0'

        body = client.get(f'{BASE}/{STORAGE_NODE_ID}/').json()

        assert body['spdk_image'] == 'quay.io/simplyblock-io/ultra:26.5.0'
        assert body['spdk_proxy_image'] == 'quay.io/simplyblock-io/simplyblock:26.5.0'


class TestDeleteStorageNode:

    def test_removes_node(self, client, storage_node, storage_node_ops):
        response = client.delete(f'{BASE}/{STORAGE_NODE_ID}/')

        assert response.status_code == 204
        storage_node_ops.remove_storage_node.assert_called_once_with(
            STORAGE_NODE_ID, force_remove=False, force_migrate=False)
        storage_node_ops.delete_storage_node.assert_not_called()

    def test_force_delete_also_deletes_node(self, client, storage_node, storage_node_ops):
        response = client.delete(
            f'{BASE}/{STORAGE_NODE_ID}/', params={'force_remove': True, 'force_delete': True})

        assert response.status_code == 204
        storage_node_ops.remove_storage_node.assert_called_once_with(
            STORAGE_NODE_ID, force_remove=True, force_migrate=False)
        storage_node_ops.delete_storage_node.assert_called_once_with(
            STORAGE_NODE_ID, force=True)

    def test_refused_removal_returns_400_not_500(self, client, storage_node, storage_node_ops):
        # remove_storage_node's precondition gates (FTT, failure-domain
        # balance, replica-relocation feasibility, ...) signal refusal via
        # `return False`. An unhandled exception with no registered FastAPI
        # handler becomes a 500 -- and 500 is on the operator's *retryable*
        # list, so a permanently-infeasible removal (e.g. would leave a
        # failure domain unbalanced) got retried forever instead of the
        # operator resuming the node it had already suspended and failing
        # cleanly (2026-08-13 incident). Must be a 400: non-retryable there.
        storage_node_ops.remove_storage_node.return_value = False

        response = client.delete(f'{BASE}/{STORAGE_NODE_ID}/')

        assert response.status_code == 400
        storage_node_ops.delete_storage_node.assert_not_called()

    def test_refused_delete_after_successful_remove_returns_400(
            self, client, storage_node, storage_node_ops):
        storage_node_ops.remove_storage_node.return_value = 'task-uuid-1'
        storage_node_ops.delete_storage_node.return_value = False

        response = client.delete(
            f'{BASE}/{STORAGE_NODE_ID}/', params={'force_delete': True})

        assert response.status_code == 400


class TestStorageNodeLifecycle:

    def test_suspend(self, client, storage_node, storage_node_ops):
        storage_node_ops.suspend_storage_node.return_value = True

        response = client.post(f'{BASE}/{STORAGE_NODE_ID}/suspend', params={'force': True})

        assert response.status_code == 204
        storage_node_ops.suspend_storage_node.assert_called_once_with(STORAGE_NODE_ID, True)

    def test_resume(self, client, storage_node, storage_node_ops):
        storage_node.status = StorageNode.STATUS_SUSPENDED
        storage_node_ops.resume_storage_node.return_value = True

        response = client.post(f'{BASE}/{STORAGE_NODE_ID}/resume')

        assert response.status_code == 204
        storage_node_ops.resume_storage_node.assert_called_once_with(STORAGE_NODE_ID)

    @pytest.mark.parametrize('action, status', [
        ('suspend', StorageNode.STATUS_SUSPENDED),
        ('resume', StorageNode.STATUS_ONLINE),
    ])
    def test_repeated_suspend_or_resume_is_a_noop(
            self, client, storage_node, storage_node_ops, action, status):
        storage_node.status = status

        response = client.post(f'{BASE}/{STORAGE_NODE_ID}/{action}')

        assert response.status_code == 204
        getattr(storage_node_ops, f'{action}_storage_node').assert_not_called()

    @pytest.mark.parametrize('action', ['suspend', 'resume'])
    @pytest.mark.parametrize('status', [
        StorageNode.STATUS_OFFLINE,
        StorageNode.STATUS_IN_SHUTDOWN,
        StorageNode.STATUS_PENDING_REMOVAL,
    ])
    def test_suspend_or_resume_in_wrong_state_is_a_conflict(
            self, client, storage_node, storage_node_ops, action, status):
        storage_node.status = status

        response = client.post(f'{BASE}/{STORAGE_NODE_ID}/{action}')

        assert response.status_code == 409
        assert status in response.json()['detail']
        getattr(storage_node_ops, f'{action}_storage_node').assert_not_called()

    def test_promote(self, client, storage_node, storage_node_ops):
        response = client.post(f'{BASE}/{STORAGE_NODE_ID}/promote')

        assert response.status_code == 204
        storage_node_ops.make_sec_new_primary.assert_called_once_with(STORAGE_NODE_ID)

    def test_forced_shutdown(self, client, storage_node, storage_node_ops):
        response = client.post(f'{BASE}/{STORAGE_NODE_ID}/shutdown', params={'force': True})

        assert response.status_code == 202
        storage_node_ops.shutdown_storage_node.assert_called_once_with(STORAGE_NODE_ID, True)

    # Regression (SFAM-2870): a graceful shutdown refused on the resource floors
    # answered 500, so the k8s operator retried it until its step deadline.
    def test_graceful_shutdown_refused_on_the_floors_is_a_conflict(
            self, client, storage_node, storage_node_ops, monkeypatch):
        reason = 'removing node would take the cluster below the resource floors'
        monkeypatch.setattr('simplyblock_core.db_controller.DBController', lambda: None)
        monkeypatch.setattr('simplyblock_core.storage_node_ops._check_ftt_allows_node_removal',
                            lambda node_id, db: (False, reason))

        response = client.post(f'{BASE}/{STORAGE_NODE_ID}/shutdown')

        assert response.status_code == 409
        assert reason in response.json()['detail']
        storage_node_ops.shutdown_storage_node.assert_not_called()

    def test_graceful_shutdown_refused_on_preconditions_is_a_conflict(
            self, client, storage_node, storage_node_ops, monkeypatch):
        reason = 'a migration task is running'
        monkeypatch.setattr('simplyblock_core.db_controller.DBController', lambda: None)
        monkeypatch.setattr('simplyblock_core.storage_node_ops._check_ftt_allows_node_removal',
                            lambda node_id, db: (True, ''))
        storage_node_ops.check_node_shutdown_preconditions.return_value = (False, reason)

        response = client.post(f'{BASE}/{STORAGE_NODE_ID}/shutdown')

        assert response.status_code == 409
        assert reason in response.json()['detail']
        storage_node_ops.shutdown_storage_node.assert_not_called()

    def test_restart(self, client, storage_node, storage_node_ops):
        response = client.post(
            f'{BASE}/{STORAGE_NODE_ID}/restart',
            json={'force': True, 'node_address': '10.0.0.11:5000'},
        )

        assert response.status_code == 202
        storage_node_ops.restart_storage_node.assert_called_once_with(
            node_id=STORAGE_NODE_ID,
            force=True,
            node_address='10.0.0.11:5000',
            reattach_volume=False,
            new_ssd_pcie=[],
            spdk_image=None,
            spdk_proxy_image=None,
        )

    def test_restart_passes_new_ssd_pcie(self, client, storage_node, storage_node_ops):
        response = client.post(
            f'{BASE}/{STORAGE_NODE_ID}/restart',
            json={'new_ssd_pcie': ['0000:00:1e.0', '0000:00:1f.0']},
        )

        assert response.status_code == 202
        storage_node_ops.restart_storage_node.assert_called_once_with(
            node_id=STORAGE_NODE_ID,
            force=False,
            node_address=None,
            reattach_volume=False,
            new_ssd_pcie=['0000:00:1e.0', '0000:00:1f.0'],
            spdk_image=None,
            spdk_proxy_image=None,
        )

    def test_restart_passes_the_spdk_images(self, client, storage_node, storage_node_ops):
        """A restart that names images starts the node on them. Without this the
        node restarts on the image stored when it was added, and a rolling
        restart cannot move a fleet to a new SPDK image (operator
        design-release-upgrade.md, P0-1)."""
        response = client.post(
            f'{BASE}/{STORAGE_NODE_ID}/restart',
            json={'spdk_image': 'quay.io/simplyblock-io/ultra:26.5.0',
                  'spdk_proxy_image': 'quay.io/simplyblock-io/simplyblock:26.5.0'},
        )

        assert response.status_code == 202
        storage_node_ops.restart_storage_node.assert_called_once_with(
            node_id=STORAGE_NODE_ID,
            force=False,
            node_address=None,
            reattach_volume=False,
            new_ssd_pcie=[],
            spdk_image='quay.io/simplyblock-io/ultra:26.5.0',
            spdk_proxy_image='quay.io/simplyblock-io/simplyblock:26.5.0',
        )

    @pytest.mark.parametrize('field', ['spdk_image', 'spdk_proxy_image'])
    def test_an_empty_image_is_no_image(self, client, storage_node, storage_node_ops, field):
        """An empty string keeps the stored image rather than asking for an image
        named "", which the restart would otherwise prefix and try to pull."""
        response = client.post(f'{BASE}/{STORAGE_NODE_ID}/restart', json={field: ''})

        assert response.status_code == 202
        assert storage_node_ops.restart_storage_node.call_args.kwargs[field] is None


class TestStorageNodeStats:

    def test_capacity_passes_history(self, client, storage_node, storage_node_ops):
        storage_node_ops.get_node_iostats_history.return_value = [{'date': 1}]

        response = client.get(
            f'{BASE}/{STORAGE_NODE_ID}/capacity', params={'history': '10'})

        assert response.status_code == 200
        storage_node_ops.get_node_iostats_history.assert_called_once_with(
            STORAGE_NODE_ID, '10', parse_sizes=False, with_sizes=True)


class TestWatchStorageNodes:

    def test_list_dispatches_watch_storage_nodes(self, client, storage_node, storage_node_ops, watch_stream):
        storage_node_ops.watch_storage_nodes.return_value = watch_stream([storage_node])

        response = client.get(f'{BASE}/?watch=true')

        assert response.status_code == 200
        assert response.headers['content-type'].startswith('text/event-stream')
        assert 'event: snapshot' in response.text
        assert STORAGE_NODE_ID in response.text
        storage_node_ops.watch_storage_nodes.assert_called_once_with(CLUSTER_ID)

    def test_detail_dispatches_watch_storage_node(self, client, storage_node, storage_node_ops, watch_stream):
        storage_node_ops.watch_storage_node.return_value = watch_stream([storage_node])

        response = client.get(f'{BASE}/{STORAGE_NODE_ID}/?watch=true')

        assert response.status_code == 200
        assert response.headers['content-type'].startswith('text/event-stream')
        assert 'event: snapshot' in response.text
        assert STORAGE_NODE_ID in response.text
        storage_node_ops.watch_storage_node.assert_called_once_with(CLUSTER_ID, STORAGE_NODE_ID)


class TestRemovalSteps:
    """The removal's three steps as endpoints: prepare-removal (and its
    progress), verify-drained, then the node DELETE (above)."""

    def test_prepare_removal_starts_the_first_step(self, client, storage_node, monkeypatch):
        from simplyblock_web.api.v2.cluster import storage_node as module
        calls = []
        monkeypatch.setattr(module.node_drain_steps, 'prepare_node_for_removal',
                            lambda nid, force_remove=False, start=None, stopping=None: calls.append((nid, force_remove)) or {})

        response = client.post(f'{BASE}/{STORAGE_NODE_ID}/prepare-removal', params={'force_remove': True})

        assert response.status_code == 202
        assert calls == [(STORAGE_NODE_ID, True)]

    def test_prepare_removal_progress_reports_the_node_status(self, client, storage_node, monkeypatch):
        from simplyblock_web.api.v2.cluster import storage_node as module
        monkeypatch.setattr(module.node_drain_steps, 'prepare_progress', lambda nid: {
            'done': False, 'total': 3, 'completed': 1, 'failed': 0,
            'message': '1 of 3 devices rebuilt onto peers', 'node_status': 'migrating_devices'})

        body = client.get(f'{BASE}/{STORAGE_NODE_ID}/prepare-removal').json()

        assert body['node_status'] == 'migrating_devices'
        assert body['done'] is False and body['completed'] == 1

    def test_verify_drained_lists_what_is_left(self, client, storage_node, monkeypatch):
        from simplyblock_web.api.v2.cluster import storage_node as module
        monkeypatch.setattr(module.node_drain_steps, 'verify_node_drained', lambda nid: {
            'drained': False, 'lvols': ['lv-1'], 'snapshots': []})

        body = client.post(f'{BASE}/{STORAGE_NODE_ID}/verify-drained').json()

        assert body == {'drained': False, 'lvols': ['lv-1'], 'snapshots': []}


class TestPromoteStorageNode:
    """The promote finishes a node's relocation. A promote that left devices
    unsettled is the caller's to retry, so it is answered 409 with the reason,
    not 204 (the operator's Migrate reported Succeeded over a refused
    retirement of the old host's devices, 2026-11-12)."""

    def test_a_finished_promote_is_204(self, client, storage_node, storage_node_ops):
        storage_node_ops.make_sec_new_primary.return_value = True

        response = client.post(f'{BASE}/{STORAGE_NODE_ID}/promote')

        assert response.status_code == 204
        storage_node_ops.make_sec_new_primary.assert_called_once_with(STORAGE_NODE_ID)

    def test_an_unfinished_promote_is_409_with_the_reason(self, client, storage_node, storage_node_ops):
        from simplyblock_core.exceptions import PromoteIncompleteError
        storage_node_ops.make_sec_new_primary.side_effect = PromoteIncompleteError(
            "the promote of node x did not finish: devices of the old host still removed: old-1",
            still_removed=["old-1"])

        response = client.post(f'{BASE}/{STORAGE_NODE_ID}/promote')

        assert response.status_code == 409
        assert "old-1" in response.json()["detail"]
