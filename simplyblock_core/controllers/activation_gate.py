"""The node rules of the activation gate, pure over the storage-node records.

``storage_node_monitor._activation_node_gate`` (a cluster's automatic
re-activation) uses them. A leaf: models only, so the controllers may import
it - unlike ``storage_node_monitor``, which creates a ``DBController`` on
import.
"""
from datetime import UTC, datetime

from simplyblock_core.models.storage_node import StorageNode

_TRANSITION_STATUSES = (StorageNode.STATUS_IN_SHUTDOWN, StorageNode.STATUS_IN_CREATION,
                        StorageNode.STATUS_RESTARTING)


def activation_node_status_problem(nodes, ftt) -> str:
    """The status rules of the activation gate over ``nodes``; "" when they pass.

    * No node may be mid-transition (IN_SHUTDOWN / IN_CREATION / RESTARTING)
      or UNREACHABLE - recovery is still in flight.
    * Every node must be ONLINE, except up to ``ftt`` nodes an operator
      deliberately shut down (``auto_restart_disabled``): those are not coming
      back on their own and the cluster is designed to run without them. A
      node OFFLINE / DOWN / SCHEDULABLE that was not shut down deliberately is
      still recovering (auto-restart brings it back) - wait.
    * An ONLINE node must have been ONLINE for 30 s (settled).

    REMOVED nodes are ignored; an ``ftt`` that is not an int >= 1 counts as 1.
    """
    ftt = ftt if isinstance(ftt, int) and ftt >= 1 else 1
    deliberate_down = 0
    for node in nodes:
        if node.status == StorageNode.STATUS_REMOVED:
            continue
        if node.status in (*_TRANSITION_STATUSES, StorageNode.STATUS_UNREACHABLE):
            return f"node {node.get_id()} is still transitioning ({node.status})"
        if node.status != StorageNode.STATUS_ONLINE:
            if node.auto_restart_disabled:
                deliberate_down += 1
                continue
            return (f"node {node.get_id()} is {node.status} and was not deliberately "
                    f"shut down; waiting for it to restart and come back online")
        if node.online_since:
            try:
                diff = datetime.now(UTC) - datetime.fromisoformat(node.online_since)
                if diff.total_seconds() < 30:
                    return f"node {node.get_id()} has been online less than 30 seconds"
            except (ValueError, TypeError):
                pass
    if deliberate_down > ftt:
        return (f"{deliberate_down} deliberately-shut-down node(s) exceed the cluster "
                f"fault tolerance ({ftt}); not enough nodes to activate safely")
    return ""
