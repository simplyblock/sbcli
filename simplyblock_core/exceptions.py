class PreconditionError(Exception):
    """Raised when an operation's preconditions are not met."""


class ChainLockTimeout(PreconditionError):
    """Raised when a snapshot chain's lock could not be taken in time because
    another operation holds it. Transient: retry the operation later."""


class MigrationConflictError(Exception):
    """Raised when a conflicting active migration already exists."""


class SubsystemMoveInProgressError(Exception):
    """Raised when a host asks to connect a volume whose subsystem a
    consistency-group subsystem move holds. Transient: the move's suspend
    window is bounded, so the caller retries after it."""


class StretchedControlPlaneRequiredError(PreconditionError):
    """The cluster has no stretched control plane, so it has no leader site
    (``Cluster.leader_site``) to read or move."""


class LeaderSiteError(PreconditionError):
    """A ``leader_site`` is empty, names no site of the cluster, or is given
    for a cluster without a stretched control plane."""


class PromoteIncompleteError(Exception):
    """The promote that finishes a node's relocation left devices as they
    were: a device of the new host still ``new`` (not activated) or a device
    of the old host still ``removed`` (its data not migrated off it). The
    node's own addresses were re-pointed regardless, since the node is on the
    new host either way; the promote is idempotent and the caller calls it
    again once what blocked it is gone. ``still_new`` and ``still_removed``
    list the device ids."""

    def __init__(self, message: str, still_new=(), still_removed=()):
        self.still_new = list(still_new)
        self.still_removed = list(still_removed)
        super().__init__(message)


class NodeTransitionInProgress(Exception):
    """Raised when a node is mid-transition (e.g. its shutdown has not
    finished) and the request can only be served once it lands. Retryable:
    the v2 API answers 503."""


class ControlPlaneError(PreconditionError):
    """A stretched-control-plane operation is refused: the cluster is not
    stretched, names no such site, or the request is malformed."""


class ControlPlaneNotReadyError(ControlPlaneError):
    """A planned leadership move is refused because the target site is not
    ready for it; ``problems`` names every failed gate."""

    def __init__(self, message: str, problems: list[str]):
        super().__init__(message)
        self.problems = problems


class ControlPlaneTakeoverRefusedError(ControlPlaneError):
    """A takeover is refused because the site declared down still answers;
    ``alive`` names what answered."""

    def __init__(self, message: str, alive: list[str]):
        super().__init__(message)
        self.alive = alive


class BackupAlreadyConfiguredError(PreconditionError):
    """A cluster's backup configuration is settable once; refused because the
    cluster already has one. Distinct from an invalid configuration (plain
    ``ValueError``), which is a 400: this is a state conflict, reported as
    409, so a caller tells the two apart by status code alone."""


class MonitoringConfigError(Exception):
    """A monitoring component (Grafana, Prometheus) refused a configuration
    change or could not be reached to apply it."""
