"""Exception types for the replication pipeline."""


class ReplicationError(Exception):
    """Base class for pipeline errors."""


class AckRegressionError(ReplicationError):
    """Raised when a replica acknowledges an LSN below its previous ack.

    Acknowledgements must be monotonic per replica; a regression indicates
    a durable boundary was lost or a stale ack was delivered.
    """


class GapError(ReplicationError):
    """Raised when records are applied out of contiguous LSN order."""


class DuplicatePayloadError(ReplicationError):
    """Raised when a retried LSN carries a different payload."""


class CorruptRecordError(ReplicationError):
    """Raised when a framed record fails its checksum or framing."""


class ConfirmationTimeout(ReplicationError):
    """Raised when the high-water mark does not reach a target in time."""
