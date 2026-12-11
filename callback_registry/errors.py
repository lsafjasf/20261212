"""Public exception hierarchy for the callback registry."""


class CallbackRegistryError(Exception):
    """Base class for all registry errors."""


class TenantNotFoundError(CallbackRegistryError):
    """The requested tenant is not registered."""


class TenantExistsError(CallbackRegistryError):
    """A tenant with the same identifier is already registered."""


class FrozenTenantError(CallbackRegistryError):
    """The tenant is sealing or frozen and does not accept new work."""


class StaleGenerationError(FrozenTenantError):
    """A lease belongs to a generation that is no longer accepting work."""


class NoSubscriberError(CallbackRegistryError):
    """The tenant is active but has no callback attached."""


class QueueFullError(CallbackRegistryError):
    """The tenant's bounded queue is full."""


class TransitionTimeoutError(CallbackRegistryError):
    """A freeze/resume transition did not converge before its deadline."""


class InvalidTenantStateError(CallbackRegistryError):
    """The requested transition is not legal from the current state."""
