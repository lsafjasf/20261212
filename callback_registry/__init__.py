"""Runtime generational freeze support for background callback delivery."""

from .errors import (
    CallbackRegistryError,
    FrozenTenantError,
    InvalidTenantStateError,
    NoSubscriberError,
    QueueFullError,
    StaleGenerationError,
    TenantExistsError,
    TenantNotFoundError,
    TransitionTimeoutError,
)
from .models import (
    Callback,
    DeliveryReceipt,
    FreezeReport,
    Notification,
    Priority,
    ResumeReport,
    TenantConfig,
    TenantLease,
    TenantSnapshot,
    TenantState,
)
from .registry import CallbackRegistry

__all__ = [
    "Callback",
    "CallbackRegistry",
    "CallbackRegistryError",
    "DeliveryReceipt",
    "FreezeReport",
    "FrozenTenantError",
    "InvalidTenantStateError",
    "NoSubscriberError",
    "Notification",
    "Priority",
    "QueueFullError",
    "ResumeReport",
    "StaleGenerationError",
    "TenantConfig",
    "TenantExistsError",
    "TenantLease",
    "TenantNotFoundError",
    "TenantSnapshot",
    "TenantState",
    "TransitionTimeoutError",
]

