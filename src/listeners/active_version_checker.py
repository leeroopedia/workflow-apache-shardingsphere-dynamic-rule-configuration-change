"""
Active version checker for event validation.

Maps to: org.apache.shardingsphere.mode.metadata.manager.ActiveVersionChecker

Validates that an incoming DataChangedEvent's version matches the current
active version in the governance registry. Events with mismatched versions
are stale or superseded and must be discarded to prevent out-of-order
configuration application.
"""

from __future__ import annotations

import logging

from src.events.data_changed_event import DataChangedEvent
from src.registry.persist_repository import PersistRepository
from src.versioning.version_persist_service import VersionNodePath

logger = logging.getLogger(__name__)


class ActiveVersionChecker:
    """Validates event versions against the registry's active version.

    This prevents stale or superseded events from being applied. If an
    event's version does not match the current active version, it is
    silently discarded with a warning log.

    Args:
        repository: The governance registry for querying active versions.
    """

    def __init__(self, repository: PersistRepository) -> None:
        self._repository = repository

    def check_same(self, event: DataChangedEvent) -> bool:
        """Check whether the event's version matches the active version.

        The event's key must be an active_version path. The event's value
        is compared against the registry's current active_version value.

        Args:
            event: The DataChangedEvent to validate.

        Returns:
            True if the versions match, False otherwise.
        """
        if not VersionNodePath.is_active_version_path(event.key):
            return True

        active_version = self._repository.query(event.key)

        if active_version is None:
            logger.warning(
                "No active version found at %s -- allowing event", event.key
            )
            return True

        if event.value == active_version:
            return True

        logger.warning(
            "Version mismatch at %s: event has '%s', registry has '%s' -- discarding",
            event.key,
            event.value,
            active_version,
        )
        return False
