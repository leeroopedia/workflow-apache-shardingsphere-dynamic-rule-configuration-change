"""
Event listeners for database and global metadata changes.

Maps to:
  - org.apache.shardingsphere.mode.manager.cluster.dispatch.listener.type.DatabaseMetaDataChangedListener
  - org.apache.shardingsphere.mode.manager.cluster.dispatch.listener.type.GlobalMetaDataChangedListener
  - org.apache.shardingsphere.mode.manager.cluster.dispatch.listener.DataChangedEventListenerRegistry

These listeners receive raw DataChangedEvents from the governance registry
watchers and route them through the handler chain with version validation.
"""

from __future__ import annotations

import logging
import re
from typing import List, Optional

from src.events.data_changed_event import DataChangedEvent, EventType
from src.handlers.rule_item_handler import RuleItemConfigurationChangedHandler
from src.listeners.active_version_checker import ActiveVersionChecker

logger = logging.getLogger(__name__)

DATABASE_PATH_PATTERN = re.compile(r"^/metadata/([^/]+)/rules/")


class DatabaseMetaDataChangedListener:
    """Listens for per-database metadata changes in the governance registry.

    When a DataChangedEvent arrives, this listener:
    1. Extracts the database name from the event key.
    2. Validates the version via ActiveVersionChecker.
    3. Routes the event to the matching handler.

    Maps to: org.apache.shardingsphere.mode.manager.cluster.dispatch.listener.type.DatabaseMetaDataChangedListener

    Args:
        version_checker: For validating event versions.
        handlers: Ordered list of rule item change handlers.
    """

    def __init__(
        self,
        version_checker: ActiveVersionChecker,
        handlers: List[RuleItemConfigurationChangedHandler],
    ) -> None:
        self._version_checker = version_checker
        self._handlers = handlers

    def on_change(self, event: DataChangedEvent) -> None:
        """Process a data change event from the governance registry.

        Steps:
        1. Extract database name from the event key path.
        2. Discard events that don't match database metadata paths.
        3. For ADDED/UPDATED events, validate version consistency.
        4. Dispatch to the first matching handler.

        Args:
            event: The DataChangedEvent from the repository watcher.
        """
        database_name = self._extract_database_name(event.key)
        if database_name is None:
            logger.debug("Event key does not match database path: %s", event.key)
            return

        if event.type in (EventType.ADDED, EventType.UPDATED):
            if not self._version_checker.check_same(event):
                logger.warning(
                    "Stale event discarded for database '%s': %s",
                    database_name,
                    event,
                )
                return

        for handler in self._handlers:
            if handler.matches(event.key):
                logger.info(
                    "Dispatching event to %s for database '%s'",
                    type(handler).__name__,
                    database_name,
                )
                handler.handle(database_name, event)
                return

        logger.debug(
            "No handler matched event key: %s (database: %s)",
            event.key,
            database_name,
        )

    @staticmethod
    def _extract_database_name(key: str) -> Optional[str]:
        """Extract the database name from a registry path.

        Expects paths like: /metadata/{database_name}/rules/...

        Args:
            key: The registry path.

        Returns:
            The database name, or None if the path doesn't match.
        """
        match = DATABASE_PATH_PATTERN.match(key)
        return match.group(1) if match else None


class DataChangedEventListenerRegistry:
    """Registers watchers on the governance registry for all monitored databases.

    Maps to: org.apache.shardingsphere.mode.manager.cluster.dispatch.listener.DataChangedEventListenerRegistry

    Bridges the repository watch mechanism to the listener layer by
    converting repository watch callbacks into DataChangedEvent objects
    and forwarding them to the appropriate listener.

    Args:
        listener: The database metadata change listener.
    """

    def __init__(self, listener: DatabaseMetaDataChangedListener) -> None:
        self._listener = listener

    def create_watch_callback(self):
        """Create a callback function suitable for PersistRepository.watch().

        Returns:
            A callback that converts (key, value, event_type_str) into
            DataChangedEvent and forwards to the listener.
        """
        def callback(key: str, value: str, event_type_str: str) -> None:
            event_type_map = {
                "ADDED": EventType.ADDED,
                "UPDATED": EventType.UPDATED,
                "DELETED": EventType.DELETED,
            }
            event_type = event_type_map.get(event_type_str, EventType.IGNORED)
            event = DataChangedEvent(key=key, value=value, type=event_type)
            self._listener.on_change(event)

        return callback
