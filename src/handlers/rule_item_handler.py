"""
Rule item configuration change handlers.

Maps to:
  - org.apache.shardingsphere.mode.manager.cluster.dispatch.handler.database.rule.RuleItemConfigurationChangedHandler
  - org.apache.shardingsphere.mode.manager.cluster.dispatch.handler.database.rule.type.NamedRuleItemConfigurationChangedHandler
  - org.apache.shardingsphere.mode.manager.cluster.dispatch.handler.database.rule.type.UniqueRuleItemConfigurationChangedHandler

Handlers parse event keys into structured DatabaseRuleNodePath objects and
dispatch to DatabaseRuleItemManager for the actual configuration mutation.
"""

from __future__ import annotations

import logging
import re
from typing import Optional

from src.config.models import DatabaseRuleNodePath
from src.events.data_changed_event import DataChangedEvent, EventType
from src.rules.rule_configuration_manager import DatabaseRuleItemManager

logger = logging.getLogger(__name__)

RULE_ITEM_PATH_PATTERN = re.compile(
    r"^/metadata/[^/]+/rules/([^/]+)/([^/]+)/([^/]+)/"
)
ACTIVE_VERSION_PATTERN = re.compile(
    r"^/metadata/[^/]+/rules/([^/]+)/([^/]+)/([^/]+)/active_version$"
)
DELETED_ITEM_PATTERN = re.compile(
    r"^/metadata/[^/]+/rules/([^/]+)/([^/]+)/([^/]+)$"
)


class RuleItemConfigurationChangedHandler:
    """Handles rule item configuration change events.

    Parses the event key to construct a DatabaseRuleNodePath, then delegates
    to DatabaseRuleItemManager.alter() for ADDED/UPDATED events or
    DatabaseRuleItemManager.drop() for DELETED events.

    Maps to: org.apache.shardingsphere.mode.manager.cluster.dispatch.handler
    .database.rule.RuleItemConfigurationChangedHandler

    Args:
        rule_item_manager: The manager for alter/drop operations.
    """

    def __init__(self, rule_item_manager: DatabaseRuleItemManager) -> None:
        self._rule_item_manager = rule_item_manager

    def matches(self, key: str) -> bool:
        """Check whether this handler can process the given event key.

        Matches paths that contain rule item structure:
        /metadata/{db}/rules/{rule_type}/{item_type}/{item_name}/...

        Args:
            key: The event key (registry path).

        Returns:
            True if this handler can process the key.
        """
        return bool(
            ACTIVE_VERSION_PATTERN.match(key) or DELETED_ITEM_PATTERN.match(key)
        )

    def handle(self, database_name: str, event: DataChangedEvent) -> None:
        """Process a rule item change event.

        Steps:
        1. Parse the event key into a DatabaseRuleNodePath.
        2. Route to alter() or drop() based on event type.

        Args:
            database_name: The target database name.
            event: The DataChangedEvent.
        """
        node_path = self._build_node_path(database_name, event)
        if node_path is None:
            logger.warning("Could not parse rule node path from: %s", event.key)
            return

        if event.type in (EventType.ADDED, EventType.UPDATED):
            logger.info(
                "Handling ALTER for %s/%s/%s",
                node_path.rule_type,
                node_path.item_type,
                node_path.item_name,
            )
            self._rule_item_manager.alter(node_path)

        elif event.type == EventType.DELETED:
            logger.info(
                "Handling DROP for %s/%s/%s",
                node_path.rule_type,
                node_path.item_type,
                node_path.item_name,
            )
            self._rule_item_manager.drop(node_path)

    @staticmethod
    def _build_node_path(
        database_name: str, event: DataChangedEvent
    ) -> Optional[DatabaseRuleNodePath]:
        """Parse an event key into a DatabaseRuleNodePath.

        Uses RuleItemChangedNodePathBuilder logic to extract rule_type,
        item_type, and item_name from the path.

        For ADDED/UPDATED: expects .../active_version path.
        For DELETED: expects the item path itself.

        Args:
            database_name: The database name.
            event: The DataChangedEvent.

        Returns:
            A DatabaseRuleNodePath, or None if the key cannot be parsed.
        """
        if event.type in (EventType.ADDED, EventType.UPDATED):
            match = ACTIVE_VERSION_PATTERN.match(event.key)
        else:
            match = DELETED_ITEM_PATTERN.match(event.key)

        if not match:
            return None

        return DatabaseRuleNodePath(
            database_name=database_name,
            rule_type=match.group(1),
            item_type=match.group(2),
            item_name=match.group(3),
        )
