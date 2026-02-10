"""
Database rule configuration manager -- rebuilds rules from updated configuration.

Maps to:
  - org.apache.shardingsphere.mode.metadata.manager.rule.DatabaseRuleConfigurationManager
  - org.apache.shardingsphere.mode.metadata.manager.rule.DatabaseRuleItemManager
  - org.apache.shardingsphere.mode.metadata.manager.rule.GlobalConfigurationManager

This module is responsible for the final step in the change propagation
pipeline: taking a mutated RuleConfiguration and rebuilding the in-memory
rule objects, then atomically swapping the MetaDataContexts reference.
"""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional

from src.config.models import DatabaseRuleNodePath, RuleChangedItemType, RuleConfiguration
from src.events.event_bus import EventBus
from src.processors.rule_item_processor import ProcessorRegistry
from src.versioning.version_persist_service import VersionNodePath, VersionPersistService

logger = logging.getLogger(__name__)


@dataclass
class RuleChangeEvent:
    """Event published after a rule configuration is rebuilt.

    Subscribers on the EventBus (statistics, cache, etc.) receive this
    to perform their own side effects.
    """

    database_name: str
    rule_type: str
    change_type: str  # "ALTER" or "DROP"
    item_name: Optional[str] = None


@dataclass
class MetaDataContexts:
    """Simplified representation of ShardingSphere MetaDataContexts.

    In the real system, this holds all database metadata, schemas, rules,
    and configuration properties. Here we track rule configurations per
    database and provide atomic swap semantics.
    """

    databases: Dict[str, Dict[str, RuleConfiguration]] = field(default_factory=dict)
    version: int = 0
    rebuild_log: List[str] = field(default_factory=list)

    def get_rule_configs(self, database_name: str) -> Dict[str, RuleConfiguration]:
        if database_name not in self.databases:
            self.databases[database_name] = {}
        return self.databases[database_name]


class DatabaseRuleConfigurationManager:
    """Rebuilds database-level rules from updated configuration.

    Maps to: org.apache.shardingsphere.mode.metadata.manager.rule.DatabaseRuleConfigurationManager

    The refresh() method is synchronized to prevent concurrent modifications
    from interleaving. It supports partial updates for rules that implement
    PartialRuleUpdateSupported, falling back to full rebuilds otherwise.

    Args:
        metadata_contexts: The current MetaDataContexts (atomically swappable).
        event_bus: For publishing post-change events.
    """

    def __init__(
        self, metadata_contexts: MetaDataContexts, event_bus: EventBus
    ) -> None:
        self._metadata_contexts = metadata_contexts
        self._event_bus = event_bus
        self._lock = threading.Lock()
        self._rebuild_callbacks: List[Callable[[str, RuleConfiguration], None]] = []

    @property
    def metadata_contexts(self) -> MetaDataContexts:
        return self._metadata_contexts

    def register_rebuild_callback(
        self, callback: Callable[[str, RuleConfiguration], None]
    ) -> None:
        """Register a callback invoked after rule rebuild.

        Args:
            callback: Function called with (database_name, rule_config).
        """
        self._rebuild_callbacks.append(callback)

    def refresh(
        self,
        database_name: str,
        rule_config: RuleConfiguration,
        rebuild_rules: bool = True,
    ) -> None:
        """Rebuild rules from the updated configuration.

        Thread-safe: synchronized on the manager instance.

        Steps:
        1. Check for partial update support (simplified).
        2. Remove old rule from the collection.
        3. If rebuild_rules is True, rebuild via DatabaseRulesBuilder.
        4. Swap MetaDataContexts atomically.
        5. Notify EventBus subscribers.

        Args:
            database_name: The database whose rules are rebuilt.
            rule_config: The updated rule configuration.
            rebuild_rules: Whether to rebuild rule objects or just remove.
        """
        with self._lock:
            rule_configs = self._metadata_contexts.get_rule_configs(database_name)
            rule_type = rule_config.rule_type.value

            if rebuild_rules:
                rule_configs[rule_type] = rule_config
                self._metadata_contexts.version += 1

                log_entry = (
                    f"Rebuilt {rule_type} rules for database '{database_name}' "
                    f"(version {self._metadata_contexts.version})"
                )
                self._metadata_contexts.rebuild_log.append(log_entry)
                logger.info(log_entry)

                for callback in self._rebuild_callbacks:
                    try:
                        callback(database_name, rule_config)
                    except Exception:
                        logger.exception("Rebuild callback error")
            else:
                rule_configs.pop(rule_type, None)
                self._metadata_contexts.version += 1
                logger.info(
                    "Removed %s rules from database '%s' (empty config)",
                    rule_type,
                    database_name,
                )

        self._event_bus.post(
            RuleChangeEvent(
                database_name=database_name,
                rule_type=rule_type,
                change_type="ALTER" if rebuild_rules else "DROP",
            )
        )


class DatabaseRuleItemManager:
    """Manages individual rule item alter/drop operations.

    Maps to: org.apache.shardingsphere.mode.metadata.manager.rule.DatabaseRuleItemManager

    Coordinates between the SPI processor (which knows how to mutate the
    configuration) and the DatabaseRuleConfigurationManager (which rebuilds
    the rules).

    Args:
        processor_registry: Registry of SPI-based change processors.
        version_service: For loading versioned YAML content.
        config_manager: For rebuilding rules after mutation.
    """

    def __init__(
        self,
        processor_registry: ProcessorRegistry,
        version_service: VersionPersistService,
        config_manager: DatabaseRuleConfigurationManager,
    ) -> None:
        self._processor_registry = processor_registry
        self._version_service = version_service
        self._config_manager = config_manager
        self._lock = threading.Lock()

    def alter(self, database_rule_node_path: DatabaseRuleNodePath) -> None:
        """Apply an ALTER (add or update) for a rule item.

        Steps:
        1. Look up the SPI processor by (rule_type, item_type).
        2. Load YAML content from the versioned path.
        3. Deserialize YAML to typed configuration.
        4. Mutate the current in-memory RuleConfiguration.
        5. Rebuild rules via DatabaseRuleConfigurationManager.

        Args:
            database_rule_node_path: The parsed path identifying the rule item.
        """
        item_type = RuleChangedItemType(
            database_rule_node_path.rule_type, database_rule_node_path.item_type
        )
        processor = self._processor_registry.get_processor(item_type)
        if processor is None:
            logger.warning("No processor found for %s", item_type)
            return

        version_node_path = VersionNodePath(database_rule_node_path)
        yaml_content = self._version_service.load_content(version_node_path)
        if yaml_content is None:
            logger.warning(
                "No content found for %s", database_rule_node_path.to_path()
            )
            return

        item_name = database_rule_node_path.item_name or ""
        swapped_config = processor.swap_rule_item_configuration(
            item_name, yaml_content
        )

        with self._lock:
            rule_configs = self._config_manager.metadata_contexts.get_rule_configs(
                database_rule_node_path.database_name
            )
            current_config = processor.find_rule_configuration(rule_configs)

            if current_config is None:
                logger.warning(
                    "No existing rule config for %s in database %s",
                    database_rule_node_path.rule_type,
                    database_rule_node_path.database_name,
                )
                return

            processor.change_rule_item_configuration(
                item_name, current_config, swapped_config
            )

            self._config_manager.refresh(
                database_rule_node_path.database_name, current_config, rebuild_rules=True
            )

        logger.info(
            "Altered rule item: %s/%s/%s in database '%s'",
            database_rule_node_path.rule_type,
            database_rule_node_path.item_type,
            item_name,
            database_rule_node_path.database_name,
        )

    def drop(self, database_rule_node_path: DatabaseRuleNodePath) -> None:
        """Apply a DROP (delete) for a rule item.

        Steps:
        1. Look up the SPI processor.
        2. Remove the item from the current configuration.
        3. Check if the configuration is now empty.
        4. Rebuild (if items remain) or remove the rule entirely.

        Args:
            database_rule_node_path: The parsed path identifying the rule item.
        """
        item_type = RuleChangedItemType(
            database_rule_node_path.rule_type, database_rule_node_path.item_type
        )
        processor = self._processor_registry.get_processor(item_type)
        if processor is None:
            logger.warning("No processor found for %s", item_type)
            return

        item_name = database_rule_node_path.item_name or ""

        with self._lock:
            rule_configs = self._config_manager.metadata_contexts.get_rule_configs(
                database_rule_node_path.database_name
            )
            current_config = processor.find_rule_configuration(rule_configs)

            if current_config is None:
                return

            processor.drop_rule_item_configuration(item_name, current_config)

            is_empty = hasattr(current_config, "is_empty") and current_config.is_empty()

            self._config_manager.refresh(
                database_rule_node_path.database_name,
                current_config,
                rebuild_rules=not is_empty,
            )

        logger.info(
            "Dropped rule item: %s/%s/%s in database '%s'",
            database_rule_node_path.rule_type,
            database_rule_node_path.item_type,
            item_name,
            database_rule_node_path.database_name,
        )
