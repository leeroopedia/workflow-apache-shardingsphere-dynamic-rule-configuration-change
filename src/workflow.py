"""
Workflow orchestrator -- assembles and runs the complete Dynamic Rule
Configuration Change workflow.

This module wires together all the components of the workflow:
- Governance registry (simulated ZooKeeper/etcd)
- Version persistence service
- Database rule persistence service
- Cluster metadata manager persistence service (entry point)
- Event listeners and watchers
- Rule item change handlers
- SPI-based change processors
- Rule configuration managers

It provides a WorkflowOrchestrator class that sets up the full pipeline
and exposes methods for executing configuration changes.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Collection, Dict, List, Optional

from src.config.models import RuleConfiguration, ShadowRuleConfiguration
from src.events.event_bus import EventBus
from src.handlers.rule_item_handler import RuleItemConfigurationChangedHandler
from src.listeners.active_version_checker import ActiveVersionChecker
from src.listeners.metadata_changed_listener import (
    DatabaseMetaDataChangedListener,
    DataChangedEventListenerRegistry,
)
from src.persistence.cluster_metadata_persist_service import (
    ClusterMetaDataManagerPersistService,
)
from src.persistence.database_rule_persist_service import DatabaseRulePersistService
from src.processors.rule_item_processor import ProcessorRegistry
from src.registry.persist_repository import PersistRepository
from src.rules.rule_configuration_manager import (
    DatabaseRuleConfigurationManager,
    DatabaseRuleItemManager,
    MetaDataContexts,
    RuleChangeEvent,
)
from src.versioning.version_persist_service import VersionPersistService

logger = logging.getLogger(__name__)


@dataclass
class WorkflowComponents:
    """Container for all assembled workflow components."""

    repository: PersistRepository
    version_service: VersionPersistService
    database_rule_service: DatabaseRulePersistService
    metadata_contexts: MetaDataContexts
    event_bus: EventBus
    config_manager: DatabaseRuleConfigurationManager
    item_manager: DatabaseRuleItemManager
    processor_registry: ProcessorRegistry
    version_checker: ActiveVersionChecker
    listener: DatabaseMetaDataChangedListener
    persist_service: ClusterMetaDataManagerPersistService


class WorkflowOrchestrator:
    """Assembles and runs the Dynamic Rule Configuration Change workflow.

    This class wires together the full pipeline from configuration change
    initiation through versioned persistence, event emission, listener
    dispatch, handler processing, and in-memory rule rebuild.

    Usage:
        orchestrator = WorkflowOrchestrator()
        orchestrator.setup(database_name="my_db", initial_config=shadow_config)
        orchestrator.alter_rule_configuration("my_db", [new_shadow_config])
    """

    def __init__(self) -> None:
        self._components: Optional[WorkflowComponents] = None
        self._change_log: List[Dict[str, Any]] = []

    @property
    def components(self) -> WorkflowComponents:
        if self._components is None:
            raise RuntimeError("Workflow not set up. Call setup() first.")
        return self._components

    @property
    def change_log(self) -> List[Dict[str, Any]]:
        return list(self._change_log)

    def setup(
        self,
        database_name: str = "my_db",
        initial_config: Optional[RuleConfiguration] = None,
    ) -> WorkflowComponents:
        """Assemble all workflow components and wire them together.

        This creates the full event-driven pipeline:
        1. Repository (simulated ZooKeeper)
        2. Version service
        3. Database rule persistence service
        4. Processor registry (SPI)
        5. MetaDataContexts with initial configuration
        6. Event bus
        7. Configuration manager
        8. Rule item manager
        9. Active version checker
        10. Metadata changed listener
        11. Event listener registry (watcher)
        12. Cluster metadata persist service (entry point)

        Args:
            database_name: The database to set up for.
            initial_config: Optional initial rule configuration.

        Returns:
            The assembled WorkflowComponents.
        """
        repository = PersistRepository()
        version_service = VersionPersistService(repository)
        database_rule_service = DatabaseRulePersistService(version_service)

        processor_registry = ProcessorRegistry.create_default()

        metadata_contexts = MetaDataContexts()
        if initial_config:
            rule_configs = metadata_contexts.get_rule_configs(database_name)
            rule_configs[initial_config.rule_type.value] = initial_config

        event_bus = EventBus()
        config_manager = DatabaseRuleConfigurationManager(metadata_contexts, event_bus)
        item_manager = DatabaseRuleItemManager(
            processor_registry, version_service, config_manager
        )

        version_checker = ActiveVersionChecker(repository)

        handler = RuleItemConfigurationChangedHandler(item_manager)
        listener = DatabaseMetaDataChangedListener(version_checker, [handler])

        listener_registry = DataChangedEventListenerRegistry(listener)
        watch_callback = listener_registry.create_watch_callback()
        repository.watch(f"/metadata/{database_name}", watch_callback)

        persist_service = ClusterMetaDataManagerPersistService(
            database_rule_service, metadata_contexts
        )

        event_bus.register(RuleChangeEvent, self._on_rule_change)

        self._components = WorkflowComponents(
            repository=repository,
            version_service=version_service,
            database_rule_service=database_rule_service,
            metadata_contexts=metadata_contexts,
            event_bus=event_bus,
            config_manager=config_manager,
            item_manager=item_manager,
            processor_registry=processor_registry,
            version_checker=version_checker,
            listener=listener,
            persist_service=persist_service,
        )

        logger.info(
            "Workflow assembled for database '%s' with %s",
            database_name,
            "initial config" if initial_config else "no initial config",
        )
        return self._components

    def alter_rule_configuration(
        self, database_name: str, configs: Collection[RuleConfiguration]
    ) -> None:
        """Execute the workflow: alter rule configurations.

        This triggers the full 7-step workflow:
        1. Configuration change initiated (ClusterMetaDataManagerPersistService)
        2. Change persisted with new version (DatabaseRulePersistService + VersionPersistService)
        3. Active version switched (VersionPersistService.switchActiveVersion)
        4. Data change event emitted (repository watch fires)
        5. Event listener receives and filters (DatabaseMetaDataChangedListener)
        6. Change handler dispatches to processor (RuleItemConfigurationChangedHandler)
        7. In-memory rule configuration rebuilt (DatabaseRuleConfigurationManager)

        Args:
            database_name: The target database.
            configs: The new rule configurations.
        """
        components = self.components
        logger.info("=" * 60)
        logger.info("WORKFLOW START: Dynamic Rule Configuration Change")
        logger.info("Database: %s", database_name)
        logger.info("=" * 60)

        components.persist_service.alter_rule_configuration(database_name, configs)

        logger.info("=" * 60)
        logger.info("WORKFLOW COMPLETE")
        logger.info(
            "MetaDataContexts version: %d", components.metadata_contexts.version
        )
        logger.info("=" * 60)

    def get_current_config(
        self, database_name: str, rule_type: str
    ) -> Optional[RuleConfiguration]:
        """Retrieve the current in-memory rule configuration.

        Args:
            database_name: The database name.
            rule_type: The rule type (e.g., "shadow").

        Returns:
            The current RuleConfiguration, or None.
        """
        components = self.components
        rule_configs = components.metadata_contexts.get_rule_configs(database_name)
        return rule_configs.get(rule_type)

    def get_registry_dump(self) -> Dict[str, str]:
        """Dump all registry contents for inspection."""
        return self.components.repository.dump()

    def _on_rule_change(self, event: RuleChangeEvent) -> None:
        self._change_log.append(
            {
                "database": event.database_name,
                "rule_type": event.rule_type,
                "change_type": event.change_type,
                "item_name": event.item_name,
            }
        )
