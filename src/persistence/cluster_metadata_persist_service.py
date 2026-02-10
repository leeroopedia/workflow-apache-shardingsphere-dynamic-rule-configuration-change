"""
Cluster metadata manager persistence service -- the workflow entry point.

Maps to: org.apache.shardingsphere.mode.manager.cluster.persist.service.ClusterMetaDataManagerPersistService

This is the top-level service invoked when an operator executes a DistSQL
statement or calls the management API to alter a rule configuration. It
coordinates the persistence, versioning, and event-driven reload process.
"""

from __future__ import annotations

import logging
from typing import Collection

from src.config.models import RuleConfiguration
from src.persistence.database_rule_persist_service import DatabaseRulePersistService
from src.rules.rule_configuration_manager import MetaDataContexts

logger = logging.getLogger(__name__)


class ClusterMetaDataManagerPersistService:
    """Entry point for cluster-mode configuration persistence.

    Captures a snapshot of current MetaDataContexts, delegates to the
    rule persist service, and the version switch triggers event-driven
    reload across the cluster.

    Args:
        database_rule_service: For persisting database-level rules.
        metadata_contexts: The current MetaDataContexts.
    """

    def __init__(
        self,
        database_rule_service: DatabaseRulePersistService,
        metadata_contexts: MetaDataContexts,
    ) -> None:
        self._database_rule_service = database_rule_service
        self._metadata_contexts = metadata_contexts

    def alter_rule_configuration(
        self, database_name: str, configs: Collection[RuleConfiguration]
    ) -> None:
        """Alter rule configurations for a database.

        This is the method called when DistSQL statements like
        ALTER SHADOW RULE or CREATE SHARDING TABLE RULE are executed.

        Steps:
        1. Snapshot current MetaDataContexts (for reload detection).
        2. Persist rule configs (triggers versioning and events).
        3. Event propagation handles the rest asynchronously.

        Args:
            database_name: The target database.
            configs: The new rule configurations to apply.
        """
        if not configs:
            logger.debug("No configurations to alter for database '%s'", database_name)
            return

        original_version = self._metadata_contexts.version
        logger.info(
            "Initiating rule configuration change for database '%s' "
            "(current MetaDataContexts version: %d)",
            database_name,
            original_version,
        )

        metadata_versions = self._database_rule_service.persist(database_name, configs)

        logger.info(
            "Persisted %d rule item version(s) for database '%s'. "
            "Event-driven reload will update in-memory rules across the cluster.",
            len(metadata_versions),
            database_name,
        )
