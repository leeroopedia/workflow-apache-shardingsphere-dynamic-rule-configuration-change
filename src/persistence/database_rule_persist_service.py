"""
Database rule persistence service.

Maps to: org.apache.shardingsphere.mode.metadata.persist.config.database.DatabaseRulePersistService

Serializes rule configurations to YAML tuples and persists each item
with version tracking. This is the core persistence layer that converts
high-level RuleConfiguration objects into individual versioned entries
in the governance registry.
"""

from __future__ import annotations

import logging
from typing import Collection, List

from src.config.models import MetaDataVersion, RuleConfiguration
from src.config.yaml_engine import decompose_to_tuples
from src.versioning.version_persist_service import VersionNodePath, VersionPersistService

logger = logging.getLogger(__name__)


class DatabaseRulePersistService:
    """Persists database-level rule configurations to the governance registry.

    Each RuleConfiguration is decomposed into individual rule item tuples,
    and each tuple is persisted with its own version history.

    Args:
        version_service: The version persistence service.
    """

    def __init__(self, version_service: VersionPersistService) -> None:
        self._version_service = version_service

    def persist(
        self, database_name: str, configs: Collection[RuleConfiguration]
    ) -> List[MetaDataVersion]:
        """Persist rule configurations, creating versioned entries for each item.

        Steps:
        1. Convert each RuleConfiguration to YAML via YamlRuleConfigurationSwapperEngine.
        2. Decompose into individual RuleNodeTuples (one per rule item).
        3. For each tuple, persist content at a new version via VersionPersistService.

        Args:
            database_name: The target database name.
            configs: Collection of rule configurations to persist.

        Returns:
            List of MetaDataVersion objects recording what was written.
        """
        metadata_versions: List[MetaDataVersion] = []

        for config in configs:
            tuples = decompose_to_tuples(database_name, config)

            for node_path, content in tuples:
                version_node_path = VersionNodePath(node_path)
                previous_version = self._version_service.get_active_version(
                    version_node_path
                )
                new_version = self._version_service.persist(
                    version_node_path, content
                )

                metadata_versions.append(
                    MetaDataVersion(
                        node_path=node_path,
                        version=new_version,
                        previous_version=previous_version,
                    )
                )

                logger.info(
                    "Persisted rule item %s/%s version %d (prev: %s)",
                    node_path.item_type,
                    node_path.item_name,
                    new_version,
                    previous_version,
                )

        return metadata_versions

    def delete(
        self, database_name: str, configs: Collection[RuleConfiguration]
    ) -> None:
        """Delete rule configurations from the governance registry.

        Tuples are processed in reverse order to respect dependency ordering.

        Args:
            database_name: The target database name.
            configs: Collection of rule configurations to delete.
        """
        for config in configs:
            tuples = decompose_to_tuples(database_name, config)

            for node_path, _ in reversed(tuples):
                version_node_path = VersionNodePath(node_path)
                active_version = self._version_service.get_active_version(
                    version_node_path
                )
                if active_version is not None:
                    logger.info(
                        "Deleting rule item %s/%s",
                        node_path.item_type,
                        node_path.item_name,
                    )
