"""
Version management for configuration changes.

Maps to: org.apache.shardingsphere.mode.metadata.persist.version.VersionPersistService

This service manages monotonically increasing version numbers for each
configuration item. It stores content at versioned paths, switches the
active version pointer atomically, and cleans up old versions.
"""

from __future__ import annotations

import logging
from typing import List, Optional

from src.config.models import DatabaseRuleNodePath
from src.registry.persist_repository import PersistRepository

logger = logging.getLogger(__name__)

INIT_VERSION = 0


class VersionNodePath:
    """Derives version-related paths from a DatabaseRuleNodePath.

    Maps to: org.apache.shardingsphere.mode.metadata.persist.version.VersionNodePath
    """

    def __init__(self, rule_node_path: DatabaseRuleNodePath) -> None:
        self._rule_node_path = rule_node_path
        self._base = rule_node_path.to_path()

    @property
    def rule_node_path(self) -> DatabaseRuleNodePath:
        return self._rule_node_path

    @property
    def active_version_path(self) -> str:
        return f"{self._base}/active_version"

    @property
    def versions_path(self) -> str:
        return f"{self._base}/versions"

    def version_path(self, version: int) -> str:
        return f"{self._base}/versions/{version}"

    @staticmethod
    def is_active_version_path(path: str) -> bool:
        return path.endswith("/active_version")


class VersionPersistService:
    """Manages versioned configuration storage and active version switching.

    Each configuration item is stored at:
        /metadata/{db}/rules/{ruleType}/{itemType}/{itemName}/versions/{n}

    The active version pointer is stored at:
        /metadata/{db}/rules/{ruleType}/{itemType}/{itemName}/active_version

    Args:
        repository: The governance registry (ZooKeeper/etcd).
    """

    def __init__(self, repository: PersistRepository) -> None:
        self._repository = repository

    def persist(self, version_node_path: VersionNodePath, content: str) -> int:
        """Persist content at a new version and switch the active pointer.

        Steps:
        1. Compute next version number.
        2. Write content to versions/{next_version}.
        3. Switch active_version to point to the new version.
        4. Delete old version content.

        Args:
            version_node_path: The versioned path structure.
            content: The YAML content to persist.

        Returns:
            The new version number.
        """
        next_version = self._get_next_version(version_node_path)
        content_path = version_node_path.version_path(next_version)

        self._repository.persist(content_path, content)
        logger.info(
            "Persisted version %d at %s",
            next_version,
            content_path,
        )

        self._switch_active_version(version_node_path, next_version)
        return next_version

    def load_content(self, version_node_path: VersionNodePath) -> Optional[str]:
        """Load the content for the current active version.

        Args:
            version_node_path: The versioned path structure.

        Returns:
            The YAML content string, or None if no active version exists.
        """
        active_version = self.get_active_version(version_node_path)
        if active_version is None:
            return None
        return self._repository.query(version_node_path.version_path(active_version))

    def get_active_version(self, version_node_path: VersionNodePath) -> Optional[int]:
        """Read the current active version number.

        Args:
            version_node_path: The versioned path structure.

        Returns:
            The active version number, or None if not set.
        """
        value = self._repository.query(version_node_path.active_version_path)
        if value is None:
            return None
        return int(value)

    def _get_next_version(self, version_node_path: VersionNodePath) -> int:
        """Compute the next version number.

        Reads existing version children and returns max + 1,
        or INIT_VERSION (0) if no versions exist.
        """
        existing_versions = self._get_versions(version_node_path.versions_path)
        if not existing_versions:
            return INIT_VERSION
        if len(existing_versions) > 2:
            logger.warning(
                "Found %d versions at %s -- potential configuration anomaly",
                len(existing_versions),
                version_node_path.versions_path,
            )
        return max(existing_versions) + 1

    def _switch_active_version(
        self, version_node_path: VersionNodePath, current_version: int
    ) -> None:
        """Atomically switch the active version pointer and clean up old versions.

        This is the commit point: the write to active_version is what
        triggers watch notifications on other cluster nodes.

        Args:
            version_node_path: The versioned path structure.
            current_version: The new version number to activate.
        """
        self._repository.persist(
            version_node_path.active_version_path, str(current_version)
        )
        logger.info(
            "Switched active version to %d at %s",
            current_version,
            version_node_path.active_version_path,
        )

        if current_version != INIT_VERSION:
            old_versions = self._get_versions(version_node_path.versions_path)
            for version in old_versions:
                if version < current_version:
                    self._repository.delete(version_node_path.version_path(version))
                    logger.debug("Deleted old version %d", version)

    def _get_versions(self, versions_path: str) -> List[int]:
        """List all version numbers under the versions/ path."""
        children = self._repository.get_children_keys(versions_path)
        versions = []
        for child in children:
            try:
                versions.append(int(child))
            except ValueError:
                continue
        return sorted(versions)
