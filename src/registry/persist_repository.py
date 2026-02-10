"""
In-memory governance registry simulating ZooKeeper or etcd.

This module provides the PersistRepository class, an in-memory key-value store
with hierarchical paths and watch notifications. In production ShardingSphere,
this role is played by ZookeeperRepository or EtcdRepository; here we simulate
the same interface for educational purposes.

Maps to: ClusterPersistRepository (interface) implemented by ZookeeperRepository / EtcdRepository.
"""

from __future__ import annotations

import logging
import threading
from typing import Callable, Dict, List, Optional

logger = logging.getLogger(__name__)

WatchCallback = Callable[[str, str, str], None]  # (key, value, event_type)


class PersistRepository:
    """In-memory hierarchical key-value store with watch support.

    Simulates the governance registry (ZooKeeper/etcd) used by ShardingSphere
    for configuration storage and change notification.

    Thread-safe for concurrent reads and writes.
    """

    def __init__(self) -> None:
        self._store: Dict[str, str] = {}
        self._watchers: Dict[str, List[WatchCallback]] = {}
        self._lock = threading.Lock()

    def persist(self, key: str, value: str) -> None:
        """Write a value to the given key path, creating or updating.

        Fires ADDED if the key is new, UPDATED if it already exists.

        Args:
            key: The hierarchical path (e.g., /metadata/my_db/rules/shadow/...).
            value: The string content to store.
        """
        with self._lock:
            is_new = key not in self._store
            self._store[key] = value
            event_type = "ADDED" if is_new else "UPDATED"

        logger.debug("Repository persist: %s = %s [%s]", key, value[:80], event_type)
        self._notify_watchers(key, value, event_type)

    def query(self, key: str) -> Optional[str]:
        """Read the value at the given key path.

        Args:
            key: The path to query.

        Returns:
            The stored value, or None if the key does not exist.
        """
        with self._lock:
            return self._store.get(key)

    def delete(self, key: str) -> None:
        """Delete the value at the given key path.

        Fires a DELETED event if the key existed.

        Args:
            key: The path to delete.
        """
        with self._lock:
            value = self._store.pop(key, None)

        if value is not None:
            logger.debug("Repository delete: %s", key)
            self._notify_watchers(key, value, "DELETED")

    def get_children_keys(self, parent_key: str) -> List[str]:
        """List immediate child key names under the given parent path.

        Args:
            parent_key: The parent path.

        Returns:
            Sorted list of child key names (not full paths).
        """
        prefix = parent_key.rstrip("/") + "/"
        children = set()
        with self._lock:
            for key in self._store:
                if key.startswith(prefix):
                    remainder = key[len(prefix):]
                    child = remainder.split("/")[0]
                    if child:
                        children.add(child)
        return sorted(children)

    def watch(self, key_prefix: str, callback: WatchCallback) -> None:
        """Register a watch callback for all changes under the given prefix.

        The callback is invoked whenever a key matching or under the prefix
        is created, updated, or deleted.

        Args:
            key_prefix: The path prefix to watch.
            callback: Function called with (key, value, event_type).
        """
        with self._lock:
            if key_prefix not in self._watchers:
                self._watchers[key_prefix] = []
            self._watchers[key_prefix].append(callback)
        logger.debug("Watch registered for prefix: %s", key_prefix)

    def _notify_watchers(self, key: str, value: str, event_type: str) -> None:
        """Fire callbacks for all watchers whose prefix matches the key."""
        callbacks_to_fire: List[WatchCallback] = []
        with self._lock:
            for prefix, callbacks in self._watchers.items():
                if key.startswith(prefix) or key == prefix:
                    callbacks_to_fire.extend(callbacks)

        for callback in callbacks_to_fire:
            try:
                callback(key, value, event_type)
            except Exception:
                logger.exception("Watch callback error for key %s", key)

    def dump(self) -> Dict[str, str]:
        """Return a snapshot of all stored key-value pairs (for debugging)."""
        with self._lock:
            return dict(self._store)
