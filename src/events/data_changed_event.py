"""
Data change event definition.

Maps to: org.apache.shardingsphere.mode.event.DataChangedEvent

This immutable event is the fundamental unit of change propagation in the
cluster. When the governance registry detects a node change, it wraps the
change information into a DataChangedEvent and delivers it to listeners.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class EventType(Enum):
    """Types of data change events.

    Maps to: DataChangedEvent.Type in ShardingSphere.
    """

    ADDED = "ADDED"
    UPDATED = "UPDATED"
    DELETED = "DELETED"
    IGNORED = "IGNORED"


@dataclass(frozen=True)
class DataChangedEvent:
    """Immutable event carrying change information from the governance registry.

    Attributes:
        key: The full registry path that changed
             (e.g., /metadata/my_db/rules/shadow/shadow_algorithms/algo1/active_version).
        value: The new content of the node (version number for active_version changes,
               YAML content for version content changes).
        type: The type of change (ADDED, UPDATED, DELETED, or IGNORED).
    """

    key: str
    value: str
    type: EventType

    def __str__(self) -> str:
        return (
            f"DataChangedEvent(key='{self.key}', "
            f"value='{self.value[:50]}...', type={self.type.value})"
            if len(self.value) > 50
            else (
                f"DataChangedEvent(key='{self.key}', "
                f"value='{self.value}', type={self.type.value})"
            )
        )
