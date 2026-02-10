"""
Configuration models representing ShardingSphere rule configurations.

These data classes mirror the Java configuration objects used throughout the
workflow: RuleConfiguration, ShadowRuleConfiguration, and related types.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional


class RuleType(Enum):
    """Supported rule types in ShardingSphere."""

    SHARDING = "sharding"
    SHADOW = "shadow"
    ENCRYPT = "encrypt"
    READWRITE_SPLITTING = "readwrite_splitting"
    AUTHORITY = "authority"
    TRANSACTION = "transaction"


@dataclass
class AlgorithmConfiguration:
    """Configuration for a pluggable algorithm (SPI-loaded).

    Maps to org.apache.shardingsphere.infra.algorithm.core.config.AlgorithmConfiguration.
    """

    type: str
    props: Dict[str, Any] = field(default_factory=dict)


@dataclass
class ShadowDataSourceConfiguration:
    """Production-to-shadow data source mapping.

    Maps to org.apache.shardingsphere.shadow.config.datasource.ShadowDataSourceConfiguration.
    """

    name: str
    production_data_source_name: str
    shadow_data_source_name: str


@dataclass
class ShadowTableConfiguration:
    """Per-table shadow configuration with data sources and algorithms.

    Maps to org.apache.shardingsphere.shadow.config.table.ShadowTableConfiguration.
    """

    data_source_names: List[str] = field(default_factory=list)
    shadow_algorithm_names: List[str] = field(default_factory=list)


@dataclass
class RuleConfiguration:
    """Base rule configuration.

    Maps to org.apache.shardingsphere.infra.config.rule.RuleConfiguration.
    """

    rule_type: RuleType = field(default=RuleType.SHARDING)
    items: Dict[str, Any] = field(default_factory=dict)

    def deep_copy(self) -> RuleConfiguration:
        return copy.deepcopy(self)


@dataclass
class ShadowRuleConfiguration(RuleConfiguration):
    """Complete shadow rule configuration.

    Maps to org.apache.shardingsphere.shadow.config.ShadowRuleConfiguration.
    """

    data_sources: Dict[str, ShadowDataSourceConfiguration] = field(
        default_factory=dict
    )
    tables: Dict[str, ShadowTableConfiguration] = field(default_factory=dict)
    shadow_algorithms: Dict[str, AlgorithmConfiguration] = field(default_factory=dict)
    default_shadow_algorithm_name: Optional[str] = None

    def __post_init__(self) -> None:
        self.rule_type = RuleType.SHADOW

    def is_empty(self) -> bool:
        return (
            not self.data_sources
            and not self.tables
            and not self.shadow_algorithms
        )


@dataclass
class ShardingRuleConfiguration(RuleConfiguration):
    """Sharding rule configuration (simplified).

    Maps to org.apache.shardingsphere.sharding.config.ShardingRuleConfiguration.
    """

    table_rules: Dict[str, Any] = field(default_factory=dict)
    sharding_algorithms: Dict[str, AlgorithmConfiguration] = field(
        default_factory=dict
    )
    key_generators: Dict[str, AlgorithmConfiguration] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.rule_type = RuleType.SHARDING

    def is_empty(self) -> bool:
        return not self.table_rules and not self.sharding_algorithms


@dataclass
class DatabaseRuleNodePath:
    """Structured representation of a registry path for a rule item.

    Maps to org.apache.shardingsphere.mode.node.path.config.database.DatabaseRuleNodePath.
    Decomposes: /metadata/{db}/rules/{rule_type}/{item_type}/{item_name}/...
    """

    database_name: str
    rule_type: str
    item_type: str
    item_name: Optional[str] = None

    def to_path(self) -> str:
        base = f"/metadata/{self.database_name}/rules/{self.rule_type}/{self.item_type}"
        if self.item_name:
            base = f"{base}/{self.item_name}"
        return base

    def to_active_version_path(self) -> str:
        return f"{self.to_path()}/active_version"

    def to_version_path(self, version: int) -> str:
        return f"{self.to_path()}/versions/{version}"


@dataclass
class MetaDataVersion:
    """Pairs a rule node path with a version number.

    Maps to org.apache.shardingsphere.mode.metadata.persist.version.MetaDataVersion.
    """

    node_path: DatabaseRuleNodePath
    version: int
    previous_version: Optional[int] = None


@dataclass
class RuleChangedItemType:
    """Composite SPI key for locating the correct change processor.

    Maps to org.apache.shardingsphere.mode.spi.rule.RuleChangedItemType.
    """

    rule_type: str
    item_type: str

    def __hash__(self) -> int:
        return hash((self.rule_type, self.item_type))

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, RuleChangedItemType):
            return NotImplemented
        return self.rule_type == other.rule_type and self.item_type == other.item_type
