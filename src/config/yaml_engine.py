"""
YAML serialization and deserialization for rule configurations.

Mirrors the YamlRuleConfigurationSwapperEngine and YamlRuleNodeTupleSwapperEngine
from ShardingSphere, converting between RuleConfiguration objects and YAML strings.
"""

from __future__ import annotations

import logging
from typing import Any, Collection, Dict, List, Tuple

import yaml

from src.config.models import (
    AlgorithmConfiguration,
    DatabaseRuleNodePath,
    RuleConfiguration,
    RuleType,
    ShadowDataSourceConfiguration,
    ShadowRuleConfiguration,
    ShadowTableConfiguration,
    ShardingRuleConfiguration,
)

logger = logging.getLogger(__name__)


def serialize_rule_configuration(config: RuleConfiguration) -> Dict[str, Any]:
    """Convert a RuleConfiguration to a YAML-serializable dictionary.

    Args:
        config: The rule configuration to serialize.

    Returns:
        Dictionary representation suitable for YAML serialization.
    """
    if isinstance(config, ShadowRuleConfiguration):
        return _serialize_shadow_config(config)
    if isinstance(config, ShardingRuleConfiguration):
        return _serialize_sharding_config(config)
    return {"rule_type": config.rule_type.value, "items": config.items}


def deserialize_rule_configuration(data: Dict[str, Any]) -> RuleConfiguration:
    """Reconstruct a RuleConfiguration from a YAML-deserialized dictionary.

    Args:
        data: Dictionary from YAML deserialization.

    Returns:
        Reconstructed RuleConfiguration instance.
    """
    rule_type = data.get("rule_type", "")
    if rule_type == RuleType.SHADOW.value:
        return _deserialize_shadow_config(data)
    if rule_type == RuleType.SHARDING.value:
        return _deserialize_sharding_config(data)
    return RuleConfiguration(rule_type=RuleType(rule_type), items=data.get("items", {}))


def config_to_yaml(config: RuleConfiguration) -> str:
    """Serialize a RuleConfiguration to a YAML string.

    Args:
        config: The rule configuration.

    Returns:
        YAML string representation.
    """
    return yaml.dump(serialize_rule_configuration(config), default_flow_style=False)


def yaml_to_config(yaml_content: str) -> RuleConfiguration:
    """Deserialize a YAML string to a RuleConfiguration.

    Args:
        yaml_content: YAML string.

    Returns:
        Reconstructed RuleConfiguration.
    """
    data = yaml.safe_load(yaml_content)
    return deserialize_rule_configuration(data)


def decompose_to_tuples(
    database_name: str, config: RuleConfiguration
) -> List[Tuple[DatabaseRuleNodePath, str]]:
    """Decompose a RuleConfiguration into individual (path, content) tuples.

    Each tuple represents a single rule item that gets its own versioned path
    in the governance registry. This mirrors the RuleNodeTuple concept in
    ShardingSphere's DatabaseRulePersistService.

    Args:
        database_name: The database name.
        config: The rule configuration to decompose.

    Returns:
        List of (DatabaseRuleNodePath, YAML content) tuples.
    """
    tuples: List[Tuple[DatabaseRuleNodePath, str]] = []
    rule_type = config.rule_type.value

    if isinstance(config, ShadowRuleConfiguration):
        for name, ds_config in config.data_sources.items():
            path = DatabaseRuleNodePath(database_name, rule_type, "data_sources", name)
            content = yaml.dump(
                {
                    "production": ds_config.production_data_source_name,
                    "shadow": ds_config.shadow_data_source_name,
                },
                default_flow_style=False,
            )
            tuples.append((path, content))

        for name, tbl_config in config.tables.items():
            path = DatabaseRuleNodePath(database_name, rule_type, "tables", name)
            content = yaml.dump(
                {
                    "data_source_names": tbl_config.data_source_names,
                    "shadow_algorithm_names": tbl_config.shadow_algorithm_names,
                },
                default_flow_style=False,
            )
            tuples.append((path, content))

        for name, algo_config in config.shadow_algorithms.items():
            path = DatabaseRuleNodePath(
                database_name, rule_type, "shadow_algorithms", name
            )
            content = yaml.dump(
                {"type": algo_config.type, "props": algo_config.props},
                default_flow_style=False,
            )
            tuples.append((path, content))

    elif isinstance(config, ShardingRuleConfiguration):
        for name, rule_data in config.table_rules.items():
            path = DatabaseRuleNodePath(database_name, rule_type, "table_rules", name)
            content = yaml.dump(rule_data, default_flow_style=False)
            tuples.append((path, content))

        for name, algo_config in config.sharding_algorithms.items():
            path = DatabaseRuleNodePath(
                database_name, rule_type, "sharding_algorithms", name
            )
            content = yaml.dump(
                {"type": algo_config.type, "props": algo_config.props},
                default_flow_style=False,
            )
            tuples.append((path, content))

    else:
        for key, value in config.items.items():
            path = DatabaseRuleNodePath(database_name, rule_type, "items", key)
            content = yaml.dump(value, default_flow_style=False)
            tuples.append((path, content))

    logger.debug(
        "Decomposed %s config into %d tuples for database '%s'",
        rule_type,
        len(tuples),
        database_name,
    )
    return tuples


def _serialize_shadow_config(config: ShadowRuleConfiguration) -> Dict[str, Any]:
    return {
        "rule_type": RuleType.SHADOW.value,
        "data_sources": {
            name: {
                "production": ds.production_data_source_name,
                "shadow": ds.shadow_data_source_name,
            }
            for name, ds in config.data_sources.items()
        },
        "tables": {
            name: {
                "data_source_names": tbl.data_source_names,
                "shadow_algorithm_names": tbl.shadow_algorithm_names,
            }
            for name, tbl in config.tables.items()
        },
        "shadow_algorithms": {
            name: {"type": algo.type, "props": algo.props}
            for name, algo in config.shadow_algorithms.items()
        },
        "default_shadow_algorithm_name": config.default_shadow_algorithm_name,
    }


def _deserialize_shadow_config(data: Dict[str, Any]) -> ShadowRuleConfiguration:
    config = ShadowRuleConfiguration()
    for name, ds_data in data.get("data_sources", {}).items():
        config.data_sources[name] = ShadowDataSourceConfiguration(
            name=name,
            production_data_source_name=ds_data["production"],
            shadow_data_source_name=ds_data["shadow"],
        )
    for name, tbl_data in data.get("tables", {}).items():
        config.tables[name] = ShadowTableConfiguration(
            data_source_names=tbl_data.get("data_source_names", []),
            shadow_algorithm_names=tbl_data.get("shadow_algorithm_names", []),
        )
    for name, algo_data in data.get("shadow_algorithms", {}).items():
        config.shadow_algorithms[name] = AlgorithmConfiguration(
            type=algo_data["type"], props=algo_data.get("props", {})
        )
    config.default_shadow_algorithm_name = data.get("default_shadow_algorithm_name")
    return config


def _serialize_sharding_config(config: ShardingRuleConfiguration) -> Dict[str, Any]:
    return {
        "rule_type": RuleType.SHARDING.value,
        "table_rules": config.table_rules,
        "sharding_algorithms": {
            name: {"type": algo.type, "props": algo.props}
            for name, algo in config.sharding_algorithms.items()
        },
        "key_generators": {
            name: {"type": algo.type, "props": algo.props}
            for name, algo in config.key_generators.items()
        },
    }


def _deserialize_sharding_config(data: Dict[str, Any]) -> ShardingRuleConfiguration:
    config = ShardingRuleConfiguration()
    config.table_rules = data.get("table_rules", {})
    for name, algo_data in data.get("sharding_algorithms", {}).items():
        config.sharding_algorithms[name] = AlgorithmConfiguration(
            type=algo_data["type"], props=algo_data.get("props", {})
        )
    for name, algo_data in data.get("key_generators", {}).items():
        config.key_generators[name] = AlgorithmConfiguration(
            type=algo_data["type"], props=algo_data.get("props", {})
        )
    return config
