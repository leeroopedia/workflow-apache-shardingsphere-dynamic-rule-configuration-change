"""
SPI-based rule item configuration change processors.

Maps to: org.apache.shardingsphere.mode.spi.rule.RuleItemConfigurationChangedProcessor

Processors are the SPI extension point that knows how to deserialize YAML
content into a typed configuration object and apply it to the current
in-memory RuleConfiguration. Each rule type (shadow, sharding, encrypt, etc.)
provides its own processor implementations.
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from typing import Any, Dict, Optional, Type

import yaml

from src.config.models import (
    AlgorithmConfiguration,
    RuleChangedItemType,
    RuleConfiguration,
    ShadowDataSourceConfiguration,
    ShadowRuleConfiguration,
    ShadowTableConfiguration,
)

logger = logging.getLogger(__name__)


class RuleItemConfigurationChangedProcessor(ABC):
    """Abstract base for rule item change processors.

    Each concrete processor handles a specific (rule_type, item_type)
    combination, knows how to deserialize the YAML content, and how
    to mutate the current RuleConfiguration.
    """

    @abstractmethod
    def get_type(self) -> RuleChangedItemType:
        """Return the composite SPI key for this processor."""

    @abstractmethod
    def swap_rule_item_configuration(
        self, item_name: str, yaml_content: str
    ) -> Any:
        """Deserialize YAML content into a typed configuration object.

        Args:
            item_name: The name of the rule item.
            yaml_content: The YAML string from the versioned path.

        Returns:
            A typed configuration object.
        """

    @abstractmethod
    def change_rule_item_configuration(
        self,
        item_name: str,
        current_config: RuleConfiguration,
        swapped_config: Any,
    ) -> None:
        """Apply a deserialized configuration to the current rule config.

        Args:
            item_name: The name of the rule item being changed.
            current_config: The current in-memory RuleConfiguration to mutate.
            swapped_config: The deserialized configuration from swap_rule_item_configuration.
        """

    @abstractmethod
    def drop_rule_item_configuration(
        self, item_name: str, current_config: RuleConfiguration
    ) -> None:
        """Remove a rule item from the current configuration.

        Args:
            item_name: The name of the rule item to remove.
            current_config: The current in-memory RuleConfiguration to mutate.
        """

    @abstractmethod
    def find_rule_configuration(
        self, rule_configs: Dict[str, RuleConfiguration]
    ) -> Optional[RuleConfiguration]:
        """Find the matching RuleConfiguration from the database's rule configs.

        Args:
            rule_configs: Map of rule type to configuration.

        Returns:
            The matching RuleConfiguration, or None.
        """


class ShadowAlgorithmChangedProcessor(RuleItemConfigurationChangedProcessor):
    """Processor for shadow algorithm configuration changes.

    Maps to: org.apache.shardingsphere.shadow.rule.changed.ShadowAlgorithmChangedProcessor
    Handles RuleChangedItemType("shadow", "shadow_algorithms").
    """

    def get_type(self) -> RuleChangedItemType:
        return RuleChangedItemType("shadow", "shadow_algorithms")

    def swap_rule_item_configuration(
        self, item_name: str, yaml_content: str
    ) -> AlgorithmConfiguration:
        data = yaml.safe_load(yaml_content)
        return AlgorithmConfiguration(
            type=data["type"], props=data.get("props", {})
        )

    def change_rule_item_configuration(
        self,
        item_name: str,
        current_config: RuleConfiguration,
        swapped_config: Any,
    ) -> None:
        if isinstance(current_config, ShadowRuleConfiguration):
            current_config.shadow_algorithms[item_name] = swapped_config
            logger.info("Applied shadow algorithm change: %s", item_name)

    def drop_rule_item_configuration(
        self, item_name: str, current_config: RuleConfiguration
    ) -> None:
        if isinstance(current_config, ShadowRuleConfiguration):
            current_config.shadow_algorithms.pop(item_name, None)
            logger.info("Dropped shadow algorithm: %s", item_name)

    def find_rule_configuration(
        self, rule_configs: Dict[str, RuleConfiguration]
    ) -> Optional[RuleConfiguration]:
        return rule_configs.get("shadow")


class ShadowDataSourceChangedProcessor(RuleItemConfigurationChangedProcessor):
    """Processor for shadow data source configuration changes.

    Maps to: org.apache.shardingsphere.shadow.rule.changed.ShadowDataSourceChangedProcessor
    Handles RuleChangedItemType("shadow", "data_sources").
    """

    def get_type(self) -> RuleChangedItemType:
        return RuleChangedItemType("shadow", "data_sources")

    def swap_rule_item_configuration(
        self, item_name: str, yaml_content: str
    ) -> ShadowDataSourceConfiguration:
        data = yaml.safe_load(yaml_content)
        return ShadowDataSourceConfiguration(
            name=item_name,
            production_data_source_name=data["production"],
            shadow_data_source_name=data["shadow"],
        )

    def change_rule_item_configuration(
        self,
        item_name: str,
        current_config: RuleConfiguration,
        swapped_config: Any,
    ) -> None:
        if isinstance(current_config, ShadowRuleConfiguration):
            current_config.data_sources[item_name] = swapped_config
            logger.info("Applied shadow data source change: %s", item_name)

    def drop_rule_item_configuration(
        self, item_name: str, current_config: RuleConfiguration
    ) -> None:
        if isinstance(current_config, ShadowRuleConfiguration):
            current_config.data_sources.pop(item_name, None)
            logger.info("Dropped shadow data source: %s", item_name)

    def find_rule_configuration(
        self, rule_configs: Dict[str, RuleConfiguration]
    ) -> Optional[RuleConfiguration]:
        return rule_configs.get("shadow")


class ShadowTableChangedProcessor(RuleItemConfigurationChangedProcessor):
    """Processor for shadow table configuration changes.

    Maps to: org.apache.shardingsphere.shadow.rule.changed.ShadowTableChangedProcessor
    Handles RuleChangedItemType("shadow", "tables").
    """

    def get_type(self) -> RuleChangedItemType:
        return RuleChangedItemType("shadow", "tables")

    def swap_rule_item_configuration(
        self, item_name: str, yaml_content: str
    ) -> ShadowTableConfiguration:
        data = yaml.safe_load(yaml_content)
        return ShadowTableConfiguration(
            data_source_names=data.get("data_source_names", []),
            shadow_algorithm_names=data.get("shadow_algorithm_names", []),
        )

    def change_rule_item_configuration(
        self,
        item_name: str,
        current_config: RuleConfiguration,
        swapped_config: Any,
    ) -> None:
        if isinstance(current_config, ShadowRuleConfiguration):
            current_config.tables[item_name] = swapped_config
            logger.info("Applied shadow table change: %s", item_name)

    def drop_rule_item_configuration(
        self, item_name: str, current_config: RuleConfiguration
    ) -> None:
        if isinstance(current_config, ShadowRuleConfiguration):
            current_config.tables.pop(item_name, None)
            logger.info("Dropped shadow table: %s", item_name)

    def find_rule_configuration(
        self, rule_configs: Dict[str, RuleConfiguration]
    ) -> Optional[RuleConfiguration]:
        return rule_configs.get("shadow")


class ProcessorRegistry:
    """SPI-style registry for RuleItemConfigurationChangedProcessor instances.

    Maps to: TypedSPILoader.getService(RuleItemConfigurationChangedProcessor.class, ...)

    In ShardingSphere, processors are discovered via Java's ServiceLoader mechanism.
    Here we use explicit registration for clarity.
    """

    def __init__(self) -> None:
        self._processors: Dict[
            RuleChangedItemType, RuleItemConfigurationChangedProcessor
        ] = {}

    def register(self, processor: RuleItemConfigurationChangedProcessor) -> None:
        """Register a processor for its declared type.

        Args:
            processor: The processor to register.
        """
        self._processors[processor.get_type()] = processor
        logger.debug("Registered processor for %s", processor.get_type())

    def get_processor(
        self, item_type: RuleChangedItemType
    ) -> Optional[RuleItemConfigurationChangedProcessor]:
        """Look up a processor by its composite key.

        Args:
            item_type: The (rule_type, item_type) key.

        Returns:
            The matching processor, or None if not registered.
        """
        return self._processors.get(item_type)

    @classmethod
    def create_default(cls) -> ProcessorRegistry:
        """Create a registry pre-loaded with all built-in processors.

        Returns:
            A ProcessorRegistry with shadow rule processors registered.
        """
        registry = cls()
        registry.register(ShadowAlgorithmChangedProcessor())
        registry.register(ShadowDataSourceChangedProcessor())
        registry.register(ShadowTableChangedProcessor())
        return registry
