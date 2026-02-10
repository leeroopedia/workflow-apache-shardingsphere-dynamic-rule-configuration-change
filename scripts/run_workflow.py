#!/usr/bin/env python3
"""
Run the Dynamic Rule Configuration Change workflow.

Demonstrates the full 7-step event-driven configuration change propagation:
  1. Configuration change initiated via DistSQL/API
  2. Change persisted with new version
  3. Active version switched atomically
  4. Data change event emitted by registry watcher
  5. Event listener receives and filters the event
  6. Change handler dispatches to appropriate processor
  7. In-memory rule configuration rebuilt

Usage:
    python scripts/run_workflow.py
    python scripts/run_workflow.py --database my_db --log-level DEBUG
    python scripts/run_workflow.py --scenario alter_algorithm
    python scripts/run_workflow.py --scenario full_lifecycle
"""

import argparse
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config.models import (
    AlgorithmConfiguration,
    ShadowDataSourceConfiguration,
    ShadowRuleConfiguration,
    ShadowTableConfiguration,
)
from src.workflow import WorkflowOrchestrator

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-5s | %(name)-40s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)


def create_initial_shadow_config() -> ShadowRuleConfiguration:
    """Create an initial shadow rule configuration for demonstration."""
    config = ShadowRuleConfiguration()

    config.data_sources["ds_shadow"] = ShadowDataSourceConfiguration(
        name="ds_shadow",
        production_data_source_name="ds_prod",
        shadow_data_source_name="ds_shadow_0",
    )

    config.shadow_algorithms["hint_algo"] = AlgorithmConfiguration(
        type="SQL_HINT", props={"shadow": True}
    )
    config.shadow_algorithms["column_algo"] = AlgorithmConfiguration(
        type="VALUE_MATCH",
        props={"column": "is_shadow", "operation": "INSERT", "value": "1"},
    )

    config.tables["t_order"] = ShadowTableConfiguration(
        data_source_names=["ds_shadow"],
        shadow_algorithm_names=["hint_algo", "column_algo"],
    )

    config.default_shadow_algorithm_name = "hint_algo"
    return config


def scenario_alter_algorithm(orchestrator: WorkflowOrchestrator, db: str) -> None:
    """Demonstrate altering a shadow algorithm configuration."""
    logger.info("\n--- Scenario: ALTER SHADOW ALGORITHM ---\n")

    altered_config = ShadowRuleConfiguration()
    altered_config.shadow_algorithms["column_algo"] = AlgorithmConfiguration(
        type="VALUE_MATCH",
        props={"column": "is_shadow", "operation": "INSERT", "value": "true"},
    )
    orchestrator.alter_rule_configuration(db, [altered_config])


def scenario_add_data_source(orchestrator: WorkflowOrchestrator, db: str) -> None:
    """Demonstrate adding a new shadow data source mapping."""
    logger.info("\n--- Scenario: ADD SHADOW DATA SOURCE ---\n")

    new_config = ShadowRuleConfiguration()
    new_config.data_sources["ds_shadow_2"] = ShadowDataSourceConfiguration(
        name="ds_shadow_2",
        production_data_source_name="ds_prod_2",
        shadow_data_source_name="ds_shadow_2_target",
    )
    orchestrator.alter_rule_configuration(db, [new_config])


def scenario_add_table(orchestrator: WorkflowOrchestrator, db: str) -> None:
    """Demonstrate adding a new shadow table configuration."""
    logger.info("\n--- Scenario: ADD SHADOW TABLE ---\n")

    new_config = ShadowRuleConfiguration()
    new_config.tables["t_user"] = ShadowTableConfiguration(
        data_source_names=["ds_shadow"],
        shadow_algorithm_names=["hint_algo"],
    )
    orchestrator.alter_rule_configuration(db, [new_config])


def scenario_full_lifecycle(orchestrator: WorkflowOrchestrator, db: str) -> None:
    """Demonstrate a complete lifecycle of changes."""
    logger.info("\n--- Scenario: FULL LIFECYCLE ---\n")

    scenario_alter_algorithm(orchestrator, db)
    scenario_add_data_source(orchestrator, db)
    scenario_add_table(orchestrator, db)

    logger.info("\n--- Final State ---")
    current = orchestrator.get_current_config(db, "shadow")
    if isinstance(current, ShadowRuleConfiguration):
        logger.info("Data sources: %s", list(current.data_sources.keys()))
        logger.info("Tables: %s", list(current.tables.keys()))
        logger.info("Algorithms: %s", list(current.shadow_algorithms.keys()))

    logger.info("\nChange log:")
    for entry in orchestrator.change_log:
        logger.info("  %s", json.dumps(entry))


SCENARIOS = {
    "alter_algorithm": scenario_alter_algorithm,
    "add_data_source": scenario_add_data_source,
    "add_table": scenario_add_table,
    "full_lifecycle": scenario_full_lifecycle,
}


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--database",
        default="my_db",
        help="Database name for the workflow (default: my_db)",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging level (default: INFO)",
    )
    parser.add_argument(
        "--scenario",
        default="full_lifecycle",
        choices=list(SCENARIOS.keys()),
        help="Which scenario to run (default: full_lifecycle)",
    )
    args = parser.parse_args()

    logging.getLogger().setLevel(getattr(logging, args.log_level))

    initial_config = create_initial_shadow_config()
    orchestrator = WorkflowOrchestrator()
    orchestrator.setup(database_name=args.database, initial_config=initial_config)

    logger.info("Initial configuration loaded for database '%s'", args.database)
    logger.info(
        "  Data sources: %s", list(initial_config.data_sources.keys())
    )
    logger.info("  Tables: %s", list(initial_config.tables.keys()))
    logger.info(
        "  Algorithms: %s", list(initial_config.shadow_algorithms.keys())
    )

    scenario_fn = SCENARIOS[args.scenario]
    scenario_fn(orchestrator, args.database)

    logger.info("\nFinal MetaDataContexts version: %d",
                orchestrator.components.metadata_contexts.version)
    logger.info("Workflow execution completed successfully.")


if __name__ == "__main__":
    main()
