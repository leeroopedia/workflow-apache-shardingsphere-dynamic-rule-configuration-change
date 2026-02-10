#!/usr/bin/env python3
"""
Inspect the governance registry state after running the workflow.

Shows all key-value pairs stored in the simulated registry, organized
by database and rule type. Useful for understanding the versioned
storage structure.

Usage:
    python scripts/inspect_registry.py
    python scripts/inspect_registry.py --database my_db
"""

import argparse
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
    level=logging.WARNING,
    format="%(asctime)s | %(levelname)-5s | %(message)s",
    datefmt="%H:%M:%S",
)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--database",
        default="my_db",
        help="Database name (default: my_db)",
    )
    args = parser.parse_args()

    config = ShadowRuleConfiguration()
    config.data_sources["ds_shadow"] = ShadowDataSourceConfiguration(
        name="ds_shadow",
        production_data_source_name="ds_prod",
        shadow_data_source_name="ds_shadow_0",
    )
    config.shadow_algorithms["hint_algo"] = AlgorithmConfiguration(
        type="SQL_HINT", props={"shadow": True}
    )
    config.tables["t_order"] = ShadowTableConfiguration(
        data_source_names=["ds_shadow"],
        shadow_algorithm_names=["hint_algo"],
    )

    orchestrator = WorkflowOrchestrator()
    orchestrator.setup(database_name=args.database, initial_config=config)

    altered = ShadowRuleConfiguration()
    altered.shadow_algorithms["new_algo"] = AlgorithmConfiguration(
        type="REGEX_MATCH", props={"column": "user_id", "regex": "^shadow_.*"}
    )
    orchestrator.alter_rule_configuration(args.database, [altered])

    print(f"\n{'=' * 70}")
    print(f"  Governance Registry Contents (database: {args.database})")
    print(f"{'=' * 70}\n")

    registry = orchestrator.get_registry_dump()
    sorted_keys = sorted(registry.keys())

    current_section = ""
    for key in sorted_keys:
        parts = key.split("/")
        if len(parts) >= 5:
            section = "/".join(parts[:5])
        else:
            section = key

        if section != current_section:
            current_section = section
            print(f"\n  [{section}]")

        value = registry[key]
        display_value = value if len(value) <= 60 else value[:57] + "..."
        short_key = key[len(current_section):]
        if short_key:
            print(f"    {short_key} = {display_value}")
        else:
            print(f"    (root) = {display_value}")

    print(f"\n{'=' * 70}")
    print(f"  Total entries: {len(registry)}")
    print(f"{'=' * 70}\n")


if __name__ == "__main__":
    main()
