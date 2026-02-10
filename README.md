# Apache ShardingSphere: Dynamic Rule Configuration Change

> A Python simulation of ShardingSphere's event-driven configuration change propagation system, demonstrating how rule changes are versioned, persisted, broadcast, and applied across cluster nodes without downtime.

## Overview

### What is this?

When Apache ShardingSphere runs in cluster mode, multiple proxy or JDBC nodes share a governance registry (like ZooKeeper). If an operator changes a rule on one node, every other node must pick up that change and rebuild its in-memory rules -- all without restarts or inconsistency. This repository implements a working Python simulation of that 7-step event-driven pipeline.

### Why use this?

Understanding ShardingSphere's dynamic configuration system requires navigating dozens of Java classes across multiple modules. This project distills the essential architecture into a self-contained Python codebase that you can read, run, and step through in a debugger. It maps each Python class back to its Java counterpart, making it a practical companion for studying the real implementation.

### When to use this?

- You're contributing to ShardingSphere and need to understand the configuration change pipeline
- You're designing a similar event-driven configuration system for your own distributed application
- You want to study how versioned configuration, registry watches, and SPI-based processing work together

**Example use cases:**
- Trace what happens when `ALTER SHADOW RULE` is executed in a ShardingSphere cluster
- Understand why stale events are discarded via the ActiveVersionChecker
- See how SPI processors for different rule types (shadow, sharding, encrypt) are resolved and invoked
- Experiment with adding a new rule type processor

---

## Quick Start

### Prerequisites

- Python 3.10+
- pip

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-apache-shardingsphere-dynamic-rule-configuration-change.git
cd workflow-apache-shardingsphere-dynamic-rule-configuration-change
pip install -r requirements.txt
```

### Basic Usage

```bash
# Run the full lifecycle demonstration
python scripts/run_workflow.py

# Run a specific scenario
python scripts/run_workflow.py --scenario alter_algorithm

# Enable debug logging to see every step
python scripts/run_workflow.py --log-level DEBUG

# Inspect the registry state after changes
python scripts/inspect_registry.py
```

---

## Project Structure

```
workflow-apache-shardingsphere-dynamic-rule-configuration-change/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── default.yaml                    # Default shadow rule configuration
├── src/
│   ├── __init__.py
│   ├── workflow.py                     # Top-level orchestrator wiring all components
│   ├── config/
│   │   ├── __init__.py
│   │   ├── models.py                   # Data models (RuleConfiguration, DatabaseRuleNodePath, etc.)
│   │   └── yaml_engine.py             # YAML serialization/deserialization
│   ├── registry/
│   │   ├── __init__.py
│   │   └── persist_repository.py      # In-memory registry simulating ZooKeeper/etcd
│   ├── persistence/
│   │   ├── __init__.py
│   │   ├── cluster_metadata_persist_service.py  # Step 1: Entry point (ClusterMetaDataManagerPersistService)
│   │   └── database_rule_persist_service.py     # Step 2: Rule persistence (DatabaseRulePersistService)
│   ├── versioning/
│   │   ├── __init__.py
│   │   └── version_persist_service.py  # Steps 2-3: Versioning and active version switch
│   ├── events/
│   │   ├── __init__.py
│   │   ├── data_changed_event.py      # Step 4: DataChangedEvent definition
│   │   └── event_bus.py               # EventBus for post-change notifications
│   ├── listeners/
│   │   ├── __init__.py
│   │   ├── active_version_checker.py  # Step 5: Version validation
│   │   └── metadata_changed_listener.py  # Step 5: Event listener and dispatch
│   ├── handlers/
│   │   ├── __init__.py
│   │   └── rule_item_handler.py       # Step 6: Path parsing and handler dispatch
│   ├── processors/
│   │   ├── __init__.py
│   │   └── rule_item_processor.py     # Step 6: SPI-based change processors
│   └── rules/
│       ├── __init__.py
│       └── rule_configuration_manager.py  # Step 7: Rule rebuild and MetaDataContexts swap
├── scripts/
│   ├── run_workflow.py                # Main entry point with scenarios
│   └── inspect_registry.py           # Registry state inspector
└── tests/
    ├── __init__.py
    └── test_workflow.py               # Unit and end-to-end tests
```

**Why this structure?** The directory layout mirrors the layered architecture of the real ShardingSphere system. Each directory corresponds to a distinct responsibility in the configuration change pipeline: `persistence/` handles writing to the registry, `versioning/` manages version numbers, `events/` defines the change event, `listeners/` receives and filters events, `handlers/` parses paths and routes, `processors/` applies rule-type-specific mutations, and `rules/` rebuilds the in-memory state. This separation makes it straightforward to map each Python module to its Java counterpart.

---

## Configuration

The default configuration in `config/default.yaml` defines a shadow rule with:
- One data source mapping (production to shadow)
- One table rule for `t_order`
- Two shadow algorithms (hint-based and column-value-based)

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `--database` | Target database name | `my_db` |
| `--scenario` | Which demo scenario to run | `full_lifecycle` |
| `--log-level` | Logging verbosity (DEBUG, INFO, WARNING, ERROR) | `INFO` |

### Available Scenarios

| Scenario | Description |
|----------|-------------|
| `alter_algorithm` | Change a shadow algorithm's properties |
| `add_data_source` | Add a new production-to-shadow data source mapping |
| `add_table` | Add a new table to the shadow rule |
| `full_lifecycle` | Run all three scenarios in sequence |

---

## Detailed Usage

### The 7-Step Workflow

Each configuration change follows this pipeline:

```
Step 1: Configuration Change Initiated
       ClusterMetaDataManagerPersistService.alter_rule_configuration()
       Snapshots current MetaDataContexts, delegates to persistence
                              │
Step 2: Change Persisted with New Version
       DatabaseRulePersistService.persist()
       YAML serializes config → decomposes to tuples → persists each item
                              │
Step 3: Active Version Switched
       VersionPersistService.switchActiveVersion()
       Writes active_version pointer (the atomic commit point)
       Cleans up old version content
                              │
Step 4: Data Change Event Emitted
       Repository watch fires → DataChangedEvent(key, value, type)
       Delivered to all registered listeners
                              │
Step 5: Event Listener Receives and Filters
       DatabaseMetaDataChangedListener.on_change()
       Extracts database name, validates version via ActiveVersionChecker
       Discards stale events, routes to matching handler
                              │
Step 6: Change Handler Dispatches to Processor
       RuleItemConfigurationChangedHandler.handle()
       Parses event key → DatabaseRuleNodePath
       Looks up SPI processor → deserializes YAML → mutates config
                              │
Step 7: In-Memory Rule Configuration Rebuilt
       DatabaseRuleConfigurationManager.refresh()
       Rebuilds rule objects, swaps MetaDataContexts atomically
       Publishes post-change event on EventBus
```

### Java-to-Python Class Mapping

| Java Class | Python Module | Python Class |
|------------|---------------|--------------|
| `ClusterMetaDataManagerPersistService` | `src/persistence/cluster_metadata_persist_service.py` | `ClusterMetaDataManagerPersistService` |
| `DatabaseRulePersistService` | `src/persistence/database_rule_persist_service.py` | `DatabaseRulePersistService` |
| `VersionPersistService` | `src/versioning/version_persist_service.py` | `VersionPersistService` |
| `DataChangedEvent` | `src/events/data_changed_event.py` | `DataChangedEvent` |
| `DatabaseMetaDataChangedListener` | `src/listeners/metadata_changed_listener.py` | `DatabaseMetaDataChangedListener` |
| `ActiveVersionChecker` | `src/listeners/active_version_checker.py` | `ActiveVersionChecker` |
| `RuleItemConfigurationChangedHandler` | `src/handlers/rule_item_handler.py` | `RuleItemConfigurationChangedHandler` |
| `DatabaseRuleConfigurationManager` | `src/rules/rule_configuration_manager.py` | `DatabaseRuleConfigurationManager` |
| `DatabaseRuleItemManager` | `src/rules/rule_configuration_manager.py` | `DatabaseRuleItemManager` |
| `ShadowAlgorithmChangedProcessor` | `src/processors/rule_item_processor.py` | `ShadowAlgorithmChangedProcessor` |
| `ZookeeperRepository` / `EtcdRepository` | `src/registry/persist_repository.py` | `PersistRepository` |

### Extending with New Rule Types

To add support for a new rule type (e.g., encrypt):

1. Define the configuration model in `src/config/models.py`
2. Add YAML serialization in `src/config/yaml_engine.py`
3. Create a processor in `src/processors/rule_item_processor.py` extending `RuleItemConfigurationChangedProcessor`
4. Register the processor in `ProcessorRegistry.create_default()`

---

## Development

### Running Tests

```bash
pytest tests/ -v
```

### Code Style

The codebase uses type hints throughout and follows standard Python conventions. Each module includes docstrings mapping Python classes to their Java counterparts.

---

## References

- [Apache ShardingSphere Source (mode/ directory)](https://github.com/apache/shardingsphere/tree/master/mode) -- The Java implementation this project simulates
- [ShardingSphere DistSQL Documentation](https://shardingsphere.apache.org/document/current/en/features/distsql/) -- How operators trigger configuration changes
- [ShardingSphere Cluster Mode](https://shardingsphere.apache.org/document/current/en/user-manual/shardingsphere-proxy/startup/cluster-mode/) -- Architecture context for the governance registry

---

## License

This project is provided for educational purposes. The original Apache ShardingSphere is licensed under the Apache License 2.0.
