"""
Tests for the Dynamic Rule Configuration Change workflow.

Validates the complete 7-step pipeline: configuration change initiation,
versioned persistence, event emission, listener dispatch, handler processing,
and in-memory rule rebuild.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config.models import (
    AlgorithmConfiguration,
    DatabaseRuleNodePath,
    RuleChangedItemType,
    ShadowDataSourceConfiguration,
    ShadowRuleConfiguration,
    ShadowTableConfiguration,
)
from src.events.data_changed_event import DataChangedEvent, EventType
from src.events.event_bus import EventBus
from src.listeners.active_version_checker import ActiveVersionChecker
from src.processors.rule_item_processor import (
    ProcessorRegistry,
    ShadowAlgorithmChangedProcessor,
)
from src.registry.persist_repository import PersistRepository
from src.versioning.version_persist_service import VersionNodePath, VersionPersistService
from src.workflow import WorkflowOrchestrator


def _create_initial_config() -> ShadowRuleConfiguration:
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
    return config


class TestVersionPersistService:
    """Tests for the version persistence service."""

    def test_persist_creates_initial_version(self) -> None:
        repo = PersistRepository()
        service = VersionPersistService(repo)
        path = DatabaseRuleNodePath("db", "shadow", "shadow_algorithms", "algo1")
        version_path = VersionNodePath(path)

        version = service.persist(version_path, "type: SQL_HINT")

        assert version == 0
        assert repo.query(version_path.active_version_path) == "0"
        assert repo.query(version_path.version_path(0)) == "type: SQL_HINT"

    def test_persist_increments_version(self) -> None:
        repo = PersistRepository()
        service = VersionPersistService(repo)
        path = DatabaseRuleNodePath("db", "shadow", "shadow_algorithms", "algo1")
        version_path = VersionNodePath(path)

        service.persist(version_path, "version_0_content")
        version = service.persist(version_path, "version_1_content")

        assert version == 1
        assert repo.query(version_path.active_version_path) == "1"
        assert repo.query(version_path.version_path(1)) == "version_1_content"
        assert repo.query(version_path.version_path(0)) is None

    def test_load_content_returns_active_version(self) -> None:
        repo = PersistRepository()
        service = VersionPersistService(repo)
        path = DatabaseRuleNodePath("db", "shadow", "shadow_algorithms", "algo1")
        version_path = VersionNodePath(path)

        service.persist(version_path, "content_v0")
        service.persist(version_path, "content_v1")

        assert service.load_content(version_path) == "content_v1"


class TestActiveVersionChecker:
    """Tests for the active version checker."""

    def test_matching_version_passes(self) -> None:
        repo = PersistRepository()
        repo.persist("/metadata/db/rules/shadow/algos/a1/active_version", "3")
        checker = ActiveVersionChecker(repo)

        event = DataChangedEvent(
            key="/metadata/db/rules/shadow/algos/a1/active_version",
            value="3",
            type=EventType.UPDATED,
        )
        assert checker.check_same(event) is True

    def test_mismatched_version_fails(self) -> None:
        repo = PersistRepository()
        repo.persist("/metadata/db/rules/shadow/algos/a1/active_version", "5")
        checker = ActiveVersionChecker(repo)

        event = DataChangedEvent(
            key="/metadata/db/rules/shadow/algos/a1/active_version",
            value="3",
            type=EventType.UPDATED,
        )
        assert checker.check_same(event) is False

    def test_non_version_path_passes(self) -> None:
        repo = PersistRepository()
        checker = ActiveVersionChecker(repo)

        event = DataChangedEvent(
            key="/metadata/db/rules/shadow/algos/a1/versions/3",
            value="content",
            type=EventType.ADDED,
        )
        assert checker.check_same(event) is True


class TestProcessorRegistry:
    """Tests for the SPI processor registry."""

    def test_default_registry_has_shadow_processors(self) -> None:
        registry = ProcessorRegistry.create_default()

        algo_proc = registry.get_processor(
            RuleChangedItemType("shadow", "shadow_algorithms")
        )
        ds_proc = registry.get_processor(
            RuleChangedItemType("shadow", "data_sources")
        )
        tbl_proc = registry.get_processor(
            RuleChangedItemType("shadow", "tables")
        )

        assert algo_proc is not None
        assert ds_proc is not None
        assert tbl_proc is not None

    def test_unknown_type_returns_none(self) -> None:
        registry = ProcessorRegistry.create_default()
        result = registry.get_processor(
            RuleChangedItemType("unknown", "unknown")
        )
        assert result is None


class TestShadowAlgorithmProcessor:
    """Tests for the shadow algorithm change processor."""

    def test_swap_deserializes_yaml(self) -> None:
        processor = ShadowAlgorithmChangedProcessor()
        yaml_content = "type: VALUE_MATCH\nprops:\n  column: is_shadow\n"
        result = processor.swap_rule_item_configuration("algo1", yaml_content)

        assert result.type == "VALUE_MATCH"
        assert result.props["column"] == "is_shadow"

    def test_change_applies_to_config(self) -> None:
        processor = ShadowAlgorithmChangedProcessor()
        config = ShadowRuleConfiguration()
        new_algo = AlgorithmConfiguration(type="SQL_HINT", props={})

        processor.change_rule_item_configuration("algo1", config, new_algo)

        assert "algo1" in config.shadow_algorithms
        assert config.shadow_algorithms["algo1"].type == "SQL_HINT"

    def test_drop_removes_from_config(self) -> None:
        processor = ShadowAlgorithmChangedProcessor()
        config = ShadowRuleConfiguration()
        config.shadow_algorithms["algo1"] = AlgorithmConfiguration(
            type="SQL_HINT", props={}
        )

        processor.drop_rule_item_configuration("algo1", config)

        assert "algo1" not in config.shadow_algorithms


class TestEventBus:
    """Tests for the event bus."""

    def test_subscriber_receives_event(self) -> None:
        bus = EventBus()
        received = []
        bus.register(str, lambda e: received.append(e))

        bus.post("test_event")

        assert received == ["test_event"]

    def test_unregistered_type_not_received(self) -> None:
        bus = EventBus()
        received = []
        bus.register(str, lambda e: received.append(e))

        bus.post(42)

        assert received == []


class TestPersistRepository:
    """Tests for the in-memory governance registry."""

    def test_persist_and_query(self) -> None:
        repo = PersistRepository()
        repo.persist("/a/b/c", "value")

        assert repo.query("/a/b/c") == "value"

    def test_delete(self) -> None:
        repo = PersistRepository()
        repo.persist("/a/b/c", "value")
        repo.delete("/a/b/c")

        assert repo.query("/a/b/c") is None

    def test_watch_fires_on_persist(self) -> None:
        repo = PersistRepository()
        events = []
        repo.watch("/a", lambda k, v, t: events.append((k, v, t)))

        repo.persist("/a/b/c", "value")

        assert len(events) == 1
        assert events[0] == ("/a/b/c", "value", "ADDED")

    def test_get_children_keys(self) -> None:
        repo = PersistRepository()
        repo.persist("/a/b/1", "v1")
        repo.persist("/a/b/2", "v2")
        repo.persist("/a/b/3", "v3")

        children = repo.get_children_keys("/a/b")
        assert children == ["1", "2", "3"]


class TestWorkflowEnd2End:
    """End-to-end tests for the complete workflow."""

    def test_alter_algorithm_updates_in_memory_config(self) -> None:
        orchestrator = WorkflowOrchestrator()
        orchestrator.setup(
            database_name="test_db", initial_config=_create_initial_config()
        )

        altered = ShadowRuleConfiguration()
        altered.shadow_algorithms["hint_algo"] = AlgorithmConfiguration(
            type="SQL_HINT", props={"shadow": False, "force": True}
        )
        orchestrator.alter_rule_configuration("test_db", [altered])

        current = orchestrator.get_current_config("test_db", "shadow")
        assert current is not None
        assert isinstance(current, ShadowRuleConfiguration)
        assert current.shadow_algorithms["hint_algo"].props["force"] is True

    def test_add_data_source_updates_config(self) -> None:
        orchestrator = WorkflowOrchestrator()
        orchestrator.setup(
            database_name="test_db", initial_config=_create_initial_config()
        )

        added = ShadowRuleConfiguration()
        added.data_sources["ds_new"] = ShadowDataSourceConfiguration(
            name="ds_new",
            production_data_source_name="ds_prod_new",
            shadow_data_source_name="ds_shadow_new",
        )
        orchestrator.alter_rule_configuration("test_db", [added])

        current = orchestrator.get_current_config("test_db", "shadow")
        assert isinstance(current, ShadowRuleConfiguration)
        assert "ds_new" in current.data_sources
        assert "ds_shadow" in current.data_sources

    def test_add_table_updates_config(self) -> None:
        orchestrator = WorkflowOrchestrator()
        orchestrator.setup(
            database_name="test_db", initial_config=_create_initial_config()
        )

        added = ShadowRuleConfiguration()
        added.tables["t_user"] = ShadowTableConfiguration(
            data_source_names=["ds_shadow"],
            shadow_algorithm_names=["hint_algo"],
        )
        orchestrator.alter_rule_configuration("test_db", [added])

        current = orchestrator.get_current_config("test_db", "shadow")
        assert isinstance(current, ShadowRuleConfiguration)
        assert "t_user" in current.tables
        assert "t_order" in current.tables

    def test_change_log_recorded(self) -> None:
        orchestrator = WorkflowOrchestrator()
        orchestrator.setup(
            database_name="test_db", initial_config=_create_initial_config()
        )

        altered = ShadowRuleConfiguration()
        altered.shadow_algorithms["hint_algo"] = AlgorithmConfiguration(
            type="SQL_HINT", props={}
        )
        orchestrator.alter_rule_configuration("test_db", [altered])

        assert len(orchestrator.change_log) > 0
        assert orchestrator.change_log[0]["database"] == "test_db"
        assert orchestrator.change_log[0]["rule_type"] == "shadow"

    def test_metadata_contexts_version_increments(self) -> None:
        orchestrator = WorkflowOrchestrator()
        orchestrator.setup(
            database_name="test_db", initial_config=_create_initial_config()
        )

        initial_version = orchestrator.components.metadata_contexts.version

        altered = ShadowRuleConfiguration()
        altered.shadow_algorithms["algo1"] = AlgorithmConfiguration(
            type="SQL_HINT", props={}
        )
        orchestrator.alter_rule_configuration("test_db", [altered])

        assert orchestrator.components.metadata_contexts.version > initial_version
