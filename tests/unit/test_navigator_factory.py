"""Unit tests for navigator_factory.py — validation parameter extensions."""

import pytest
from unittest.mock import patch, MagicMock

from bpmn_lib.validation.exceptions import BPMNValidationError


class TestBPMNValidationError:
    """Tests for BPMNValidationError exception class."""

    def test_is_subclass_of_exception(self) -> None:
        assert issubclass(BPMNValidationError, Exception)

    def test_carries_error_message(self) -> None:
        err = BPMNValidationError("some error text")
        assert str(err) == "some error text"

    def test_catchable_as_exception(self) -> None:
        with pytest.raises(Exception, match="test message"):
            raise BPMNValidationError("test message")

    def test_catchable_as_bpmn_validation_error(self) -> None:
        with pytest.raises(BPMNValidationError, match="test message"):
            raise BPMNValidationError("test message")

    def test_importable_from_validation_package(self) -> None:
        from bpmn_lib.validation import BPMNValidationError as Imported
        assert Imported is BPMNValidationError


class TestCreateNavigatorRaisesBPMNValidationError:
    """Tests that create_navigator raises BPMNValidationError on BPMN rule validation failures."""

    @patch("bpmn_lib.navigator.navigator_factory._validate_file_exists")
    @patch("bpmn_lib.navigator.navigator_factory.MarkdownDocument")
    @patch("bpmn_lib.navigator.navigator_factory.DatabaseSchemaParser")
    @patch("bpmn_lib.navigator.navigator_factory.DatabaseBuilder")
    @patch("bpmn_lib.navigator.navigator_factory.BPMNHierarchyNavigator")
    def test_bpmn_rule_failure_raises_bpmn_validation_error(
        self, mock_nav_cls, mock_builder_cls, mock_parser_cls, mock_md_cls,
        mock_validate_file, tmp_path,
    ) -> None:
        """BPMN rule validation failure raises BPMNValidationError, not generic Exception."""
        rules_dir = tmp_path / "rules"
        rules_dir.mkdir()
        (rules_dir / "rules.md").write_text("""# Rules

| rule_id | element_type | subtype | assertion | where_clause | level | message_template |
|---------|-------------|---------|-----------|-------------|-------|-----------------|
| SRT-001 | event | start | COUNT(outgoing_flows) >= 1 | | basic | SRT-001: {element_id} fail |
""", encoding="utf-8")

        from tests.integration.test_e2e_rule_validation import _create_mock_navigator
        mock_nav = _create_mock_navigator(
            element_ids_by_type={"event": ["se1"]},
            outgoing_flows={"se1": []},
        )
        # Mock get_element_attribute to return "start" for event_type
        mock_nav.get_element_attribute.side_effect = lambda eid, attr: "start" if attr == "event_type" else None

        # Mock schema validation chain
        mock_schema = MagicMock()
        mock_schema.has_table.return_value = True
        mock_table_def = MagicMock()
        mock_table_def.has_column.return_value = True
        mock_table_def.is_value_in_domain.return_value = True
        mock_schema.get_table_definition.return_value = mock_table_def
        mock_nav.get_schema.return_value = mock_schema

        mock_nav_cls.return_value = mock_nav
        mock_builder_cls.return_value = MagicMock()
        mock_parser_cls.return_value = MagicMock()

        from bpmn_lib.navigator.navigator_factory import create_navigator

        with pytest.raises(BPMNValidationError, match="BPMN-Regelvalidierung fehlgeschlagen"):
            create_navigator(
                skill_dir=str(tmp_path), data_file="d.md",
                validation_level="basic",
            )

    @patch("bpmn_lib.navigator.navigator_factory._validate_file_exists")
    @patch("bpmn_lib.navigator.navigator_factory.MarkdownDocument")
    @patch("bpmn_lib.navigator.navigator_factory.DatabaseSchemaParser")
    @patch("bpmn_lib.navigator.navigator_factory.DatabaseBuilder")
    @patch("bpmn_lib.navigator.navigator_factory.BPMNHierarchyNavigator")
    def test_bpmn_rule_failure_with_report_raises_bpmn_validation_error(
        self, mock_nav_cls, mock_builder_cls, mock_parser_cls, mock_md_cls,
        mock_validate_file, tmp_path,
    ) -> None:
        """BPMNValidationError is raised even when report_target is set."""
        rules_dir = tmp_path / "rules"
        rules_dir.mkdir()
        report_dir = tmp_path / "reports"
        (rules_dir / "rules.md").write_text("""# Rules

| rule_id | element_type | subtype | assertion | where_clause | level | message_template |
|---------|-------------|---------|-----------|-------------|-------|-----------------|
| SRT-001 | event | start | COUNT(outgoing_flows) >= 1 | | basic | SRT-001: {element_id} fail |
""", encoding="utf-8")

        from tests.integration.test_e2e_rule_validation import _create_mock_navigator
        mock_nav = _create_mock_navigator(
            element_ids_by_type={"event": ["se1"]},
            outgoing_flows={"se1": []},
        )
        # Mock get_element_attribute to return "start" for event_type
        mock_nav.get_element_attribute.side_effect = lambda eid, attr: "start" if attr == "event_type" else None

        # Mock schema validation chain
        mock_schema = MagicMock()
        mock_schema.has_table.return_value = True
        mock_table_def = MagicMock()
        mock_table_def.has_column.return_value = True
        mock_table_def.is_value_in_domain.return_value = True
        mock_schema.get_table_definition.return_value = mock_table_def
        mock_nav.get_schema.return_value = mock_schema

        mock_nav_cls.return_value = mock_nav
        mock_builder_cls.return_value = MagicMock()
        mock_parser_cls.return_value = MagicMock()

        from bpmn_lib.navigator.navigator_factory import create_navigator

        with pytest.raises(BPMNValidationError, match="Details siehe"):
            create_navigator(
                skill_dir=str(tmp_path), data_file="d.md",
                validation_level="basic",
                report_target=str(report_dir),
            )

    @patch("bpmn_lib.navigator.navigator_factory._validate_file_exists")
    @patch("bpmn_lib.navigator.navigator_factory.MarkdownDocument")
    @patch("bpmn_lib.navigator.navigator_factory.DatabaseSchemaParser")
    @patch("bpmn_lib.navigator.navigator_factory.DatabaseBuilder")
    @patch("bpmn_lib.navigator.navigator_factory.BPMNHierarchyNavigator")
    def test_constraint_failure_raises_bpmn_validation_error(
        self, mock_nav_cls, mock_builder_cls, mock_parser_cls, mock_md_cls,
        mock_validate_file,
    ) -> None:
        """A constraint violation (key, NOT NULL, value domain) is an error in the model.

        Up to 5.1 it was raised as a generic Exception, and callers such as the
        bpmn-modeling skill reported it as a system error.
        """
        from bpmn_lib.utils.validation_result import ValidationResult

        mock_val_result = MagicMock(spec=ValidationResult)
        # First check after the schema: clean; second check after the constraints: errors
        mock_val_result.has_errors.side_effect = [False, True]
        mock_val_result.count.return_value = 1
        mock_val_result.write_report.return_value = None

        with patch("bpmn_lib.navigator.navigator_factory.ValidationResult", return_value=mock_val_result):
            mock_builder_cls.return_value = MagicMock()
            mock_parser_cls.return_value = MagicMock()

            from bpmn_lib.navigator.navigator_factory import create_navigator

            with pytest.raises(BPMNValidationError, match="Constraint-Validierung fehlgeschlagen"):
                create_navigator(
                    skill_dir="dummy_skill_dir", data_file="d.md",
                    validation_level="basic",
                )

    @patch("bpmn_lib.navigator.navigator_factory._validate_file_exists")
    @patch("bpmn_lib.navigator.navigator_factory.MarkdownDocument")
    @patch("bpmn_lib.navigator.navigator_factory.DatabaseSchemaParser")
    @patch("bpmn_lib.navigator.navigator_factory.DatabaseBuilder")
    @patch("bpmn_lib.navigator.navigator_factory.BPMNHierarchyNavigator")
    def test_schema_failure_is_not_a_model_error(
        self, mock_nav_cls, mock_builder_cls, mock_parser_cls, mock_md_cls,
        mock_validate_file,
    ) -> None:
        """Errors in the schema file are a system error, not BPMNValidationError."""
        from bpmn_lib.utils.validation_result import ValidationResult

        mock_val_result = MagicMock(spec=ValidationResult)
        mock_val_result.has_errors.return_value = True
        mock_val_result.count.return_value = 1
        mock_val_result.write_report.return_value = None

        with patch("bpmn_lib.navigator.navigator_factory.ValidationResult", return_value=mock_val_result):
            mock_builder_cls.return_value = MagicMock()
            mock_parser_cls.return_value = MagicMock()

            from bpmn_lib.navigator.navigator_factory import create_navigator

            with pytest.raises(Exception, match="Schema-Validierung") as exc_info:
                create_navigator(
                    skill_dir="dummy_skill_dir", data_file="d.md",
                    validation_level="basic",
                )

            assert not isinstance(exc_info.value, BPMNValidationError)
            # The model's data was never loaded
            mock_builder_cls.return_value.load_all_data.assert_not_called()

    @patch("bpmn_lib.navigator.navigator_factory._validate_file_exists")
    @patch("bpmn_lib.navigator.navigator_factory.MarkdownDocument")
    def test_unreadable_model_file_raises_bpmn_validation_error(
        self, mock_md_cls, mock_validate_file,
    ) -> None:
        """A model file basic_framework cannot parse (e.g. an interrupted table) is a model error."""
        def load_from_file(path: str) -> None:
            if path == "d.md":
                raise ValueError("Zeile 7: Tabellenzeile ohne Tabellenkopf")

        mock_md_cls.return_value.load_from_file.side_effect = load_from_file

        from bpmn_lib.navigator.navigator_factory import create_navigator

        with pytest.raises(BPMNValidationError, match="Modelldatei d.md ist nicht lesbar: Zeile 7"):
            create_navigator(
                skill_dir="dummy_skill_dir", data_file="d.md",
                validation_level="basic",
            )


class TestValidationInitExports:
    """Test that validation/__init__.py exports the public API."""

    def test_import_build_rule_store(self):
        from bpmn_lib.validation import build_rule_store
        assert callable(build_rule_store)

    def test_import_bpmn_rule_engine(self):
        from bpmn_lib.validation import BPMNRuleEngine
        assert BPMNRuleEngine is not None

    def test_expression_parser_not_exported(self):
        """ExpressionParser is internal and not part of public API."""
        import bpmn_lib.validation as val_mod
        assert not hasattr(val_mod, "ExpressionParser")


class TestNavigatorInitExports:
    """Verify navigator __init__.py exports still work after changes."""

    def test_import_create_navigator(self):
        from bpmn_lib.navigator import create_navigator
        assert callable(create_navigator)

    def test_import_outgoing_sequence_flow_info(self):
        from bpmn_lib.navigator import OutgoingSequenceFlowInfo
        info = OutgoingSequenceFlowInfo(
            sequence_flow_id="f1", target_element_id="t1",
            condition_expression=None, is_default=None,
        )
        assert info.sequence_flow_id == "f1"
