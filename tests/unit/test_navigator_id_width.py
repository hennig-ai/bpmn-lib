"""
Tests for the id width of a model and the int -> str conversion of ids.

Models number their rows with zero-padded integers. Older models use three digits
("001"), new ones four ("0001"). Existing models are never rewritten: a number that
needs more digits is written out in full ("1000" in a three-digit model). An id passed
as int must therefore be padded to the width of the model it is looked up in.
"""

from typing import Dict, List, Tuple
from unittest.mock import Mock

import pytest

from basic_framework.container_utils.container_in_memory import ContainerInMemory
from bpmn_lib.database.schema.column_definition import ColumnDefinition
from bpmn_lib.navigator.bpmn_hierarchy_navigator import BPMNHierarchyNavigator


# Table name -> (primary key columns, data type of the first one, values of the first one)
TableSpec = Dict[str, Tuple[List[str], str, List[str]]]


def _make_table(column: str, values: List[str]) -> ContainerInMemory:
    """Build a one-column table holding the given primary key values."""
    table = ContainerInMemory()
    table.init_new([column], "test_table", "test_table")
    for value in values:
        row = table.add_empty_row()
        table.set_value(row, column, value)
    return table


def _make_navigator(tables: TableSpec) -> BPMNHierarchyNavigator:
    """Create a navigator mock with the real id-width methods bound and tables behind it.

    The width is not determined here, so that a test can check how
    _determine_id_width() fails.
    """
    navigator = Mock(spec=BPMNHierarchyNavigator)
    navigator._INTEGER_TYPES = BPMNHierarchyNavigator._INTEGER_TYPES

    table_definitions: Dict[str, Mock] = {}
    containers: Dict[str, ContainerInMemory] = {}
    for table_name, (pk_columns, data_type, values) in tables.items():
        column = ColumnDefinition(pk_columns[0], data_type)
        table_definition = Mock()
        table_definition.get_primary_key_columns.return_value = pk_columns
        table_definition.get_column.side_effect = (
            lambda name, col=column: col if name == col.get_column_name() else None
        )
        table_definitions[table_name] = table_definition
        containers[table_name] = _make_table(pk_columns[0], values)

    schema = Mock()
    schema.get_table_names.return_value = list(tables.keys())
    schema.get_table_definition.side_effect = lambda name: table_definitions[name]

    database = Mock()
    database.get_schema.return_value = schema
    database.get_table.side_effect = lambda name: containers[name]
    navigator.m_database = database

    for method_name in ["_determine_id_width", "_format_db_internal_id"]:
        setattr(
            navigator,
            method_name,
            getattr(BPMNHierarchyNavigator, method_name).__get__(navigator, BPMNHierarchyNavigator),
        )

    return navigator


def _navigator_with_width(tables: TableSpec) -> BPMNHierarchyNavigator:
    """Create the navigator mock and determine its id width, as __init__ does."""
    navigator = _make_navigator(tables)
    navigator.m_id_width = navigator._determine_id_width()
    return navigator


class TestThreeDigitModel:
    """An older model with three-digit ids."""

    TABLES: TableSpec = {
        "bpmn_process": (["bpmn_process_id"], "INTEGER", ["001", "002"]),
        "bpmn_element": (["bpmn_element_id"], "INTEGER", ["001", "010", "123"]),
    }

    def test_width_is_three(self) -> None:
        assert _navigator_with_width(self.TABLES).m_id_width == 3

    def test_int_is_padded_to_three_digits(self) -> None:
        navigator = _navigator_with_width(self.TABLES)
        assert navigator._format_db_internal_id(1) == "001"
        assert navigator._format_db_internal_id(123) == "123"

    def test_int_with_more_digits_is_written_in_full(self) -> None:
        assert _navigator_with_width(self.TABLES)._format_db_internal_id(1000) == "1000"

    def test_str_is_unchanged(self) -> None:
        assert _navigator_with_width(self.TABLES)._format_db_internal_id("001") == "001"


class TestFourDigitModel:
    """A new model with four-digit ids."""

    TABLES: TableSpec = {
        "bpmn_process": (["bpmn_process_id"], "INTEGER", ["0001"]),
        "bpmn_element": (["bpmn_element_id"], "INTEGER", ["0001", "0002", "0123"]),
    }

    def test_width_is_four(self) -> None:
        assert _navigator_with_width(self.TABLES).m_id_width == 4

    def test_int_is_padded_to_four_digits(self) -> None:
        navigator = _navigator_with_width(self.TABLES)
        assert navigator._format_db_internal_id(1) == "0001"
        assert navigator._format_db_internal_id(123) == "0123"
        assert navigator._format_db_internal_id(1000) == "1000"

    def test_str_is_unchanged(self) -> None:
        assert _navigator_with_width(self.TABLES)._format_db_internal_id("0001") == "0001"


class TestOldModelGrownBeyond999:
    """A three-digit model that went past 999 keeps its width: the shortest id counts."""

    TABLES: TableSpec = {
        "bpmn_process": (["bpmn_process_id"], "INTEGER", ["001"]),
        "process_element": (["process_element_id"], "INTEGER", ["001", "999", "1000", "1001"]),
    }

    def test_width_stays_three(self) -> None:
        assert _navigator_with_width(self.TABLES).m_id_width == 3

    def test_small_and_large_ints_both_resolve(self) -> None:
        navigator = _navigator_with_width(self.TABLES)
        assert navigator._format_db_internal_id(5) == "005"
        assert navigator._format_db_internal_id(999) == "999"
        assert navigator._format_db_internal_id(1000) == "1000"


class TestColumnsThatDoNotCount:
    """Only single-column INTEGER primary keys determine the width."""

    def test_varchar_primary_keys_are_ignored(self) -> None:
        tables: TableSpec = {
            "bpmn_model": (["bpmn_model_id"], "VARCHAR(50)", ["20260109_2242_58_001"]),
            "short_text_key": (["code"], "VARCHAR(10)", ["7"]),
            "bpmn_element": (["bpmn_element_id"], "INTEGER", ["0001"]),
        }
        assert _navigator_with_width(tables).m_id_width == 4

    def test_composite_primary_keys_are_ignored(self) -> None:
        tables: TableSpec = {
            "link_table": (["left_id", "right_id"], "INTEGER", ["1"]),
            "bpmn_element": (["bpmn_element_id"], "INTEGER", ["001"]),
        }
        assert _navigator_with_width(tables).m_id_width == 3

    def test_bigint_counts_like_integer(self) -> None:
        tables: TableSpec = {
            "bpmn_element": (["bpmn_element_id"], "BIGINT", ["0001"]),
        }
        assert _navigator_with_width(tables).m_id_width == 4


class TestNoWidthAvailable:
    """Without INTEGER primary key values there is no width to pad to."""

    TABLES: TableSpec = {
        "bpmn_model": (["bpmn_model_id"], "VARCHAR(50)", ["20260109_2242_58_001"]),
        "bpmn_element": (["bpmn_element_id"], "INTEGER", []),
    }

    def test_width_is_none(self) -> None:
        assert _navigator_with_width(self.TABLES).m_id_width is None

    def test_int_id_raises(self) -> None:
        with pytest.raises(ValueError, match="als Zahl"):
            _navigator_with_width(self.TABLES)._format_db_internal_id(1)

    def test_str_id_still_works(self) -> None:
        assert _navigator_with_width(self.TABLES)._format_db_internal_id("001") == "001"


class TestInvalidData:
    """An empty primary key is reported instead of silently shrinking the width to 0."""

    def test_empty_primary_key_raises(self) -> None:
        tables: TableSpec = {
            "bpmn_element": (["bpmn_element_id"], "INTEGER", ["001", ""]),
        }
        navigator = _make_navigator(tables)
        with pytest.raises(ValueError, match="Leerer Primaerschluessel"):
            navigator._determine_id_width()
