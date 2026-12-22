"""
Tests for the 'associations' set: the associations an element takes part in.

Rules count them with COUNT(associations), e.g. TAN-011 (a text annotation is attached to
at least one element) and TAN-012 (to at most one). An association counts once for the
element, whether it is its source, its target or both.
"""

from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import Mock

import pytest

from basic_framework.container_utils.container_in_memory import ContainerInMemory
from bpmn_lib.navigator.bpmn_hierarchy_navigator import AssociationInfo, BPMNHierarchyNavigator
from bpmn_lib.utils.validation_result import ValidationResult
from bpmn_lib.validation.expression_ast import CountAssertion, FlowSet, ForEachAssertion
from bpmn_lib.validation.expression_parser import ExpressionParser
from bpmn_lib.validation.rule_engine import BPMNRuleEngine


# (association element id, source element id, target element id, direction)
AssociationRow = Tuple[str, str, str, Optional[str]]


def _association_table(rows: List[AssociationRow]) -> ContainerInMemory:
    """Build the association table as the database holds it."""
    columns = [
        "association_id", "bpmn_element_id", "source_bpmn_element_id",
        "target_bpmn_element_id", "association_direction",
    ]
    table = ContainerInMemory()
    table.init_new(columns, "association", "association")
    for index, (element_id, source_id, target_id, direction) in enumerate(rows, start=1):
        row = table.add_empty_row()
        table.set_value(row, "association_id", f"{index:03d}")
        table.set_value(row, "bpmn_element_id", element_id)
        table.set_value(row, "source_bpmn_element_id", source_id)
        table.set_value(row, "target_bpmn_element_id", target_id)
        table.set_value(row, "association_direction", direction)
    return table


def _make_navigator(rows: List[AssociationRow]) -> BPMNHierarchyNavigator:
    """Navigator mock with the real get_associations() and an association table behind it."""
    navigator = Mock(spec=BPMNHierarchyNavigator)
    navigator.m_id_width = 3

    tables: Dict[str, ContainerInMemory] = {"association": _association_table(rows)}

    def get_table(name: str) -> ContainerInMemory:
        if name not in tables:
            raise ValueError(f"Tabelle '{name}' nicht vorhanden")
        return tables[name]

    database = Mock()
    database.get_table.side_effect = get_table
    navigator.m_database = database

    for method_name in ["get_associations", "_format_db_internal_id"]:
        setattr(
            navigator,
            method_name,
            getattr(BPMNHierarchyNavigator, method_name).__get__(navigator, BPMNHierarchyNavigator),
        )
    return navigator


# Annotation 030 points at task 005; annotation 031 points at nothing; element 040 is
# both the target of 032 and the source of 033; 034 is an association from 050 to itself.
ROWS: List[AssociationRow] = [
    ("032", "030", "005", "none"),
    ("033", "040", "006", "none"),
    ("035", "041", "040", "one"),
    ("034", "050", "050", "none"),
]


class TestGetAssociations:

    def test_element_as_source(self) -> None:
        result = _make_navigator(ROWS).get_associations("030")
        assert result == [AssociationInfo("032", "030", "005", "none")]

    def test_element_as_target(self) -> None:
        result = _make_navigator(ROWS).get_associations("005")
        assert [a.association_id for a in result] == ["032"]

    def test_source_and_target_of_different_associations_in_table_order(self) -> None:
        result = _make_navigator(ROWS).get_associations("040")
        assert [a.association_id for a in result] == ["033", "035"]

    def test_association_to_itself_counts_once(self) -> None:
        result = _make_navigator(ROWS).get_associations("050")
        assert [a.association_id for a in result] == ["034"]

    def test_element_without_association(self) -> None:
        assert _make_navigator(ROWS).get_associations("031") == []

    def test_int_id_is_padded_to_the_model_width(self) -> None:
        result = _make_navigator(ROWS).get_associations(30)
        assert [a.association_id for a in result] == ["032"]

    def test_missing_association_table_raises(self) -> None:
        navigator = _make_navigator(ROWS)
        navigator.m_database.get_table.side_effect = ValueError("Tabelle 'association' nicht vorhanden")
        with pytest.raises(ValueError, match="association"):
            navigator.get_associations("030")


class TestParseAssociations:

    def setup_method(self) -> None:
        self.parser = ExpressionParser()

    def test_count_associations(self) -> None:
        result = self.parser.parse_assertion("COUNT(associations) >= 1")
        assert isinstance(result, CountAssertion)
        assert result.item_sets == [FlowSet(name="associations")]
        assert result.operator == ">="
        assert result.number == 1

    def test_for_each_associations(self) -> None:
        result = self.parser.parse_assertion("FOR_EACH associations: association_direction != null")
        assert isinstance(result, ForEachAssertion)
        assert result.flow == "associations"

    def test_the_former_table_query_form_is_still_rejected(self) -> None:
        # The written form TAN-011/TAN-012 carried before: the rule language has no
        # COUNT(<table> WHERE ...) - the set is named instead.
        with pytest.raises(ValueError):
            self.parser.parse_assertion(
                "ASSERT COUNT(association WHERE source == self OR target == self) >= 1"
            )


def _make_rule_store(rules: List[Dict[str, Any]]) -> ContainerInMemory:
    columns = ["rule_id", "element_type", "subtype", "assertion", "where_clause", "level", "message_template", "personal"]
    store = ContainerInMemory()
    store.init_new(columns, "test_rules", "test_rules")
    for rule in rules:
        idx = store.add_empty_row()
        for col in columns:
            store.set_value(idx, col, rule.get(col, ""))
    return store


def _make_engine(associations: Dict[str, List[AssociationInfo]]) -> Tuple[BPMNRuleEngine, ValidationResult]:
    nav = Mock(spec=BPMNHierarchyNavigator)
    nav.get_element_ids_by_type.side_effect = lambda t: ["030"] if t == "text_annotation" else []
    nav.get_element_attribute.side_effect = lambda eid, attr: None
    nav.is_container_table.side_effect = lambda t: False
    nav.get_container_tables.return_value = []
    nav.get_associations.side_effect = lambda eid: associations.get(eid, [])
    val_result = ValidationResult()
    return BPMNRuleEngine(nav, val_result), val_result


TAN_011 = {
    "rule_id": "TAN-011", "element_type": "text_annotation",
    "assertion": "COUNT(associations) >= 1", "where_clause": "",
    "level": "best_practice", "message_template": "Text annotation {element_id} is attached to nothing",
}
TAN_012 = {
    "rule_id": "TAN-012", "element_type": "text_annotation",
    "assertion": "COUNT(associations) <= 1", "where_clause": "",
    "level": "best_practice", "message_template": "Text annotation {element_id} has several associations",
}
ONE = [AssociationInfo("032", "030", "005", "none")]
TWO = [AssociationInfo("032", "030", "005", "none"), AssociationInfo("036", "030", "007", "none")]


class TestEvaluateCountAssociations:

    def test_get_flows_delegates(self) -> None:
        engine, _ = _make_engine({"030": ONE})
        assert engine._get_flows("030", "associations") == ONE

    @pytest.mark.parametrize("associations, failing", [
        ([], ["TAN-011"]),
        (ONE, []),
        (TWO, ["TAN-012"]),
    ])
    def test_tan_011_and_tan_012(self, associations: List[AssociationInfo], failing: List[str]) -> None:
        engine, val_result = _make_engine({"030": associations})
        engine.validate(_make_rule_store([TAN_011, TAN_012]), "best_practice")
        messages = val_result.get_messages()
        assert ("is attached to nothing" in " ".join(messages)) == ("TAN-011" in failing)
        assert ("has several associations" in " ".join(messages)) == ("TAN-012" in failing)
        assert val_result.has_errors() == bool(failing)
