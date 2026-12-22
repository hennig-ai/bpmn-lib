"""
Tests for data associations with their own id, the sets data_input_associations /
data_output_associations, and the resolver LANE_OF.

- The XML export needs the id of a data association (a DataAssociationInfo carries it);
  get_data_inputs()/get_data_outputs() only return the data elements.
- Rules EVT-001/EVT-002 of the bpmn-modeling skill count data associations of events:
  a throwing event writes no data, a catching event reads none.
- Rule TAN-010 asserts LANE_OF(self) == null for text annotations.
"""

from typing import Any, Dict, List, Tuple
from unittest.mock import Mock

import pytest

from basic_framework.container_utils.container_in_memory import ContainerInMemory
from bpmn_lib.navigator.bpmn_hierarchy_navigator import BPMNHierarchyNavigator, DataAssociationInfo
from bpmn_lib.utils.validation_result import ValidationResult
from bpmn_lib.validation.expression_ast import CountAssertion, ElementAssertion, FlowSet
from bpmn_lib.validation.expression_parser import ExpressionParser
from bpmn_lib.validation.rule_engine import BPMNRuleEngine


def _table(columns: List[str], rows: List[Tuple[str, ...]], name: str) -> ContainerInMemory:
    table = ContainerInMemory()
    table.init_new(columns, name, name)
    for row_values in rows:
        row = table.add_empty_row()
        for column, value in zip(columns, row_values):
            table.set_value(row, column, value)
    return table


# data_association: (data_association_id, bpmn_element_id, source, target)
# 0033: data object 0031 -> task 0003 (input of 0003)
# 0034: task 0008 -> data output 0032 (output of 0008)
# 0035: data object 0031 -> task 0008 (input of 0008)
DATA_ASSOCIATIONS = [
    ("0001", "0033", "0031", "0003"),
    ("0002", "0034", "0008", "0032"),
    ("0003", "0035", "0031", "0008"),
]
# lane_element: (lane_element_id, lane_bpmn_element_id, bpmn_element_id)
LANE_ELEMENTS = [
    ("0001", "0020", "0003"),
    ("0002", "0021", "0008"),
    ("0003", "0020", "0009"),
    ("0004", "0021", "0009"),
]


def _make_navigator() -> BPMNHierarchyNavigator:
    navigator = Mock(spec=BPMNHierarchyNavigator)
    navigator.m_id_width = 4
    tables: Dict[str, ContainerInMemory] = {
        "data_association": _table(
            ["data_association_id", "bpmn_element_id", "source_bpmn_element_id", "target_bpmn_element_id"],
            DATA_ASSOCIATIONS, "data_association",
        ),
        "lane_element": _table(
            ["lane_element_id", "lane_bpmn_element_id", "bpmn_element_id"],
            LANE_ELEMENTS, "lane_element",
        ),
    }
    database = Mock()
    database.get_table.side_effect = lambda name: tables[name]
    navigator.m_database = database
    for method_name in [
        "get_data_input_associations", "get_data_output_associations", "_get_data_associations",
        "get_lane_of_element", "_format_db_internal_id",
    ]:
        setattr(
            navigator,
            method_name,
            getattr(BPMNHierarchyNavigator, method_name).__get__(navigator, BPMNHierarchyNavigator),
        )
    return navigator


class TestDataAssociations:

    def test_input_associations_carry_their_own_id(self) -> None:
        assert _make_navigator().get_data_input_associations("0003") == [DataAssociationInfo("0033", "0031")]

    def test_output_associations_carry_their_own_id(self) -> None:
        assert _make_navigator().get_data_output_associations("0008") == [DataAssociationInfo("0034", "0032")]

    def test_input_and_output_are_kept_apart(self) -> None:
        navigator = _make_navigator()
        assert navigator.get_data_input_associations("0008") == [DataAssociationInfo("0035", "0031")]
        assert navigator.get_data_output_associations("0003") == []

    def test_int_id_is_padded(self) -> None:
        assert _make_navigator().get_data_output_associations(8) == [DataAssociationInfo("0034", "0032")]


class TestLaneOf:

    def test_element_in_one_lane(self) -> None:
        assert _make_navigator().get_lane_of_element("0003") == "0020"

    def test_element_in_no_lane(self) -> None:
        assert _make_navigator().get_lane_of_element("0030") is None

    def test_element_in_two_lanes_is_ambiguous(self) -> None:
        with pytest.raises(ValueError, match="mehrdeutig"):
            _make_navigator().get_lane_of_element("0009")


class TestParser:

    def setup_method(self) -> None:
        self.parser = ExpressionParser()

    @pytest.mark.parametrize("flow_set", ["data_input_associations", "data_output_associations"])
    def test_count_data_association_sets(self, flow_set: str) -> None:
        result = self.parser.parse_assertion(f"COUNT({flow_set}) == 0")
        assert isinstance(result, CountAssertion)
        assert result.item_sets == [FlowSet(name=flow_set)]

    def test_lane_of_resolver(self) -> None:
        result = self.parser.parse_assertion("ASSERT LANE_OF(self) == null")
        assert isinstance(result, ElementAssertion)


def _make_rule_store(rules: List[Dict[str, Any]]) -> ContainerInMemory:
    columns = ["rule_id", "element_type", "subtype", "assertion", "where_clause", "level", "message_template", "personal"]
    store = ContainerInMemory()
    store.init_new(columns, "test_rules", "test_rules")
    for rule in rules:
        idx = store.add_empty_row()
        for col in columns:
            store.set_value(idx, col, rule.get(col, ""))
    return store


def _make_engine(
    elements_by_type: Dict[str, List[str]],
    attributes: Dict[str, Dict[str, Any]],
    data_inputs: Dict[str, List[DataAssociationInfo]],
    data_outputs: Dict[str, List[DataAssociationInfo]],
    lanes: Dict[str, str],
) -> Tuple[BPMNRuleEngine, ValidationResult]:
    nav = Mock(spec=BPMNHierarchyNavigator)
    nav.get_element_ids_by_type.side_effect = lambda t: elements_by_type.get(t, [])
    nav.get_element_attribute.side_effect = lambda eid, attr: attributes.get(eid, {}).get(attr)
    nav.is_container_table.side_effect = lambda t: False
    nav.get_container_tables.return_value = []
    nav.get_data_input_associations.side_effect = lambda eid: data_inputs.get(eid, [])
    nav.get_data_output_associations.side_effect = lambda eid: data_outputs.get(eid, [])
    nav.get_lane_of_element.side_effect = lambda eid: lanes.get(eid)
    val_result = ValidationResult()
    return BPMNRuleEngine(nav, val_result), val_result


# The rules as the bpmn-modeling skill writes them (rules/event.md, rules/text_annotation.md)
EVT_001 = {
    "rule_id": "EVT-001", "element_type": "event", "where_clause": "event_type NOT IN (start, intermediate_catch, boundary)",
    "assertion": "COUNT(data_output_associations) == 0", "level": "spec_v2",
    "message_template": "Event {element_id} writes data",
}
EVT_002 = {
    "rule_id": "EVT-002", "element_type": "event", "where_clause": "event_type NOT IN (end, intermediate_throw)",
    "assertion": "COUNT(data_input_associations) == 0", "level": "spec_v2",
    "message_template": "Event {element_id} reads data",
}
TAN_010 = {
    "rule_id": "TAN-010", "element_type": "text_annotation", "where_clause": "",
    "assertion": "ASSERT LANE_OF(self) == null", "level": "spec_v2",
    "message_template": "Text annotation {element_id} is assigned to a lane",
}

EVENTS = {"0001": {"event_type": "start"}, "0011": {"event_type": "end"}}
ASSOCIATION = [DataAssociationInfo("0034", "0032")]


class TestEventDataRules:

    def test_valid_events_pass(self) -> None:
        engine, val_result = _make_engine({"event": ["0001", "0011"]}, EVENTS, {}, {}, {})
        engine.validate(_make_rule_store([EVT_001, EVT_002]), "spec_v2")
        assert not val_result.has_errors()

    def test_end_event_writing_data_fails(self) -> None:
        engine, val_result = _make_engine({"event": ["0001", "0011"]}, EVENTS, {}, {"0011": ASSOCIATION}, {})
        engine.validate(_make_rule_store([EVT_001, EVT_002]), "spec_v2")
        assert val_result.get_messages() == ["Event 0011 writes data"]

    def test_start_event_reading_data_fails(self) -> None:
        engine, val_result = _make_engine({"event": ["0001", "0011"]}, EVENTS, {"0001": ASSOCIATION}, {}, {})
        engine.validate(_make_rule_store([EVT_001, EVT_002]), "spec_v2")
        assert val_result.get_messages() == ["Event 0001 reads data"]

    def test_end_event_reading_data_is_fine(self) -> None:
        engine, val_result = _make_engine({"event": ["0001", "0011"]}, EVENTS, {"0011": ASSOCIATION}, {}, {})
        engine.validate(_make_rule_store([EVT_001, EVT_002]), "spec_v2")
        assert not val_result.has_errors()


class TestTan010:

    def test_annotation_in_no_lane_passes(self) -> None:
        engine, val_result = _make_engine({"text_annotation": ["0030"]}, {}, {}, {}, {})
        engine.validate(_make_rule_store([TAN_010]), "spec_v2")
        assert not val_result.has_errors()

    def test_annotation_in_a_lane_fails(self) -> None:
        engine, val_result = _make_engine({"text_annotation": ["0030"]}, {}, {}, {}, {"0030": "0020"})
        engine.validate(_make_rule_store([TAN_010]), "spec_v2")
        assert val_result.get_messages() == ["Text annotation 0030 is assigned to a lane"]
