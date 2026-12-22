"""Rule store builder — loads and validates BPMN validation rules from Markdown files."""

import re
from pathlib import Path
from typing import Any, Dict, List

from basic_framework.proc_frame import log_and_raise, log_msg
from basic_framework import MarkdownDocument
from basic_framework.container_utils.container_in_memory import ContainerInMemory
from basic_framework.container_utils.container_unique_indexed import ContainerUniqueIndexed
from basic_framework.container_utils.abstract_container import AbstractContainer

from bpmn_lib.navigator.bpmn_hierarchy_navigator import BPMNHierarchyNavigator
from bpmn_lib.validation.expression_parser import ExpressionParser

_REQUIRED_COLUMNS: List[str] = [
    "rule_id", "element_type", "subtype", "assertion", "where_clause", "level", "message_template",
]

# A Markdown table separator line, e.g. |---|:---:|----|
_SEPARATOR_LINE = re.compile(r"^\|(\s*:?-+:?\s*\|)+\s*$")


def build_rule_store(rules_dir: str, navigator: BPMNHierarchyNavigator) -> AbstractContainer:
    """Load all Markdown rule files from a directory, validate, and return as container.

    Args:
        rules_dir: Path to directory containing *.md rule files.
        navigator: BPMNHierarchyNavigator for schema validation of rules.

    Returns:
        AbstractContainer with all validated rules.
    """
    md_files = sorted(Path(rules_dir).glob("*.md"))

    if len(md_files) == 0:
        log_and_raise(ValueError(
            f"No .md rule files found in directory: {rules_dir}"
        ))

    # Merge all rule rows into a single container
    merged_container: ContainerInMemory = ContainerInMemory()
    merged_container.init_new(_REQUIRED_COLUMNS, "rule_store", "rule_store")

    for md_file in md_files:
        log_msg(f"Lade Regeldatei: {md_file.name}")
        doc = MarkdownDocument()
        doc.load_from_file(str(md_file))

        table_dict = doc.create_table_dictionary()
        _validate_no_table_line_lost(md_file, table_dict)

        for _, source_container in table_dict.items():
            # Validate required columns exist
            _validate_columns(source_container, str(md_file))

            # Copy rows into merged container
            iterator = source_container.create_iterator()
            while not iterator.is_empty():
                row_idx = merged_container.add_empty_row()
                for col in _REQUIRED_COLUMNS:
                    merged_container.set_value(row_idx, col, iterator.value(col))
                iterator.pp()

    # Uniqueness check on rule_id across all files
    ContainerUniqueIndexed().init(merged_container, "rule_id")

    # Eager syntax validation (per D.2)
    _validate_syntax(merged_container)

    # Schema validation: Fail-fast for invalid rules
    _validate_schema(merged_container, navigator)

    log_msg(f"Rule store geladen: {_count_rows(merged_container)} Regeln aus {len(md_files)} Dateien.")
    return merged_container


def _validate_no_table_line_lost(md_file: Path, table_dict: Dict[str, ContainerInMemory]) -> None:
    """Fail when not every table line of a rule file arrives as a header or a row.

    A rule table interrupted between its rows (e.g. by an HTML comment or a text line)
    falls apart for MarkdownDocument, and the rules after the interruption are lost
    without an error:
    - Two or more lines after the interruption form a second table under the same
      heading, which create_table_dictionary() drops with a mere log warning.
    - A single line after the interruption is not a table at all and is read as text.
    Counting table lines catches both: every line of the file that starts with '|'
    (separator lines aside, and outside HTML comments and code fences) must arrive as
    the header or a row of a loaded table.
    """
    n_text_lines: int = _count_table_lines(md_file)
    n_loaded_lines: int = sum(1 + _count_rows(container) for container in table_dict.values())

    if n_text_lines != n_loaded_lines:
        log_and_raise(ValueError(
            f"Rule file {md_file} has {n_text_lines} table lines, but only "
            f"{n_loaded_lines} were loaded as table headers and rows "
            f"(tables: {list(table_dict.keys())}). Part of a rule table was not read, "
            f"and its rules would be lost — typically because a comment or a text line "
            f"interrupts the table. Put comments and text above or below a rule table, "
            f"never between its rows."
        ))


def _count_table_lines(md_file: Path) -> int:
    """Count the lines of a Markdown file that are table headers or rows.

    Lines inside HTML comments and code fences do not count, nor do separator lines
    such as |---|---|. A deactivated rule kept as a comment below its table therefore
    is no table line.
    """
    n_lines: int = 0
    in_comment: bool = False
    in_fence: bool = False

    for raw_line in md_file.read_text(encoding="utf-8").splitlines():
        line: str = raw_line.strip()

        if in_comment:
            if "-->" in line:
                in_comment = False
            continue
        if line.startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        if line.startswith("<!--"):
            if "-->" not in line[4:]:
                in_comment = True
            continue

        if line.startswith("|") and not _SEPARATOR_LINE.match(line):
            n_lines += 1

    return n_lines


def _validate_columns(container: AbstractContainer, file_path: str) -> None:
    """Validate that all required columns exist in the container."""
    for col in _REQUIRED_COLUMNS:
        if not container.field_exists(col):
            log_and_raise(ValueError(
                f"Required column '{col}' missing in rule file: {file_path}"
            ))


def _validate_syntax(container: ContainerInMemory) -> None:
    """Eagerly validate assertion and where_clause syntax for all rules."""
    parser = ExpressionParser()
    iterator = container.create_iterator()

    while not iterator.is_empty():
        rule_id = iterator.value("rule_id")
        assertion_text = iterator.value("assertion")
        where_text = iterator.value("where_clause")

        if assertion_text:
            try:
                parser.parse_assertion(str(assertion_text))
            except ValueError as e:
                log_and_raise(ValueError(
                    f"Syntax error in assertion of rule '{rule_id}': {e}"
                ))

        if where_text:
            try:
                parser.parse_where_clause(str(where_text))
            except ValueError as e:
                log_and_raise(ValueError(
                    f"Syntax error in where_clause of rule '{rule_id}': {e}"
                ))

        iterator.pp()


def _validate_schema(container: ContainerInMemory, navigator: BPMNHierarchyNavigator) -> None:
    """Validate all rules against database schema (fail-fast)."""
    iterator = container.create_iterator()

    while not iterator.is_empty():
        rule: Dict[str, Any] = {}
        fields = container.get_list_of_fields_as_ref()
        for field in fields:
            rule[field] = iterator.value(field)

        _validate_rule_schema(rule, navigator)
        iterator.pp()


def _validate_rule_schema(rule: Dict[str, Any], navigator: BPMNHierarchyNavigator) -> None:
    """Validate a single rule against database schema (fail-fast).

    Three-stage validation:
    1. Table validation: Does element_type name something a rule can select?
       - An element table, i.e. a table of the bpmn_element hierarchy
       - A container table (bpmn_process, collaboration) — then no subtype is allowed
       - Special case: 'flow_object' is allowed even though it's not a real table
       - flow_object represents an abstract union of (activity, event, gateway)

    2. Column validation: Does {element_type}_type column exist (if subtype specified)?
       - Only checked for concrete types (not flow_object)
       - Example: element_type='event', subtype='start' → checks for 'event_type' column
       - Skipped if subtype is empty

    3. Value validation: Is subtype value in the value domain of {element_type}_type?
       - Only checked for concrete types (not flow_object)
       - Example: element_type='gateway', subtype='parallel' → validates 'parallel' in gateway_type domain
       - Skipped if subtype is empty

    Note on flow_object:
    - flow_object rules ignore subtype filtering (subtype is not validated)
    - The rule applies to ALL flow objects (activities, events, gateways)
    - Use flow_object for cross-cutting rules that apply uniformly to all element types

    Why stage 1 asks for more than 'is this a table':
    Selection runs over the bpmn_element hierarchy. A table outside it — a detail
    table such as message_definition, say — would select nothing at all, and the rule
    would report success without ever having looked at anything.
    """
    rule_id = str(rule["rule_id"])
    element_type = str(rule["element_type"])

    if "subtype" not in rule:
        log_and_raise(ValueError(
            f"Rule '{rule_id}': required column 'subtype' is missing"
        ))

    subtype = str(rule["subtype"]).strip()

    schema = navigator.get_schema()

    # Stage 1a: Container rules — selected by container table, never by subtype
    if navigator.is_container_table(element_type):
        if subtype:
            log_and_raise(ValueError(
                f"Rule '{rule_id}': container '{element_type}' has no subtype, "
                f"but subtype '{subtype}' is set"
            ))
        return

    # Stage 1b: Table validation (special case: 'flow_object' is allowed even though it's not a real table)
    if element_type != "flow_object":
        if not schema.has_table(element_type):
            log_and_raise(ValueError(
                f"Rule '{rule_id}': element_type '{element_type}' is not a valid table name in schema"
            ))

        if not navigator.is_element_table(element_type):
            log_and_raise(ValueError(
                f"Rule '{rule_id}': table '{element_type}' is neither part of the "
                f"bpmn_element hierarchy nor a container, so the rule would select "
                f"nothing. Containers are: {navigator.get_container_tables()}"
            ))

    # Stage 2 & 3: Only if subtype is specified (exception: flow_object)
    if element_type != "flow_object" and subtype:
        column_name = f"{element_type}_type"
        table_def = schema.get_table_definition(element_type)

        # Stage 2: Column validation
        if not table_def.has_column(column_name):
            log_and_raise(ValueError(
                f"Rule '{rule_id}': column '{column_name}' not found in table '{element_type}'"
            ))

        # Stage 3: Value validation
        if not table_def.is_value_in_domain(column_name, subtype):
            log_and_raise(ValueError(
                f"Rule '{rule_id}': subtype value '{subtype}' not in domain of column '{column_name}'"
            ))


def _count_rows(container: ContainerInMemory) -> int:
    """Count rows in a container."""
    count = 0
    iterator = container.create_iterator()
    while not iterator.is_empty():
        count += 1
        iterator.pp()
    return count
