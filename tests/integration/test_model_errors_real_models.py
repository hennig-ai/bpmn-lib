"""
Integration test: every error in a model is raised as BPMNValidationError.

Uses the reference example of the bpmn-modeling skill and breaks one copy at a time:
an interrupted table in the model file, a dangling foreign key, an element whose
element_type does not match its subtype tables. Up to 5.1 only rule violations came
as BPMNValidationError; the others were generic exceptions, which callers such as the
skill's validate_bpmn.py reported as a system error. Set BPMN_METADATA_DIR to the skill's
`references` directory; the tests skip when it is absent.
"""

import os
import re
from pathlib import Path

import pytest

from bpmn_lib.exceptions import BPMNValidationError
from bpmn_lib.navigator.navigator_factory import create_navigator

_DEFAULT_METADATA_DIR = r"C:\MyData\enviroments\skills\bpmn-modeling\skills\bpmn-modeling\references"
_EXAMPLE_MODEL_NAME = "bpmn-instance-example.md"


def _require_metadata() -> Path:
    metadata_dir = Path(os.environ.get("BPMN_METADATA_DIR", _DEFAULT_METADATA_DIR))
    if not (metadata_dir / "bpmn-schema.md").exists():
        pytest.skip(f"BPMN metadata not found at {metadata_dir}; set BPMN_METADATA_DIR")
    return metadata_dir


def _example_lines(metadata_dir: Path) -> list[str]:
    return (metadata_dir / _EXAMPLE_MODEL_NAME).read_text(encoding="utf-8").splitlines(keepends=True)


def _first_row_index(lines: list[str], table: str) -> int:
    """Index of the first data row of a '## table' section (after header and separator)."""
    heading = lines.index(f"## {table}\n")
    index = heading + 1
    while not lines[index].startswith("|"):
        index += 1
    return index + 2


def _load(metadata_dir: Path, lines: list[str], tmp_path: Path) -> None:
    model = tmp_path / "model.md"
    model.write_text("".join(lines), encoding="utf-8")
    create_navigator(
        skill_dir=str(metadata_dir), data_file=str(model),
        validation_level="spec_v2", report_target=str(tmp_path / "reports"),
    )


class TestModelErrorsAreValidationErrors:

    def test_unchanged_example_is_valid(self, tmp_path: Path) -> None:
        metadata_dir = _require_metadata()
        (tmp_path / "reports").mkdir()
        _load(metadata_dir, _example_lines(metadata_dir), tmp_path)

    def test_blank_line_inside_a_table_names_the_interruption(self, tmp_path: Path) -> None:
        metadata_dir = _require_metadata()
        (tmp_path / "reports").mkdir()
        lines = _example_lines(metadata_dir)
        cut = _first_row_index(lines, "bpmn_element") + 5
        lines.insert(cut, "\n")

        with pytest.raises(BPMNValidationError, match=r"nicht lesbar: .*Tabellenzeile ohne Tabellenkopf"):
            _load(metadata_dir, lines, tmp_path)

    def test_table_above_the_first_heading_is_a_validation_error(self, tmp_path: Path) -> None:
        metadata_dir = _require_metadata()
        (tmp_path / "reports").mkdir()
        lines = _example_lines(metadata_dir)
        # A stray table in front of everything: before basic-framework 4.0.0 it was
        # dropped with a warning and the model loaded as if it were not there.
        lines[0:0] = ["| id | note |\n", "|----|------|\n", "| 1 | stray |\n", "\n"]

        with pytest.raises(BPMNValidationError, match=r"nicht lesbar: .*Zeile 1: Tabelle ohne Ueberschrift"):
            _load(metadata_dir, lines, tmp_path)

    def test_dangling_foreign_key_is_a_validation_error(self, tmp_path: Path) -> None:
        metadata_dir = _require_metadata()
        (tmp_path / "reports").mkdir()
        lines = _example_lines(metadata_dir)
        row = _first_row_index(lines, "process_element")
        # process_element_id | bpmn_process_id | bpmn_element_id -> point the element at nothing
        lines[row] = re.sub(r"\|\s*([^|]+?)\s*\|\s*$", "| 9999 |", lines[row].rstrip("\n")) + "\n"

        with pytest.raises(BPMNValidationError, match="Constraint-Validierung fehlgeschlagen"):
            _load(metadata_dir, lines, tmp_path)

    def test_element_type_without_matching_subtype_is_a_validation_error(self, tmp_path: Path) -> None:
        metadata_dir = _require_metadata()
        (tmp_path / "reports").mkdir()
        lines = _example_lines(metadata_dir)
        row = next(i for i in range(_first_row_index(lines, "bpmn_element"), len(lines))
                   if lines[i].rstrip().endswith("| user_task |"))
        # The element keeps its row in task/user_task, but claims to be a gateway
        lines[row] = lines[row].replace("| user_task |", "| gateway |")

        with pytest.raises(BPMNValidationError):
            _load(metadata_dir, lines, tmp_path)
