"""
Integration test: ids passed as int resolve in three- and four-digit models alike.

Uses the reference example of the bpmn-modeling skill twice: as it is (three-digit ids)
and with every three-digit id cell widened to four digits. The schema, hierarchy and rule
catalogue live in the skill repository. Set BPMN_METADATA_DIR to the skill's `references`
directory; the tests skip when it is absent.
"""

import os
import re
from pathlib import Path

import pytest

from bpmn_lib.navigator.bpmn_hierarchy_navigator import BPMNHierarchyNavigator
from bpmn_lib.navigator.navigator_factory import create_navigator

_DEFAULT_METADATA_DIR = r"C:\MyData\enviroments\skills\bpmn-modeling\skills\bpmn-modeling\references"

_EXAMPLE_MODEL_NAME = "bpmn-instance-example.md"

# A table cell consisting of exactly three digits. In the example these are the id cells;
# bpmn_model_id values like 20251026_1730_56_001 are not whole-cell matches.
_THREE_DIGIT_CELL = re.compile(r"(?<=\|)(\s*)(\d{3})(\s*)(?=\|)")


def _require_metadata() -> Path:
    """Directory holding bpmn-schema.md, bpmn-hierarchy.md, rules/ and the example model."""
    metadata_dir = Path(os.environ.get("BPMN_METADATA_DIR", _DEFAULT_METADATA_DIR))

    if not (metadata_dir / "bpmn-schema.md").exists():
        pytest.skip(f"BPMN metadata not found at {metadata_dir}; set BPMN_METADATA_DIR")

    return metadata_dir


def _widen_ids(text: str) -> str:
    """Pad every three-digit table cell to four digits ("001" -> "0001")."""
    return _THREE_DIGIT_CELL.sub(lambda m: f"{m.group(1)}0{m.group(2)}{m.group(3)}", text)


def _load(metadata_dir: Path, data_file: Path, report_dir: Path) -> BPMNHierarchyNavigator:
    report_dir.mkdir(parents=True, exist_ok=True)
    return create_navigator(
        skill_dir=str(metadata_dir),
        data_file=str(data_file),
        validation_level="spec_v2",
        report_target=str(report_dir),
    )


class TestIdWidthOnTheReferenceExample:

    def test_three_digit_example(self, tmp_path: Path) -> None:
        metadata_dir = _require_metadata()
        navigator = _load(metadata_dir, metadata_dir / _EXAMPLE_MODEL_NAME, tmp_path / "reports")

        assert navigator.m_id_width == 3
        assert navigator.get_process_name(1) == navigator.get_process_name("001")

    def test_four_digit_example(self, tmp_path: Path) -> None:
        metadata_dir = _require_metadata()
        widened = tmp_path / "example-four-digit.md"
        widened.write_text(
            _widen_ids((metadata_dir / _EXAMPLE_MODEL_NAME).read_text(encoding="utf-8")),
            encoding="utf-8",
        )
        navigator = _load(metadata_dir, widened, tmp_path / "reports")

        assert navigator.m_id_width == 4
        assert navigator.get_process_name(1) == navigator.get_process_name("0001")

    def test_both_widths_name_the_same_process(self, tmp_path: Path) -> None:
        metadata_dir = _require_metadata()
        original = _load(metadata_dir, metadata_dir / _EXAMPLE_MODEL_NAME, tmp_path / "reports3")

        widened = tmp_path / "example-four-digit.md"
        widened.write_text(
            _widen_ids((metadata_dir / _EXAMPLE_MODEL_NAME).read_text(encoding="utf-8")),
            encoding="utf-8",
        )
        four_digit = _load(metadata_dir, widened, tmp_path / "reports4")

        assert original.get_process_name(1) == four_digit.get_process_name(1)
