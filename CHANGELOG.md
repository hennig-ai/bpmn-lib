# Changelog

## 5.2.0 - 2026-12-22

### Changed

- **Every error in the model is raised as `BPMNValidationError`**, not only rule
  violations. `create_navigator()` now also raises it when the model file cannot be
  parsed (e.g. a table interrupted by a blank line), when constraints fail (keys,
  NOT NULL, value domains), and when the element hierarchy is inconsistent
  (`ValidationResult.check_validation()`). Callers that told rule violations from other
  errors by the exception type — such as the bpmn-modeling skill, which reported the
  others as "System error" — now see all model errors as validation errors.
- Errors in the schema file are reported right after parsing it, as a generic exception
  ("Schema-Validierung … fehlgeschlagen"), before the model is loaded. Before, they
  surfaced together with the model's constraint errors.
- `BPMNValidationError` lives in `bpmn_lib.exceptions`, so that the navigator can raise
  it; `bpmn_lib.validation.BPMNValidationError` re-exports it unchanged.
- Requires basic-framework 4: its parser rejects interrupted tables instead of losing
  their rows. The line count in `build_rule_store()` remains for the one loss the parser
  still only warns about, a table without a heading.

### Added

- Navigator: `get_data_input_associations()` and `get_data_output_associations()` return
  the data associations of an element as `DataAssociationInfo`, with the association's
  own id — needed to write it as XML id. `get_lane_of_element()` returns the lane an
  element is assigned to (ambiguous assignment raises, like the pool lookup).
- Rule language: the sets `data_input_associations` and `data_output_associations`, and
  the resolver `LANE_OF(...)`.

## 5.1.0 - 2026-12-22

### Added

- Rule language: the set `associations` — the associations an element takes part in,
  as source or target, each counted once. Rules use it like the other sets:
  `COUNT(associations) >= 1`, `FOR_EACH associations: …`, `EXISTS associations: …`.
  Backed by the new navigator method `get_associations()` returning `AssociationInfo`.

### Changed

- Loading the rule catalogue fails when a rule file has table lines that do not
  arrive as a table header or row. Before, a rule table interrupted between its rows
  (e.g. by an HTML comment) lost every rule after the interruption without an error:
  `MarkdownDocument` read the rest as a second table under the same heading, which
  `create_table_dictionary()` drops with a log warning, or — for a single row — as
  text. Lines inside HTML comments and code fences, and separator lines, do not count.

- Ids passed as `int` to the navigator are padded to the id width of the loaded model
  instead of always to three digits. New models write their ids with four digits
  (`0001`), older ones with three (`001`); a three-digit model that grows beyond 999
  writes the larger numbers out in full (`1000`). The width is the length of the
  shortest id among all single-column `INTEGER` primary keys, determined when the
  navigator is built (`BPMNHierarchyNavigator.m_id_width`).
  Before, `get_process_name(1)` looked for `"001"` and failed on a four-digit model.
- Ids passed as `str` are unchanged, as before: they are the id exactly as written in
  the model.
- If a model has no `INTEGER` primary key values, an id passed as `int` raises a
  `ValueError` instead of being guessed.

## 5.0.0 - 2026-12-19

### Changed (breaking)

- `create_navigator()` takes the skill directory instead of individual file paths:
  `create_navigator(skill_dir, data_file, validation_level, report_target=None)`.
  The schema (`bpmn-schema.md`), the hierarchy (`bpmn-hierarchy.md`) and the rules
  (`rules/`) are resolved at fixed locations inside `skill_dir`. The parameters
  `schema_file`, `hierarchy_file` and `rules_dir` are removed.
- `validation_level` is required and BPMN rule validation always runs. Before, it was
  optional and only ran when both `rules_dir` and `validation_level` were given.

## 2.0.0 - 2026-03-23

- Initial public release
