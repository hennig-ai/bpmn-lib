# Changelog

## 5.1.0 - 2026-12-22

### Changed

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
