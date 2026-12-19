# Changelog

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
