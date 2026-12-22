"""Exceptions of bpmn_lib.

Kept in a module of its own without imports, so that every layer can raise them —
the navigator included, which bpmn_lib.validation itself depends on.
"""


class BPMNValidationError(Exception):
    """Raised when a BPMN model is invalid.

    Covers every error that lies in the model, not in the library or its configuration:
    the structure of the model file (e.g. an interrupted table), the schema constraints
    (keys, NOT NULL, value domains), the element hierarchy, and the rule catalogue.
    Errors in the schema, hierarchy or rule files themselves are not model errors and are
    not raised as BPMNValidationError.
    """
