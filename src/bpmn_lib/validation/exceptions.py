"""Exceptions for the BPMN validation subsystem.

BPMNValidationError lives in bpmn_lib.exceptions so that the navigator can raise it
without importing this package (which imports the navigator). It is re-exported here
for existing imports such as `from bpmn_lib.validation import BPMNValidationError`.
"""

from bpmn_lib.exceptions import BPMNValidationError

__all__ = ["BPMNValidationError"]
