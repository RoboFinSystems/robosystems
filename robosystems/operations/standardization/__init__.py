"""Standardization core: a report's lines into a target framework's lines.

Pure code with no model call, no session and no graph. Report lines, a target
and answers go in; decisions and candidates come out. Whatever answers the
questions is the caller's: the SEC enrichment asks a decision model over public
filings, and an operator on a tenant graph asks the models registered there.
"""

from robosystems.operations.standardization.leftover import (
  Leftover,
  leftovers,
  settled,
)
from robosystems.operations.standardization.overrides import Verdict, adjusted, judge
from robosystems.operations.standardization.per_share import PerShare, per_share
from robosystems.operations.standardization.questions import (
  QUESTION_VERSION,
  build_questions,
  build_state,
  option_name,
  read_answers,
)
from robosystems.operations.standardization.report_lines import (
  face_lines,
  face_spans,
  per_share_lines,
  statement_of,
)
from robosystems.operations.standardization.resolve import (
  Thresholds,
  candidates,
  resolve,
)
from robosystems.operations.standardization.types import (
  Adjustment,
  Answer,
  Candidate,
  Decision,
  Override,
  PerShareLine,
  ReportLine,
  Target,
  TargetLine,
)

__all__ = [
  "QUESTION_VERSION",
  "Adjustment",
  "Answer",
  "Candidate",
  "Decision",
  "Leftover",
  "Override",
  "PerShare",
  "PerShareLine",
  "ReportLine",
  "Target",
  "TargetLine",
  "Thresholds",
  "Verdict",
  "adjusted",
  "build_questions",
  "build_state",
  "candidates",
  "face_lines",
  "face_spans",
  "judge",
  "leftovers",
  "option_name",
  "per_share",
  "per_share_lines",
  "read_answers",
  "resolve",
  "settled",
  "statement_of",
]
