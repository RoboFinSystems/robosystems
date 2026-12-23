"""Operator implementations; importing this module registers them."""

from robosystems.config import env
from robosystems.operations.operators.implementations import analyst, author
from robosystems.operations.operators.implementations.mapping import operator as mapping

__all__ = ["analyst", "author", "mapping"]

# Registered only where the investor surface is on, so a ledger-only
# deployment does not list an operator it cannot run.
if env.ROBOINVESTOR_ENABLED:
  from robosystems.operations.operators.implementations import (
    report_reader,  # noqa: F401
    standardize,  # noqa: F401
  )
