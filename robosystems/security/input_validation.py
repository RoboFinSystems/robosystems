"""Validation and normalisation of the free-text account fields."""

import re
import unicodedata

_ANGLE_BRACKETS = re.compile(r"[<>]")


def sanitize_string(value: str, max_length: int = 1000) -> str:
  """Normalise a free-text field for storage: drop control characters and
  angle brackets, trim, and cap at ``max_length``.

  Not HTML-escaped: the text is stored as typed and each renderer encodes on
  output. Escaping here would store entities (``O&#x27;Brien``) that every
  renderer then shows literally.
  """
  value = "".join(ch for ch in value if unicodedata.category(ch) != "Cc")
  value = _ANGLE_BRACKETS.sub("", value)
  return value.strip()[:max_length].rstrip()


def validate_email(email: str) -> bool:
  """Validate email format and enforce the 254-character RFC limit."""
  pattern = r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$"
  return bool(re.match(pattern, email)) and len(email) <= 254
