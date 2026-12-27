"""Validation and normalisation of the free-text account fields."""

import re
import unicodedata

_ANGLE_BRACKETS = re.compile(r"[<>]")
# Invisible characters that change how a name reads without showing: the
# bidirectional embedding, override and isolate controls, the zero-width space,
# the word joiner and the byte-order mark. The zero-width joiners stay, because
# Persian and Indic names and joined emoji are written with them.
_INVISIBLE_FORMATTING = re.compile("[\u202a-\u202e\u2066-\u2069\u200b\u2060\ufeff]")


def sanitize_string(value: str, max_length: int = 1000) -> str:
  """Normalise a free-text field for storage: drop control characters,
  invisible formatting characters and angle brackets, trim, and cap at
  ``max_length``.

  Not HTML-escaped: the text is stored as typed and each renderer encodes on
  output. Escaping here would store entities (``O&#x27;Brien``) that every
  renderer then shows literally.
  """
  value = "".join(ch for ch in value if unicodedata.category(ch) != "Cc")
  value = _INVISIBLE_FORMATTING.sub("", value)
  value = _ANGLE_BRACKETS.sub("", value)
  return value.strip()[:max_length].rstrip()


def validate_email(email: str) -> bool:
  """Validate email format and enforce the 254-character RFC limit."""
  pattern = r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$"
  return bool(re.match(pattern, email)) and len(email) <= 254
