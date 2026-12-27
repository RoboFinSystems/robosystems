"""Tests for the free-text account field helpers."""

import pytest

from robosystems.security.input_validation import sanitize_string, validate_email


class TestSanitizeString:
  def test_plain_text_is_unchanged(self):
    assert sanitize_string("hello world") == "hello world"

  @pytest.mark.parametrize(
    "typed",
    ["O'Brien", "Smith & Sons", 'Ana "AJ" Diaz', "Zoë Müller", "50% off; q3"],
  )
  def test_text_is_stored_as_typed(self, typed):
    assert sanitize_string(typed) == typed

  def test_no_html_entities_are_written(self):
    assert "&" not in sanitize_string('it\'s a "test"')

  def test_angle_brackets_are_removed(self):
    cleaned = sanitize_string("hello<script>alert('x')</script>world")
    assert cleaned == "helloscriptalert('x')/scriptworld"

  def test_control_characters_are_removed(self):
    assert sanitize_string("a\0b\r\nc\td\x1be") == "abcde"

  @pytest.mark.parametrize(
    "hidden",
    ["\u202e", "\u202a", "\u2066", "\u2069", "\u200b", "\u2060", "\ufeff"],
  )
  def test_invisible_formatting_characters_are_removed(self, hidden):
    assert sanitize_string(f"ad{hidden}min") == "admin"

  @pytest.mark.parametrize("joiner", ["\u200c", "\u200d"])
  def test_zero_width_joiners_are_kept(self, joiner):
    assert sanitize_string(f"a{joiner}b") == f"a{joiner}b"

  def test_surrounding_whitespace_is_trimmed(self):
    assert sanitize_string("  hello  ") == "hello"

  def test_the_result_never_exceeds_max_length(self):
    assert sanitize_string("a" * 2000, max_length=10) == "a" * 10
    assert len(sanitize_string("'" * 200, max_length=100)) == 100

  def test_the_cap_does_not_leave_trailing_whitespace(self):
    assert sanitize_string("abc   def", max_length=5) == "abc"

  def test_empty_string(self):
    assert sanitize_string("") == ""


class TestValidateEmail:
  """Tests for validate_email."""

  @pytest.mark.parametrize(
    "email",
    [
      "user@example.com",
      "user.name@example.com",
      "user+tag@example.com",
      "user@sub.domain.com",
      "user123@example.co.uk",
    ],
  )
  def test_valid_emails(self, email):
    assert validate_email(email) is True

  @pytest.mark.parametrize(
    "email",
    [
      "",
      "not-an-email",
      "@example.com",
      "user@",
      "user@.com",
      "user@com",
      "user @example.com",
    ],
  )
  def test_invalid_emails(self, email):
    assert validate_email(email) is False

  def test_email_too_long(self):
    # 246 + "@test.com" (9) = 255 chars, exceeds 254 limit
    long_email = "a" * 246 + "@test.com"
    assert len(long_email) == 255
    assert validate_email(long_email) is False
