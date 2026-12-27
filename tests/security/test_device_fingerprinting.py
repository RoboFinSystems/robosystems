"""Device fingerprinting tests."""

from unittest.mock import MagicMock

from robosystems.security.device_fingerprinting import (
  create_device_hash,
  extract_device_fingerprint,
)


class TestExtractDeviceFingerprint:
  """Tests for extract_device_fingerprint."""

  def _make_request(self, headers: dict | None = None):
    request = MagicMock()
    _headers = headers or {}
    request.headers.get = lambda key, default="": _headers.get(key, default)
    return request

  def test_extracts_user_agent(self):
    request = self._make_request({"user-agent": "Mozilla/5.0"})
    fp = extract_device_fingerprint(request)
    assert fp["user_agent"] == "Mozilla/5.0"

  def test_extracts_accept_language(self):
    request = self._make_request({"accept-language": "en-US,en;q=0.9"})
    fp = extract_device_fingerprint(request)
    assert fp["accept_language"] == "en-US,en;q=0.9"

  def test_extracts_accept_encoding(self):
    request = self._make_request({"accept-encoding": "gzip, deflate, br"})
    fp = extract_device_fingerprint(request)
    assert fp["accept_encoding"] == "gzip, deflate, br"

  def test_extracts_client_hints(self):
    request = self._make_request(
      {
        "sec-ch-ua": '"Chromium";v="124"',
        "sec-ch-ua-platform": '"macOS"',
      }
    )
    fp = extract_device_fingerprint(request)
    assert fp["sec_ch_ua"] == '"Chromium";v="124"'
    assert fp["sec_ch_ua_platform"] == '"macOS"'

  def test_defaults_to_empty_strings(self):
    request = self._make_request()
    fp = extract_device_fingerprint(request)
    assert fp["user_agent"] == ""
    assert fp["accept_language"] == ""
    assert fp["accept_encoding"] == ""
    assert fp["sec_ch_ua"] == ""
    assert fp["sec_ch_ua_platform"] == ""

  def test_returns_all_expected_keys(self):
    request = self._make_request()
    fp = extract_device_fingerprint(request)
    expected_keys = {
      "user_agent",
      "accept_language",
      "accept_encoding",
      "sec_ch_ua",
      "sec_ch_ua_platform",
    }
    assert set(fp.keys()) == expected_keys


class TestCreateDeviceHash:
  """Tests for create_device_hash."""

  def test_returns_hex_string(self):
    fp = {"user_agent": "test", "accept_language": "en"}
    result = create_device_hash(fp)
    assert isinstance(result, str)
    assert len(result) == 64  # SHA256 hex digest

  def test_deterministic(self):
    fp = {"user_agent": "Mozilla/5.0", "accept_language": "en"}
    assert create_device_hash(fp) == create_device_hash(fp)

  def test_order_independent(self):
    fp1 = {"b": "2", "a": "1"}
    fp2 = {"a": "1", "b": "2"}
    assert create_device_hash(fp1) == create_device_hash(fp2)

  def test_different_fingerprints_different_hashes(self):
    fp1 = {"user_agent": "Chrome"}
    fp2 = {"user_agent": "Firefox"}
    assert create_device_hash(fp1) != create_device_hash(fp2)
