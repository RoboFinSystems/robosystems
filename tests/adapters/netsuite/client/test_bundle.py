"""Credential sources built from a connection's stored bundle."""

from __future__ import annotations

import pytest

from robosystems.adapters.netsuite.client import (
  M2MCredentials,
  TbaCredentials,
  credentials_from_bundle,
)

ACCOUNT = "1234567_SB1"


@pytest.mark.unit
class TestCredentialsFromBundle:
  def test_m2m_is_the_default(self, rsa_key_pair):
    creds = credentials_from_bundle(
      ACCOUNT,
      {
        "client_id": "client-fake",
        "certificate_id": "cert-fake",
        "private_key": rsa_key_pair[0],
        "scopes": "rest_webservices, suite_analytics",
      },
    )
    assert isinstance(creds, M2MCredentials)
    assert creds.account_id == ACCOUNT
    assert creds._scopes == ("rest_webservices", "suite_analytics")

  def test_tba(self):
    creds = credentials_from_bundle(
      "1234567-sb1",
      {
        "auth_type": "TBA",
        "consumer_key": "ck",
        "consumer_secret": "cs",
        "token_id": "tk",
        "token_secret": "ts",
      },
    )
    assert isinstance(creds, TbaCredentials)
    assert creds.account_id == ACCOUNT

  def test_missing_fields_are_named_without_values(self):
    with pytest.raises(ValueError) as caught:
      credentials_from_bundle(
        ACCOUNT, {"auth_type": "tba", "consumer_key": "ck-secret-value"}
      )
    message = str(caught.value)
    assert "consumer_secret, token_id, token_secret" in message
    assert "ck-secret-value" not in message

  def test_unknown_auth_type(self):
    with pytest.raises(ValueError, match="Unknown NetSuite auth_type 'oauth1'"):
      credentials_from_bundle(ACCOUNT, {"auth_type": "oauth1"})
