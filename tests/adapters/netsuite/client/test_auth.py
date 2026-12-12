"""The NetSuite signers: fixed known-answer vectors, then each credential source
against the fake account."""

from __future__ import annotations

import jwt
import pytest

from robosystems.adapters.netsuite.client.auth import (
  M2MCredentials,
  NetSuiteAuthError,
  TbaCredentials,
  account_host,
  account_realm,
  hmac_sha256_signature,
  is_sandbox,
  percent_encode,
  signature_base_string,
  tba_authorization_header,
)
from tests.adapters.netsuite.conftest import ACCOUNT_ID, Clock
from tests.adapters.netsuite.fake_netsuite import FakeNetSuite

# The base string of RFC 5849 section 3.4.1.1's worked example. Its query and
# form pairs carry an encoded ``=``, a space, an ``@``, a repeated key and an
# empty value.
RFC5849_PAIRS = [
  ("b5", "=%3D"),
  ("a3", "a"),
  ("c@", ""),
  ("a2", "r b"),
  ("c2", ""),
  ("a3", "2 q"),
  ("oauth_consumer_key", "9djdj82h48djs9d2"),
  ("oauth_token", "kkk9d7dh3k39sjv7"),
  ("oauth_signature_method", "HMAC-SHA1"),
  ("oauth_timestamp", "137131201"),
  ("oauth_nonce", "7d8f3e4a"),
]
RFC5849_BASE = (
  "POST&http%3A%2F%2Fexample.com%2Frequest&a2%3Dr%2520b%26a3%3D2%2520q"
  "%26a3%3Da%26b5%3D%253D%25253D%26c%2540%3D%26c2%3D%26oauth_consumer_key"
  "%3D9djdj82h48djs9d2%26oauth_nonce%3D7d8f3e4a%26oauth_signature_method"
  "%3DHMAC-SHA1%26oauth_timestamp%3D137131201%26oauth_token%3Dkkk9d7dh3k39sjv7"
)

# A fixed HMAC-SHA256 vector with dummy credentials. The query carries
# ``' ( ) !`` and spaces, where encoders disagree. The expected base string
# and signature come from oauthlib's RFC 5849 signer, independently of this
# code.
VECTOR = {
  "method": "GET",
  "url": (
    "https://1234567-sb1.suitetalk.api.netsuite.com"
    "/services/rest/record/v1/journalentry"
  ),
  "query": [
    ("limit", "5"),
    ("q", "memo CONTAIN 'Year-end (draft)!'"),
  ],
  "realm": "1234567_SB1",
  "consumer_key": "ck-dummy",
  "consumer_secret": "cs-dummy",
  "token_id": "tk-dummy",
  "token_secret": "ts-dummy",
  "nonce": "n0nce42",
  "timestamp": "1767225600",
}
VECTOR_BASE = (
  "GET&https%3A%2F%2F1234567-sb1.suitetalk.api.netsuite.com%2Fservices%2Frest"
  "%2Frecord%2Fv1%2Fjournalentry&limit%3D5%26oauth_consumer_key%3Dck-dummy"
  "%26oauth_nonce%3Dn0nce42%26oauth_signature_method%3DHMAC-SHA256"
  "%26oauth_timestamp%3D1767225600%26oauth_token%3Dtk-dummy%26oauth_version"
  "%3D1.0%26q%3Dmemo%2520CONTAIN%2520%2527Year-end%2520%2528draft%2529%2521%2527"
)
VECTOR_SIGNATURE = "UNPz3VOvWqXu2DMqviBXP/wqoKJHTB4PTN8vnkDqlIE="
VECTOR_HEADER = (
  'OAuth realm="1234567_SB1", oauth_consumer_key="ck-dummy", '
  'oauth_token="tk-dummy", oauth_nonce="n0nce42", oauth_timestamp="1767225600", '
  'oauth_signature_method="HMAC-SHA256", oauth_version="1.0", '
  'oauth_signature="UNPz3VOvWqXu2DMqviBXP%2FwqoKJHTB4PTN8vnkDqlIE%3D"'
)


@pytest.mark.unit
class TestEncodingAndAccountIds:
  def test_percent_encode_follows_rfc3986(self):
    assert percent_encode("O'Brien (test)!*") == "O%27Brien%20%28test%29%21%2A"
    assert percent_encode("a-b.c_d~e") == "a-b.c_d~e"
    assert percent_encode("a/b+c=d&e") == "a%2Fb%2Bc%3Dd%26e"
    assert percent_encode("é") == "%C3%A9"

  @pytest.mark.parametrize(
    ("given", "realm", "host", "sandbox"),
    [
      ("1234567", "1234567", "1234567", False),
      ("1234567_SB1", "1234567_SB1", "1234567-sb1", True),
      ("1234567-sb1", "1234567_SB1", "1234567-sb1", True),
      (" tstdrv1234567 ", "TSTDRV1234567", "tstdrv1234567", False),
    ],
  )
  def test_account_id_spellings(self, given, realm, host, sandbox):
    assert account_realm(given) == realm
    assert account_host(given) == host
    assert is_sandbox(given) is sandbox

  @pytest.mark.parametrize("bad", ["", "12 34", "1234567.sb1", "acct/1", "1_2_3"])
  def test_account_id_rejects_anything_else(self, bad):
    with pytest.raises(ValueError):
      account_realm(bad)


@pytest.mark.unit
class TestTbaSignature:
  def test_base_string_matches_rfc5849_example(self):
    assert (
      signature_base_string("post", "HTTP://Example.com:80/request", RFC5849_PAIRS)
      == RFC5849_BASE
    )

  def test_base_string_matches_fixed_vector(self):
    oauth = [
      ("oauth_consumer_key", "ck-dummy"),
      ("oauth_token", "tk-dummy"),
      ("oauth_nonce", "n0nce42"),
      ("oauth_timestamp", "1767225600"),
      ("oauth_signature_method", "HMAC-SHA256"),
      ("oauth_version", "1.0"),
    ]
    base = signature_base_string("GET", VECTOR["url"], [*VECTOR["query"], *oauth])
    assert base == VECTOR_BASE
    assert hmac_sha256_signature("cs-dummy", "ts-dummy", base) == VECTOR_SIGNATURE

  def test_header_matches_fixed_vector(self):
    assert tba_authorization_header(**VECTOR) == VECTOR_HEADER

  def test_base_string_keeps_a_non_default_port(self):
    base = signature_base_string("GET", "https://h.example:8443/p", [])
    assert base.startswith("GET&https%3A%2F%2Fh.example%3A8443%2Fp&")

  def test_base_string_refuses_a_url_with_a_query(self):
    with pytest.raises(ValueError):
      signature_base_string("GET", "https://h.example/p?a=1", [])

  def test_each_header_gets_a_fresh_nonce_and_the_current_time(self, clock: Clock):
    creds = TbaCredentials(
      ACCOUNT_ID,
      consumer_key="ck",
      consumer_secret="cs",
      token_id="tk",
      token_secret="ts",
      clock=clock,
    )
    first = creds.authorization("GET", VECTOR["url"], [])
    clock.now += 7
    second = creds.authorization("GET", VECTOR["url"], [])
    assert first != second
    assert f'oauth_timestamp="{int(clock.now)}"' in second
    assert 'realm="1234567_SB1"' in second

  def test_repr_never_shows_secrets(self):
    creds = TbaCredentials(
      ACCOUNT_ID,
      consumer_key="ck-visible?",
      consumer_secret="cs-secret",
      token_id="tk-visible?",
      token_secret="ts-secret",
    )
    assert "secret" not in repr(creds)

  def test_requires_all_four_secrets(self):
    with pytest.raises(ValueError):
      TbaCredentials(
        ACCOUNT_ID,
        consumer_key="ck",
        consumer_secret="",
        token_id="tk",
        token_secret="ts",
      )


@pytest.mark.unit
class TestM2MCredentials:
  def test_assertion_carries_the_claims_netsuite_requires(
    self, m2m_credentials: M2MCredentials, rsa_key_pair, clock: Clock
  ):
    assertion = m2m_credentials.client_assertion()
    header = jwt.get_unverified_header(assertion)
    assert header == {"alg": "PS256", "kid": "cert-fake", "typ": "JWT"}
    claims = jwt.decode(
      assertion,
      rsa_key_pair[1],
      algorithms=["PS256"],
      audience=(
        "https://1234567-sb1.suitetalk.api.netsuite.com"
        "/services/rest/auth/oauth2/v1/token"
      ),
      options={"verify_exp": False, "verify_iat": False},
    )
    assert claims["iss"] == "client-fake"
    assert claims["scope"] == "rest_webservices"
    assert claims["iat"] == int(clock.now)
    assert 0 < claims["exp"] - claims["iat"] < 3600

  def test_token_is_fetched_once_and_reused(
    self, m2m_credentials: M2MCredentials, fake: FakeNetSuite
  ):
    assert m2m_credentials.authorization("GET", "u", []) == "Bearer access-1"
    assert m2m_credentials.authorization("GET", "u", []) == "Bearer access-1"
    assert len(fake.calls("/services/rest/auth/oauth2/v1/token")) == 1

  def test_token_is_replaced_before_it_expires(
    self, m2m_credentials: M2MCredentials, clock: Clock
  ):
    m2m_credentials.authorization("GET", "u", [])
    clock.now += 3600 - 60
    assert m2m_credentials.authorization("GET", "u", []) == "Bearer access-2"

  def test_invalidate_forces_a_new_token(self, m2m_credentials: M2MCredentials):
    m2m_credentials.authorization("GET", "u", [])
    m2m_credentials.invalidate()
    assert m2m_credentials.authorization("GET", "u", []) == "Bearer access-2"

  def test_a_wrong_certificate_is_not_recoverable(
    self, fake: FakeNetSuite, rsa_key_pair, clock: Clock
  ):
    creds = M2MCredentials(
      ACCOUNT_ID,
      client_id="client-fake",
      certificate_id="cert-other",
      private_key=rsa_key_pair[0],
      http=fake.client(),
      clock=clock,
    )
    with pytest.raises(NetSuiteAuthError) as err:
      creds.authorization("GET", "u", [])
    assert err.value.recoverable is False
    assert err.value.code == "invalid_client"

  def test_a_token_endpoint_outage_is_recoverable(
    self, m2m_credentials: M2MCredentials, fake: FakeNetSuite
  ):
    import httpx

    fake.fail_next("/services/rest/auth/oauth2/v1/token", httpx.Response(503))
    with pytest.raises(NetSuiteAuthError) as err:
      m2m_credentials.authorization("GET", "u", [])
    assert err.value.recoverable is True

  def test_an_unreachable_token_endpoint_is_recoverable(
    self, m2m_credentials: M2MCredentials, fake: FakeNetSuite
  ):
    import httpx

    fake.fail_next(
      "/services/rest/auth/oauth2/v1/token", raise_exc=httpx.ConnectError("down")
    )
    with pytest.raises(NetSuiteAuthError) as err:
      m2m_credentials.authorization("GET", "u", [])
    assert err.value.recoverable is True

  @pytest.mark.parametrize(
    "kwargs",
    [
      {"algorithm": "RS256"},
      {"scopes": ("everything",)},
      {"scopes": ()},
      {"client_id": ""},
    ],
  )
  def test_rejects_settings_netsuite_would_refuse(self, rsa_key_pair, kwargs):
    settings = {
      "client_id": "client-fake",
      "certificate_id": "cert-fake",
      "private_key": rsa_key_pair[0],
      **kwargs,
    }
    with pytest.raises(ValueError):
      M2MCredentials(ACCOUNT_ID, **settings)

  def test_repr_never_shows_the_key(self, m2m_credentials: M2MCredentials):
    assert "PRIVATE" not in repr(m2m_credentials)
