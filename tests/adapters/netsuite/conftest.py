"""Fixtures for the NetSuite client tests: a fake account, its credentials,
and a guard that fails any request reaching a real network transport."""

from __future__ import annotations

from collections.abc import Iterator

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from robosystems.adapters.netsuite.client import (
  M2MCredentials,
  NetSuiteClient,
  TbaCredentials,
)
from tests.adapters.netsuite.fake_netsuite import (
  FakeNetSuite,
  M2MRegistration,
  TbaSecrets,
)

ACCOUNT_ID = "1234567_SB1"
TBA = TbaSecrets("ck-fake", "cs-fake", "tk-fake", "ts-fake")


@pytest.fixture(autouse=True)
def _no_network(monkeypatch: pytest.MonkeyPatch) -> None:
  def refuse(self, request):
    raise AssertionError(f"NetSuite tests must not reach the network: {request.url}")

  monkeypatch.setattr(httpx.HTTPTransport, "handle_request", refuse)


@pytest.fixture(scope="session")
def rsa_key_pair() -> tuple[str, str]:
  key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
  private_pem = key.private_bytes(
    serialization.Encoding.PEM,
    serialization.PrivateFormat.PKCS8,
    serialization.NoEncryption(),
  ).decode()
  public_pem = (
    key.public_key()
    .public_bytes(
      serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    .decode()
  )
  return private_pem, public_pem


class Clock:
  def __init__(self, now: float = 1_800_000_000.0) -> None:
    self.now = now

  def __call__(self) -> float:
    return self.now


@pytest.fixture
def clock() -> Clock:
  return Clock()


@pytest.fixture
def fake(rsa_key_pair: tuple[str, str]) -> FakeNetSuite:
  return FakeNetSuite(
    ACCOUNT_ID,
    tba=TBA,
    m2m=M2MRegistration("client-fake", "cert-fake", rsa_key_pair[1]),
  )


@pytest.fixture
def tba_credentials(clock: Clock) -> TbaCredentials:
  return TbaCredentials(
    ACCOUNT_ID,
    consumer_key=TBA.consumer_key,
    consumer_secret=TBA.consumer_secret,
    token_id=TBA.token_id,
    token_secret=TBA.token_secret,
    clock=clock,
  )


@pytest.fixture
def m2m_credentials(
  fake: FakeNetSuite, rsa_key_pair: tuple[str, str], clock: Clock
) -> M2MCredentials:
  return M2MCredentials(
    ACCOUNT_ID,
    client_id="client-fake",
    certificate_id="cert-fake",
    private_key=rsa_key_pair[0],
    http=fake.client(),
    clock=clock,
  )


@pytest.fixture
def sleeps() -> list[float]:
  return []


@pytest.fixture
def tba_client(
  fake: FakeNetSuite, tba_credentials: TbaCredentials, sleeps: list[float]
) -> Iterator[NetSuiteClient]:
  with NetSuiteClient(tba_credentials, http=fake.client(), sleep=sleeps.append) as c:
    yield c


@pytest.fixture
def m2m_client(
  fake: FakeNetSuite, m2m_credentials: M2MCredentials, sleeps: list[float]
) -> Iterator[NetSuiteClient]:
  with NetSuiteClient(m2m_credentials, http=fake.client(), sleep=sleeps.append) as c:
    yield c
