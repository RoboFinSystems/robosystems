"""The NetSuite connection provider: credentials from the
deployment, the connect-time check against a fake account, sync dispatch and
registration."""

from unittest.mock import AsyncMock, Mock, patch

import pytest
from fastapi import HTTPException
from pydantic import ValidationError

from robosystems.adapters.netsuite.client import NetSuiteClient, TbaCredentials
from robosystems.adapters.netsuite.credentials import (
  NetSuiteNotConfiguredError,
  env_bundle,
  field_defaults,
  resolve_bundle,
  stored_bundle,
  sync_settings,
)
from robosystems.models.api.graphs.connections import (
  CreateConnectionRequest,
  NetSuiteConnectionConfig,
)
from robosystems.models.core.connection.connection import (
  WritePolicy,
  default_write_policy_for_provider,
)
from robosystems.operations.providers import netsuite_provider
from robosystems.operations.providers.netsuite_provider import (
  cleanup_netsuite_connection,
  create_netsuite_connection,
  probe_account,
  sync_netsuite_connection,
)
from tests.adapters.netsuite.fake_netsuite import FakeNetSuite, TbaSecrets
from tests.adapters.netsuite.fake_suiteql import synthetic_books

MODULE = "robosystems.operations.providers.netsuite_provider"
CREDENTIALS = "robosystems.adapters.netsuite.credentials"
ACCOUNT_ID = "1234567_SB1"
TBA = TbaSecrets("ck-fake", "cs-fake", "tk-fake", "ts-fake")
TBA_BUNDLE = {
  "auth_type": "tba",
  "consumer_key": TBA.consumer_key,
  "consumer_secret": TBA.consumer_secret,
  "token_id": TBA.token_id,
  "token_secret": TBA.token_secret,
}


def _env(**values) -> Mock:
  env = Mock()
  for name in (
    "NETSUITE_CLIENT_ID",
    "NETSUITE_CERTIFICATE_ID",
    "NETSUITE_PRIVATE_KEY",
    "NETSUITE_CONSUMER_KEY",
    "NETSUITE_CONSUMER_SECRET",
    "NETSUITE_TOKEN_ID",
    "NETSUITE_TOKEN_SECRET",
    "NETSUITE_OAUTH_CLIENT_ID",
  ):
    setattr(env, name, "")
  env.NETSUITE_AUTH_TYPE = "m2m"
  for name, value in values.items():
    setattr(env, name, value)
  return env


@pytest.fixture
def books() -> FakeNetSuite:
  db = synthetic_books({"dual": (("dummy",), [("X",)])})
  return FakeNetSuite(ACCOUNT_ID, tba=TBA, suiteql_db=db)


@pytest.fixture
def fake_client(books: FakeNetSuite):
  """Point the provider's client at the fake account."""

  def open_client(account_id, bundle):
    credentials = TbaCredentials(
      account_id,
      consumer_key=bundle["consumer_key"],
      consumer_secret=bundle["consumer_secret"],
      token_id=bundle["token_id"],
      token_secret=bundle["token_secret"],
    )
    return NetSuiteClient(credentials, http=books.client(), sleep=lambda _: None)

  with patch(f"{MODULE}._open_client", side_effect=open_client):
    yield books


@pytest.mark.unit
class TestEnvBundle:
  def test_m2m_names_the_missing_variables_and_no_value(self):
    env = _env(NETSUITE_CLIENT_ID="client-secret-ish")
    with patch(f"{CREDENTIALS}.env", env):
      with pytest.raises(NetSuiteNotConfiguredError) as caught:
        env_bundle()
    message = str(caught.value)
    assert "NETSUITE_CERTIFICATE_ID" in message
    assert "NETSUITE_PRIVATE_KEY" in message
    assert "client-secret-ish" not in message

  def test_m2m_key_newlines_are_unescaped(self):
    env = _env(
      NETSUITE_CLIENT_ID="cid",
      NETSUITE_CERTIFICATE_ID="cert",
      NETSUITE_PRIVATE_KEY="-----BEGIN-----\\nabc\\n-----END-----",
    )
    with patch(f"{CREDENTIALS}.env", env):
      bundle = env_bundle()
    assert bundle["auth_type"] == "m2m"
    assert bundle["private_key"] == "-----BEGIN-----\nabc\n-----END-----"

  def test_tba(self):
    env = _env(
      NETSUITE_AUTH_TYPE="TBA",
      NETSUITE_CONSUMER_KEY="ck",
      NETSUITE_CONSUMER_SECRET="cs",
      NETSUITE_TOKEN_ID="tk",
      NETSUITE_TOKEN_SECRET="ts",
    )
    with patch(f"{CREDENTIALS}.env", env):
      assert env_bundle() == {
        "auth_type": "tba",
        "consumer_key": "ck",
        "consumer_secret": "cs",
        "token_id": "tk",
        "token_secret": "ts",
      }

  def test_an_unknown_auth_type(self):
    with patch(f"{CREDENTIALS}.env", _env(NETSUITE_AUTH_TYPE="oauth1")):
      with pytest.raises(NetSuiteNotConfiguredError, match="m2m or tba"):
        env_bundle()


@pytest.mark.unit
class TestStoredBundle:
  def test_holds_no_secret(self):
    stored = stored_bundle({"subsidiary_id": "2", "accounting_book_id": ""})
    assert stored == {
      "credential_source": "env",
      "sync_config": {"subsidiary_id": "2", "accounting_book_id": ""},
    }
    assert sync_settings(stored) == {"subsidiary_id": "2", "accounting_book_id": ""}

  def test_an_env_bundle_resolves_to_the_deployments(self):
    with patch(f"{CREDENTIALS}.env_bundle", return_value=TBA_BUNDLE):
      assert resolve_bundle(stored_bundle({})) == TBA_BUNDLE

  def test_a_bundle_carrying_its_own_secrets_is_refused(self):
    with pytest.raises(NetSuiteNotConfiguredError, match="no usable credential"):
      resolve_bundle(TBA_BUNDLE)


@pytest.mark.unit
class TestProbe:
  def test_names_the_top_subsidiary(self, fake_client):
    assert probe_account(ACCOUNT_ID, TBA_BUNDLE) == "Example Holdings"

  def test_an_unreadable_subsidiary_table_still_proves_the_credentials(
    self, fake_client
  ):
    fake_client.suiteql_db.drop("subsidiary")
    assert probe_account(ACCOUNT_ID, TBA_BUNDLE) is None

  def test_refused_credentials_raise(self, fake_client):
    from robosystems.adapters.netsuite.client import NetSuiteAuthError

    bundle = {**TBA_BUNDLE, "token_secret": "wrong"}
    with pytest.raises(NetSuiteAuthError):
      probe_account(ACCOUNT_ID, bundle)


ENV_FLAG = f"{MODULE}.env.NETSUITE_ENV_CREDENTIAL_CONNECTIONS_ENABLED"


def _config(**overrides) -> NetSuiteConnectionConfig:
  return NetSuiteConnectionConfig(
    **{"account_id": ACCOUNT_ID, "credential_source": "env", **overrides}
  )


@pytest.mark.unit
class TestCreate:
  @pytest.mark.asyncio
  async def test_connects_at_once_and_stores_no_secret(self, fake_client):
    create = AsyncMock(return_value={"connection_id": "conn_ns"})
    dispatch = AsyncMock()
    with (
      patch(ENV_FLAG, True),
      patch(f"{MODULE}.env_bundle", return_value=TBA_BUNDLE),
      patch(f"{MODULE}.ConnectionService.create_connection", create),
      patch(f"{MODULE}._dispatch_first_sync", dispatch),
    ):
      connection_id = await create_netsuite_connection(
        "kg_test", _config(subsidiary_id="2"), "user_1", "kg_test", Mock()
      )

    assert connection_id == "conn_ns"
    kwargs = create.call_args.kwargs
    assert kwargs["provider"] == "netsuite"
    assert kwargs["metadata"] == {
      "status": "connected",
      "realm_id": ACCOUNT_ID,
      "entity_name": "Example Holdings",
    }
    assert kwargs["credentials"] == {
      "credential_source": "env",
      "sync_config": {
        "subsidiary_id": "2",
        "accounting_book_id": "",
        "journal_fields": {},
        "line_fields": {},
      },
    }
    dispatch.assert_awaited_once_with("kg_test", "conn_ns", "user_1")

  @pytest.mark.asyncio
  async def test_refused_credentials_are_a_400_and_store_nothing(self, fake_client):
    create = AsyncMock()
    with (
      patch(ENV_FLAG, True),
      patch(f"{MODULE}.env_bundle", return_value={**TBA_BUNDLE, "token_secret": "x"}),
      patch(f"{MODULE}.ConnectionService.create_connection", create),
    ):
      with pytest.raises(HTTPException) as caught:
        await create_netsuite_connection(
          "kg_test", _config(), "user_1", "kg_test", Mock()
        )
    assert caught.value.status_code == 400
    assert "x" not in str(caught.value.detail).split()
    create.assert_not_awaited()

  @pytest.mark.asyncio
  async def test_the_deployments_credentials_are_refused_unless_enabled(
    self, fake_client
  ):
    create = AsyncMock()
    with (
      patch(ENV_FLAG, False),
      patch(f"{MODULE}.env_bundle", return_value=TBA_BUNDLE) as bundle,
      patch(f"{MODULE}.ConnectionService.create_connection", create),
    ):
      with pytest.raises(ValueError, match="not enabled"):
        await create_netsuite_connection(
          "kg_test", _config(), "user_1", "kg_test", Mock()
        )
    bundle.assert_not_called()
    create.assert_not_awaited()

  @pytest.mark.asyncio
  async def test_sign_in_is_the_default_and_waits_for_the_user(self):
    create = AsyncMock(return_value={"connection_id": "conn_ns"})
    dispatch = AsyncMock()
    env = _env(NETSUITE_OAUTH_CLIENT_ID="public-client")
    with (
      patch(f"{CREDENTIALS}.env", env),
      patch(f"{MODULE}.ConnectionService.create_connection", create),
      patch(f"{MODULE}._dispatch_first_sync", dispatch),
      patch(f"{MODULE}._open_client") as open_client,
    ):
      connection_id = await create_netsuite_connection(
        "kg_test",
        NetSuiteConnectionConfig(account_id=ACCOUNT_ID, subsidiary_id="2"),
        "user_1",
        "kg_test",
        Mock(),
      )

    assert connection_id == "conn_ns"
    kwargs = create.call_args.kwargs
    assert kwargs["metadata"] == {"status": "pending_oauth", "realm_id": ACCOUNT_ID}
    assert kwargs["credentials"] == {
      "credential_source": "oauth",
      "client_id": "public-client",
      "sync_config": {
        "subsidiary_id": "2",
        "accounting_book_id": "",
        "journal_fields": {},
        "line_fields": {},
      },
    }
    open_client.assert_not_called()
    dispatch.assert_not_awaited()

  @pytest.mark.asyncio
  async def test_sign_in_without_an_account_leaves_it_to_the_callback(self):
    create = AsyncMock(return_value={"connection_id": "conn_ns"})
    env = _env(NETSUITE_OAUTH_CLIENT_ID="public-client")
    with (
      patch(f"{CREDENTIALS}.env", env),
      patch(f"{MODULE}.ConnectionService.create_connection", create),
      patch(f"{MODULE}._open_client") as open_client,
    ):
      await create_netsuite_connection(
        "kg_test", NetSuiteConnectionConfig(), "user_1", "kg_test", Mock()
      )

    assert create.call_args.kwargs["metadata"] == {
      "status": "pending_oauth",
      "realm_id": None,
    }
    open_client.assert_not_called()

  @pytest.mark.asyncio
  async def test_the_field_defaults_are_kept_with_the_connection(self):
    create = AsyncMock(return_value={"connection_id": "conn_ns"})
    with (
      patch(f"{CREDENTIALS}.env", _env(NETSUITE_OAUTH_CLIENT_ID="public-client")),
      patch(f"{MODULE}.ConnectionService.create_connection", create),
    ):
      await create_netsuite_connection(
        "kg_test",
        NetSuiteConnectionConfig(
          account_id=ACCOUNT_ID,
          journal_fields={"cseg_region": "4"},
          line_fields={"cseg_region": "4", "department": "12"},
        ),
        "user_1",
        "kg_test",
        Mock(),
      )

    stored = create.call_args.kwargs["credentials"]
    assert field_defaults(stored) == (
      {"cseg_region": "4"},
      {"cseg_region": "4", "department": "12"},
    )
    # The sync's own settings don't carry them.
    assert sync_settings(stored) == {"subsidiary_id": "", "accounting_book_id": ""}

  @pytest.mark.asyncio
  async def test_a_connection_may_name_its_own_integration(self):
    create = AsyncMock(return_value={"connection_id": "conn_ns"})
    with (
      patch(f"{CREDENTIALS}.env", _env(NETSUITE_OAUTH_CLIENT_ID="")),
      patch(f"{MODULE}.ConnectionService.create_connection", create),
    ):
      await create_netsuite_connection(
        "kg_test",
        NetSuiteConnectionConfig(account_id=ACCOUNT_ID, client_id="own-client"),
        "user_1",
        "kg_test",
        Mock(),
      )
    assert create.call_args.kwargs["credentials"]["client_id"] == "own-client"

  @pytest.mark.asyncio
  async def test_sign_in_without_a_client_id_is_refused(self):
    create = AsyncMock()
    with (
      patch(f"{CREDENTIALS}.env", _env(NETSUITE_OAUTH_CLIENT_ID="")),
      patch(f"{MODULE}.ConnectionService.create_connection", create),
    ):
      with pytest.raises(NetSuiteNotConfiguredError, match="NETSUITE_OAUTH_CLIENT_ID"):
        await create_netsuite_connection(
          "kg_test",
          NetSuiteConnectionConfig(account_id=ACCOUNT_ID),
          "user_1",
          "kg_test",
          Mock(),
        )
    create.assert_not_awaited()

  @pytest.mark.asyncio
  async def test_a_deployment_without_secrets_is_refused(self):
    create = AsyncMock()
    with (
      patch(ENV_FLAG, True),
      patch(f"{CREDENTIALS}.env", _env()),
      patch(f"{MODULE}.ConnectionService.create_connection", create),
    ):
      with pytest.raises(NetSuiteNotConfiguredError, match="NETSUITE_CLIENT_ID"):
        await create_netsuite_connection(
          "kg_test", _config(), "user_1", "kg_test", Mock()
        )
    create.assert_not_awaited()


def _connection(**metadata) -> dict:
  return {
    "connection_id": "conn_ns",
    "user_id": "user_1",
    "metadata": {"realm_id": ACCOUNT_ID, **metadata},
  }


@pytest.mark.unit
class TestSync:
  @pytest.mark.asyncio
  async def test_submits_ns_sync_with_one_config_for_every_asset(self):
    submit = Mock(return_value="run_1")
    with (
      patch(
        "robosystems.middleware.sse.dagster_monitor.submit_dagster_job_sync", submit
      ),
      patch(
        f"{MODULE}._stored_sync_settings",
        return_value={"subsidiary_id": "2", "accounting_book_id": ""},
      ),
    ):
      outcome = await sync_netsuite_connection(
        _connection(last_sync="2026-12-01T00:00:00"),
        {"sync_lock_id": "lock_1", "lookback_days": 30},
        "kg_test",
      )

    assert outcome.dispatched and outcome.task_id == "run_1"
    kwargs = submit.call_args.kwargs
    assert kwargs["job_name"] == "ns_sync"
    ops = kwargs["run_config"]["ops"]
    assert set(ops) == {"ns_extract", "ns_transform", "ns_load"}
    config = ops["ns_extract"]["config"]
    assert all(op["config"] == config for op in ops.values())
    assert config == {
      "graph_id": "kg_test",
      "connection_id": "conn_ns",
      "user_id": "user_1",
      "account_id": ACCOUNT_ID,
      "subsidiary_id": "2",
      "accounting_book_id": "",
      "full_rebuild": False,
      "lookback_days": 30,
      "since_date": "",
      "sync_lock_id": "lock_1",
      "unattended": False,
    }

    # The config is exactly what the pipeline's assets accept.
    from robosystems.adapters.netsuite.pipeline.configs import (
      NetSuiteSyncConfig,
    )

    NetSuiteSyncConfig(**config)

  @pytest.mark.asyncio
  async def test_a_first_sync_is_a_full_rebuild(self):
    submit = Mock(return_value="run_1")
    with (
      patch(
        "robosystems.middleware.sse.dagster_monitor.submit_dagster_job_sync", submit
      ),
      patch(f"{MODULE}._stored_sync_settings", return_value={}),
    ):
      await sync_netsuite_connection(_connection(), None, "kg_test")
    config = submit.call_args.kwargs["run_config"]["ops"]["ns_load"]["config"]
    assert config["full_rebuild"] is True

  @pytest.mark.asyncio
  async def test_an_account_id_is_required(self):
    with pytest.raises(ValueError, match="account id"):
      await sync_netsuite_connection(
        {"connection_id": "conn_ns", "metadata": {}}, None, "kg_test"
      )

  @pytest.mark.asyncio
  async def test_cleanup_has_nothing_to_revoke_on_the_deployments_credentials(
    self,
  ):
    creds = Mock()
    creds.get_credentials.return_value = stored_bundle({})
    revoke = Mock()
    with (
      patch(
        "robosystems.models.core.ConnectionCredentials.get_by_connection_id",
        return_value=creds,
      ),
      patch(f"{MODULE}.revoke_grant", revoke),
    ):
      await cleanup_netsuite_connection(_connection(), "kg")
    revoke.assert_not_called()

  @pytest.mark.asyncio
  async def test_cleanup_revokes_a_users_grant(self):
    creds = Mock()
    creds.get_credentials.return_value = {
      "credential_source": "oauth",
      "client_id": "public-client",
      "access_token": "a",
      "refresh_token": "r",
      "expires_at": "2026-12-08T00:00:00+00:00",
    }
    revoke = Mock(return_value=True)
    with (
      patch(
        "robosystems.models.core.ConnectionCredentials.get_by_connection_id",
        return_value=creds,
      ),
      patch(f"{MODULE}.revoke_grant", revoke),
    ):
      await cleanup_netsuite_connection(_connection(), "kg")
    account_id, grant = revoke.call_args.args
    assert account_id == ACCOUNT_ID
    assert (grant.client_id, grant.refresh_token) == ("public-client", "r")


@pytest.mark.unit
class TestRegistrationAndModels:
  def test_registered_when_enabled(self):
    from tests.operations.providers.test_registry import (
      _build_registry,
      _make_mock_env,
    )

    registry = _build_registry(_make_mock_env(netsuite_enabled=True))
    entry = registry._providers["netsuite"]
    assert entry["create"] is create_netsuite_connection
    assert entry["sync"] is sync_netsuite_connection
    assert entry["config_class"] is NetSuiteConnectionConfig

  def test_absent_when_disabled(self):
    from tests.operations.providers.test_registry import (
      _make_mock_env,
      _registry_context,
    )

    with _registry_context(_make_mock_env(netsuite_enabled=False)) as (registry, _):
      with pytest.raises(ValueError, match="NetSuite provider is not enabled"):
        registry.get_provider("netsuite")

  def test_a_netsuite_connection_needs_its_config(self):
    with pytest.raises(ValidationError, match="netsuite_config is required"):
      CreateConnectionRequest(provider="netsuite", netsuite_config=None)
    request = CreateConnectionRequest(
      provider="netsuite", netsuite_config=_config(accounting_book_id="1")
    )
    assert request.netsuite_config is not None

  def test_sign_in_may_leave_the_account_to_the_user(self):
    config = NetSuiteConnectionConfig()
    assert config.account_id is None
    assert config.credential_source == "oauth"

  def test_the_deployments_credentials_need_an_account(self):
    with pytest.raises(ValidationError, match="account_id is required"):
      NetSuiteConnectionConfig(credential_source="env")

  def test_the_account_id_takes_netsuites_spelling(self):
    assert _config(account_id="1234567-sb1").account_id == "1234567_SB1"
    with pytest.raises(ValidationError, match="Not a NetSuite account id"):
      _config(account_id="a-b-c")

  def test_the_config_takes_ids_only(self):
    with pytest.raises(ValidationError):
      _config(account_id="123 OR 1=1")
    with pytest.raises(ValidationError):
      _config(subsidiary_id="1; DROP")

  def test_field_defaults_take_script_ids_and_internal_ids(self):
    config = _config(
      journal_fields={"cseg_region": "4"}, line_fields={"department": "12"}
    )
    assert config.journal_fields == {"cseg_region": "4"}
    assert config.line_fields == {"department": "12"}
    with pytest.raises(ValidationError):
      _config(line_fields={"cseg fund": "4"})
    with pytest.raises(ValidationError):
      _config(line_fields={"cseg_region": "North"})

  def test_field_defaults_cant_replace_what_the_write_back_sets(self):
    for name in ("account", "Debit", "subsidiary", "tranDate", "approved"):
      with pytest.raises(ValidationError, match="set by the write-back"):
        _config(line_fields={name: "1"})

  def test_netsuite_is_mirrored_until_write_back(self):
    assert default_write_policy_for_provider("netsuite") == WritePolicy.SHADOW.value

  def test_the_module_names_its_provider(self):
    assert netsuite_provider.PROVIDER == "netsuite"
