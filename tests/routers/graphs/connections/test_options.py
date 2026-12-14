"""
Unit tests for the connection options endpoint.

Tests that providers are included or excluded based on feature flags
via robosystems.config.env attributes.
"""

from unittest.mock import MagicMock, patch

import pytest

from robosystems.routers.graphs.connections.options import get_connection_options

OPTIONS_MODULE = "robosystems.routers.graphs.connections.options"

GRAPH_ID = "kg01234567890abcdef"
USER_ID = "usr_test123"


def _make_mock_user(user_id: str = USER_ID):
  user = MagicMock()
  user.id = user_id
  user.email = "test@example.com"
  return user


def _make_mock_env(
  quickbooks_enabled: bool = True,
  external_enabled: bool = True,
  mercury_enabled: bool = False,
  mercury_api_key_enabled: bool = False,
  mercury_oauth_configured: bool = True,
  plaid_enabled: bool = False,
  netsuite_enabled: bool = False,
  netsuite_client_id: str = "ns-client-id",
):
  """Create a mock env object with connection feature flags."""
  mock_env = MagicMock()
  mock_env.CONNECTION_QUICKBOOKS_ENABLED = quickbooks_enabled
  mock_env.CONNECTION_EXTERNAL_ENABLED = external_enabled
  mock_env.CONNECTION_MERCURY_ENABLED = mercury_enabled
  mock_env.MERCURY_API_KEY_CONNECTIONS_ENABLED = mercury_api_key_enabled
  mock_env.MERCURY_CLIENT_ID = "client-id" if mercury_oauth_configured else ""
  mock_env.MERCURY_CLIENT_SECRET = "secret" if mercury_oauth_configured else ""
  mock_env.CONNECTION_PLAID_ENABLED = plaid_enabled
  mock_env.CONNECTION_NETSUITE_ENABLED = netsuite_enabled
  mock_env.NETSUITE_OAUTH_CLIENT_ID = netsuite_client_id
  return mock_env


# ---------------------------------------------------------------------------
# get_connection_options — feature flag combinations
# ---------------------------------------------------------------------------


class TestGetConnectionOptions:
  """Tests for the get_connection_options endpoint."""

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_all_providers_enabled_returns_two_providers(self):
    """All providers enabled → two providers in response."""
    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=True, external_enabled=True)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    assert result.total_providers == 2
    provider_names = [p.provider for p in result.providers]
    assert "external" in provider_names
    assert "quickbooks" in provider_names

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_all_providers_disabled_returns_empty_list(self):
    """All providers disabled → empty providers list."""
    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=False, external_enabled=False)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    assert result.total_providers == 0
    assert result.providers == []

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_only_external_enabled(self):
    """Only external enabled → single external provider in response."""
    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=False, external_enabled=True)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    assert result.total_providers == 1
    assert result.providers[0].provider == "external"

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_only_quickbooks_enabled(self):
    """Only QuickBooks enabled → single QB provider in response."""
    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=True, external_enabled=False)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    assert result.total_providers == 1
    assert result.providers[0].provider == "quickbooks"

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_total_providers_matches_providers_list_length(self):
    """total_providers field always matches the length of the providers list."""
    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=False, external_enabled=True)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    assert result.total_providers == len(result.providers)

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_provider_ordering_is_qb_then_external(self):
    """Providers appear in canonical order: QuickBooks, external."""
    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=True, external_enabled=True)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    provider_names = [p.provider for p in result.providers]
    assert provider_names == ["quickbooks", "external"]

  # ---------------------------------------------------------------------------
  # Verify provider metadata for each enabled provider
  # ---------------------------------------------------------------------------

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_external_provider_metadata(self):
    """External provider includes correct display name and auth_type."""
    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=False, external_enabled=True)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    external = result.providers[0]
    assert external.provider == "external"
    assert external.display_name == "External Integration"
    assert external.auth_type == "none"
    assert "source_name" in external.required_config

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_quickbooks_provider_metadata(self):
    """QuickBooks provider includes OAuth auth_type and correct features."""
    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=True, external_enabled=False)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    qb = result.providers[0]
    assert qb.provider == "quickbooks"
    assert qb.display_name == "QuickBooks Online"
    assert qb.auth_type == "oauth"
    assert "trial_balance" in qb.features
    assert "chart_of_accounts" in qb.features
    assert qb.documentation_url is not None

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_external_provider_advertises_event_push(self):
    """External provider advertises event push as a feature."""
    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=False, external_enabled=True)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    external = result.providers[0]
    assert "event_push" in external.features

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_quickbooks_requires_no_config(self):
    """QuickBooks keeps the group parent's books, so it names no entity."""
    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=True, external_enabled=False)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    qb = result.providers[0]
    assert qb.required_config == []

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_response_is_connection_options_response_type(self):
    """Return value is a ConnectionOptionsResponse instance."""
    from robosystems.models.api.graphs.connections import ConnectionOptionsResponse

    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=False, external_enabled=True)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    assert isinstance(result, ConnectionOptionsResponse)

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_providers_is_list_of_connection_provider_info(self):
    """Each element in providers is a ConnectionProviderInfo instance."""
    from robosystems.models.api.graphs.connections import ConnectionProviderInfo

    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=True, external_enabled=True)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    for provider in result.providers:
      assert isinstance(provider, ConnectionProviderInfo)

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_all_providers_have_setup_instructions(self):
    """Every enabled provider includes setup_instructions."""
    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=True, external_enabled=True)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    for provider in result.providers:
      assert provider.setup_instructions is not None
      assert len(provider.setup_instructions) > 0

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_all_providers_have_data_types(self):
    """Every enabled provider includes a non-empty data_types list."""
    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=True, external_enabled=True)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    for provider in result.providers:
      assert len(provider.data_types) > 0

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_all_providers_have_sync_frequency(self):
    """Every enabled provider includes sync_frequency."""
    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=True, external_enabled=True)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    for provider in result.providers:
      assert provider.sync_frequency is not None

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_external_provider_listed_when_enabled(self):
    """External provider appears with source_name as required config."""
    mock_user = _make_mock_user()
    mock_env = _make_mock_env(quickbooks_enabled=True, external_enabled=True)

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID,
        current_user=mock_user,
        _rate_limit=None,
      )

    assert result.total_providers == 2
    external = next(p for p in result.providers if p.provider == "external")
    assert external.auth_type == "none"
    assert external.required_config == ["source_name"]


# ---------------------------------------------------------------------------
# Mercury — the bank feed, and its flag-gated api_key mode
# ---------------------------------------------------------------------------


class TestMercuryOption:
  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_mercury_absent_when_disabled(self):
    mock_env = _make_mock_env(mercury_enabled=False)
    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID, current_user=_make_mock_user(), _rate_limit=None
      )
    assert "mercury" not in [p.provider for p in result.providers]

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_mercury_oauth_only_on_hosted(self):
    mock_env = _make_mock_env(mercury_enabled=True, mercury_api_key_enabled=False)
    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID, current_user=_make_mock_user(), _rate_limit=None
      )
    mercury = next(p for p in result.providers if p.provider == "mercury")
    assert mercury.auth_type == "oauth"
    assert mercury.required_config == []
    assert "api_key" not in mercury.optional_config
    assert "since_date" in mercury.optional_config
    assert "API token" not in (mercury.auth_flow or "")
    assert result.total_providers == 3

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_mercury_advertises_api_key_mode_when_allowed(self):
    mock_env = _make_mock_env(mercury_enabled=True, mercury_api_key_enabled=True)
    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID, current_user=_make_mock_user(), _rate_limit=None
      )
    mercury = next(p for p in result.providers if p.provider == "mercury")
    assert "api_key" in mercury.optional_config
    assert "API token" in (mercury.auth_flow or "")

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_mercury_requires_a_token_without_an_oauth_client(self):
    mock_env = _make_mock_env(
      mercury_enabled=True,
      mercury_api_key_enabled=True,
      mercury_oauth_configured=False,
    )
    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID, current_user=_make_mock_user(), _rate_limit=None
      )
    mercury = next(p for p in result.providers if p.provider == "mercury")
    assert mercury.auth_type == "api_key"
    assert mercury.required_config == ["api_key"]
    assert "api_key" not in mercury.optional_config
    assert "OAuth" not in (mercury.auth_flow or "")

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_mercury_absent_with_no_usable_route(self):
    mock_env = _make_mock_env(
      mercury_enabled=True,
      mercury_api_key_enabled=False,
      mercury_oauth_configured=False,
    )
    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID, current_user=_make_mock_user(), _rate_limit=None
      )
    assert "mercury" not in [p.provider for p in result.providers]

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_mercury_badges_name_no_mercury_product(self):
    mock_env = _make_mock_env(mercury_enabled=True)
    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID, current_user=_make_mock_user(), _rate_limit=None
      )
    mercury = next(p for p in result.providers if p.provider == "mercury")
    assert mercury.data_types == ["Accounts", "Transactions"]
    shown = " ".join(
      [*mercury.data_types, mercury.setup_instructions or "", mercury.auth_flow or ""]
    ).lower()
    for word in ("treasury", "card", "banking"):
      assert word not in shown

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_mercury_links_the_partner_page(self):
    from robosystems.routers.graphs.connections.options import MERCURY_PARTNER_URL

    mock_env = _make_mock_env(mercury_enabled=True)
    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID, current_user=_make_mock_user(), _rate_limit=None
      )
    mercury = next(p for p in result.providers if p.provider == "mercury")
    assert MERCURY_PARTNER_URL == "https://mercury.com/partner/robosystems"
    assert mercury.documentation_url == MERCURY_PARTNER_URL
    assert MERCURY_PARTNER_URL in (mercury.setup_instructions or "")


# ---------------------------------------------------------------------------
# Plaid — the aggregator bank feed, authorized in Link
# ---------------------------------------------------------------------------


class TestPlaidOption:
  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_plaid_absent_when_disabled(self):
    with patch(f"{OPTIONS_MODULE}.env", _make_mock_env(plaid_enabled=False)):
      result = await get_connection_options(
        graph_id=GRAPH_ID, current_user=_make_mock_user(), _rate_limit=None
      )
    assert "plaid" not in [p.provider for p in result.providers]

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_plaid_authorizes_in_link(self):
    with patch(f"{OPTIONS_MODULE}.env", _make_mock_env(plaid_enabled=True)):
      result = await get_connection_options(
        graph_id=GRAPH_ID, current_user=_make_mock_user(), _rate_limit=None
      )
    plaid = next(p for p in result.providers if p.provider == "plaid")
    assert plaid.auth_type == "link"
    assert plaid.required_config == []
    assert plaid.optional_config == ["since_date"]
    assert "multi_institution" in plaid.features


class TestNetSuiteOption:
  """NetSuite is listed when enabled; its client id is required only when the
  deployment names none."""

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_listed_with_flag_and_client_id(self):
    mock_env = _make_mock_env(
      quickbooks_enabled=False, external_enabled=False, netsuite_enabled=True
    )

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID, current_user=_make_mock_user(), _rate_limit=None
      )

    assert [p.provider for p in result.providers] == ["netsuite"]
    netsuite = result.providers[0]
    assert netsuite.auth_type == "oauth"
    assert netsuite.required_config == []
    assert "account_id" in netsuite.optional_config
    assert "client_id" in netsuite.optional_config

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_client_id_required_without_a_deployment_client(self):
    mock_env = _make_mock_env(
      quickbooks_enabled=False,
      external_enabled=False,
      netsuite_enabled=True,
      netsuite_client_id="",
    )

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID, current_user=_make_mock_user(), _rate_limit=None
      )

    assert [p.provider for p in result.providers] == ["netsuite"]
    netsuite = result.providers[0]
    assert netsuite.required_config == ["client_id"]
    assert "client_id" not in netsuite.optional_config

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_hidden_when_disabled(self):
    mock_env = _make_mock_env(
      quickbooks_enabled=False, external_enabled=False, netsuite_enabled=False
    )

    with patch(f"{OPTIONS_MODULE}.env", mock_env):
      result = await get_connection_options(
        graph_id=GRAPH_ID, current_user=_make_mock_user(), _rate_limit=None
      )

    assert result.providers == []
