"""Tests for the information-block views (``disclosures`` + ``information-block``).

A section read whole wants the whole report in memory, and the view gets one
from where the platform holds it: the published holon in the public bucket for
a shared repository, the report bundle the exports build for a tenant. The
tests stand a fake bucket and a fake graph lookup in for the first, a bundle
fixture in for the second, and let xbrlkit's own tools run unmocked over both
— the seam under test is that the two substrates yield the model those tools
expect. The rest pins the seams around it: report resolution, the model
cache, fragments that could not be read, and the caps the request models
restate.
"""

from __future__ import annotations

import re
import zlib
from datetime import date
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from xbrlkit import serve as xbrlkit_serve
from xbrlkit.model import (
  Arc,
  Concept,
  DimQualifier,
  EntityIdentity,
  FilingMeta,
  Label,
  Network,
  Unit,
  XbrlFact,
  XbrlModel,
)
from xbrlkit.parse.ids import unit_id
from xbrlkit.periods import duration_period, instant_period
from xbrlkit.serialize import to_holon

from robosystems.models.api.extensions.reports import (
  INFORMATION_BLOCK_MAX_MEMBERS,
  INFORMATION_BLOCK_MAX_OFFSET,
  INFORMATION_BLOCK_MAX_ROWS,
  InformationBlockRequest,
)
from robosystems.operations.roboledger.views import information_blocks as module
from robosystems.operations.roboledger.views.information_blocks import (
  BlockNotFoundError,
  ReceivedReportUnavailableError,
  ReportNotFoundError,
  ReportNotPublishedError,
  ReportSelectorError,
  ReportTooLargeError,
  load_report_model,
  query_disclosures,
  query_information_block,
  resolve_report,
  resolved_report_info,
)
from robosystems.operations.serialization.bundle import (
  NEGATED_LABEL_ROLE,
  PERIOD_END_LABEL_ROLE,
  PERIOD_START_LABEL_ROLE,
  BundleArc,
  BundleElement,
  BundleFact,
  BundleLinkbaseLink,
  BundleLinkbases,
  BundlePeriod,
  BundleUnit,
  EntityMeta,
  FrameworkPin,
  PeriodMeta,
  ReportMeta,
  StatementBundle,
)

MODULE = "robosystems.operations.roboledger.views.information_blocks"
US_GAAP = "http://fasb.org/us-gaap/2024"
ACME = "http://www.acme.example/20241231"
XBRLI = "http://www.xbrl.org/2003/instance"
STANDARD = "http://www.xbrl.org/2003/role/label"
PARENT_CHILD = "http://www.xbrl.org/2003/arcrole/parent-child"
SUMMATION = "http://www.xbrl.org/2003/arcrole/summation-item"
DIM = "http://xbrl.org/int/dim/arcrole"
BALANCE_SHEET = "http://www.acme.example/role/BalanceSheet"
SEGMENTS = "http://www.acme.example/role/SegmentsDetails"
REPORT_URI = (
  "https://www.sec.gov/Archives/edgar/data/12345/000001234525000001/acme-20241231.htm"
)
USD_URI = "http://www.xbrl.org/2003/iso4217#USD"
ACCESSION = "0000012345-25-000001"
CIK = "0000012345"
REPORT_ID = "rpt-acme"
# The names xbrlkit's notes give its own tools, which this server spells with
# hyphens or does not have.
XBRLKIT_TOOL_NAMES = re.compile(
  r"\b(information_block|read_text|search_text|describe_filing|fact_grid|"
  r"resolve_element|statement take)\b"
)
HOLON_KEY = f"2025/{CIK}/{ACCESSION}/holon.jsonld"
FRAGMENT_KEY = f"2025/{CIK}/{ACCESSION}/fact_abc.html"
FRAGMENT = "<p>The company reports one segment, Widgets, and sells them everywhere.</p>"


def _concept(qname: str, namespace: str, **kw: Any) -> Concept:
  local = qname.split(":", 1)[1]
  label = kw.pop("label", local)
  labels = kw.pop("labels", [Label(value=label, role=STANDARD)])
  return Concept(
    qname=qname, namespace=namespace, name=local, pref_label=label, labels=labels, **kw
  )


def _model() -> XbrlModel:
  """A fictional filer's 10-K, small enough to read whole in a test: a balance
  sheet that foots, a segment table with one breakdown, and one text block
  whose value is the URL of its fragment — as a published holon carries it."""
  instant = instant_period(date(2024, 12, 31))
  prior = instant_period(date(2023, 12, 31))
  year = duration_period(date(2024, 1, 1), date(2024, 12, 31))
  usd = Unit(id=unit_id(USD_URI), measure="iso4217:USD", uri=USD_URI)
  monetary: dict[str, Any] = {
    "is_numeric": True,
    "item_type": "monetaryItemType",
    "item_type_qname": "xbrli:monetaryItemType",
    "item_type_namespace": XBRLI,
    "nice_type": "Monetary",
  }
  concepts = {
    "us-gaap:AssetsAbstract": _concept(
      "us-gaap:AssetsAbstract", US_GAAP, is_abstract=True, label="Assets [Abstract]"
    ),
    "us-gaap:Assets": _concept(
      "us-gaap:Assets", US_GAAP, period_type="instant", balance="debit", **monetary
    ),
    "us-gaap:Cash": _concept(
      "us-gaap:Cash", US_GAAP, period_type="instant", balance="debit", **monetary
    ),
    "us-gaap:OtherAssets": _concept(
      "us-gaap:OtherAssets",
      US_GAAP,
      period_type="instant",
      balance="debit",
      label="Other assets",
      **monetary,
    ),
    "us-gaap:SegmentReportingDisclosureTextBlock": _concept(
      "us-gaap:SegmentReportingDisclosureTextBlock",
      US_GAAP,
      period_type="duration",
      is_textblock=True,
      is_text_fact=True,
      nice_type="TextBlock",
      label="Segment Reporting",
    ),
    "us-gaap:SegmentTable": _concept(
      "us-gaap:SegmentTable", US_GAAP, is_abstract=True, is_hypercube_item=True
    ),
    "us-gaap:StatementBusinessSegmentsAxis": _concept(
      "us-gaap:StatementBusinessSegmentsAxis",
      US_GAAP,
      is_abstract=True,
      is_dimension_item=True,
      nice_type="Axis",
    ),
    "us-gaap:SegmentDomain": _concept(
      "us-gaap:SegmentDomain", US_GAAP, is_abstract=True, is_domain_member=True
    ),
    "acme:WidgetsMember": _concept(
      "acme:WidgetsMember", ACME, is_domain_member=True, label="Widgets"
    ),
  }
  filer: dict[str, Any] = {"entity_cik": CIK, "entity_scheme": "http://www.sec.gov/CIK"}

  def fact(id_: str, qname: str, period: str, value: float, **kw: Any) -> XbrlFact:
    return XbrlFact(
      id=id_,
      concept_qname=qname,
      period_id=period,
      unit_id=usd.id,
      value_str=str(int(value)),
      numeric_value=value,
      decimals="-3",
      source_hash=id_,
      **filer,
      **kw,
    )

  facts = [
    fact("a1", "us-gaap:Assets", instant.id, 1000.0),
    fact("a2", "us-gaap:Cash", instant.id, 400.0),
    fact("a3", "us-gaap:OtherAssets", instant.id, 600.0),
    fact("a4", "us-gaap:Assets", prior.id, 900.0),
    fact("a5", "us-gaap:Cash", prior.id, 350.0),
    fact("a6", "us-gaap:OtherAssets", prior.id, 550.0),
    fact(
      "a7",
      "us-gaap:Cash",
      instant.id,
      250.0,
      dims=[
        DimQualifier(
          axis_qname="us-gaap:StatementBusinessSegmentsAxis",
          member_qname="acme:WidgetsMember",
          axis_type="segment",
        )
      ],
    ),
    XbrlFact(
      id="a8",
      concept_qname="us-gaap:SegmentReportingDisclosureTextBlock",
      period_id=year.id,
      value_str=f"https://public.example/{FRAGMENT_KEY}",
      value_kind="text",
      source_hash="a8",
      **filer,
    ),
  ]
  balance_sheet = "0000002 - Statement - Balance Sheet"
  segments = "0000010 - Disclosure - Segments (Details)"
  networks = [
    Network(
      role_uri=BALANCE_SHEET,
      definition=balance_sheet,
      kind="presentation",
      role_id="BalanceSheet",
      arcs=[
        Arc(
          from_qname="us-gaap:AssetsAbstract",
          to_qname="us-gaap:Cash",
          arcrole=PARENT_CHILD,
          order=1.0,
          is_root=True,
        ),
        Arc(
          from_qname="us-gaap:AssetsAbstract",
          to_qname="us-gaap:OtherAssets",
          arcrole=PARENT_CHILD,
          order=2.0,
        ),
        Arc(
          from_qname="us-gaap:AssetsAbstract",
          to_qname="us-gaap:Assets",
          arcrole=PARENT_CHILD,
          order=3.0,
          preferred_label="http://www.xbrl.org/2003/role/totalLabel",
        ),
      ],
    ),
    Network(
      role_uri=BALANCE_SHEET,
      definition=balance_sheet,
      kind="calculation",
      role_id="BalanceSheet",
      arcs=[
        Arc(
          from_qname="us-gaap:Assets",
          to_qname="us-gaap:Cash",
          arcrole=SUMMATION,
          order=1.0,
          weight=1.0,
          is_root=True,
        ),
        Arc(
          from_qname="us-gaap:Assets",
          to_qname="us-gaap:OtherAssets",
          arcrole=SUMMATION,
          order=2.0,
          weight=1.0,
        ),
      ],
    ),
    Network(
      role_uri=SEGMENTS,
      definition=segments,
      kind="presentation",
      role_id="SegmentsDetails",
      arcs=[
        Arc(
          from_qname="us-gaap:SegmentTable",
          to_qname="us-gaap:StatementBusinessSegmentsAxis",
          arcrole=PARENT_CHILD,
          order=1.0,
          is_root=True,
        ),
        Arc(
          from_qname="us-gaap:StatementBusinessSegmentsAxis",
          to_qname="us-gaap:SegmentDomain",
          arcrole=PARENT_CHILD,
          order=1.0,
        ),
        Arc(
          from_qname="us-gaap:SegmentDomain",
          to_qname="acme:WidgetsMember",
          arcrole=PARENT_CHILD,
          order=1.0,
        ),
        Arc(
          from_qname="us-gaap:SegmentTable",
          to_qname="us-gaap:Cash",
          arcrole=PARENT_CHILD,
          order=2.0,
        ),
        Arc(
          from_qname="us-gaap:SegmentTable",
          to_qname="us-gaap:SegmentReportingDisclosureTextBlock",
          arcrole=PARENT_CHILD,
          order=3.0,
        ),
      ],
    ),
    Network(
      role_uri=SEGMENTS,
      definition=segments,
      kind="definition",
      role_id="SegmentsDetails",
      arcs=[
        Arc(
          from_qname="us-gaap:Cash",
          to_qname="us-gaap:SegmentTable",
          arcrole=f"{DIM}/all",
          order=1.0,
          is_root=True,
        ),
        Arc(
          from_qname="us-gaap:SegmentTable",
          to_qname="us-gaap:StatementBusinessSegmentsAxis",
          arcrole=f"{DIM}/hypercube-dimension",
          order=1.0,
        ),
        Arc(
          from_qname="us-gaap:StatementBusinessSegmentsAxis",
          to_qname="us-gaap:SegmentDomain",
          arcrole=f"{DIM}/dimension-domain",
          order=1.0,
        ),
        Arc(
          from_qname="us-gaap:SegmentDomain",
          to_qname="acme:WidgetsMember",
          arcrole=f"{DIM}/domain-member",
          order=1.0,
        ),
      ],
    ),
  ]
  return XbrlModel(
    filing=FilingMeta(
      accession=ACCESSION,
      cik=CIK,
      form="10-K",
      filing_date=date(2025, 2, 5),
      fiscal_year_focus="2024",
      fiscal_period_focus="FY",
      report_date=date(2024, 12, 31),
      is_inline_xbrl=True,
      report_uri=REPORT_URI,
      extension_namespace=ACME,
    ),
    entity=EntityIdentity(cik=CIK, name="Acme Industrial Corp", ticker="ACME"),
    concepts=concepts,
    periods=[instant, prior, year],
    units=[usd],
    facts=facts,
    networks=networks,
  )


def _bundle() -> StatementBundle:
  """A tenant's balance sheet as the exports build it: one presentation link
  and its calculation link on one structure, facts pinned to it."""
  elements = [
    BundleElement(
      id="Assets",
      qname="rs-gaap:Assets",
      name="Assets",
      label="Assets",
      period_type="instant",
      balance_type="debit",
      source="rs-gaap",
    ),
    BundleElement(
      id="Cash",
      qname="rl:1000",
      name="Cash and equivalents",
      label="Cash and equivalents",
      period_type="instant",
      balance_type="debit",
      source="native",
    ),
    BundleElement(
      id="Other",
      qname="rl:1900",
      name="Other assets",
      label="Other assets",
      period_type="instant",
      balance_type="debit",
      source="native",
    ),
  ]
  arcs = [
    BundleArc(
      arc_type="presentationArc",
      arcrole=PARENT_CHILD,
      from_qname="rs-gaap:Assets",
      to_qname="rl:1000",
      order_value=1.0,
    ),
    BundleArc(
      arc_type="presentationArc",
      arcrole=PARENT_CHILD,
      from_qname="rs-gaap:Assets",
      to_qname="rl:1900",
      order_value=2.0,
    ),
  ]
  calcs = [
    BundleArc(
      arc_type="calculationArc",
      arcrole=SUMMATION,
      from_qname="rs-gaap:Assets",
      to_qname="rl:1000",
      order_value=1.0,
      weight=1.0,
    ),
    BundleArc(
      arc_type="calculationArc",
      arcrole=SUMMATION,
      from_qname="rs-gaap:Assets",
      to_qname="rl:1900",
      order_value=2.0,
      weight=1.0,
    ),
  ]

  def fact(id_: str, element: BundleElement, value: float) -> BundleFact:
    return BundleFact(
      id=id_,
      element_id=element.id,
      element_qname=element.qname,
      value=value,
      period_ref="p_1",
      unit_ref="u_USD",
      entity_ref="ent_01",
      decimals="2",
      fact_set_id="fs_1",
      structure_id="st_bs",
    )

  return StatementBundle(
    entity=EntityMeta(id="ent_01", name="Acme LLC"),
    periods=[PeriodMeta(start=date(2025, 1, 1), end=date(2025, 12, 31), label="FY25")],
    reporting_style="BSC-CORP-IS02-CF1",
    framework_pins=[FrameworkPin(framework="rs-gaap", version="v1")],
    schema_concepts=elements,
    linkbases=BundleLinkbases(
      presentation_links=[
        BundleLinkbaseLink(
          link_type="presentationLink",
          role_uri="",
          structure_id="st_bs",
          structure_name="Balance Sheet",
          block_type="balance_sheet",
          arcs=arcs,
        )
      ],
      calculation_links=[
        BundleLinkbaseLink(
          link_type="calculationLink",
          role_uri="",
          structure_id="st_bs",
          structure_name="Balance Sheet",
          block_type="balance_sheet",
          arcs=calcs,
        )
      ],
    ),
    period_nodes=[
      BundlePeriod(id="p_1", period_end=date(2025, 12, 31), period_type="instant")
    ],
    units=[BundleUnit(id="u_USD", measure="iso4217:USD")],
    facts=[
      fact("f1", elements[0], 1500.0),
      fact("f2", elements[1], 400.0),
      fact("f3", elements[2], 1100.0),
    ],
    ib_envelopes=[],
    mode="report",
    report_meta=ReportMeta(
      report_id=REPORT_ID, generation_count=1, filing_status="filed"
    ),
  )


def _cash_flow_bundle() -> StatementBundle:
  """A tenant's indirect cash flow as the exports build it: cash opens and
  closes the roll-forward under the period start / end label roles, and the
  change in prepaid expense prints under ``negatedLabel``."""

  def element(id_: str, qname: str, period_type: str) -> BundleElement:
    return BundleElement(
      id=id_,
      qname=qname,
      name=id_,
      label=id_,
      period_type=period_type,
      balance_type="debit",
      source="rs-gaap",
    )

  cash = element("Cash", "rs-gaap:CashAndCashEquivalentsAtCarryingValue", "instant")
  net_income = element("NetIncome", "rs-gaap:NetIncomeLoss", "duration")
  prepaid = element("Prepaid", "rs-gaap:IncreaseDecreaseInPrepaidExpense", "duration")
  root = element("CashFlow", "rs-gaap:StatementOfCashFlowsAbstract", "duration")

  def arc(to: BundleElement, order: float, role: str | None = None) -> BundleArc:
    return BundleArc(
      arc_type="presentationArc",
      arcrole=PARENT_CHILD,
      from_qname=root.qname,
      to_qname=to.qname,
      order_value=order,
      preferred_label=role,
    )

  def fact(id_: str, el: BundleElement, value: float, period: str) -> BundleFact:
    return BundleFact(
      id=id_,
      element_id=el.id,
      element_qname=el.qname,
      value=value,
      period_ref=period,
      unit_ref="u_USD",
      entity_ref="ent_01",
      decimals="2",
      fact_set_id="fs_cf",
      structure_id="st_cf",
    )

  return StatementBundle(
    entity=EntityMeta(id="ent_01", name="Acme LLC"),
    periods=[PeriodMeta(start=date(2025, 1, 1), end=date(2025, 12, 31), label="FY25")],
    reporting_style="BSC-CORP-IS02-CF1",
    framework_pins=[FrameworkPin(framework="rs-gaap", version="v1")],
    schema_concepts=[root, cash, net_income, prepaid],
    linkbases=BundleLinkbases(
      presentation_links=[
        BundleLinkbaseLink(
          link_type="presentationLink",
          role_uri="",
          structure_id="st_cf",
          structure_name="Cash Flow Statement",
          block_type="cash_flow_statement",
          arcs=[
            arc(cash, 1.0, PERIOD_START_LABEL_ROLE),
            arc(net_income, 2.0),
            arc(prepaid, 3.0, NEGATED_LABEL_ROLE),
            arc(cash, 4.0, PERIOD_END_LABEL_ROLE),
          ],
        )
      ],
      calculation_links=[],
    ),
    period_nodes=[
      BundlePeriod(id="p_open", period_end=date(2024, 12, 31), period_type="instant"),
      BundlePeriod(id="p_close", period_end=date(2025, 12, 31), period_type="instant"),
      BundlePeriod(
        id="p_year",
        period_start=date(2025, 1, 1),
        period_end=date(2025, 12, 31),
        period_type="duration",
      ),
    ],
    units=[BundleUnit(id="u_USD", measure="iso4217:USD")],
    facts=[
      fact("c0", cash, 100.0, "p_open"),
      fact("c1", cash, 130.0, "p_close"),
      fact("ni", net_income, 50.0, "p_year"),
      fact("pp", prepaid, 20.0, "p_year"),
    ],
    ib_envelopes=[],
    mode="report",
    report_meta=ReportMeta(
      report_id=REPORT_ID, generation_count=1, filing_status="filed"
    ),
  )


class _FakeBucket:
  """``S3Client`` as the view uses it: ``download_string(bucket, key)``, and
  ``read_string`` where a storage fault must not read as a missing file."""

  def __init__(self, objects: dict[str, str]) -> None:
    self.objects = objects
    self.reads: list[str] = []

  def download_string(self, bucket: str, key: str) -> str | None:
    self.reads.append(key)
    return self.objects.get(key)

  read_string = download_string


class _FakeRedis:
  def __init__(self) -> None:
    self.store: dict[str, bytes] = {}
    self.ttls: dict[str, int] = {}

  async def get(self, key: str) -> bytes | None:
    return self.store.get(key)

  async def set(self, key: str, value: bytes, ex: int | None = None) -> None:
    self.store[key] = value
    if ex is not None:
      self.ttls[key] = ex


@pytest.fixture
def no_cache(monkeypatch: pytest.MonkeyPatch) -> None:
  monkeypatch.setattr(module, "_cache", lambda: None)


@pytest.fixture
def published(monkeypatch: pytest.MonkeyPatch):
  """The shared repository: the graph answers the filing's coordinates, the
  bucket holds its holon and one text-block fragment."""
  bucket = _FakeBucket({HOLON_KEY: to_holon(_model()), FRAGMENT_KEY: FRAGMENT})
  repository = AsyncMock()
  repository.execute_query = AsyncMock(
    return_value=[{"accession": ACCESSION, "filing_date": "2025-02-05", "cik": CIK}]
  )
  monkeypatch.setattr(module, "S3Client", lambda: bucket)
  monkeypatch.setattr(
    module, "get_universal_repository", AsyncMock(return_value=repository)
  )
  monkeypatch.setattr(module, "is_shared_repository_or_subgraph", lambda graph_id: True)
  monkeypatch.setattr(module.env, "PUBLIC_DATA_BUCKET", "public-data-test")
  return bucket


@pytest.fixture
def tenant(monkeypatch: pytest.MonkeyPatch):
  """A tenant graph: the exports' bundle builder answers with the fixture."""
  import robosystems.db.extensions as extensions_db
  import robosystems.operations.serialization as serialization

  session = MagicMock()
  session.__enter__ = MagicMock(return_value=session)
  session.__exit__ = MagicMock(return_value=False)
  # The ledger's own report: authored here, so it is built from its rows.
  session.get.return_value = MagicMock(is_received=False, generation_count=1)
  monkeypatch.setattr(extensions_db, "extensions_session", lambda graph_id: session)
  builder = MagicMock(return_value=_bundle())
  monkeypatch.setattr(serialization, "build_report_bundle", builder)
  monkeypatch.setattr(
    module, "is_shared_repository_or_subgraph", lambda graph_id: False
  )
  return builder


RECEIVED_HOLON_KEY = f"report-bundles/kg1234567890abcdef/{REPORT_ID}/g3.holon.jsonld"


@pytest.fixture
def received(monkeypatch: pytest.MonkeyPatch, tenant):
  """A report shared in from another graph: the row carries its provenance,
  and the bucket holds the publication the share copied under this graph's
  own bundle key (generation 3, as the sender published it)."""
  import robosystems.db.extensions as extensions_db

  session = extensions_db.extensions_session("kg1234567890abcdef")
  session.get.return_value = MagicMock(is_received=True, generation_count=3)
  bucket = _FakeBucket({RECEIVED_HOLON_KEY: to_holon(_model())})
  monkeypatch.setattr(module, "S3Client", lambda: bucket)
  monkeypatch.setattr(module.env, "USER_DATA_BUCKET", "user-data-test")
  return bucket


# ── the shared repository: the published filing ─────────────────────────────


@pytest.mark.asyncio
@pytest.mark.unit
class TestPublishedFiling:
  async def test_disclosures_maps_the_filing(self, published, no_cache) -> None:
    out = await query_disclosures("sec", REPORT_ID)
    assert (out["graph_id"], out["report_id"]) == ("sec", REPORT_ID)
    assert [row["disclosure"] for row in out["disclosures"]] == [
      "Balance Sheet",
      "Segments",
    ]
    assert out["disclosures"][0]["levels"] == {"statement": 1}
    assert out["disclosures"][1]["text_blocks"] == 1
    # The map counts text blocks and shows none of their text, so the holon is
    # all it reads: a filing's fragments run to tens of megabytes.
    assert published.reads == [HOLON_KEY]

  async def test_a_familys_blocks_and_the_block_itself(
    self, published, no_cache
  ) -> None:
    fam = await query_disclosures("sec", REPORT_ID, topic="segments")
    [block] = fam["blocks"]
    assert block["id"] == "SegmentsDetails"
    assert block["axes"] == ["us-gaap:StatementBusinessSegmentsAxis"]
    # The fragment was inlined: the family's text entry and the block's
    # preview are the text, not a URL.
    assert block["text_blocks"][0]["chars"] == len(
      "The company reports one segment, Widgets, and sells them everywhere."
    )
    out = await query_information_block("sec", REPORT_ID, "SegmentsDetails")
    cash = next(row for row in out["rows"] if row["concept"] == "us-gaap:Cash")
    assert cash["members"] == {"acme:WidgetsMember": {"2024-12-31": 250.0}}
    [text] = out["text"]
    assert text["preview"].startswith("The company reports one segment")
    assert "external" not in text

  async def test_notes_name_this_servers_tools(self, published, no_cache) -> None:
    notes = [
      (await query_disclosures("sec", REPORT_ID))["note"],
      (await query_disclosures("sec", REPORT_ID, topic="segments"))["note"],
      (await query_information_block("sec", REPORT_ID, "SegmentsDetails"))["note"],
    ]
    for note in notes:
      assert not XBRLKIT_TOOL_NAMES.search(note), note
    assert "`information-block` takes" in notes[1]
    assert "`read-text`" in notes[2]

  async def test_the_balance_sheet_foots(self, published, no_cache) -> None:
    out = await query_information_block("sec", REPORT_ID, "BalanceSheet")
    assert [row["label"] for row in out["rows"]] == [
      "Assets [Abstract]",
      "Cash",
      "Other assets",
      "Assets",
    ]
    [roll] = out["calculation"]
    assert (roll["total"], roll["foots"], roll["checked"]) == ("us-gaap:Assets", 2, 2)

  async def test_a_block_longer_than_max_rows_pages(self, published, no_cache) -> None:
    whole = await query_information_block("sec", REPORT_ID, "BalanceSheet")
    first = await query_information_block("sec", REPORT_ID, "BalanceSheet", max_rows=2)
    assert first["truncated"] is True and first["next_offset"] == 2
    rest = await query_information_block(
      "sec", REPORT_ID, "BalanceSheet", max_rows=2, offset=first["next_offset"]
    )
    # The pages join into the whole; the later one says what it sits under and
    # leaves the section's calculation to the first.
    assert first["rows"] + rest["rows"] == whole["rows"]
    assert rest["offset"] == 2 and rest["truncated"] is False
    assert [a["concept"] for a in rest["ancestors"]] == ["us-gaap:AssetsAbstract"]
    assert "calculation" in first and "calculation" not in rest

  async def test_an_offset_no_block_reaches_is_refused_before_the_report_is_read(
    self, published, no_cache
  ) -> None:
    # The walk to a page goes through every row before it, so how far a page
    # may sit is a number, whatever the section's shape.
    at_the_ceiling = await query_information_block(
      "sec", REPORT_ID, "BalanceSheet", max_rows=2, offset=2
    )
    assert at_the_ceiling["offset"] == 2
    with patch.object(module, "load_report_model", AsyncMock()) as load:
      with pytest.raises(BlockNotFoundError, match="pages to at most 100000 rows"):
        await query_information_block(
          "sec", REPORT_ID, "BalanceSheet", offset=INFORMATION_BLOCK_MAX_OFFSET + 1
        )
    load.assert_not_awaited()

  async def test_a_response_reads_only_the_fragments_it_returns(
    self, published, no_cache
  ) -> None:
    await query_information_block("sec", REPORT_ID, "BalanceSheet")
    assert published.reads == [HOLON_KEY]
    published.reads.clear()
    await query_information_block("sec", REPORT_ID, "SegmentsDetails")
    assert published.reads == [HOLON_KEY, FRAGMENT_KEY]

  async def test_a_fragment_past_the_budget_stays_a_pointer(
    self, published, no_cache, monkeypatch: pytest.MonkeyPatch
  ) -> None:
    monkeypatch.setattr(module, "FRAGMENT_TEXT_BUDGET_CHARS", 10)
    out = await query_information_block("sec", REPORT_ID, "SegmentsDetails")
    [text] = out["text"]
    assert text["external"] is True and "preview" not in text

  async def test_a_holon_past_the_budget_is_refused_unparsed(
    self, published, no_cache, monkeypatch: pytest.MonkeyPatch
  ) -> None:
    monkeypatch.setattr(module, "HOLON_BUDGET_CHARS", 100)
    parse = MagicMock()
    monkeypatch.setattr(module, "from_holon_report", parse)
    with pytest.raises(ReportTooLargeError, match="too large to read whole"):
      await query_disclosures("sec", REPORT_ID)
    parse.assert_not_called()

  async def test_a_fragment_that_cannot_be_read_stays_marked(
    self, published, no_cache
  ) -> None:
    del published.objects[FRAGMENT_KEY]
    out = await query_information_block("sec", REPORT_ID, "SegmentsDetails")
    [text] = out["text"]
    assert text["external"] is True and "preview" not in text
    # Corpus search is named only on a deployment that runs OpenSearch.
    assert "search-text" in out["note"]
    assert "search-documents" not in out["note"]

  async def test_the_note_names_corpus_search_where_it_runs(
    self, published, no_cache, monkeypatch
  ) -> None:
    from robosystems.config.env import EnvConfig

    monkeypatch.setattr(EnvConfig, "SEMANTIC_SEARCH_ENABLED", True)
    monkeypatch.setattr(EnvConfig, "OPENSEARCH_ENABLED", True)
    del published.objects[FRAGMENT_KEY]
    out = await query_information_block("sec", REPORT_ID, "SegmentsDetails")
    assert "search-documents" in out["note"]

  async def test_a_holon_stored_gzipped_reads_the_same(
    self, published, no_cache, monkeypatch: pytest.MonkeyPatch
  ) -> None:
    """The published holon is ``Content-Encoding: gzip`` at rest, and boto3 hands
    back the stored bytes. Read through the real ``S3Client``: an undecoded
    holon would answer "not published" rather than fail."""
    import gzip

    from botocore.exceptions import ClientError

    from robosystems.operations.aws.s3 import S3Client

    stored = {
      HOLON_KEY: gzip.compress(to_holon(_model()).encode(), mtime=0),
      FRAGMENT_KEY: FRAGMENT.encode(),
    }

    def get_object(Bucket: str, Key: str) -> dict[str, Any]:
      if Key not in stored:
        raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
      return {"Body": MagicMock(read=lambda: stored[Key])}

    with patch("robosystems.operations.aws.s3.boto3.client"):
      client = S3Client()
    client.s3_client = MagicMock(get_object=get_object)
    monkeypatch.setattr(module, "S3Client", lambda: client)

    out = await query_disclosures("sec", REPORT_ID)
    assert [row["disclosure"] for row in out["disclosures"]] == [
      "Balance Sheet",
      "Segments",
    ]
    block = await query_information_block("sec", REPORT_ID, "SegmentsDetails")
    assert block["text"][0]["preview"].startswith("The company reports one segment")

  async def test_a_filing_without_artifacts_is_not_published(
    self, published, no_cache
  ) -> None:
    del published.objects[HOLON_KEY]
    with pytest.raises(
      ReportNotPublishedError, match="processed before its filing artifacts"
    ):
      await query_disclosures("sec", REPORT_ID)

  async def test_a_report_the_graph_does_not_hold_is_not_found(
    self, published, no_cache
  ) -> None:
    repository = await module.get_universal_repository("sec")
    repository.execute_query = AsyncMock(return_value=[])
    with pytest.raises(ReportNotFoundError, match="No report"):
      await query_disclosures("sec", "nope")

  async def test_an_unknown_block_or_topic_is_not_found(
    self, published, no_cache
  ) -> None:
    with pytest.raises(BlockNotFoundError):
      await query_information_block("sec", REPORT_ID, "Pensions")
    with pytest.raises(BlockNotFoundError, match="No disclosure matches"):
      await query_disclosures("sec", REPORT_ID, topic="pensions")

  async def test_a_fragment_url_maps_to_its_key_with_or_without_the_bucket(
    self,
  ) -> None:
    assert (
      module._fragment_key("https://public.example/2025/x/y/fact_1.html", "b")
      == "2025/x/y/fact_1.html"
    )
    assert (
      module._fragment_key("http://localhost:8333/b/2025/x/y/fact_1.html", "b")
      == "2025/x/y/fact_1.html"
    )


# ── a tenant graph: the ledger's report ─────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.unit
class TestTenantReport:
  async def test_disclosures_maps_the_ledgers_report(self, tenant, no_cache) -> None:
    out = await query_disclosures("kg1234567890abcdef", REPORT_ID)
    assert tenant.call_args.args[1:] == ("kg1234567890abcdef", REPORT_ID)
    [fam] = out["disclosures"]
    assert fam["disclosure"] == "Balance Sheet"
    assert fam["levels"] == {"statement": 1}
    assert fam["facts"] == 3

  async def test_the_block_reads_the_live_report_and_foots(
    self, tenant, no_cache
  ) -> None:
    fam = await query_disclosures("kg1234567890abcdef", REPORT_ID, topic="balance")
    [block] = fam["blocks"]
    out = await query_information_block("kg1234567890abcdef", REPORT_ID, block["id"])
    assert out["block"]["block_type"] == "balance_sheet"
    labels = [row["label"] for row in out["rows"]]
    assert labels == ["Assets", "Cash and equivalents", "Other assets"]
    assets = out["rows"][0]
    assert assets["values"] == {"2025-12-31": 1500.0}
    [roll] = out["calculation"]
    assert (roll["foots"], roll["checked"]) == (1, 1)

  async def test_a_cash_flow_opens_and_closes_and_reverses_negated_lines(
    self, tenant, no_cache
  ) -> None:
    """The ledger's cash flow reads as its statement does: the opening row
    shows the balance the year opens with, the closing row the one it closes
    with, and an increase in prepaid expense prints as a use of cash."""
    tenant.return_value = _cash_flow_bundle()
    fam = await query_disclosures("kg1234567890abcdef", REPORT_ID, topic="cash")
    [block] = fam["blocks"]
    out = await query_information_block("kg1234567890abcdef", REPORT_ID, block["id"])

    year = "2025-01-01..2025-12-31"
    _heading, opening, _net_income, prepaid, closing = out["rows"]
    assert (opening["values"], opening.get("balance")) == ({year: 100.0}, "start")
    assert (closing["values"], closing.get("balance")) == ({year: 130.0}, "end")
    assert prepaid["values"] == {year: -20.0}
    assert prepaid.get("negated") is True

  async def test_notes_name_no_tool_a_ledger_lacks(self, tenant, no_cache) -> None:
    fam = await query_disclosures("kg1234567890abcdef", REPORT_ID, topic="balance")
    [block] = fam["blocks"]
    out = await query_information_block("kg1234567890abcdef", REPORT_ID, block["id"])
    for note in (fam["note"], out["note"]):
      assert not XBRLKIT_TOOL_NAMES.search(note), note
      assert "read-text" not in note

  async def test_a_report_the_ledger_does_not_hold_is_not_found(
    self, tenant, no_cache
  ) -> None:
    tenant.side_effect = LookupError("Report 'nope' not found")
    with pytest.raises(ReportNotFoundError, match="nope"):
      await query_disclosures("kg1234567890abcdef", "nope")

  async def test_a_report_the_row_does_not_name_is_not_found(
    self, tenant, no_cache
  ) -> None:
    import robosystems.db.extensions as extensions_db

    extensions_db.extensions_session("kg1234567890abcdef").get.return_value = None
    with pytest.raises(ReportNotFoundError, match="nope"):
      await query_disclosures("kg1234567890abcdef", "nope")
    tenant.assert_not_called()


# ── a received report: the sender's publication, never the rows ──────────────


@pytest.mark.asyncio
@pytest.mark.unit
class TestReceivedReport:
  async def test_the_map_reads_the_copied_publication_not_the_rows(
    self, received, tenant, no_cache
  ) -> None:
    out = await query_disclosures("kg1234567890abcdef", REPORT_ID)
    assert [row["disclosure"] for row in out["disclosures"]] == [
      "Balance Sheet",
      "Segments",
    ]
    assert received.reads == [RECEIVED_HOLON_KEY]
    tenant.assert_not_called()

  async def test_the_block_reads_the_copied_publication_not_the_rows(
    self, received, tenant, no_cache
  ) -> None:
    fam = await query_disclosures("kg1234567890abcdef", REPORT_ID, topic="balance")
    [block] = fam["blocks"]
    out = await query_information_block("kg1234567890abcdef", REPORT_ID, block["id"])
    assert [row["label"] for row in out["rows"]] == [
      "Assets [Abstract]",
      "Cash",
      "Other assets",
      "Assets",
    ]
    assert set(received.reads) == {RECEIVED_HOLON_KEY}
    tenant.assert_not_called()

  async def test_a_copy_gone_from_storage_is_refused_not_rebuilt(
    self, received, tenant, no_cache
  ) -> None:
    """The downloads' rule: the rows a share leaves are a partial projection
    of the sender's artifact, so a miss asks for a re-share, never a build."""
    received.objects.clear()
    with pytest.raises(
      ReceivedReportUnavailableError, match="shared or ingested again"
    ):
      await query_disclosures("kg1234567890abcdef", REPORT_ID)
    tenant.assert_not_called()

  async def test_a_storage_fault_is_not_a_missing_copy(
    self, received, tenant, no_cache
  ) -> None:
    def fail(bucket: str, key: str) -> str | None:
      raise OSError("connection reset")

    received.read_string = fail
    with pytest.raises(module.PublicStorageError, match="try again"):
      await query_disclosures("kg1234567890abcdef", REPORT_ID)
    tenant.assert_not_called()


# ── the cache ─────────────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.unit
class TestCache:
  async def test_a_published_model_is_cached_by_report(
    self, published, monkeypatch
  ) -> None:
    redis = _FakeRedis()
    monkeypatch.setattr(module, "_cache", lambda: redis)
    model, cached = await load_report_model("sec", REPORT_ID)
    assert cached is False
    [key] = list(redis.store)
    assert key == f"ib:model:v{module.MODEL_CACHE_VERSION}:sec:{REPORT_ID}"
    assert redis.ttls[key] == module.MODEL_CACHE_TTL_SHARED_SECONDS
    assert b'"accession"' in zlib.decompress(redis.store[key])
    reads = len(published.reads)
    again, cached_again = await load_report_model("sec", REPORT_ID)
    assert cached_again is True
    assert len(published.reads) == reads
    assert again.model_dump() == model.model_dump()

  async def test_the_cached_model_holds_pointers_not_the_text(
    self, published, monkeypatch
  ) -> None:
    """The cache holds the model as the holon carries it; a response reads the
    text it returns."""
    redis = _FakeRedis()
    monkeypatch.setattr(module, "_cache", lambda: redis)
    first = await query_information_block("sec", REPORT_ID, "SegmentsDetails")
    [blob] = redis.store.values()
    assert FRAGMENT.encode() not in zlib.decompress(blob)
    assert FRAGMENT_KEY.encode() in zlib.decompress(blob)
    # Served from the cache, the block still reads its own text.
    published.reads.clear()
    again = await query_information_block("sec", REPORT_ID, "SegmentsDetails")
    assert published.reads == [FRAGMENT_KEY]
    assert again["text"] == first["text"]
    assert again["text"][0]["preview"].startswith("The company reports one segment")

  async def test_a_tenant_model_is_cached_for_less_time(
    self, tenant, monkeypatch
  ) -> None:
    redis = _FakeRedis()
    monkeypatch.setattr(module, "_cache", lambda: redis)
    await load_report_model("kg1234567890abcdef", REPORT_ID)
    assert list(redis.ttls.values()) == [module.MODEL_CACHE_TTL_TENANT_SECONDS]

  async def test_a_cache_outage_costs_a_read_not_the_call(
    self, published, monkeypatch
  ) -> None:
    broken = AsyncMock()
    broken.get = AsyncMock(side_effect=ConnectionError("valkey down"))
    broken.set = AsyncMock(side_effect=ConnectionError("valkey down"))
    monkeypatch.setattr(module, "_cache", lambda: broken)
    out = await query_disclosures("sec", REPORT_ID)
    assert out["count"] == 2


# ── report resolution ───────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.unit
class TestResolveReport:
  @pytest.fixture(autouse=True)
  def _no_catalog(self, monkeypatch: pytest.MonkeyPatch) -> None:
    # These are the graph path; the catalog lookup has its own tests.
    monkeypatch.setattr(module.env, "PUBLIC_DATA_BUCKET", "")

  async def test_a_report_id_is_taken_as_given(self) -> None:
    assert await resolve_report("kg1234567890abcdef", report_id="rpt_1") == (
      "rpt_1",
      None,
    )

  async def test_a_tenant_needs_a_report_id(self) -> None:
    with (
      patch(f"{MODULE}.is_shared_repository_or_subgraph", return_value=False),
      pytest.raises(ReportSelectorError, match="report_id is required"),
    ):
      await resolve_report("kg1234567890abcdef", ticker="ACME")

  async def test_a_tenant_subgraph_reads_on_its_parent(self) -> None:
    with (
      patch(f"{MODULE}.is_shared_repository_or_subgraph", return_value=False),
      pytest.raises(ReportSelectorError, match="parent graph"),
    ):
      await resolve_report("kg1234567890abcdef_dev", report_id="rpt_1")

  async def test_a_shared_repo_needs_a_ticker_or_a_report_id(self) -> None:
    with (
      patch(f"{MODULE}.is_shared_repository_or_subgraph", return_value=True),
      pytest.raises(ReportSelectorError, match="ticker is required"),
    ):
      await resolve_report("sec")

  async def test_a_ticker_resolves_the_latest_filing(self) -> None:
    resolved = {
      "identifier": "rpt_abc",
      "form": "10-K",
      "filing_date": "2025-02-05",
      "fiscal_year": 2024,
      "fiscal_period": "FY",
    }
    with (
      patch(f"{MODULE}.is_shared_repository_or_subgraph", return_value=True),
      patch(
        "robosystems.adapters.sec.mcp.resolve_sec_report",
        new=AsyncMock(return_value=resolved),
      ) as resolve,
    ):
      report_id, info = await resolve_report(
        "sec", ticker="acme", fiscal_year=2024, period_type="annual"
      )
    assert (report_id, info) == ("rpt_abc", resolved)
    assert resolve.call_args.kwargs["ticker"] == "ACME"
    assert resolved_report_info(info) == {
      "report_id": "rpt_abc",
      "form": "10-K",
      "filing_date": "2025-02-05",
      "fiscal_year": 2024,
      "fiscal_period": "FY",
    }

  def test_links_say_where_a_resolved_filing_is_served(self, monkeypatch) -> None:
    monkeypatch.setattr(module.env, "PUBLIC_DATA_BUCKET", "public-data-test")
    monkeypatch.setattr(module.env, "PUBLIC_DATA_CDN_URL", "https://cdn.example.com")
    monkeypatch.setattr(module.env, "VIEWER_URL", "https://viewer.example.com")
    folder_on_edgar = ACCESSION.replace("-", "")
    resolved = {
      "identifier": "rpt_abc",
      "form": "10-K",
      "filing_date": "2025-02-05",
      "accession": ACCESSION,
      "cik": CIK,
      "uri": f"https://www.sec.gov/Archives/edgar/data/12345/{folder_on_edgar}/acme-20241231.htm",
      "is_inline_xbrl": True,
    }
    links = (resolved_report_info(resolved) or {})["links"]
    folder = f"https://cdn.example.com/2025/{CIK}/{ACCESSION}"
    assert links["holon"] == f"{folder}/holon.jsonld"
    assert links["tavi"] == f"{folder}/tavi.json"
    assert links["as_filed"] == f"{folder}/acme-20241231.htm"
    assert links["manifest"] == f"{folder}/manifest.json"
    assert "folder" not in links
    assert links["viewer"] == (
      "https://viewer.example.com/?url=https%3A%2F%2Fcdn.example.com%2F2025%2F"
      f"{CIK}%2F{ACCESSION}%2Fholon.jsonld"
    )
    assert links["edgar"] == (
      f"https://www.sec.gov/Archives/edgar/data/12345/{folder_on_edgar}/"
    )
    # A classic filing's document is in the folder only after the backfill,
    # which the graph does not record: no as_filed from the resolver.
    classic = {**resolved, "is_inline_xbrl": False}
    assert "as_filed" not in (resolved_report_info(classic) or {})["links"]
    # No coordinates, no links.
    assert "links" not in (resolved_report_info({"identifier": "rpt_abc"}) or {})

  async def test_a_year_with_no_filing_is_not_found(self) -> None:
    with (
      patch(f"{MODULE}.is_shared_repository_or_subgraph", return_value=True),
      patch(
        "robosystems.adapters.sec.mcp.resolve_sec_report",
        new=AsyncMock(return_value=None),
      ),
      pytest.raises(ReportNotFoundError, match="ACME in fiscal year 2005"),
    ):
      await resolve_report("sec", ticker="ACME", fiscal_year=2005)


@pytest.mark.unit
def test_the_request_models_restate_xbrlkits_caps() -> None:
  assert (
    INFORMATION_BLOCK_MAX_ROWS == xbrlkit_serve.MAX_BLOCK_ROWS == module.MAX_BLOCK_ROWS
  )
  assert (
    INFORMATION_BLOCK_MAX_MEMBERS
    == xbrlkit_serve.MAX_BLOCK_MEMBERS_CAP
    == module.MAX_BLOCK_MEMBERS
  )
  assert INFORMATION_BLOCK_MAX_OFFSET == module.MAX_BLOCK_OFFSET
  fields = InformationBlockRequest.model_json_schema()["properties"]
  assert fields["offset"]["anyOf"][0]["maximum"] == INFORMATION_BLOCK_MAX_OFFSET


@pytest.mark.unit
def test_a_missing_block_points_at_the_tool_that_lists_them():
  # xbrlkit names its own `describe_filing`; hosted, the map is `disclosures`,
  # and a ledger has no describe-filing tool at all.
  from robosystems.operations.roboledger.views.information_blocks import _hosted_hint

  assert _hosted_hint(
    "No presentation network matches 'BS'; describe_filing lists them"
  ) == ("No presentation network matches 'BS'; disclosures lists them")
