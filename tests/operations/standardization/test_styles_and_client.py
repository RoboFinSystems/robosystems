"""A reporting style as a target, and the decision-model client."""

import json

import httpx
import pytest

from robosystems.operations.standardization import styles
from robosystems.operations.standardization.decision_model import (
  DecisionModelError,
  ask,
)
from robosystems.operations.standardization.styles import (
  StyleError,
  load_style,
  read_style,
)

pytestmark = pytest.mark.unit


class TestStyle:
  def test_default_has_the_three_statements(self):
    style = load_style()
    assert style.code == "BSC-CORP-IS02-CF1"
    assert set(style.rows) == {"income", "balance", "cashflow"}
    assert style.target.version.startswith("BSC-CORP-IS02-CF1@")

  def test_a_total_is_computed_and_never_offered_as_a_line(self):
    style = load_style()
    offered = {(line.statement, line.id) for line in style.target.lines}
    assert style.is_total("rs-gaap:Assets", "balance")
    assert ("balance", "rs-gaap:Goodwill") in offered
    assert not any(style.is_total(row, statement) for statement, row in offered)

  def test_net_income_is_a_total_on_one_statement_and_a_line_on_another(self):
    style = load_style()
    assert style.is_total("rs-gaap:NetIncomeLoss", "income")
    assert not style.is_total("rs-gaap:NetIncomeLoss", "cashflow")

  def test_every_term_of_a_total_is_a_row_of_its_statement(self):
    style = load_style()
    for statement, totals in style.totals.items():
      rows = set(style.rows[statement])
      assert all(term in rows for terms in totals.values() for term, _ in terms)

  def test_a_standard_name_finds_its_own_row(self):
    assert load_style().row_for("us-gaap:Goodwill", "balance") == (
      "rs-gaap:Goodwill",
      True,
    )

  def test_a_name_that_is_a_kind_of_a_row_rolls_up_to_it(self):
    row = load_style().row_for(
      "us-gaap:SellingGeneralAndAdministrativeExpense", "income"
    )
    assert row == ("rs-gaap:OperatingExpenses", False)

  def test_a_filers_own_name_has_no_row(self):
    assert load_style().row_for("exf:SomethingOfItsOwn", "income") is None

  def test_a_row_is_looked_for_on_its_own_statement_only(self):
    assert load_style().row_for("us-gaap:Goodwill", "income") is None

  def test_an_unknown_style_is_refused(self):
    with pytest.raises(StyleError, match="no reporting style"):
      read_style("NoSuchStyle")


class TestAPackageIsParsedOnce:
  @pytest.fixture
  def parsed(self, tmp_path, monkeypatch):
    """A package file under ``tmp_path``, and each parse of it as it happens."""
    path = tmp_path / "rs-gaap" / "v1" / "taxonomy.jsonld"
    path.parent.mkdir(parents=True)
    path.write_text("{}", encoding="utf-8")
    seen: list = []

    def load(found):
      seen.append(found)
      return object()

    monkeypatch.setattr(styles, "load_taxonomy_package", load)
    return path, seen

  def test_two_reads_of_a_package_parse_it_once(self, tmp_path, parsed):
    path, seen = parsed
    first = styles._package("rs-gaap", tmp_path)
    assert styles._package("rs-gaap", tmp_path) is first
    assert seen == [path]

  def test_a_package_whose_file_changed_is_parsed_again(self, tmp_path, parsed):
    path, seen = parsed
    first = styles._package("rs-gaap", tmp_path)
    path.write_text('{"version": "v2"}', encoding="utf-8")
    assert styles._package("rs-gaap", tmp_path) is not first
    assert seen == [path, path]

  def test_a_package_that_is_not_there_is_still_an_error(self, tmp_path):
    with pytest.raises(FileNotFoundError):
      styles._package("rs-gaap", tmp_path)


def _client(handler) -> httpx.Client:
  return httpx.Client(transport=httpx.MockTransport(handler))


QUESTIONS = {
  f"{kind}_{i}": {"type": "noul"} for i in range(4) for kind in ("line", "fits")
}


class TestAsk:
  def test_one_request_when_it_fits(self):
    def handler(request: httpx.Request) -> httpx.Response:
      asked = json.loads(request.content)["questions"]
      return httpx.Response(
        200,
        json={
          "model": "example-1.0",
          "answers": {key: {"noul": 1.0} for key in asked},
          "usage": {"input_tokens": 10},
        },
      )

    out = ask(_client(handler), "http://model.test/v1", "example", {}, QUESTIONS)
    assert set(out.answers) == set(QUESTIONS)
    assert (out.requests, out.input_tokens, out.model) == (1, 10, "example-1.0")

  @pytest.mark.parametrize(
    "refusal",
    [
      httpx.Response(413),
      httpx.Response(400, json={"detail": {"error_type": "max_tokens_exceeded"}}),
    ],
  )
  def test_a_request_too_large_is_halved_with_each_lines_pair_kept_together(
    self, refusal
  ):
    sent: list[list[str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
      asked = list(json.loads(request.content)["questions"])
      sent.append(asked)
      if len(asked) > 4:
        return refusal
      return httpx.Response(
        200, json={"answers": {key: {"noul": 0.0} for key in asked}}
      )

    out = ask(_client(handler), "http://model.test/v1", "example", {}, QUESTIONS)
    assert out.requests == 2 and set(out.answers) == set(QUESTIONS)
    assert sent[1:] == [
      ["line_0", "fits_0", "line_1", "fits_1"],
      ["line_2", "fits_2", "line_3", "fits_3"],
    ]

  def test_a_rate_limit_is_waited_out(self):
    calls: list[int] = []
    waits: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
      calls.append(1)
      if len(calls) < 3:
        return httpx.Response(429, headers={"retry-after": "2"})
      return httpx.Response(200, json={"answers": {"a": {"noul": 1.0}}})

    out = ask(
      _client(handler),
      "http://model.test/v1",
      "example",
      {},
      {"a": {"type": "noul"}},
      sleep=waits.append,
    )
    assert out.requests == 1 and waits == [2.0, 2.0]

  def test_a_failed_call_is_an_error_and_never_an_answer(self):
    with pytest.raises(DecisionModelError, match="HTTP 500"):
      ask(
        _client(lambda request: httpx.Response(500, text="down")),
        "http://model.test/v1",
        "example",
        {},
        {"a": {"type": "noul"}},
      )

  def test_a_question_left_unanswered_is_an_error(self):
    with pytest.raises(DecisionModelError, match="no answer"):
      ask(
        _client(lambda request: httpx.Response(200, json={"answers": {}})),
        "http://model.test/v1",
        "example",
        {},
        {"a": {"type": "noul"}},
      )


class TestFilerStyle:
  """The style SEC filings are standardized into: files only, apart from the
  Styles a ledger renders until it converges into them."""

  def test_it_never_reaches_a_database(self):
    from robosystems.taxonomy.discovery import FRAMEWORKS_DIR

    for manifest in FRAMEWORKS_DIR.glob("*/v*.json"):
      document = json.loads(manifest.read_text())
      listed = {p["standard"] for p in document.get("packages", [])}
      assert "rs-gaap-filer-styles" not in listed, manifest

  def test_it_holds_every_row_of_default_as_the_same_kind(self):
    default, filer = load_style(), load_style("CorporateFiler")
    for statement, rows in default.rows.items():
      if statement == "cashflow":
        # The one row that differs: a filer's cash flow opens on its profit
        # before minority interests, whatever it is tagged.
        opening = {"rs-gaap:NetIncomeLoss": "rs-gaap:ProfitLoss"}
        assert opening.keys() <= set(rows)
        rows = [opening.get(row, row) for row in rows]
      assert set(rows) <= set(filer.rows[statement])
      for row in rows:
        assert filer.is_total(row, statement) == default.is_total(row, statement)

  def test_a_combined_line_filers_report_has_a_row_of_its_own(self):
    filer = load_style("CorporateFiler")
    name = "us-gaap:SellingGeneralAndAdministrativeExpense"
    assert load_style().row_for(name, "income") != (
      "rs-gaap:SellingGeneralAndAdministrativeExpense",
      True,
    )
    assert filer.row_for(name, "income") == (
      "rs-gaap:SellingGeneralAndAdministrativeExpense",
      True,
    )

  def test_default_is_read_from_the_seeded_packages_alone(self):
    # Nothing a filer style declares may change the style a ledger renders.
    default = load_style()
    assert (
      "rs-gaap:SellingGeneralAndAdministrativeExpense" not in default.rows["income"]
    )
    assert default.target.version.startswith("BSC-CORP-IS02-CF1@")


class TestSectorFilerStyle:
  def test_a_filer_style_adds_up_in_its_own_calculation_network(self):
    corporate, bank = load_style("CorporateFiler"), load_style("BankFiler")
    assert "rs-gaap:InterestIncomeExpenseNet" in bank.totals["income"]
    assert "rs-gaap:InterestIncomeExpenseNet" not in corporate.totals["income"]
    # The two styles share a package and keep their totals apart.
    assert "rs-gaap:GrossProfit" in corporate.totals["income"]
    assert "rs-gaap:GrossProfit" not in bank.totals["income"]

  def test_a_filer_style_names_its_own_other_rows(self):
    bank = load_style("BankFiler")
    assert any(statement == "income" for statement, _ in bank.others)
