"""The per-filer catalog on the public CDN: the public pages' index, without a database.

``companies/{ticker}.json`` lists one filer's filings with their public
representations; ``companies/index.json`` lists every filer with its latest
filing and ``renderable`` / ``latest_renderable``, which the public company
pages select on, so it must be answerable from the index alone. Both fold the
processed Report/Entity parquet with each filing's ``manifest.json``. Files
are rewritten whole, never patched, so overlapping runs cannot corrupt one:
the later write is complete as of its read, stale by at most one cycle.
"""

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any

import pandas as pd
from dagster import AssetExecutionContext, BackfillPolicy, MaterializeResult, asset

from robosystems.adapters.sec.successions import (
  REASSIGNMENTS,
  SUCCESSIONS,
  Reassignment,
  Succession,
  predecessors_of,
  recorded_pairs,
)
from robosystems.adapters.sec.tickers import (
  apply_ticker_map,
  current_ticker_map,
  updated_aliases,
)
from robosystems.config import env
from robosystems.config.storage.shared import (
  FILING_ARTIFACT_MANIFEST,
  FILING_CATALOG_ALIASES_KEY,
  FILING_CATALOG_INDEX_KEY,
  FILING_ROBOTS_KEY,
  INDUSTRY_COMPANIES_KEY,
  INDUSTRY_VOCABULARY_KEY,
  PUBLIC_DATA_STORAGE_CLASS,
  DataSourceType,
  get_filing_artifact_key,
  get_filing_catalog_key,
  get_processed_key,
  get_viewer_link,
)
from robosystems.logger import logger
from robosystems.operations.aws.s3 import S3Client
from robosystems.taxonomy.industries import labels as industry_labels
from robosystems.taxonomy.industries import (
  load_companies,
  load_industries,
  memberships_by_cik,
)

from .configs import SEC_QUARTERS, SECFilingCatalogConfig, sec_quarter_partitions
from .text_index import _get_s3_client

CATALOG_VERSION = 2

# What a page can render a filing *from*. The document as filed is listed and
# served, never projected, so a filing carrying only that has nothing to show
# beyond its own metadata. Keep this in step with `renderable()` in
# roboinvestor-app's src/lib/filings/catalog.ts — the consumer of the flag.
RENDERABLE_KINDS = frozenset({"holon", "tavi"})
CATALOG_MEDIA_TYPE = "application/json"
CATALOG_CACHE_CONTROL = "public, max-age=60"
ROBOTS_CACHE_CONTROL = "public, max-age=3600"

# Filed documents, the text-block fragments and the narrative extracts are
# served, never indexed — the CDN adds the X-Robots-Tag on those extensions
# (cloudformation/s3.yaml). They must stay crawlable: a crawler that may not
# fetch a URL never sees its noindex, and indexes it bare from inbound links.
ROBOTS_TXT = "User-agent: *\nAllow: /\n"

REPORT_COLUMNS = [
  "identifier",
  "accession_number",
  "form",
  "filing_date",
  "report_date",
  "fiscal_year_focus",
  "fiscal_period_focus",
]
ENTITY_COLUMNS = [
  "identifier",
  "cik",
  "ticker",
  "name",
  "exchange",
  "sic",
  "sic_description",
]
RELATIONSHIP_COLUMNS = ["from", "to"]

TABLE_PATHS = {
  "Report": ("nodes", "Report"),
  "Entity": ("nodes", "Entity"),
  "ENTITY_HAS_REPORT": ("relationships", "ENTITY_HAS_REPORT"),
}


# ── the fold (pure) ─────────────────────────────────────────────────────────


def corpus_partitions(start_year: int) -> list[str]:
  """The quarter partitions the catalog spans."""
  return [q for q in SEC_QUARTERS if int(q.split("-")[0]) >= start_year]


def _text(value: Any) -> str | None:
  if value is None or (isinstance(value, float) and pd.isna(value)):
    return None
  text = str(value).strip()
  return text or None


def _int(value: Any) -> int | None:
  text = _text(value)
  if text is None:
    return None
  try:
    return int(float(text))
  except ValueError:
    return None


def filers(entities: pd.DataFrame) -> dict[str, dict[str, Any]]:
  """One row per CIK — its latest partition's Entity row, so a ticker or name
  change on a later filing wins.

  A combined filing whose fact names another registrant writes a placeholder
  row for it, the CIK for a name and nothing else, which never replaces a row
  that knows the filer.
  """
  out: dict[str, dict[str, Any]] = {}
  if entities.empty:
    return out
  ordered = entities.sort_values("partition", kind="stable")
  for row in ordered.to_dict(orient="records"):
    cik = _text(row.get("cik"))
    if not cik or (cik in out and _text(row.get("name")) == cik):
      continue
    out[cik] = {
      "cik": cik,
      "ticker": _text(row.get("ticker")),
      "name": _text(row.get("name")),
      "exchange": _text(row.get("exchange")),
      "sic": _text(row.get("sic")),
      "sic_description": _text(row.get("sic_description")),
      "industries": filer_industries(cik),
    }
  return out


def filer_industries(cik: str) -> list[dict[str, Any]]:
  """The filer's place in the industry classification, primary first; empty for
  a filer it does not place. Joined on the CIK."""
  return [dict(m) for m in memberships_by_cik().get(cik, ())]


def industry_documents() -> tuple[dict[str, Any], dict[str, Any]]:
  """The classification as published beside the catalog: its nodes, and the
  filers placed in it."""
  stamp = {
    "version": CATALOG_VERSION,
    "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
  }
  nodes = load_industries()
  vocabulary = {
    **stamp,
    "count": len(nodes),
    "industries": [
      {
        "id": n["id"],
        "parent": n["parent"] or None,
        "level": n["level"],
        "label": n["label"],
        "labels": industry_labels(n["id"]),
        "carried": n["carried"] == "yes",
        "replaced_by": n["replaced_by"] or None,
      }
      for n in nodes.values()
    ],
  }
  placements = load_companies()
  companies = {
    **stamp,
    "count": len(placements),
    "companies": [
      {
        "cik": p["cik"],
        "key": p["key"],
        "name": p["name"],
        "industry": p["industry"],
        "primary": p["primary"] == "yes",
        "method": p["method"],
        "confidence": p["confidence"],
        "review": p["review"] == "yes",
      }
      for p in placements
    ],
  }
  return vocabulary, companies


def one_filer_per_ticker(
  listed: dict[str, tuple[dict[str, Any], list[dict[str, Any]]]],
) -> tuple[dict[str, tuple[dict[str, Any], list[dict[str, Any]]]], set[str]]:
  """The listing with one filer per ticker, and the CIKs that hold a ticker
  another filer also carries.

  A ticker names its current holder. Two filers can carry the same one — a
  symbol reassigned after a delisting, a successor registrant — and the
  catalog has one file per ticker, so whichever was written last answered for
  both. The filer that filed last holds the ticker; the other is left out,
  its filings still in their own folders.
  """
  by_ticker: dict[str, list[str]] = {}
  for cik, (filer, _filings) in listed.items():
    if filer["ticker"]:
      by_ticker.setdefault(filer["ticker"].upper(), []).append(cik)
  kept = dict(listed)
  contested: set[str] = set()
  for ciks in by_ticker.values():
    if len(ciks) < 2:
      continue
    holder = max(ciks, key=lambda c: (listed[c][1][0]["filing_date"] or "", c))
    contested.add(holder)
    for cik in ciks:
      if cik != holder:
        del kept[cik]
  return kept, contested


def merge_successions(
  listed: dict[str, tuple[dict[str, Any], list[dict[str, Any]]]],
  by_cik: dict[str, list[dict[str, Any]]],
  successions: tuple[Succession, ...] | None = None,
) -> tuple[
  dict[str, tuple[dict[str, Any], list[dict[str, Any]]]], dict[str, list[str]]
]:
  """The listing with each successor holding its predecessors' filings too,
  and the predecessors merged into each, nearest first.

  A company that changes registrant keeps its ticker and its history, so the
  ticker's file carries both registrants' filings, each under its own CIK. A
  predecessor is merged once it no longer lists on its own: it lost the
  ticker to its successor, or still shares it. One that lists under another
  ticker keeps its own file.
  """
  successions = SUCCESSIONS if successions is None else successions
  out = dict(listed)
  merged: dict[str, list[str]] = {}
  for cik, (filer, filings) in listed.items():
    if cik not in out:
      continue
    joined = list(filings)
    for predecessor in predecessors_of(cik, successions):
      theirs = by_cik.get(predecessor)
      own = out.get(predecessor)
      if own and (own[0]["ticker"] or "").upper() != (filer["ticker"] or "").upper():
        continue
      if not theirs:
        continue
      out.pop(predecessor, None)
      joined.extend(theirs)
      merged.setdefault(cik, []).append(predecessor)
    if cik in merged:
      joined.sort(key=lambda f: (f["filing_date"] or "", f["accession"]), reverse=True)
      out[cik] = (filer, joined)
  return out, merged


def filings_by_cik(
  reports: pd.DataFrame,
  relationships: pd.DataFrame,
  entities: pd.DataFrame,
  form_types: list[str],
) -> dict[str, list[dict[str, Any]]]:
  """Each filer's listed filings, newest first, one per accession.

  A filing reprocessed into a later batch appears twice in the parquet; the
  last row read wins. Forms outside ``form_types`` carry no statements and are
  dropped.
  """
  out: dict[str, list[dict[str, Any]]] = {}
  if reports.empty or relationships.empty or entities.empty:
    return out
  entity_cik = {
    _text(identifier): _text(cik)
    for identifier, cik in zip(entities["identifier"], entities["cik"], strict=True)
  }
  report_entity = {
    _text(to): _text(source)
    for source, to in zip(relationships["from"], relationships["to"], strict=True)
  }
  wanted = {f.upper() for f in form_types}
  latest: dict[str, dict[str, Any]] = {}
  for row in reports.sort_values("partition", kind="stable").to_dict(orient="records"):
    accession = _text(row.get("accession_number"))
    form = (_text(row.get("form")) or "").upper()
    if not accession or form not in wanted:
      continue
    cik = entity_cik.get(report_entity.get(_text(row.get("identifier"))))
    if not cik:
      continue
    latest[accession] = {
      "cik": cik,
      "accession": accession,
      "form": form,
      "filing_date": _text(row.get("filing_date")),
      "report_date": _text(row.get("report_date")),
      "fiscal_year": _int(row.get("fiscal_year_focus")),
      "fiscal_period": _text(row.get("fiscal_period_focus")),
      "report_id": _text(row.get("identifier")),
    }
  for filing in latest.values():
    out.setdefault(filing["cik"], []).append(filing)
  for filings in out.values():
    filings.sort(key=lambda f: (f["filing_date"] or "", f["accession"]), reverse=True)
  return out


def filing_folder(filing: dict[str, Any]) -> tuple[str, str, str] | None:
  """``(year, cik, accession)`` of a filing's artifact folder, or None."""
  filing_date = filing.get("filing_date")
  if not filing_date:
    return None
  return filing_date[:4], filing["cik"], filing["accession"]


def viewer_link(viewer_url: str, url: str) -> str:
  return get_viewer_link(viewer_url, url)


def renderable(representations: list[dict[str, Any]] | None) -> bool:
  """Whether a filing has a representation a page can project."""
  return any((r or {}).get("kind") in RENDERABLE_KINDS for r in representations or [])


def renderable_summary(entries: list[dict[str, Any]]) -> dict[str, Any]:
  """Whether any of a filer's filings can be rendered, and the newest that can.

  ``latest_renderable`` is the filing the page shows, so its date is the
  page's honest last-modified; ``latest`` may have no artifacts at all.
  """
  newest = next((e for e in entries if renderable(e["representations"])), None)
  return {
    "renderable": newest is not None,
    "latest_renderable": None
    if newest is None
    else {
      "accession": newest["accession"],
      "form": newest["form"],
      "filing_date": newest["filing_date"],
      "report_date": newest["report_date"],
      "fiscal_year": newest["fiscal_year"],
      "fiscal_period": newest["fiscal_period"],
    },
  }


def build_company(
  filer: dict[str, Any],
  filings: list[dict[str, Any]],
  manifests: dict[str, dict[str, Any] | None],
  *,
  viewer_url: str,
) -> dict[str, Any]:
  """One filer's catalog file: its filings, each with the representations its
  manifest lists (none when the filing predates the artifacts), a viewer link
  per openable representation, and the latest filing per form."""
  entries = []
  latest: dict[str, str] = {}
  for filing in filings:
    manifest = manifests.get(filing["accession"]) or {}
    representations = list(manifest.get("representations") or [])
    viewer = {
      r["kind"]: viewer_link(viewer_url, r["url"])
      for r in representations
      if r.get("kind") in ("holon", "tavi") and r.get("url")
    }
    entries.append(
      {
        "accession": filing["accession"],
        # The registrant that filed it: a predecessor's, on a merged ticker.
        "cik": filing["cik"],
        "form": filing["form"],
        "filing_date": filing["filing_date"],
        "report_date": filing["report_date"],
        "fiscal_year": filing["fiscal_year"],
        "fiscal_period": filing["fiscal_period"],
        "report_id": filing["report_id"],
        "folder": manifest.get("folder"),
        "representations": representations,
        "viewer": viewer,
      }
    )
    if representations:
      latest.setdefault(filing["form"], filing["accession"])
  return {
    "version": CATALOG_VERSION,
    "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
    "source": "SEC EDGAR",
    **filer,
    "filings": entries,
    "latest": latest,
    **renderable_summary(entries),
  }


def index_row(
  filer: dict[str, Any],
  filings: list[dict[str, Any]],
  summary: dict[str, Any] | None = None,
  predecessors: list[str] | None = None,
) -> dict[str, Any]:
  """One filer's row. ``summary`` is its :func:`renderable_summary` — from this
  run for a filer it rewrote, carried forward from the previous index otherwise,
  and absent (so: not renderable) for a filer neither has seen. ``predecessors``
  are the registrants whose filings its file also carries."""
  newest = filings[0]
  return {
    **({"predecessors": predecessors} if predecessors else {}),
    "ticker": filer["ticker"],
    "cik": filer["cik"],
    "name": filer["name"],
    "exchange": filer["exchange"],
    "sic_description": filer["sic_description"],
    "industries": filer.get("industries") or [],
    "filings": len(filings),
    "latest": {
      "accession": newest["accession"],
      "form": newest["form"],
      "filing_date": newest["filing_date"],
      "report_date": newest["report_date"],
      "fiscal_year": newest["fiscal_year"],
      "fiscal_period": newest["fiscal_period"],
    },
    "renderable": bool(summary and summary.get("renderable")),
    "latest_renderable": (summary or {}).get("latest_renderable"),
  }


def build_index(
  rows: list[dict[str, Any]], released: list[dict[str, str]] | None = None
) -> dict[str, Any]:
  """The corpus index. ``released`` names each filer that gave a ticker up to
  a holder it is unrelated to, for the graph to follow."""
  companies = sorted(rows, key=lambda r: (r["ticker"] or "", r["cik"]))
  return {
    "version": CATALOG_VERSION,
    "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
    "source": "SEC EDGAR",
    "count": len(companies),
    "companies": companies,
    "released": released or [],
  }


def released_tickers(
  holders: dict[str, str],
  reassignments: tuple[Reassignment, ...] | None = None,
) -> list[dict[str, str]]:
  """The reassignments in force: ``holders`` is ``{cik: ticker}`` as listed,
  and a former holder is released once the recorded holder lists the ticker."""
  return [
    {"cik": row.former, "ticker": row.ticker}
    for row in (REASSIGNMENTS if reassignments is None else reassignments)
    if (holders.get(row.holder) or "").upper() == row.ticker
  ]


def unrecorded_takeovers(
  displaced: dict[str, str | None], holders: dict[str, str]
) -> list[str]:
  """Filers that lost a ticker to another registrant with no finding on
  record: ``"TICKER old→new"``, for someone to read the filings and add one."""
  by_ticker = {ticker.upper(): cik for cik, ticker in holders.items()}
  known = recorded_pairs()
  out = []
  for cik, ticker in sorted(displaced.items()):
    holder = by_ticker.get((ticker or "").upper())
    if holder and holder != cik and (cik, holder) not in known:
      out.append(f"{ticker} {cik}→{holder}")
  return out


# ── reads ────────────────────────────────────────────────────────────────────


def _table_keys(s3: Any, bucket: str, partition: str, table: str) -> list[str]:
  """Parquet keys of one table in one partition, in either layout the process
  stage has written (``nodes/Report/part.parquet`` or ``nodes/Report.parquet``)."""
  kind, name = TABLE_PATHS[table]
  base = get_processed_key(DataSourceType.SEC, "processed", f"filed={partition}", kind)
  keys: list[str] = []
  paginator = s3.get_paginator("list_objects_v2")
  for page in paginator.paginate(Bucket=bucket, Prefix=f"{base}/{name}"):
    for obj in page.get("Contents", []):
      key = obj["Key"]
      if key.endswith(".parquet") and (
        f"/{name}/" in key or key.endswith(f"/{name}.parquet")
      ):
        keys.append(key)
  return keys


def _read_table(
  s3: Any, bucket: str, keys: list[str], columns: list[str], partition: str
) -> pd.DataFrame:
  import io

  import pyarrow.parquet as pq

  frames = []
  for key in keys:
    try:
      body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
      table = pq.read_table(io.BytesIO(body))
      present = [c for c in columns if c in table.column_names]
      frame = table.select(present).to_pandas()
      for missing in columns:
        if missing not in frame.columns:
          frame[missing] = None
      frame["partition"] = partition
      frames.append(frame)
    except Exception as e:
      logger.warning(f"Failed to read parquet {key}: {e}")
  if not frames:
    return pd.DataFrame(columns=pd.Index([*columns, "partition"]))
  return pd.concat(frames, ignore_index=True)


def read_corpus(
  s3: Any, bucket: str, partitions: list[str]
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
  """The Report, Entity and ENTITY_HAS_REPORT rows of every partition, each row
  tagged with its partition."""
  reports, entities, relationships = [], [], []
  for partition in partitions:
    reports.append(
      _read_table(
        s3,
        bucket,
        _table_keys(s3, bucket, partition, "Report"),
        REPORT_COLUMNS,
        partition,
      )
    )
    entities.append(
      _read_table(
        s3,
        bucket,
        _table_keys(s3, bucket, partition, "Entity"),
        ENTITY_COLUMNS,
        partition,
      )
    )
    relationships.append(
      _read_table(
        s3,
        bucket,
        _table_keys(s3, bucket, partition, "ENTITY_HAS_REPORT"),
        RELATIONSHIP_COLUMNS,
        partition,
      )
    )
  return (
    _concat(reports, REPORT_COLUMNS),
    _concat(entities, ENTITY_COLUMNS),
    _concat(relationships, RELATIONSHIP_COLUMNS),
  )


def _concat(frames: list[pd.DataFrame], columns: list[str]) -> pd.DataFrame:
  """Concatenate the non-empty frames (an empty one would only warn), else an
  empty frame with the expected columns."""
  present = [f for f in frames if not f.empty]
  if not present:
    return pd.DataFrame(columns=pd.Index([*columns, "partition"]))
  return pd.concat(present, ignore_index=True)


def read_manifests(
  s3: Any,
  bucket: str,
  filings: list[dict[str, Any]],
  workers: int,
) -> dict[str, dict[str, Any] | None]:
  """Each filing's manifest, or None when the filing has none yet."""

  def one(filing: dict[str, Any]) -> tuple[str, dict[str, Any] | None]:
    folder = filing_folder(filing)
    if folder is None:
      return filing["accession"], None
    key = get_filing_artifact_key(*folder, FILING_ARTIFACT_MANIFEST)
    try:
      body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
      return filing["accession"], json.loads(body)
    except s3.exceptions.NoSuchKey:
      return filing["accession"], None
    except Exception as e:
      logger.warning(f"Manifest read failed for {key}: {e}")
      return filing["accession"], None

  with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
    return dict(pool.map(one, filings))


def read_prior_index(s3: Any, bucket: str) -> dict[str, dict[str, Any]]:
  """What the previous index published for each filer, keyed by CIK: its ticker
  and renderability.

  A run reads manifests only for the filers it touches but writes every filer's
  index row, so untouched filers carry theirs forward from here (one GET instead
  of a manifest per filing). No index yet means every filer is new. An index that
  cannot be read fails the run: carrying nothing forward would publish every
  untouched filer as not renderable.
  """
  try:
    body = s3.get_object(Bucket=bucket, Key=FILING_CATALOG_INDEX_KEY)["Body"].read()
  except s3.exceptions.NoSuchKey:
    return {}
  companies = json.loads(body).get("companies") or []
  return {
    row["cik"]: {
      "ticker": row.get("ticker"),
      "renderable": row.get("renderable", False),
      "latest_renderable": row.get("latest_renderable"),
      "predecessors": row.get("predecessors"),
      "industries": row.get("industries"),
    }
    for row in companies
    if row.get("cik")
  }


def read_aliases(s3: Any, bucket: str) -> dict[str, dict[str, Any]]:
  """Old ticker → the filer that left it. None yet means none."""
  try:
    body = s3.get_object(Bucket=bucket, Key=FILING_CATALOG_ALIASES_KEY)["Body"].read()
  except s3.exceptions.NoSuchKey:
    return {}
  return json.loads(body).get("aliases") or {}


# ── the asset ────────────────────────────────────────────────────────────────


def _run_partitions(context: AssetExecutionContext) -> set[str]:
  try:
    return set(context.partition_keys)
  except Exception:
    return {context.partition_key}


def _dump(document: dict[str, Any]) -> str:
  return json.dumps(document, separators=(",", ":"), ensure_ascii=False)


@asset(
  group_name="sec_pipeline",
  description="Regenerate the per-filer catalog and corpus index on the public CDN",
  kinds={"s3"},
  deps=["sec_processed_filings"],
  partitions_def=sec_quarter_partitions,
  backfill_policy=BackfillPolicy.single_run(),
  metadata={
    "pipeline": "sec",
    "stage": "catalog",
  },
)
def sec_filing_catalog(
  context: AssetExecutionContext,
  config: SECFilingCatalogConfig,
) -> MaterializeResult:
  """Fold the processed Report/Entity tables and the filings' manifests into
  the filer catalog and corpus index on the public CDN.

  Partitioned by quarter. Rewrites the catalog file of every filer with a
  filing in the run's partitions (every filer on ``full_rebuild``), and the
  corpus index always. A filer new to the index or under a new ticker is rewritten
  whichever partition it files in, with a copy at each ticker it left.
  """
  public_bucket = env.PUBLIC_DATA_BUCKET
  if not public_bucket:
    context.log.warning("No public data bucket configured; catalog skipped")
    return MaterializeResult(metadata={"status": "skipped", "reason": "no_bucket"})

  s3 = _get_s3_client()
  writer = S3Client()
  processed_bucket = env.SHARED_PROCESSED_BUCKET
  run_partitions = _run_partitions(context)
  partitions = corpus_partitions(config.start_year)
  context.log.info(
    f"Catalog: folding {len(partitions)} partitions from {config.start_year}; "
    f"run partitions {sorted(run_partitions)}"
  )

  reports, entities, relationships = read_corpus(s3, processed_bucket, partitions)
  context.log.info(
    f"Read {len(reports)} report rows, {len(entities)} entity rows, "
    f"{len(relationships)} entity-report rows"
  )
  by_cik = filings_by_cik(reports, relationships, entities, config.form_types)
  try:
    prior = read_prior_index(s3, public_bucket)
    prior_aliases = read_aliases(s3, public_bucket)
  except Exception as e:
    # A full rebuild reads every manifest, so it needs neither file, and it is
    # how a bad one gets replaced.
    if not config.full_rebuild:
      raise
    context.log.warning(f"Rebuilding without the prior catalog state: {e}")
    prior, prior_aliases = {}, {}
  prior_tickers = {c: r["ticker"] for c, r in prior.items() if r.get("ticker")}
  # Applied even with no map: the published tickers still outrank the rows' own.
  stored_rows = filers(entities)
  filer_rows = apply_ticker_map(
    stored_rows,
    current_ticker_map(s3, env.SHARED_RAW_BUCKET) or {},
    filed=set(by_cik),
    prior=prior_tickers,
  )

  listed: dict[str, tuple[dict[str, Any], list[dict[str, Any]]]] = {}
  for cik, filer in filer_rows.items():
    if config.require_ticker and not filer["ticker"]:
      continue
    filings = by_cik.get(cik)
    if filings:
      listed[cik] = (filer, filings)

  # Before the last-filer rule: a recorded successor holds a shared ticker
  # whichever of the two filed last.
  listed, merged = merge_successions(listed, by_cik)
  listed, contested = one_filer_per_ticker(listed)

  if config.full_rebuild:
    touched = set(listed)
  else:
    in_run = entities[entities["partition"].isin(list(run_partitions))]
    touched = {c for c in (_text(v) for v in in_run["cik"]) if c} & set(listed)
    # A contested ticker's file is rewritten on every run: the other filer may
    # have written it last, and its holder may not file in this partition.
    touched |= contested
    # A filer new to the index, or under a new ticker, has no file there yet.
    touched |= {
      cik
      for cik, (filer, _) in listed.items()
      if ((prior.get(cik) or {}).get("ticker") or "").upper() != filer["ticker"].upper()
    }
    # A filer placed, moved or dropped by the industry classification since its
    # file was written.
    touched |= {
      cik
      for cik, (filer, _) in listed.items()
      if (filer.get("industries") or [])
      != ((prior.get(cik) or {}).get("industries") or [])
    }
    # A filer whose file gains or loses a predecessor's filings.
    touched |= {
      cik
      for cik in listed
      if (merged.get(cik) or []) != ((prior.get(cik) or {}).get("predecessors") or [])
    }
  context.log.info(
    f"{len(listed)} filers listed; rewriting {len(touched)}"
    + (
      f" ({len(contested)} hold a ticker another filer also carries)"
      if contested
      else ""
    )
  )

  listed_tickers = {
    cik: filer["ticker"] for cik, (filer, _) in listed.items() if filer["ticker"]
  }
  aliases = updated_aliases(
    prior_aliases,
    listed_tickers,
    prior_tickers,
    datetime.now(UTC).date().isoformat(),
  )
  old_tickers: dict[str, list[str]] = {}
  for old, entry in sorted(aliases.items()):
    old_tickers.setdefault(entry["cik"], []).append(old)

  # A filer leaves the index when its ticker goes to another registrant: its
  # successor, whose file now carries its filings, or an unrelated holder.
  succeeded = {p for predecessors in merged.values() for p in predecessors}
  displaced = {
    cik: stored_rows[cik]["ticker"]
    for cik in by_cik
    if cik in filer_rows
    and cik not in succeeded
    and stored_rows[cik]["ticker"]
    and not filer_rows[cik]["ticker"]
  }
  unrecorded = unrecorded_takeovers(displaced, listed_tickers)
  if unrecorded:
    context.log.error(
      f"{len(unrecorded)} tickers changed registrant with no succession or "
      f"reassignment on record: {', '.join(unrecorded[:50])}"
    )
  # Nothing else should leave it except through a rename, which is an alias.
  dropped = sorted(
    str(row["ticker"])
    for cik, row in prior.items()
    if cik not in listed and cik not in succeeded and cik not in displaced
  )
  if dropped:
    context.log.error(
      f"{len(dropped)} filers left the catalog index: {', '.join(dropped[:50])}"
    )

  written = 0
  failed = 0
  # Filers whose own file did not upload: the index keeps what it last published
  # for them, so the next run sees the difference and writes the file again.
  unwritten: set[str] = set()
  summaries: dict[str, dict[str, Any]] = {}
  for cik in sorted(touched):
    filer, filings = listed[cik]
    manifests = read_manifests(s3, public_bucket, filings, config.manifest_workers)
    document = build_company(filer, filings, manifests, viewer_url=config.viewer_url)
    former = old_tickers.get(cik)
    if former:
      document["former_tickers"] = former
    if cik in merged:
      document["predecessors"] = [
        {"cik": p, "name": (filer_rows.get(p) or {}).get("name")} for p in merged[cik]
      ]
    summaries[cik] = {
      "renderable": document["renderable"],
      "latest_renderable": document["latest_renderable"],
    }
    # An old ticker keeps a whole document, so a reader that has not learned
    # about moves still works; one that has can redirect on `moved_to`.
    for key, body in (
      (filer["ticker"], document),
      *((old, {**document, "moved_to": filer["ticker"]}) for old in former or []),
    ):
      ok = writer.upload_string(
        _dump(body),
        public_bucket,
        get_filing_catalog_key(key),
        content_type=CATALOG_MEDIA_TYPE,
        cache_control=CATALOG_CACHE_CONTROL,
        storage_class=PUBLIC_DATA_STORAGE_CLASS,
      )
      written += int(ok)
      failed += int(not ok)
      if not ok and key == filer["ticker"]:
        unwritten.add(cik)

  aliases_ok = writer.upload_string(
    _dump(
      {
        "version": CATALOG_VERSION,
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "aliases": aliases,
      }
    ),
    public_bucket,
    FILING_CATALOG_ALIASES_KEY,
    content_type=CATALOG_MEDIA_TYPE,
    cache_control=CATALOG_CACHE_CONTROL,
    storage_class=PUBLIC_DATA_STORAGE_CLASS,
  )

  index = build_index(
    [
      index_row(
        {**filer, "industries": (prior.get(cik) or {}).get("industries") or []}
        if cik in unwritten
        else filer,
        fs,
        summaries.get(cik) or prior.get(cik),
        merged.get(cik),
      )
      for cik, (filer, fs) in listed.items()
    ],
    released_tickers(listed_tickers),
  )
  # The index is what the next run compares against, so it goes last, and not
  # at all without the aliases: that run then finds the same renames again.
  index_ok = aliases_ok and writer.upload_string(
    _dump(index),
    public_bucket,
    FILING_CATALOG_INDEX_KEY,
    content_type=CATALOG_MEDIA_TYPE,
    cache_control=CATALOG_CACHE_CONTROL,
    storage_class=PUBLIC_DATA_STORAGE_CLASS,
  )

  for key, body in zip(
    (INDUSTRY_VOCABULARY_KEY, INDUSTRY_COMPANIES_KEY),
    industry_documents(),
    strict=True,
  ):
    failed += not writer.upload_string(
      _dump(body),
      public_bucket,
      key,
      content_type=CATALOG_MEDIA_TYPE,
      cache_control=ROBOTS_CACHE_CONTROL,
      storage_class=PUBLIC_DATA_STORAGE_CLASS,
    )

  writer.upload_string(
    ROBOTS_TXT,
    public_bucket,
    FILING_ROBOTS_KEY,
    content_type="text/plain",
    cache_control=ROBOTS_CACHE_CONTROL,
    storage_class=PUBLIC_DATA_STORAGE_CLASS,
  )

  # The public pages key their indexability off this count.
  renderable_filers = sum(1 for row in index["companies"] if row["renderable"])

  context.log.info(
    f"Catalog: {written} filer files written, {failed} failed, "
    f"index of {index['count']} ({renderable_filers} renderable) "
    f"{'written' if index_ok else 'FAILED'}"
  )
  return MaterializeResult(
    metadata={
      "status": "success" if failed == 0 and index_ok else "partial",
      "graph_id": config.graph_id,
      "filers_listed": len(listed),
      "filers_renderable": renderable_filers,
      "filers_written": written,
      "filers_failed": failed,
      "filers_dropped": len(dropped),
      "filers_merged": len(succeeded),
      "tickers_unrecorded": len(unrecorded),
      "ticker_aliases": len(aliases),
      "index_written": index_ok,
      "partitions": len(partitions),
    }
  )
