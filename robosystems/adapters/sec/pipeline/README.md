# SEC Pipeline

Dagster orchestration for the SEC adapter: assets, jobs, sensors, and the
nightly schedule. The adapter code these assets drive — clients, processors,
enrichment — is documented in [`../README.md`](../README.md).

`dagster/definitions.py` collects everything here through one entry point:

```python
from robosystems.adapters.sec.pipeline import get_dagster_components

components = get_dagster_components()
# {"assets": [...], "jobs": [...], "sensors": [...], "schedules": [...]}
```

## Stages

The chain is **Download → Process → Build → Replica refresh**, with text indexing
and the filer catalog branching off Process in parallel. The build is one job of
two steps, the staging file and the graph file, done in the run's own ECS task;
no graph instance takes part.

### 1. Download — `sec_raw_filings`

Discovers filings through the EFTS API and downloads XBRL ZIPs to S3,
rate-limited to stay well inside EDGAR's 10 req/s ceiling (see
[`../README.md`](../README.md)).

```bash
uv run dagster asset materialize -m robosystems.dagster \
  --select sec_raw_filings --partition 2024-Q1
```

### 2. Process — `sec_processed_filings`

Turns raw XBRL into parquet part files, one per table per batch, and runs inline
semantic enrichment. **One batch per run, then the container exits** — up to 250
filings (`SEC_PROCESS_BATCH_SIZE`), after which the sensor re-triggers if pending
files remain. Exiting is the memory-release mechanism, not a failure.

Memory is the binding constraint: the small batch keeps Arrow concatenation
under roughly 325 MB peak, shared tables (Element, Label, …) are deduped within
the batch in pure Arrow, and `del` plus `gc.collect()` runs after each table
upload. Cross-batch dedup is DuckDB's job at the staging stage, not this one.

**Spot resilience.** Each filing's results are cached to S3 as a zip immediately
after processing, so a restart restores from cache rather than reprocessing. A
SIGTERM handler stops the loop and attempts a best-effort flush; if the two-minute
spot window allows, filings are consolidated and marked success, and if it does
not, the cache covers them on the next run. Nothing is lost either way.

**A filing that ends the run.** A run that dies leaves its batch `processing`,
and the next run returns it to `pending`. The filing that was in flight (the
last one started, with no cached result) is the one counted: after three such
runs it becomes `error`, so the quarter moves on without it.

**Public artifacts.** While the model is in hand, the processor also writes
the filing's portable representations to the public-data bucket, in the
folder its externalized text blocks use (`{year}/{cik}/{accession}/`): the
`holon.jsonld` (text blocks as their CDN URLs), the Project Tavi compiled
model `tavi.json` with its `tavi.gaps.json` sidecar, the primary document as
filed, and a `manifest.json` naming what was written. Gated by
`SEC_FILING_ARTIFACTS_ENABLED`; never fails the filing
(`processors/artifacts.py`). A backfill of the artifacts is a reprocess.

The holon, the Tavi model and the filed document are stored gzipped, as
`Content-Encoding: gzip` under the same key and media type — the CDN compresses
neither `application/ld+json` nor anything over 10 MB itself, and serves a
stored encoding as it is. A browser or an HTTP library decodes it before
anything reads a byte; **boto3 does not**, so a reader that takes these objects
straight from the bucket goes through `S3Client.read_string`, which does
(`download_string` decodes too, but returns `None` on any failure, so it is
kept for best-effort reads such as text-block fragments).
The manifest stays plain (the catalog reads it with raw boto3) and its `bytes`
are the decoded sizes. The bytes are deterministic (`gzip_artifact`: level 6,
no timestamp), so a reprocess still rewrites the same object. Every write to
the public bucket names `INTELLIGENT_TIERING` on the PUT rather than leaving it
to the bucket's lifecycle rule; the opt-in Archive tiers need an async restore
and must never be enabled there.

Output layout:

```
s3://{bucket}/sec/processed/filed=2024-Q1/nodes/Entity/part_{uuid}.parquet
```

One part file per table per batch, UUID-named so runs never collide. DuckDB reads
both this layout and the older flat `TABLE.parquet` form.

```bash
uv run dagster asset materialize -m robosystems.dagster \
  --select sec_processed_filings --partition 2024-Q1
```

### 3. Staging file — `sec_staging_built`

Loads the processed parquet of the graph's years into a new DuckDB file, in the
run's own process, and publishes it to S3. Every build stages everything: a
table's rows are deduplicated with `GROUP BY` + `FIRST()`, then each `Entity`
takes the row of the last quarter it filed in (`keep_latest_entities`), and
today's tickers and the industries are stamped. An error, a partial result or a table passed over publishes nothing.

The published file is what the graph step reads, and what the knowledge
artifacts are built from.

### 4. Graph file — `sec_graph_built`

Fetches the staging file, adds the standardized statements to that copy, starts
a Graph API beside itself on the loopback address, materializes on it, compares
every table's row count with what was staged, and publishes the file the
replicas boot from. It also records the repository in the platform database.

- A table that fails to load ends the build and publishes nothing. Row counts
  that differ stop a `replace_published` run; a trial is published with the
  differences recorded.
- `ladybug_memory_mb` is the engine's buffer pool for the load, 44 GB by
  default in a 60 GB task.
- `standardize` (on by default) reads every 10-K and 10-Q in the staging file
  into its filer's reporting style, applies the fix batches under
  `sec/standardization/fixes/` in the processed bucket, derives each filer's
  quarters, and adds the statements, the filers' series and their lineage to
  the fetched copy. Every filing is computed on every build, so a changed rule
  or fix reaches all of them and nothing is kept between runs. The staging
  file on S3 is not written: it holds only what was filed. A build that finds
  no fix batches stops, and the run records the ones it used.

### Running a build — `sec_graph_build`

The job's default config is the nightly build: the `sec` graph, 2024 on, over the
published files. The launchpad opens on it, and a launch with no config runs it.
The queue admits one build at a time (the `graph_build` tag).

Give both steps a config to build something else:

- **A trial.** A `trial` name in place of `replace_published` sends each file to
  a scratch object (`shared-repositories/staging-builds/` and
  `shared-repositories/graph-builds/`) and leaves the published ones alone. The
  graph step's `staging_trial` is the trial it reads.
- **Another graph.** A `graph_id` such as `sec_banks`, with its own
  `start_year` and `end_year`, builds a separate file. The replicas serve only
  the graphs they are deployed with, so a new file is not served by being built.

```bash
uv run dagster job launch -m robosystems.dagster -j sec_graph_build \
  --config-json '{"ops": {
    "sec_staging_built": {"config": {"trial": "fit1", "duckdb_memory_limit": "48GB"}},
    "sec_graph_built": {"config": {"staging_trial": "fit1", "trial": "fit1"}}}}'
```

A run is refused when:

- it names neither a `trial` nor `replace_published`, or both;
- it would replace the `sec` staging file over other years than the graph holds;
- `duckdb_memory_limit` is missing;
- only one step was given a config, or the two do not name the same graph and
  trial (the default would fill in the other, and rebuild `sec`);
- it was started from the asset graph rather than the job, so it carries neither
  the task size nor the queue tag.

**Disk.** The staging file and the graph file are on one disk together. The job
asks ECS for an EBS volume (`build_disk_tags`), made when the task starts and
deleted when it stops; the Dagster stack's `BuildJobTaskDefinition` mounts it
and points `DUCKDB_STAGING_PATH` and `LBUG_DATABASE_PATH` at it. Its size is the
tuning parameter `graph_build/VOLUME_GB` (300): raise it for a longer history
with `just ssm-set <env> tuning/graph_build/VOLUME_GB 600`, then restart the
Dagster daemon and webserver, which read it at boot. Where the stack offers
none, the build uses the task's own disk, which stops at 200 GB and is too slow
for a load of the whole graph. AWS attaches no volume to a Fargate task in the
zone `use1-az3`, so the Dagster stack's subnets must not include it.

**In development** the orchestrator and the Graph API share the staging folder:
the staging file is built in place and the graph is loaded on the running Graph
API, as filed, with no standardized statements. Nothing goes to S3, and the
refusals above do not apply.

```bash
just sec-stage               # the staging file
just sec-materialize-graph   # the graph, from the staging file as it is
```

### 5. Text indexing — `sec_narratives_indexed`, `sec_ixbrl_disclosures_indexed`

Both depend on `sec_processed_filings` and run parallel to the DuckDB branch,
indexing into OpenSearch for hybrid BM25 + KNN search.

OpenSearch is opt-in (`OPENSEARCH_ENABLED`). Where it is off, the nightly chain
does not launch these two jobs and `just sec-load` builds the graph only.

| Asset | Source | Content |
|-------|--------|---------|
| `sec_narratives_indexed` | Raw filing ZIPs | Item sections — MD&A, Risk Factors, Business, Cybersecurity — from 10-K/10-Q |
| `sec_ixbrl_disclosures_indexed` | Raw ZIPs + Fact parquets | iXBRL disclosure sections with XBRL element metadata and a CDN `content_url` for graph cross-reference |

### 6. Publish

The staging and graph files are published by the build itself. Two snapshots are
copies for the public:

- `sec_lbug_r2_published` — a Cloudflare R2 copy for zero-egress subscriber
  downloads (manual). It fetches the published graph file onto its own task's
  disk, compresses it, counts the same file, and once the upload succeeds writes
  `sec.stats.json` beside the archive, paired to it by compressed size. It waits
  its turn behind a build (the `graph_build` tag), which replaces the file it
  reads
- `sec_lbug_hf_published` — copies the R2 snapshot to the public Hugging Face
  dataset (manual only) and rewrites the dataset card from `dataset_card.md`
  and those stats. A missing or mismatched stats file stops the run before the
  copy starts; re-run the R2 publish to fix it

`sec_knowledge_artifacts` builds the corpus-level artifacts from the published
DuckDB file.

### 7. Catalog — `sec_filing_catalog`

The public pages' index, without a database. Folds the processed Report,
Entity and ENTITY_HAS_REPORT parquet of every partition from `start_year`
on, joined to each filing's `manifest.json`, into `companies/{ticker}.json`
per filer and `companies/index.json` for the corpus, on the public CDN.
Files are regenerated whole — every filer with a filing in the run's
partitions, all of them on `full_rebuild`, the index always — so overlapping
runs cannot corrupt one. Also writes `robots.txt` (`Allow: /`) on every run.
Chained off processing by `sec_incremental_pipeline_sensor`, beside the text
index at night and alone on an intraday pass; the job is `sec_catalog` (a job may
not share its asset's name).

A ticker names one filer. Two can carry the same symbol (one reassigned after
a delisting, a successor registrant); the filer that filed last holds it and
the other is left out of the catalog, its filings still in their folders. A
contested ticker's file is rewritten on every run. The catalog is also how
the tools that read a filing whole find a ticker's report (`describe-filing`,
`search-text`, `read-text`, `disclosures`, `information-block`), so a wrong
file here is a wrong company there.

```bash
uv run dagster asset materialize -m robosystems.dagster \
  --select sec_filing_catalog --partition 2026-Q3
```

### 8. Filed documents — `sec_current_reports`, `sec_filing_documents`

The documents the XBRL path does not bring, fetched from EDGAR once and served
from the public bucket (`documents.py`). Neither goes into OpenSearch: the
`describe-filing` / `search-text` / `read-text` tools read a filing whole from
its folder, as `information-block` does.

- **`sec_current_reports`** — 8-K earnings releases. EFTS lists the quarter's
  8-Ks with the items each reports (a window over EFTS' 10k ceiling is
  halved); those reporting a wanted item (2.02 / 7.01 by default) from a filer
  the corpus holds have their `-xbrl.zip` fetched — one request, the exhibits
  ride inside — into `sec/8k/filed={quarter}/` in the raw bucket, apart from
  the `sec/year=` tree the process stage reads. The 8-K and its EX-99 exhibits
  (classified by the 8-K's own exhibit index, then the file's heading, then
  its name) go to the filing's public folder with a `manifest.json`, and the
  filer's releases list `current-reports/{cik}.json` gains the filing — how an
  8-K is found, since it is in neither the graph nor the catalog. A zip
  already in raw is read from there, so a re-run fetches nothing from EDGAR
  but the EFTS pages. A filing already published is listed from its manifest,
  so a run that ended before its lists were written is repaired by the next;
  a manifest that cannot be read, or names no files, is published again; and a
  list that would not change is not rewritten. A combined 8-K is published
  once, under its first registrant, and listed under every registrant the
  corpus holds: each entry's `folder` says where the files are.
- **`sec_filing_documents`** — the primary document of a filing processed
  before inline XBRL. Its zip held the instance only, so its folder has the
  holon and the Tavi but not the document; the manifest names it, one request
  fetches it, and the manifest lists it. The work list comes from the
  processed Report rows and the manifests, so EDGAR sees only the document
  requests. A reprocess keeps the fetched document in the manifest.

Both are quarter-partitioned and run a selected range in one run, a quarter at
a time. Every job that pulls from EDGAR (these two and `sec_download`) carries
the `edgar` run tag, which `dagster.yaml` limits to one at a time, and the two
assets refuse to start while another pull is running — a run launched past
the queue (the Materialize button, `dagster asset materialize`) carries no
tag, so launch them through their jobs. The releases lists are read-merge-
written, which is safe only because of that: never run the capture by hand
beside the nightly chain.

```bash
uv run dagster job launch -m robosystems.dagster \
  -j sec_current_reports_capture --partition 2026-Q3
```

## Nightly chain

```
9pm ET — sec_incremental_download_schedule
  → download (the current Eastern-time quarter only)

sec_incremental_pipeline_sensor
  → process (250-filing batches, looping; spot-safe via the S3 cache)
  → once the partition has drained, all at once:
      graph build (staging file, then graph file)
      text indexing (narratives, iXBRL disclosures)
      filer catalog (companies/*.json + index.json on the public CDN)

sec_graph_refresh_sensor
  → replica refresh, after a nightly build (rolling, min_healthy=100%)

sec_current_reports_sensor
  → 8-K earnings releases, the last 7 days (after the download, never beside it)
```

The download's quarter travels down the chain as the partition, so the indexes
and the catalog work on the quarter that was downloaded, even when a run finishes
after midnight on a quarter's last day. The build has no partition: it reads every
quarter. A build launched by hand refreshes no replicas; run
`shared_replicas_refresh` when its file should be served.

## Intraday

The graph is rebuilt once a night. What is read from a filing's public folder
does not need the graph, so two schedules bring it forward to the day of
filing. Both are tagged `mode=intraday` and neither builds the graph.

```
09:45, 13:45, 17:45 ET — sec_intraday_download_schedule
  → download (today and the two days before, within the quarter)

sec_incremental_pipeline_sensor
  → process, only when the download found something new
  → filer catalog, once the partition has drained   (no graph build)

every 30 min, 06:00–20:30 ET — sec_current_reports_intraday_schedule
  → 8-K earnings releases, today and the two days before
```

- **Same day:** a new 10-K / 10-Q's holon and document are published by the
  process stage and listed by the catalog. Every tool that reads the filing
  whole resolves a ticker through the catalog, so `describe-filing`,
  `search-text`, `read-text`, `disclosures`, `information-block`, the viewer
  and the filer pages have it. An 8-K is readable within the half hour, plus
  whatever lag EFTS adds.
- **Tickers:** the catalog applies EDGAR's current map (`adapters/sec/tickers.py`)
  on every run; staging then stamps what the catalog published onto Entity, so
  the two cannot disagree. A renamed filer's old file stays whole, with
  `moved_to`, and `aliases.json` names it. Tools go by CIK for a renamed filer,
  so they work in the hours before the graph catches up.
- **Industries:** staging places each filer in the industry classification
  (`frameworks/industries/`), joined on CIK: it rebuilds the `Industry` nodes and
  `ENTITY_HAS_INDUSTRY` edges and sets `Entity.industry` on every run, so an edit
  to those files reaches the graph with the next rebuild. The catalog carries the
  same placement: each filer's file and index row have `industries`, primary
  first, and a filer the classification places, moves or drops is rewritten on
  the next run whichever partition it files in. The classification itself is
  published beside the catalog as `industries/industries.json` and
  `industries/companies.json`.
- **Registrants:** a ticker that moves to another CIK is decided by
  `adapters/sec/successions.py`. A recorded successor's file carries its
  predecessors' filings (each entry names the `cik` that filed it), and the
  stamp puts the ticker on both Entity rows. A recorded reassignment releases
  the former holder. A pair with neither is logged as an error on every run
  (`tickers_unrecorded`): read the two filers' forms on EDGAR, look for an
  8-K12B on the new one, and add a row.
- **Next morning:** the graph (`financial-statement-analysis`,
  `build-fact-grid`, Cypher) and document search (indexing stays on the
  nightly chain). For those hours a filing is known to the tools that read it
  whole and not to the numbers tools, and a report named by `report_id` alone
  is still looked up on the graph.
- **The night is unchanged.** The nightly download reads the whole quarter and
  the nightly build reads every processed filing, so everything an intraday pass
  processed is in the graph with the rest. A nightly download that
  finds an intraday process run still going asks for its own: an intraday run
  ends at the catalog, and the `quarter` run-queue limit holds the nightly one
  behind it.
- **Cost.** The look-back (`since_days` on the download) is what keeps a pass
  cheap: a whole-quarter download refreshes the submissions of every filer in
  the quarter, thousands of EDGAR requests late in a quarter, where a pass
  refreshes the filers of three dates. A pass that finds nothing new stops
  after the download. An 8-K tick pages the 8-Ks of its three dates, lists the
  corpus, and reads the manifest of each release it wants; it fetches and
  lists only what is new. The `edgar` run-queue limit serializes both
  schedules with each other and with the nightly download, and an 8-K tick
  that finds a capture still queued or running is skipped.
- **What the look-back does not reach.** A filing dated on a Friday after the
  last pass, or on a quarter's last day, is outside Monday's or the new
  quarter's window: those are the nightly run's, which reads the whole quarter.
  The 8-K schedule stops at 20:30 so the nightly chain's week-long capture is
  not queued behind it, and that capture is asked for even with an intraday one
  in the queue.
- **A listing pass can be late.** If the catalog is already running when a
  pass finishes processing, that pass is not listed until the next one that
  finds something, or the night. One more run each way for the failure alarm
  to see: an intraday run that fails is healed by the next, but it alarms.

**All sensors and schedules start STOPPED.** Enable them in the Dagster UI
when you want the automated chain; nothing runs on its own after a fresh deploy.

| Sensor / schedule | Triggers | Role |
|-------------------|----------|------|
| `sec_incremental_download_schedule` | `sec_download_job` | 9pm ET weekdays, the whole quarter |
| `sec_intraday_download_schedule` | `sec_download_job` | 09:45, 13:45, 17:45 ET weekdays, a three-date look-back |
| `sec_current_reports_intraday_schedule` | `sec_current_reports_job` | every 30 min, 06:00–20:30 ET weekdays, a three-date look-back |
| `sec_incremental_pipeline_sensor` | `sec_process_job`, `sec_graph_build_job`, `sec_narratives_index_job`, `sec_ixbrl_index_job`, `sec_filing_catalog_job` | download → process (batched loop) → once drained, the graph build, the indexes and the catalog (nightly), or the catalog alone (intraday) |
| `sec_graph_refresh_sensor` | `shared_replicas_refresh_job` | nightly graph build → replica refresh |
| `sec_current_reports_sensor` | `sec_current_reports_job` | download → the week's 8-K earnings releases |
| `sec_processing_sensor` | `sec_process_job` | backfill: discovers pending SourceFiles across all quarters, polls every 5 min |

`sec_processing_sensor` is for bulk and manual processing, not the nightly path.

## Jobs

Eleven jobs are exported. The nightly path uses `sec_download_job`,
`sec_process_job`, `sec_graph_build_job`, the two index jobs,
`sec_filing_catalog_job` and `sec_current_reports_job`. The rest are run by
hand: `sec_filing_documents_job` (a backfill), `sec_artifact_generation_job`, and
the snapshots to R2 and Hugging Face (`sec_lbug_r2_publish_job`,
`sec_lbug_hf_publish_job`).

## Run configurations

All in `configs.py`:

| Config | Asset | Key options |
|--------|-------|-------------|
| `SECDownloadConfig` | `sec_raw_filings` | `form_types`, `tickers`, `since_days`, `dry_run` |
| `SECProcessConfig` | `sec_processed_filings` | `batch_size`, `continue_on_error`, `form_types` |
| `SECStagingBuildConfig` | `sec_staging_built` | `graph_id`, `start_year`/`end_year`, `duckdb_memory_limit`, `duckdb_threads`, `trial`, `replace_published` |
| `SECGraphBuildConfig` | `sec_graph_built` | `graph_id`, `staging_trial`, `trial`, `replace_published`, `standardize`, `ladybug_memory_mb` |
| `SECArtifactConfig` | `sec_knowledge_artifacts` | artifact build options |
| `SECNarrativeIndexConfig` | `sec_narratives_indexed` | `graph_id`, `part_size`, `form_types`, `force_reindex`, `skip_embeddings` |
| `SECiXBRLIndexConfig` | `sec_ixbrl_disclosures_indexed` | `graph_id`, `part_size`, `form_types`, `force_reindex`, `skip_embeddings` |

Partitioning and corpus bounds are also here: `sec_quarter_partitions`,
`SEC_QUARTERS`, `SEC_START_YEAR`, `SEC_PRIMARY_START_YEAR`,
`SEC_HISTORICAL_FORM_TYPES`, `SEC_FORM_TYPE_BATCHES`.

## Cross-package imports

This pipeline reaches back into platform modules (adapter → platform):
`dagster/assets/shared_repositories/` for the replica refresh asset, and
`dagster/jobs/shared_repository` for the replica refresh job the graph refresh
sensor triggers.

## Related

- [`../README.md`](../README.md) — SEC adapter internals
- [`../../../dagster/README.md`](../../../dagster/README.md) — orchestration patterns
- `dagster/definitions.py` — where `get_dagster_components()` is collected
