"""The ESEF download: which filings a quarter holds, where they are stored,
and what a stored package records."""

import json
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from robosystems.adapters.esef.pipeline import download
from robosystems.adapters.esef.pipeline.download import (
  get_index_record_key,
  get_package_key,
  get_partition_key,
  mirror_filing,
  select_filings,
)

LEI = "529900ABCDEFGHIJKL12"
FXO = f"{LEI}-2025-12-31-ESEF-FR-0"


def row(fxo_id=FXO, quarter="2026-Q2", added="2026-04-07 12:01:28", **kw):
  values = {
    "fxo_id": fxo_id,
    "lei": LEI,
    "name": "Acme SE",
    "country": "FR",
    "period_end": "2025-12-31",
    "published": "",
    "date_added": added,
    "quarter": quarter,
    "sha256": "abc",
    "package_url": f"/{LEI}/pkg.zip",
    "duplicate_of": None,
  }
  values.update(kw)
  return values


class FakeS3:
  def __init__(self, held=()):
    self.objects: dict[str, bytes] = dict.fromkeys(held, b"held")
    self.puts: list[str] = []
    self.head_error: Exception | None = None

  def head_object(self, Bucket, Key):
    if self.head_error is not None:
      raise self.head_error
    if Key not in self.objects:
      raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
    return {"ContentLength": len(self.objects[Key])}

  def put_object(self, Bucket, Key, Body, ContentType):
    self.objects[Key] = Body
    self.puts.append(Key)


@pytest.mark.unit
class TestKeys:
  def test_package_and_record_sit_together_under_the_year(self):
    assert get_package_key("2026-Q2", LEI, FXO) == f"esef/year=2026/{LEI}/{FXO}.zip"
    assert get_index_record_key("2026-Q2", LEI, FXO) == (
      f"esef/year=2026/{LEI}/{FXO}.json"
    )

  def test_partition_key_splits_back_into_its_three_parts(self):
    key = get_partition_key("2026-Q2", LEI, FXO)
    assert key.split("_", 2) == ["2026-Q2", LEI, FXO]


@pytest.mark.unit
class TestSelectFilings:
  def test_only_the_quarter_s_distinct_packages_oldest_first(self):
    snapshot = {
      "filings": {
        "late": row("late", added="2026-05-02 00:00:00"),
        "early": row("early", added="2026-04-01 00:00:00"),
        "copy": row("copy", duplicate_of="early"),
        "other-quarter": row("other-quarter", quarter="2026-Q1"),
      }
    }
    assert [r["fxo_id"] for r in select_filings(snapshot, "2026-Q2")] == [
      "early",
      "late",
    ]

  def test_a_filer_filter_keeps_only_those_filers(self):
    snapshot = {"filings": {"a": row("a"), "b": row("b", lei="213800MNOPQRSTUVWX34")}}
    assert [
      r["fxo_id"] for r in select_filings(snapshot, "2026-Q2", [LEI.lower()])
    ] == ["a"]


@pytest.mark.unit
class TestMirrorFiling:
  def test_a_new_package_is_stored_with_its_index_record(self, monkeypatch):
    import xbrlkit.filings_org as filings_org

    seen = {}

    def fake_download(client, record, dest: Path) -> Path:
      seen["record"] = record
      target = dest / "pkg.zip"
      target.write_bytes(b"a report package")
      return target

    monkeypatch.setattr(filings_org, "download_filing", fake_download)
    s3 = FakeS3()
    result = mirror_filing(
      row(), "2026-Q2", s3_client=s3, bucket="raw", client=object()
    )
    package_key = get_package_key("2026-Q2", LEI, FXO)
    record_key = get_index_record_key("2026-Q2", LEI, FXO)
    # The index record lands first, so a package is never stored without it.
    assert s3.puts == [record_key, package_key]
    assert s3.objects[package_key] == b"a report package"
    assert json.loads(s3.objects[record_key])["sha256"] == "abc"
    assert result == {
      "storage_key": package_key,
      "source_id": FXO,
      "partition_key": f"2026-Q2_{LEI}_{FXO}",
      "file_size_bytes": len(b"a report package"),
      "fetched": True,
    }
    # The download is asked to check the package against the index's checksum.
    assert seen["record"].sha256 == "abc" and seen["record"].fxo_id == FXO

  def test_a_package_already_held_is_not_fetched_again(self, monkeypatch):
    import xbrlkit.filings_org as filings_org

    def refuse(*args, **kwargs):
      raise AssertionError("a held package must not be downloaded")

    monkeypatch.setattr(filings_org, "download_filing", refuse)
    s3 = FakeS3(held=[get_package_key("2026-Q2", LEI, FXO)])
    result = mirror_filing(
      row(), "2026-Q2", s3_client=s3, bucket="raw", client=object()
    )
    assert result["fetched"] is False and result["file_size_bytes"] == 4
    assert s3.puts == []

  def test_a_refused_bucket_check_is_an_error_not_an_absent_package(self, monkeypatch):
    import xbrlkit.filings_org as filings_org

    def refuse(*args, **kwargs):
      raise AssertionError("an unanswered check must not lead to a download")

    monkeypatch.setattr(filings_org, "download_filing", refuse)
    s3 = FakeS3(held=[get_package_key("2026-Q2", LEI, FXO)])
    s3.head_error = ClientError({"Error": {"Code": "SlowDown"}}, "HeadObject")
    with pytest.raises(ClientError):
      mirror_filing(row(), "2026-Q2", s3_client=s3, bucket="raw", client=object())
    assert s3.puts == []

  def test_a_failed_download_stores_nothing(self, monkeypatch):
    import xbrlkit.filings_org as filings_org

    def fail(*args, **kwargs):
      raise ValueError("the downloaded package's SHA-256 is ...")

    monkeypatch.setattr(filings_org, "download_filing", fail)
    s3 = FakeS3()
    with pytest.raises(ValueError):
      mirror_filing(row(), "2026-Q2", s3_client=s3, bucket="raw", client=object())
    assert s3.puts == []


@pytest.mark.unit
def test_the_module_reads_the_snapshot_not_the_index_listing():
  assert not hasattr(download, "iter_filings")
