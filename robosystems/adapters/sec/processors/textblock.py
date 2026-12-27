import hashlib
from datetime import datetime
from typing import Any

from robosystems.config.storage.shared import (
  PUBLIC_ARTIFACT_CACHE_CONTROL,
  PUBLIC_DATA_STORAGE_CLASS,
  get_public_data_url,
)
from robosystems.config.tuning import TuningConfig
from robosystems.logger import logger

# S3 key truncation lengths for readability
FACT_ID_TRUNCATE_LENGTH = 8
CONTENT_HASH_TRUNCATE_LENGTH = 12
CONTENT_HASH_LOG_LENGTH = 8

# The stored Content-Type per key extension. An object stored without one is
# served as ``binary/octet-stream``, which the CDN does not compress.
CONTENT_TYPES_BY_EXTENSION = {
  ".html": "text/html; charset=utf-8",
  ".txt": "text/plain; charset=utf-8",
}


class TextBlockExternalizer:
  def __init__(
    self,
    s3_client,
    bucket: str,
    cdn_url: str | None,
    threshold: int,
    enabled: bool = True,
    keep_inline: bool = False,
  ):
    self.s3_client = s3_client
    self.bucket = bucket
    self.cdn_url = cdn_url
    self.threshold = threshold
    self.enabled = enabled
    # Store the value in the graph as well as uploading it. A local control
    # experiment's switch (env.XBRL_KEEP_TEXTBLOCKS_INLINE); never on for real.
    self.keep_inline = keep_inline

    self.upload_queue: list[tuple[str, str, str]] = []
    self.upload_map: dict[str, dict[str, Any]] = {}
    self.content_cache: dict[str, dict[str, Any]] = {}
    # The keys already in a filing's folder, listed once per folder. None marks
    # a folder whose listing failed, which falls back to a HEAD per key.
    self._folder_keys: dict[str, set[str] | None] = {}

    if self.enabled and self.bucket:
      logger.info(
        f"S3 externalization enabled: bucket={self.bucket}, threshold={self.threshold} bytes"
      )

  def should_externalize(self, value: Any) -> bool:
    if not self.enabled or not value:
      return False

    value_str = str(value)

    if "<" in value_str and ">" in value_str:
      return True

    return len(value_str) > self.threshold

  def queue_value_for_s3(
    self,
    value: Any,
    fact_id: str,
    entity_data: dict | None,
    report_data: dict | None,
  ) -> dict[str, Any] | None:
    if not self.s3_client or not self.bucket:
      logger.warning("S3 client not initialized, cannot externalize value")
      return None

    try:
      value_str = str(value)

      content_hash = hashlib.sha256(value_str.encode()).hexdigest()

      if content_hash in self.content_cache:
        cached_result = self.content_cache[content_hash]
        logger.debug(
          f"Cache hit for content hash {content_hash[:CONTENT_HASH_LOG_LENGTH]}, reusing URL: {cached_result['url']}"
        )
        return cached_result

      content_type = (
        "text/html" if "<" in value_str and ">" in value_str else "text/plain"
      )
      file_extension = "html" if content_type == "text/html" else "txt"

      s3_key = self._generate_s3_key_with_hash(
        content_hash, entity_data, report_data, file_extension
      )

      if self._check_s3_object_exists(s3_key):
        logger.debug(
          f"S3 object already exists for content hash {content_hash[:CONTENT_HASH_LOG_LENGTH]}: {s3_key}"
        )
        external_url = get_public_data_url(self.bucket, s3_key, self.cdn_url)

        result = self._result(external_url, value_str, content_type)

        self.content_cache[content_hash] = result
        return result

      self.upload_queue.append((value_str, self.bucket, s3_key))

      external_url = get_public_data_url(self.bucket, s3_key, self.cdn_url)

      self.upload_map[fact_id] = {
        "url": external_url,
        "key": s3_key,
        "content_type": content_type,
      }

      result = self._result(external_url, value_str, content_type)

      self.content_cache[content_hash] = result

      return result

    except Exception as e:
      logger.error(f"Error queueing value for S3: {e}")
      return None

  def _result(
    self, external_url: str, value_str: str, content_type: str
  ) -> dict[str, Any]:
    """What the processor stores for the fact: the URL, or the text itself when the
    value is kept inline. ``url`` is the CDN copy either way."""
    return {
      "url": external_url,
      "stored_value": value_str if self.keep_inline else external_url,
      "value_type": "inline" if self.keep_inline else "external",
      "content_type": content_type,
    }

  def process_batch_uploads(self) -> None:
    if not self.upload_queue:
      return

    if not self.s3_client:
      logger.warning("S3 client not initialized, cannot process batch uploads")
      return

    logger.info(f"Starting batch upload of {len(self.upload_queue)} items to S3")

    by_content_type: dict[str | None, list[tuple[str, str, str]]] = {}
    for item in self.upload_queue:
      extension = "." + item[2].rpartition(".")[2]
      content_type = CONTENT_TYPES_BY_EXTENSION.get(extension)
      by_content_type.setdefault(content_type, []).append(item)

    results: dict[str, bool] = {}
    for content_type, items in by_content_type.items():
      results.update(
        self.s3_client.batch_upload_strings(
          items=items,
          content_type=content_type,
          max_workers=TuningConfig.get_max_workers(),
          cache_control=PUBLIC_ARTIFACT_CACHE_CONTROL,
          storage_class=PUBLIC_DATA_STORAGE_CLASS,
        )
      )

    successful = sum(1 for success in results.values() if success)
    failed = len(results) - successful

    if failed > 0:
      logger.warning(
        f"Batch S3 upload completed with {failed} failures out of {len(results)} total"
      )
      for key, success in results.items():
        if not success:
          logger.error(f"Failed to upload: {key}")
    else:
      logger.info(f"Successfully uploaded all {successful} items to S3")

    self.upload_queue = []

  def _generate_s3_key_with_hash(
    self,
    content_hash: str,
    entity_data: dict | None,
    report_data: dict | None,
    file_extension: str,
  ) -> str:
    year = None
    cik = None
    accession = None

    if report_data:
      filing_date = report_data.get("filing_date")
      if filing_date:
        year = filing_date[:4]

      if entity_data:
        # A filer outside EDGAR has no CIK; its folder is named by its LEI.
        cik = entity_data.get("cik") or entity_data.get("lei")

      accession = report_data.get("accession_number")

    if not year:
      year = datetime.now().strftime("%Y")
    if not cik:
      cik = "unknown"
    if not accession:
      accession = "unknown"

    content_hash_short = content_hash[:CONTENT_HASH_TRUNCATE_LENGTH]
    s3_key = f"{year}/{cik}/{accession}/fact_{content_hash_short}.{file_extension}"

    return s3_key

  def _check_s3_object_exists(self, s3_key: str) -> bool:
    """Whether the block is already in the filing's folder.

    One listing of the folder answers every block of the filing, where a HEAD
    per block was the largest request count of a reprocess. A listing that
    fails must not read as an empty folder — every block would upload again —
    so that folder goes back to a HEAD per key.
    """
    if not self.s3_client or not self.bucket:
      return False

    folder = s3_key.rpartition("/")[0] + "/"
    if folder not in self._folder_keys:
      try:
        self._folder_keys[folder] = set(
          self.s3_client.iter_object_keys(self.bucket, folder)
        )
      except Exception as e:
        logger.debug(f"Error listing {folder}, checking keys one at a time: {e}")
        self._folder_keys[folder] = None

    keys = self._folder_keys[folder]
    if keys is not None:
      return s3_key in keys

    try:
      return self.s3_client.object_exists(self.bucket, s3_key)
    except Exception as e:
      logger.debug(f"Error checking S3 object existence: {e}")
      return False
