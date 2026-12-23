"""Search request/response models for full-text document search."""

from pydantic import BaseModel, Field


class SearchRequest(BaseModel):
  """Request model for document search."""

  query: str = Field(..., min_length=1, max_length=500, description="Search query")
  entity: str | None = Field(
    default=None,
    description="Filter by CIK (exactly one filer), ticker, or entity name. A name, "
    "or a ticker that is also a word, is a loose word match that can include other "
    "filers",
  )
  form_type: str | None = Field(
    default=None, description="Filter by SEC form type (10-K, 10-Q)"
  )
  section: str | None = Field(
    default=None,
    description="Filter by section ID: an Item (item_1, item_1a, item_7, ...) or, "
    "for iXBRL disclosures, the element qname (us-gaap:GoodwillDisclosureTextBlock)",
  )
  element: str | None = Field(
    default=None,
    description="Filter by XBRL element qname (e.g., us-gaap:Goodwill)",
  )
  source_type: str | None = Field(
    default=None,
    description="Filter by source type (xbrl_textblock, narrative_section, ixbrl_disclosure, uploaded_doc, uploaded_file, connection_doc)",
  )
  fiscal_year: int | None = Field(default=None, description="Filter by fiscal year")
  date_from: str | None = Field(
    default=None,
    pattern=r"^\d{4}-\d{2}-\d{2}$",
    description="Filter filings on or after date (YYYY-MM-DD)",
  )
  date_to: str | None = Field(
    default=None,
    pattern=r"^\d{4}-\d{2}-\d{2}$",
    description="Filter filings on or before date (YYYY-MM-DD)",
  )
  semantic: bool = Field(
    default=False,
    description="Enable hybrid search: keyword and vector similarity blended. "
    "Default is keyword-only for speed.",
  )
  group: bool = Field(
    default=False,
    description="Fold hits from successive filings of the same filer and section "
    "into the best-ranked one; also_in_filings counts the others. Ignored when "
    "entity is set, where a filer's filing history is the point. A grouped page "
    "is drawn from the first 100 hits.",
  )
  size: int = Field(default=10, ge=1, le=50, description="Max results to return")
  offset: int = Field(default=0, ge=0, description="Pagination offset")
  snippet_chars: int | None = Field(
    default=None,
    ge=80,
    le=1500,
    description="Approximate snippet budget per hit in characters; the default "
    "is three highlight fragments of about 200",
  )


class SearchHit(BaseModel):
  """A single search result with snippet.

  A long SEC section (an MD&A, a commitments note) is indexed in parts, each
  a document of its own: `part` of `part_count`, `parent_document_id`
  shared by the section's parts, `next_document_id` to read on.

  On a grouped search, `also_in_filings` counts the other filings of the
  same filer whose same section (and part) matched and were folded into
  this hit.

  A hit whose `source_type` is `uploaded_file` is one page of a stored file
  that was indexed for search: `page` is its page number,
  `parent_document_id` the file's document, and the snippet is text read
  from the uploaded file.
  """

  document_id: str
  score: float
  source_type: str
  parent_document_id: str | None = None
  page: int | None = Field(
    default=None,
    description="The page of the stored file this hit is, for an "
    "`uploaded_file` hit; absent otherwise.",
  )
  part: int = 1
  part_count: int = 1
  next_document_id: str | None = None
  entity_ticker: str | None = None
  entity_name: str | None = None
  section_label: str | None = None
  section_id: str | None = None
  element_qname: str | None = None
  filing_date: str | None = None
  fiscal_year: int | None = None
  form_type: str | None = None
  accession_number: str | None = None
  xbrl_elements: list[str] | None = None
  snippet: str
  content_length: int = 0
  content_url: str | None = None
  document_title: str | None = None
  tags: list[str] | None = None
  folder: str | None = None
  also_in_filings: int | None = None


class SearchResponse(BaseModel):
  """Response model for document search."""

  total: int = Field(
    ...,
    description="Matching sections before any grouping. The count stops at "
    "10,000, and a hybrid search counts the candidates it ranked. Not the number "
    "of distinct results a grouped search can page through.",
  )
  hits: list[SearchHit]
  query: str
  graph_id: str


class DocumentSection(BaseModel):
  """Full document section retrieved by ID — one part of it when the section
  is long; `next_document_id` continues it."""

  document_id: str
  graph_id: str
  source_type: str
  parent_document_id: str | None = None
  page: int | None = Field(
    default=None,
    description="The page of the stored file this section is, when its "
    "`source_type` is `uploaded_file`; absent otherwise.",
  )
  part: int = 1
  part_count: int = 1
  next_document_id: str | None = None
  entity_ticker: str | None = None
  entity_name: str | None = None
  entity_cik: str | None = None
  section_label: str | None = None
  section_id: str | None = None
  element_qname: str | None = None
  filing_date: str | None = None
  fiscal_year: int | None = None
  fiscal_period: str | None = None
  form_type: str | None = None
  accession_number: str | None = None
  xbrl_elements: list[str] | None = None
  content: str
  content_url: str | None = None
  content_length: int = 0
  document_title: str | None = None
  tags: list[str] | None = None
  folder: str | None = None


# --- Document upload models ---


class DocumentUploadRequest(BaseModel):
  """Upload a markdown document for text indexing."""

  title: str = Field(..., description="Document title", max_length=500)
  content: str = Field(..., description="Markdown content", max_length=500_000)
  tags: list[str] | None = Field(
    default=None, description="Optional tags for filtering"
  )
  folder: str | None = Field(default=None, description="Optional folder/category")
  external_id: str | None = Field(
    default=None,
    description="Optional external identifier for upsert (e.g., Google Drive file ID)",
  )


class DocumentFileInfo(BaseModel):
  """The stored file behind a document, when it is one."""

  file_name: str = Field(..., description="The file's name as uploaded.")
  content_type: str = Field(..., description="The file's media type.")
  size_bytes: int = Field(..., description="The stored file's size.")
  sha256: str = Field(
    ...,
    description=(
      "Hex SHA-256 of the stored bytes, taken when the upload completed. "
      "A stored file never changes, so this identifies it."
    ),
  )
  search: str = Field(
    default="off",
    description=(
      "Where the file stands with search. `off`: stored and read, not "
      "searched, and outside the plan's document limit (the default). "
      "`indexing`: its pages are being read. `indexed`: every page with text "
      "is searchable. `indexed_partial`: the file is longer than the page cap, "
      "and search covers its first pages. `no_text`: a scan or a photo, with "
      "nothing to search. `limit_reached`: search was asked for with the graph "
      "at its document limit, so the file is stored and not searched. "
      "`failed`: the file could not be read. A file that is `indexing`, "
      "`indexed` or `indexed_partial` counts as one document toward the limit."
    ),
  )
  page_count: int | None = Field(
    default=None,
    description="Pages in the file, known once it has been read for search.",
  )
  pages_indexed: int = Field(
    default=0, description="The pages search can find: those with text, up to the cap."
  )
  search_note: str | None = Field(
    default=None,
    description="What the `search` state means for the reader, when it needs saying.",
  )


class DocumentUploadResponse(BaseModel):
  """Response from document upload."""

  id: str
  document_id: str
  sections_indexed: int
  total_content_length: int
  section_ids: list[str]
  file: DocumentFileInfo | None = Field(
    default=None,
    description="The stored file and where it stands with search, for a "
    "document that is one.",
  )


class DocumentEvidence(BaseModel):
  """A live event on the books that names the document as its evidence."""

  event_id: str
  event_type: str
  status: str
  occurred_at: str


class DocumentListItem(BaseModel):
  """A document in the document list."""

  id: str
  document_title: str
  section_count: int
  source_type: str
  folder: str | None = None
  tags: list[str] | None = None
  file: DocumentFileInfo | None = Field(
    default=None, description="The stored file, for a document that is one."
  )
  created_at: str
  updated_at: str


class DocumentListResponse(BaseModel):
  """Response from listing indexed documents."""

  total: int
  documents: list[DocumentListItem]
  graph_id: str


class DocumentDetailResponse(BaseModel):
  """Full document detail with raw content."""

  id: str
  graph_id: str
  user_id: str
  title: str
  content: str
  tags: list[str] | None = None
  folder: str | None = None
  external_id: str | None = None
  source_type: str
  source_provider: str | None = None
  sections_indexed: int
  file: DocumentFileInfo | None = Field(
    default=None,
    description=(
      "The stored file, for a document that is one; its `content` is empty. "
      "Download it from `GET /documents/{document_id}/file`."
    ),
  )
  evidence_for: list[DocumentEvidence] = Field(
    default_factory=list,
    description=(
      "The live events that name this document as their evidence (an "
      "invoice, a bill, a statement balance), newest first, at most 50. "
      "While any are listed, the document cannot be deleted."
    ),
  )
  created_at: str
  updated_at: str


class DocumentFileUploadResponse(BaseModel):
  """Where to upload a document's file."""

  upload_id: str = Field(
    ..., description="Pass to complete-document-upload once the file is uploaded."
  )
  upload_url: str = Field(
    ...,
    description=(
      "Presigned URL: PUT the file's bytes here with the same Content-Type "
      "(and Content-Length, when one was declared), then call "
      "complete-document-upload. Nothing is recorded until then."
    ),
  )
  expires_in: int = Field(..., description="Seconds until the URL expires.")


class DocumentFileDownloadResponse(BaseModel):
  """A short-lived link to a stored document file."""

  document_id: str
  download_url: str = Field(..., description="Presigned URL to GET the file.")
  expires_in: int = Field(..., description="Seconds until the URL expires.")
  file: DocumentFileInfo
