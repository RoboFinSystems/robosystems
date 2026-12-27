"""ESEF annual financial reports, from XBRL International's public index.

The index at filings.xbrl.org lists the reports European issuers file under
the European Single Electronic Format, with each report's package. This
adapter mirrors the index and the packages into the shared raw bucket; the
filer is identified by its LEI.
"""

ESEF_GRAPH_ID = "esef"

__all__ = ["ESEF_GRAPH_ID"]
