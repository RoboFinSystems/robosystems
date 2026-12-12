"""NetSuite adapter: the REST and SuiteQL client, the sync pipeline and
journal entry write-back."""

from robosystems.adapters.netsuite.client import NetSuiteClient

__all__ = ["NetSuiteClient"]
