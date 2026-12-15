# NetSuite Sync & Write Policy

This page covers how a connected NetSuite account moves data into a RoboLedger graph, and how entries RoboLedger drafts move back out as journal entries. It covers the sync windows, what a sync loads, deletions and voids, the write policy, and write-back.

> The NetSuite adapter lives in `robosystems/adapters/netsuite` and is switched off unless `CONNECTION_NETSUITE_ENABLED=true`. It is not available on the hosted platform. To connect an account, see [Connecting NetSuite Locally](Connecting-NetSuite-Locally.md). The close, the write-back outbox and reconciling items work as they do for QuickBooks; this page covers where NetSuite differs, and [QuickBooks Sync and Write Policy](QuickBooks-Sync-and-Write-Policy.md) covers the rest.

## Table of Contents

- [Overview](#overview)
- [Syncing](#syncing)
- [What a Sync Loads](#what-a-sync-loads)
- [Deletions and Voids](#deletions-and-voids)
- [Write Policy](#write-policy)
- [Write-Back](#write-back)
- [Gotchas and Pitfalls](#gotchas-and-pitfalls)
- [Related Documentation](#related-documentation)

## Overview

A NetSuite connection is a platform row (`Connection`, provider `netsuite`) scoped to one graph. It carries the account id (as `realm_id`), the signed-in user's grant or a pointer to the deployment's own credentials, the subsidiary and accounting book to load, the sync watermark, and a **write policy**.

| Direction | What moves | When |
| --- | --- | --- |
| **Inbound (sync)** | Chart of accounts, posting transactions and their GL lines, customers, vendors, employees, departments, classes, locations, subsidiaries, accounting periods | On connect, and whenever a sync is requested |
| **Outbound (write-back)** | Journal entries that RoboLedger drafted | Only with write policy `qb_authoritative`: at period close, or when one entry is published with `execute-event-block` |

A sync reads NetSuite and never writes to it. Write-back sends only entries that originated in RoboLedger.

## Syncing

```bash
curl -X POST "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/connections/$CONN_ID/sync" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" -H "Content-Type: application/json" \
  -d '{}'
```

| Request | What it reads |
| --- | --- |
| `{"full_rebuild": true}` | Every transaction |
| `{"since_date": "2026-01-01"}` | Transactions dated on or after that day |
| `{}`, after a first sync | Every transaction **modified** since the last sync, whatever its date |
| `{}`, on a connection that never synced | The last 60 days by transaction date |

The first sync after sign-in is a full rebuild.

NetSuite stamps every transaction with `lastmodifieddate`, so once a connection has synced it reads exactly what changed: an edit to a transaction in an old period arrives like any other, with no extra date windows to plan. The watermark is NetSuite's own timestamp, in the account's time zone, taken before the sync reads anything and set back 70 minutes so a daylight-saving fall-back can't skip an edit. Re-reading that overlap is harmless, because the load is an upsert.

There is no scheduled NetSuite sync yet: run one on demand, or from your own scheduler.

## What a Sync Loads

The pipeline (`ns_extract → ns_transform → ns_load`) produces the same marts as QuickBooks and loads them with the same loader, under source `netsuite`:

- **Elements**: the chart of accounts, with qnames prefixed `ns:` and FASB traits from the NetSuite account type. Statistical and non-posting accounts are left out; summary accounts load as placeholders.
- **Agents**: customers, vendors and employees.
- **Dimensions**: departments, classes and locations.
- **Transactions**: each posting transaction becomes an event, committed at once with its entries and line items, because NetSuite has already posted it.

Amounts come from `transactionaccountingline`, so they are in the subsidiary's base currency whatever currency a transaction was entered in.

On a OneWorld account the sync loads the subsidiary named by `subsidiary_id`. A synced ledger keeps the group parent's books only, and adding every subsidiary together would sum intercompany balances with no eliminations, so an account with more than one non-elimination subsidiary is refused until the connection names one. A single-subsidiary account loads without it. On a Multi-Book account it loads the book named by `accounting_book_id`.

## Deletions and Voids

A modified-since read cannot see a deleted transaction. The sync reads NetSuite's `deletedrecord` table for those, and what happens next depends on the RoboLedger event the transaction became:

- **Not yet posted:** the event is voided.
- **Posted:** every transaction a sync loaded is posted (NetSuite had already posted it), and so is an entry RoboLedger wrote back once NetSuite accepted it. A posted event is not changed. It is flagged as a [reconciling item](QuickBooks-Sync-and-Write-Policy.md#reconciling-items), with the deletion as its incoming payload, and stays posted until someone resolves it; accepting the deletion reverses the entry. The sync's change plan counts these as `flagged`, and a written-back entry also as `published_deleted`.

A failure to read `deletedrecord` (a role without **Deleted Records** permission, for instance) is recorded on the change plan and does not fail the sync.

A voided transaction keeps its row in NetSuite and arrives with `voided = 'T'`. It is handled the same way as a deletion.

## Write Policy

A NetSuite connection starts as `shadow`: NetSuite is the book of record and nothing is written to it. To turn on write-back, set the policy to `qb_authoritative` (the name is shared with QuickBooks for now):

```bash
curl -X PUT "https://api.robosystems.ai/v1/graphs/$GRAPH_ID/connections/$CONN_ID/write-policy" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" -H "Content-Type: application/json" \
  -d '{"write_policy": "qb_authoritative"}'
```

What each policy does at close is described in [Write Policy](QuickBooks-Sync-and-Write-Policy.md#write-policy). Set it back to `shadow` to stop write-back.

## Write-Back

With `qb_authoritative`, RoboLedger-drafted entries go through the same outbox and approval as QuickBooks write-back (see [The Write-Back Outbox](QuickBooks-Sync-and-Write-Policy.md#the-write-back-outbox)). On the NetSuite side:

- **Each draft entry becomes one `journalentry`**, upserted by an external id derived from the entry id (`RL-<entry id>`). A retry, or a re-run after a lost response, updates the journal it already made rather than adding a second one.
- **Lines replace, not merge.** The upsert sends `replace=line`, so the journal's lines are exactly the entry's lines. Oracle documents `replace` for PATCH and POST; it has been checked on this PUT upsert against a sandbox. Without it NetSuite appends the new lines to the old ones.
- **OneWorld journals get a subsidiary.** The connection's `subsidiary_id` is sent when it names one. Otherwise, when NetSuite refuses a journal for want of a subsidiary (OneWorld asks even with a single subsidiary), the write-back sends it again with the account's only active, non-elimination subsidiary and uses that for the rest of the run. With several to choose from, nothing is published and the error (`netsuite_subsidiary_required`) asks for `subsidiary_id` on the connection.
- **Mandatory fields come from the connection.** See [Required Fields](#required-fields).
- **Only accounts this connection synced can be posted to.** A line whose element did not come from this NetSuite connection is refused before anything is sent.
- **NetSuite's own approval is respected.** The request never sets `approved`. On an account that requires journal entry approval, the journal waits as *Pending Approval* (not posting) and follows NetSuite's routing; it reaches the mirror when it posts.
- **Round trips are recognized.** The journal's internal id is recorded on the entry, so when the next sync brings the journal back it is matched to the entry rather than loaded twice.
- **A written-back journal deleted in NetSuite** is caught by the next sync and flagged as a reconciling item on the entry that wrote it (see [Deletions and Voids](#deletions-and-voids)).

A refused write lands on the event as `metadata.last_outbound_error`, as it does for QuickBooks.

To publish one entry by hand, record it on the connection and execute it:

```bash
curl -X POST "https://api.robosystems.ai/extensions/roboledger/$GRAPH_ID/operations/execute-event-block" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" -H "Content-Type: application/json" \
  -d '{"event_id": "<evt_...>", "connection_id": "'$CONN_ID'"}'
```

The response's `qb_entry_ids` maps each entry to its NetSuite journal's internal id.

### Required Fields

Accounts often make fields mandatory on journals: a department or class, or a custom segment. NetSuite refuses a journal without them (`Please enter value(s) for: <field label>`). A connection carries values for them, sent on every journal it writes:

```json
"netsuite_config": {
  "account_id": "1234567_SB1",
  "journal_fields": {"cseg_example": "1"},
  "line_fields": {"cseg_example": "1", "department": "12"}
}
```

- Keys are field **script ids** (`department`, `class`, `location`, `cseg_...`, `custcol_...`, `custbody_...`); find a custom segment's under **Customization → Lists, Records & Fields → Custom Segments**.
- Values are the chosen value's **internal id** (turn on **Show Internal IDs** under **Home → Set Preferences**).
- `journal_fields` go on the journal, `line_fields` on every line. Up to 20 of each.
- Fields the write-back sets itself (account, debit, credit, memo, date, subsidiary, approved) can't be given values.

They are set when the connection is created; there is no endpoint to change them on an existing connection yet.

## Gotchas and Pitfalls

### Books must be USD

The ledger mapping is USD-only, as it is for QuickBooks. A sync is refused when the subsidiary it loads keeps its books in another currency. Name a USD subsidiary with `subsidiary_id`.

### OneWorld accounts with several subsidiaries need one named

The synced ledger is the group parent's books. With more than one non-elimination subsidiary and no `subsidiary_id`, the sync is refused rather than add the subsidiaries together without eliminations. Set `subsidiary_id` when creating the connection.

### Multi-Book accounts need a book

A Multi-Book account carries a line per book. A sync without `accounting_book_id` is refused rather than double-count.

### The role decides what the sync can see

The sync sees only what the signed-in role can read through SuiteQL. A role that can't read a subsidiary, or a record type, produces books with gaps rather than an error. Sign in with a role that reads the whole ledger.

### "Invalid Field Value" for `account`

NetSuite takes accounts, and every list value, by **internal id**, not by the account number shown in the chart of accounts. The write-back sends the internal ids the sync loaded, so this only comes up when calling NetSuite by hand.

### `env` connections share one set of credentials

A connection with `credential_source: env` uses the deployment's `NETSUITE_*` secrets, so every such connection on that deployment uses the same integration and role. It is refused unless `NETSUITE_ENV_CREDENTIAL_CONNECTIONS_ENABLED` is on, which only a single-account self-hosted deployment should do. Use `oauth` when each client connects their own account.

### A full rebuild holds the account in memory

The extract reads each table whole before writing it, so a full rebuild of a large account holds every transaction header and line in the run's memory at once. Incremental syncs read only the changed window. Streaming the writes is a known follow-up.

## Related Documentation

- [Connecting NetSuite Locally](Connecting-NetSuite-Locally.md)
- [QuickBooks Sync and Write Policy](QuickBooks-Sync-and-Write-Policy.md)
- [Period Close](Period-Close.md)
- [Chart of Accounts Mapping](Chart-of-Accounts-Mapping.md)
- Oracle: [Upsert operation](https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/section_156335203191.html), [Sublist replace](https://docs.oracle.com/en/cloud/saas/netsuite/ns-online-help/section_1545297048.html)
