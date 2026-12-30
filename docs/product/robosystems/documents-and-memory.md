---
title: Documents and memory
description: Keep policies and notes on a graph, search them, and store memories your AI assistant can recall later.
order: 8
section: In the app
---

A graph holds documents as well as numbers. Your AI assistant can search them, quote them, and, if you ask it to, save a policy or a close procedure so it is there the next time.

## Documents

**Documents** lists the documents on the selected graph, whether you created them here or your assistant saved them. Most are markdown, with an optional folder and tags. Anyone who can write to the graph can create, edit and delete them. A document can also be a file kept as it is, such as a bank statement, an invoice or a receipt (PDF, PNG or JPEG, up to 25 MB), added in RoboLedger or by an assistant that can reach the file. A file is listed with the rest but isn't edited here: the file is the record. It isn't searched unless you ask your assistant to make it searchable; then a PDF's text is found by page, up to its first 100 pages. A scan has no text to search. Memories are kept separately, on the **Memory** page.

Shared repositories such as SEC filings don't hold documents of your own. Their filing text is searched through **Search** and through an MCP client connected to that graph.

Creating and editing documents uses no credits. Neither does search.

Each tier allows a set number of documents on a graph: 100 on Standard, 1,000 on Large and 10,000 on XLarge. Documents that come in through a connection don't count, and neither do stored files, unless you make them searchable. The **Usage** page shows how many you have.

## Search

**Search** finds text across the documents in the graph. On the SEC filings graph it searches filing narratives. It matches keywords; turn on **Semantic search** to also match by meaning.

## Memory

**Memory** is a store on each of your graphs for things your assistant should remember across conversations: a mapping decision, a counterparty you always treat a certain way, a note about a close. You can add, browse, edit and delete memories in the app.

Memory is not available on shared repositories. A subgraph doesn't hold memories; store them on the parent graph.

Your assistant can also remember and recall through MCP. That uses no credits. The Console uses credits because it is RoboSystems' own AI; see [Ask questions in the Console](console.md).

## Try asking

- "Save this as our capitalization policy."
- "What close procedures do we have documented?"
- "Remember that we treat [vendor] as a contractor, not an employee."
- "What do you remember about how we map owner draws?"

## Go deeper

- [The document model](https://robosystems.ai/docs/technical/document-management#the-document-model): how documents are stored, sectioned and indexed for search.
- [Semantic memory](https://robosystems.ai/docs/technical/search-and-ai-retrieval#semantic-memory-the-second-retrieval-plane): how memories are stored and recalled.
