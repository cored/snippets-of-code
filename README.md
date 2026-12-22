# Snippets of Code

Runnable code from the deep dives by Rafael George. Each folder is one issue, with the designs and the specs that test them.

| Folder | Issue | Run |
|---|---|---|
| `issue-03-drift-routing/ruby` | I Gave Event Sourcing Its Best Case in Billing. The Table Tied. | `ruby drift_routing_test.rb` |
| `issue-03-drift-routing/go` | Same test, in Go | `go test ./...` |

Requirements: Ruby 3.3 (minitest ships with it) and Go 1.24.

## Issue 03: reconciliation drift, routed two ways

- **Design A** publishes typed drift events on a bus; each consumer subscribes to the types it handles.
- **Design B** appends entries to a drift ledger with a kind column; a dispatcher routes each kind to its handlers and refuses kinds it doesn't know.

Both pass the same tests: each consumer gets only its kinds, a view nobody planned is built from history, and a misspelled kind fails loudly. In Go, the typed design's typo test is the compiler, so it has no runtime test.

If you can write a consumer the ledger design can't serve without an event store, open an issue or reply to the newsletter. I'll run it.

New deep dives are published on the first Saturday of each month in [Snippets of Text](https://snippetsoftext.substack.com).
