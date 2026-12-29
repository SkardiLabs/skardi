# Open Connector Integration

[Open Connector](https://github.com/oomol-lab/open-connector) is a separate,
self-hosted SaaS gateway: it owns provider credentials, OAuth flows, token
refresh, action policies, and provider-specific HTTP execution for 1,000+
SaaS providers. Skardi adds the relational layer on top — stable table
definitions, JSON-to-Arrow conversion, pagination, safe filter and limit
pushdown, optional caching, and DataFusion registration — so selected SaaS
resources become ordinary SQL tables that can join against every other
Skardi source.

Provider credentials never enter Skardi. Skardi is configured with only two
things: the gateway URL and the name of an environment variable holding the
gateway **runtime token**.

> **Status:** the shared foundation is complete, and the first real
> provider packs have landed alongside the synthetic `mock` pack used by
> the test suite: [GitHub](open-connector-github.md) (repositories, issues,
> pull requests, reviews, commits, workflow runs, releases),
> [Slack](open-connector-slack.md) (conversations, messages, users,
> files — per-channel history with a `sent_at >=` time-window pushdown;
> thread replies are not a table yet), and
> [Notion](open-connector-notion.md) (users, pages, data sources, block
> children — dynamic-schema rows are gated on binding-time schema
> freeze), [Feishu](open-connector-feishu.md) (chats, messages,
> chat members, docx document content and blocks, tasks, wiki —
> live-verified against a real workspace),
> [Lark](open-connector-lark.md) (the same eight tables as Feishu under
> `lark.*` actions — Lark is Feishu's international edition; NOT yet
> independently live-verified against a real Lark gateway),
> [Discord](open-connector-discord.md) (guilds, connections, sticker
> packs — live-verified against a real account; entitlements gated on
> upstream pagination inputs),
> [Gmail](open-connector-gmail.md) (threads, messages,
> drafts, labels, filters — message bodies are deferred to a
> content-oriented surface),
> [Outlook](open-connector-microsoft-365.md) (messages, mail
> folders — live-verified against a real MSA mailbox; message bodies
> deferred as on Gmail; the whole `excel` service is deferred at the
> admission gate over incomplete pagination per the pack doc),
> [OneDrive](open-connector-one-drive.md) (drive items, drive item
> search — live-verified against a real MSA drive; search rows are a
> reduced projection and search continuations currently fail upstream
> on personal drives, loudly, per the pack doc),
> [Google Drive](open-connector-google-drive.md) (files, drives,
> file permissions — live-verified against a real Workspace account,
> shared-drive rows included; three structurally unreachable columns
> stay documented as residuals per the pack doc),
> [Dropbox](open-connector-dropbox.md) (files, shared links, file
> search — split-action cursor continuation; live-verified against a real
> account, all five pins captured from a live gateway),
> [WhatsApp](open-connector-whatsapp.md) (phone numbers, business
> profile, message templates, and the message / pricing / template
> analytics fields — the account side of a WABA; messages themselves are
> delivered only by webhook and belong to the
> [`kind: webhook` receiver](webhooks.md); pins captured from a live
> gateway, live pass against a real WABA pending per the pack doc),
> [Feishu meetings](open-connector-feishu-meetings.md) (VC meetings
> and the 智能纪要 / 逐字稿 documents Feishu wrote for them, as the
> meeting-minutes contract's `meetings` and `meeting_notes` beside a
> `meeting_search` listing, through the loader's
> [`derive:` block](#row-derivation-derive); pins captured from a local
> gateway built from Open Connector main; on a real Feishu tenant only the
> `meeting` key set of ended meetings has been observed, per the pack doc),
> and [Zoom](open-connector-zoom.md) (AI Companion meeting summaries as
> the meeting-minutes contract's `meetings`, `meeting_notes` and
> `meeting_action_items`, through the same `derive:` block; pins captured
> from a local gateway built from Open Connector main, live pass against
> a real Zoom account pending per the pack doc),
> and [Google Meet](open-connector-google-meet.md) (the conferences a user
> organized and the Gemini notes Docs Google wrote for them, as the
> meeting-minutes contract's `meetings` and `meeting_notes`, through the
> same `derive:` block; pins captured from a local gateway built from Open
> Connector main, no real Google account read yet per the pack doc).
> Further provider packs (Google Calendar, Jira, …) ship one pack per
> release per the
> [design spec](superpowers/specs/2026-07-11-open-connector-integration-design.md);
> a source is advertised as supported only once its pack passes the
> admission gate there.
>
> A runnable local walkthrough (bundled stub gateway, server, all three SQL
> interfaces, federated join) lives in the
> [GitHub pack demo](open-connector/README.md).

## Configuration

An Open Connector gateway is a `type: open_connector` data source with
`hierarchy_level: catalog` and a typed `open_connector:` block:

```yaml
kind: context

metadata:
  name: saas-example
  version: 1.0.0

spec:
  data_sources:
    - name: saas                                  # catalog name in SQL
      type: open_connector
      connection_string: http://open-connector:3000
      hierarchy_level: catalog

      open_connector:
        # Environment variable holding the gateway runtime token.
        # The token value itself never appears in YAML.
        runtime_token_env: OPEN_CONNECTOR_TOKEN

        # Safety bounds (defaults shown).
        idle_timeout_seconds: 60         # longest gap with no bytes on a request; no total timeout
        max_pages: 100                   # pages per scan
        max_rows: 100000                 # rows per scan
        max_response_bytes: 16777216     # decoded bytes per response
        max_attempts: 3                  # attempts per gateway call

        # Caching: live reads by default; > 0 enables the bounded
        # in-memory TTL cache shared by all scans of this gateway.
        cache_ttl_seconds: 0
        cache_max_bytes: 268435456

        # Actions open_connector_scan may invoke. Empty by default —
        # raw-action access is default-deny.
        raw_action_allowlist:
          - github.list_repository_issues

        # Persistent stable tables: each binding becomes a schema in the
        # gateway catalog, each listed source-pack table becomes a table.
        bindings:
          - name: github_skardi          # schema name in SQL
            source_pack: github          # built-in pack
            source_pack_version: 1       # optional pin (schema stability)
            connection_alias: work       # optional Open Connector alias
            resource:                    # inputs the pack requires
              owner: SkardiLabs
              repo: skardi
            tables:
              - issues
              - pull_requests
```

Notes:

- Unknown keys anywhere in the block are rejected at load time — a
  misspelled `source_pack_versions` fails loudly instead of silently
  disabling the pin it was meant to set.
- One binding can serve tables with different resource needs: each table's
  requests carry only the resource keys its contract declares (Open
  Connector's strict action schemas reject undeclared inputs), so binding
  `repositories` alongside `issues` under one `owner`/`repo` resource map
  just works. A resource key that *no* bound table declares fails
  registration as a probable typo.
- The gateway URL must be plain `http(s)://` with no embedded credentials,
  query string, or fragment; the runtime token travels only as a Bearer
  header.
- The source is read-only by construction. `access_mode: read_write`, SQL
  DML, and job destinations are all rejected.
- Registration is a configuration action, not a SQL action: bindings change
  only through reviewed context YAML, never through DDL.

At startup Skardi validates the config, health-checks the gateway,
discovers the metadata of every referenced action (bound pack tables plus
the raw-action allowlist), verifies pack version pins, required resource
inputs, and action-contract fingerprints, and only then registers the
catalog. Query planning never performs network I/O.

## Three SQL interfaces

### 1. Stable catalog tables

Each binding is a schema under the gateway catalog:
`<gateway>.<binding>.<table>`. This is the interface for repeatedly queried
resources and federated joins:

```sql
SELECT number, title, author_login
FROM saas.github_skardi.issues
WHERE state = 'open'
LIMIT 50;
```

Filters that the source pack maps faithfully (`Exact`) are pushed into the
provider API call; everything else stays in DataFusion. `LIMIT` stops
pagination as soon as enough rows have been emitted.

### 2. `open_connector_query` — built-in pack tables, ad hoc

Runs a **built-in source-pack table** without a persistent binding.
Arguments: gateway, stable table ID, resource JSON, optional connection
alias.

```sql
SELECT number, title, author_login
FROM open_connector_query(
  'saas',
  'github.issues',
  '{"owner":"SkardiLabs","repo":"skardi"}',
  'work'                    -- optional; defaults to the gateway default
)
WHERE state = 'open'
LIMIT 50;
```

It compiles into exactly the scan the YAML-bound table uses: same stable
Arrow schema, filter allowlist, pagination, safety bounds, and shared
cache. **Every** action the table executes must have been discovered when
the gateway was registered — including a split-action continuation's, not
just the opening action — so bind the table in YAML or add every one of
its action ids to `raw_action_allowlist`; otherwise planning fails with an
error saying so (planning never contacts the gateway). For a split-action
table the allowlist route needs both ids: `dropbox.files` executes
`dropbox.list_folder` on page one and `dropbox.list_folder_continue` on
pages 2..N, and an allowlist naming only the opener fails planning on the
continuation.

### 3. `open_connector_scan` — allowlisted raw read actions

The escape hatch for actions no pack covers yet. Arguments: gateway, action
ID, input JSON, row path, optional connection alias.

```sql
SELECT number, title
FROM open_connector_scan(
  'saas',
  'github.list_repository_issues',
  '{"owner":"SkardiLabs","repo":"skardi","state":"open"}',
  '$.issues'
)
LIMIT 50;
```

Raw scans are deliberately narrow:

- **Default-deny.** The action must be in the gateway's
  `raw_action_allowlist`, *and* its discovered metadata must classify it as
  a non-mutating read (`execution.readOnly`). A missing or ambiguous
  classification is refused with an error naming the gap — the allowlist
  alone never grants execution. Both checks fire at planning time, before
  any HTTP request. **Current-gateway caveat:** Open Connector does not yet
  publish a read/write classification in its action metadata (verified
  against v1.3.1), so raw scans against today's real gateway are refused by
  this gate; built-in pack tables — read-only by Skardi's own review — are
  unaffected. The parse site is forward-compatible for when the upstream
  grows the field.
- **Deterministic row type or planning error.** The Arrow schema is derived
  from the discovered action output schema at the row path: declared
  primitives (`string`, `integer`, `number`, `boolean`, including
  `["T","null"]` unions) become typed nullable columns; objects, arrays,
  wider unions, and undeclared types become JSON-string columns. If the row
  path does not resolve to an array of objects with declared properties,
  planning fails and recommends a built-in pack table or a source-pack
  contribution.
- **One request, one page.** Raw actions declare no pagination contract, so
  the action executes exactly once; pass any paging inputs explicitly in
  the input JSON. Raw scans are always live (never cached) and support no
  filter pushdown — provider-side filters go in the input JSON, SQL
  predicates are evaluated by DataFusion.

## Federated joins

Open Connector tables join like any other source:

```sql
SELECT i.id, i.name, l.label
FROM open_connector_query('saas', 'mock.items', '{"workspace":"demo"}') i
JOIN 'labels.csv' l ON i.id = l.id;
```

## Security model

- Provider credentials stay in Open Connector; Skardi holds only the
  gateway runtime token, read from the environment at registration.
- Tokens never appear in YAML, logs, `Debug` output, error messages, or
  the data-sources API.
- Stable tables and `open_connector_query` can execute only the read
  actions hard-coded in Skardi's source packs; bindings cannot override the
  pack's action, row path, pagination, or schema (unknown keys are rejected
  at parse time).
- `open_connector_scan` requires an explicit allowlist entry **and** a
  read-only classification in the discovered metadata; mutating and
  unclassified actions are rejected before any HTTP request.
- The integration registers no DML: `INSERT`/`UPDATE`/`DELETE` and
  read-write access modes fail with targeted errors.
- The metadata these gates read (read-only classification, executability,
  action-contract fingerprints) is discovered at registration and holds
  until the next restart or configuration reload — query planning never
  re-contacts the gateway. An action whose upstream definition turns
  mutating after registration is therefore not re-checked by Skardi inside
  that window.
- Open Connector's own action policies remain a second, independent
  enforcement boundary — and the live one during the staleness window
  above.

## The runtime is a separate crate

Everything above the SQL layer — the gateway client, its retry and transport
policy, the response envelope, action discovery and fingerprinting, row paths,
pagination and the page walk itself — lives in `skardi-source-pack`, which the
`skardi` crate depends on rather than contains.

It is split out because the engine is not its only consumer. Skardi Cloud's
ETL runner and its RBAC syncer talk to the same gateway, run the same
paginated walks against the same actions, and **cannot depend on the engine**:
a process that mirrors an access-control list has no business compiling
DataFusion and Arrow to do it. Before the split each of them carried its own
copy of the client and its own page loop, which is how two of them ended up
disagreeing about what an absent pagination cursor means on the same provider.

The boundary is enforced, not merely intended: `scripts/assert_pack_boundary.sh`
asks the resolved dependency tree — not the manifest, because nobody adds
`datafusion` on purpose, they add a crate that happens to pull it in — and
fails if `datafusion`, `arrow`, `sqlx`, `kube` or `k8s-openapi` appear
anywhere beneath the pack. It carries a positive control so a broken probe
cannot report a pass.

What stays in `skardi` is what genuinely needs Arrow or DataFusion:

| in the pack | in the engine |
| --- | --- |
| which filters an action supports | translating a DataFusion `Expr` into action input |
| a field's declared wire type | mapping that type to an Arrow `DataType` |
| the page walk, producing JSON rows | converting rows to `RecordBatch`, projection, LIMIT |
| the scan's page budget and deadline | the scan cache, keyed on the Arrow schema |

### Durable, one-page-at-a-time walks

A caller that spreads one walk over several processes (Skardi Cloud lists one
page per durable work) resumes it from a saved position instead of re-running
the pack's pagination rules itself:

1. After handling a page, call `ActionScan::advance`. If it returns `false`
   the walk is complete; persist nothing further.
2. Otherwise persist `ActionScan::position()` (a serializable `PagePosition`:
   page number and opaque cursor; `Debug` hides the cursor) together with the
   page's rows, in one transaction.
3. The next process builds a fresh `ActionScan` for the same table and
   resource, calls `resume(position)` before any request, and fetches one page.
   A scan that has already fetched refuses to be re-positioned.

A resumed scan keeps every in-process check: authoritative raw page counts,
has-more validation, split continuation actions, and immediate cursor-repeat
detection. What it cannot see is history from other processes, so the owner
of the walk must refuse a position it has already accepted (cross-process loop
fencing). A scan has no overall deadline; only the client's per-request idle
timeout bounds a stalled request. A refused action's structured `data` (for
example Dropbox's `reset` cursor) is kept on `ActionExecutionFailed` as a
`ProviderData`, which never prints its contents.

### What the client does not gate

`OpenConnectorClient::execute` and the `ActionScan` walk validate an action id
**syntactically** — a namespace-escape guard — and nothing else. They check
neither registry membership nor the read-only classification, and that is
worth stating plainly because an absence is easy to mistake for a guarantee.

The gates live where they can be enforced:

- Open Connector's own `OOMOL_CONNECT_ALLOWED_ACTIONS` is the authoritative
  one, server-side, answering `400 action_not_allowed`. A client-side check
  cannot be the boundary, because the client is the thing being constrained.
- `open_connector_scan` adds Skardi's gate above the client, where a user's
  SQL can name an arbitrary action: a default-deny allowlist plus a
  `read_only: true` classification, both refused at planning time (see
  [Security model](#security-model)).
- Pack-declared tables are gated at registration instead, against the same
  discovered metadata.

A consumer whose action ids come from anywhere a user can influence must add
a gate of its own. One whose action ids are compile-time constants — every
syncer built on this crate — is already as constrained as its source code.

## Caching and freshness

Live reads are the default (`cache_ttl_seconds: 0`). With a positive TTL,
completed scans are cached in a bounded in-memory LRU (byte- and
entry-capped) keyed by gateway, connection alias, action, source-pack
version, resource inputs, translated filters, projection, LIMIT, and the
Arrow schema fingerprint. Only completed scans are stored, so a truncated
result can never serve a fuller query. Both stable tables and
`open_connector_query` share one cache per gateway; raw scans bypass it.

Caching claims no transactional consistency: a live multi-page scan can
observe upstream changes between pages, subject to the provider's own
pagination guarantees.

## Bounds, retries, and errors

Every scan is bounded by `max_pages`, `max_rows`, and `max_response_bytes`;
hitting a bound fails the scan rather than returning a partial result as
success. A table with a `derive:` block is also bounded per page, before
its rows are built: see [Row derivation](#row-derivation-derive). There is no total timeout on a request or a scan: each request has an
idle timeout (`idle_timeout_seconds`, default 60; the old name
`request_timeout_seconds` is still accepted, and the old
`scan_timeout_seconds` is accepted and ignored), the longest gap with no
bytes. A slow transfer that keeps making progress is never cut off; a stalled
one fails as a transport timeout. Idempotent gateway
calls (health, discovery) retry `429`/transient `5xx` with capped
exponential backoff honoring `Retry-After`; non-idempotent execute calls
retry only a pre-execution `429` and never re-send a request that may have
already run. Cursor pagination that stops advancing fails as a detected
loop instead of spinning forever; a continuation cursor of the wrong JSON
type fails the scan as itself (only an absent, `null`, or empty-string
cursor means end-of-collection — anything else would silently truncate).
A pack may additionally declare `has_more_path` for providers whose FINAL
page carries a non-empty cursor beside an explicit has-more flag (Feishu's
wiki listings): the flag is then consulted first and is MANDATORY on every
page — a page without it fails as contract drift rather than guessing.
Declare it only for providers that always emit the signal; for the
omit-when-false pattern (Slack's `response_metadata`), leave it undeclared
and let the cursor spellings terminate the scan.

Some providers continue a listing through a **different action** than the
one that opened it — Dropbox's `list_folder` → `list_folder_continue`,
whose input schema declares `cursor` as its only property. A cursor-paginated
pack table declares that with an optional `continuation` block; absent, pages
2..N repeat the table's own action with the full assembled input, exactly as
before:

```yaml
pagination:
  strategy: cursor
  cursor_input: cursor
  next_cursor_path: "$.cursor"
  page_size_input: limit
  page_size: 2000
  has_more_path: "$.hasMore"
  continuation:
    action: dropbox.list_folder_continue   # default: the table's own action
    fingerprint: <blake3-hex>              # required, never optional
    inputs: cursor_only                    # cursor_only | full (default: full)
```

Page 1 always uses the table's own action with the full input. `inputs:
cursor_only` makes pages 2..N carry the cursor and nothing else — no
resources, no fixed inputs, no page size — for continue actions that declare
nothing else; the listing's shape was committed by the request that opened
it, and the provider sizes continuation pages from that request.

Both actions are discovered and fingerprint-gated at registration, so an
undiscovered or drifted continue action fails at startup rather than on page
two of the first scan. Because a fingerprint hashes the *output* schema, the
input side is checked separately, against the continue action's discovered
**input** schema — in both directions of `inputs:`, since a wrong claim
either way is a hard 400 on page two of a live scan:

- `inputs: cursor_only` — the cursor input must be a declared property and
  no other input may be `required`.
- `inputs: full` (the default) targeting a **different** action — every
  input the table sends on every request must satisfy that action's
  `required`, and under `additionalProperties: false` every input the table
  *can* send must be a declared property. When the continuation names the
  table's own action the check is skipped: one action has one input schema,
  and page one already satisfied it.

A continue action that publishes no input schema is refused rather than
trusted, the same default-deny posture raw scans take toward a missing
read/write classification — as is a `required` list that is present but is
not an array of strings, since a gate that cannot read its input has
verified nothing.

Five authoring invariants are enforced by the loader:

- `values` on a filter mapping — the column's COMPLETE value domain — is
  legal only on an `eq` mapping over a `utf8` column, and may not be blank
  or repeat an entry. Declare it for any input the action types as a
  closed enum (GitHub's `state: open | closed | all`): the gateway
  validates inputs strictly, so without it `state = 'OPEN'` is forwarded
  and refused as `invalid_input`, surfacing as an execution failure where
  SQL promises zero rows. With the domain declared, a literal outside it
  can match no row, so the scan answers zero rows without a request — no
  page budget spent, and no `max_rows` / `max_pages` to trip on a large
  collection. That is why the list must be the whole domain and not merely
  the values worth pushing; a pin-only spelling such as GitHub's `all` is
  in the enum, not in `values`. Registration checks the declaration
  against the discovered input schema of every action the pushed input
  reaches (the table's own, and a full-input continuation's): a declared
  value the enum does not accept fails the table's compatibility check,
  and an enum-typed input with no `values` logs a warning naming the
  accepted values;
- a `continuation` on a non-cursor strategy is a parse error;
- a table that pins its continuation's fingerprint must pin its own
  action's too (half a gate reads as gated while verifying only pages 2..N);
- a same-action continuation may not pin a fingerprint different from the
  table's own — one action has one contract, so no gateway can satisfy
  both;
- `inputs: cursor_only` may not be paired with an **Exact**-fidelity
  filter. Exact pushdown deletes the `Filter` node from the plan, so page
  one would apply the predicate as an action input while pages 2..N could
  not, with no node left to re-apply it — silently returning rows the query
  excluded. Declare such a filter `Inexact` instead: the `Filter` node
  survives, so DataFusion re-applies the predicate and the rows are
  right. The waste is not free, though — pages 2..N fetch the *unfiltered*
  collection, and `max_rows`/`max_pages` count what the gateway returned,
  not what survived the filter. A selective `Inexact` filter paired with
  `cursor_only` therefore needs bounds sized for the whole collection; a
  query that works today can otherwise turn into a hard
  `ScanBoundsExceeded` rather than a slower one.

Conversion errors report the action, row
path, page, row, column, and expected type — with the offending JSON
*kind*, never the value.

Provider errors reported *in-band* (Slack-style HTTP 200 with `ok: false`
+ `error`) are handled at one of two layers. Open Connector's own
executors consume them and return the gateway's failure envelope
(non-2xx), which Skardi surfaces with the provider's message — this is
the path the built-in slack pack relies on. For a gateway that instead
forwards such envelopes unchanged, a pack table must declare an
`error_path`; the scan checks it before row extraction and fails with the
provider's own code (bounded, value-free), never the misleading
missing-row-array error. A pack whose gateway does neither would
otherwise report `RowPathNotFound` on an in-band error page.

## Row derivation: `derive:`

A pack column maps onto one wire key. A pack that lands a provider's
answer in a shape shared with other providers — the meeting-minutes
contract's tables, which every meeting pack writes with the same column
names — also needs rows and keys the wire does not carry: a `provider`
label on every row, an explicit NULL for a column the tool has no field
for, one row per element of a list, an identity formatted from several
fields, the first of several fields that carries a value. A table declares those in a `derive:` block. It runs after a
page's rows are extracted and before the ordinary converter reads them,
in the scan shared by the engine and its other consumers, so a derived
column has the same typing, nullability and error identity as a wire
column. Every table without a `derive:` block loads and scans exactly as
before.

The steps, run in this fixed order:

- `skip_when_null: <path>` — drop the row when the named path is missing
  or null. A parent along the path that is present but not an object fails
  the scan with its kind.
- `explode: { paths, into, index }` — one row per element of the first
  non-empty array among the listed paths; the element lands under `into`,
  its 0-based position under `index`. Every listed path is checked: one
  present as anything but an array fails the scan, even when another path
  supplied the elements. Elements are not inspected: a null one is still a
  row, at its own position, and the column that reads it decides whether
  NULL is acceptable. Explode consumes its paths: a derived row carries the
  element and the row's other keys but none of the listed arrays, so an
  array of `n` elements is never copied onto each of its own `n` rows. A
  column or a `format` placeholder that reads a listed path is refused
  when the pack loads.
- `unpivot: { into, label, from }` — one row per named field that carries
  a value, for a provider that answers several things of one kind as
  sibling keys rather than an array (the Feishu meetings pack's two
  document tokens). `from` lists `{label, path}` pairs in the order their
  rows come out; the value lands under `into`, the label under `label`. A
  field that is missing, null or the empty string yields no row; an array
  or object fails the scan with its kind, checked for every field before
  any row is yielded. Unpivot consumes its paths as explode does, and a
  table cannot declare both.
- `coalesce: { key: [path, path, …] }` — a key written with the first
  value present among the listed paths, in the order written (the Feishu
  meetings pack's link: `url`, else `app_link`). A path that is missing,
  null or the empty string is passed over, as unpivot treats it; when none
  is present the key is written as null. Every path is checked on every
  row, so one holding an array or object, or crossing a non-object parent,
  fails the scan with its kind even when an earlier path supplied the
  value. A coalesce needs two or more paths, consumes nothing, and may not
  read a path explode or unpivot consumed, another coalesce key, a
  constant or a `format` key.
- `constants: { key: literal }` — keys written on every row, `null`
  allowed; a derived key always wins over a wire key of the same name.
- `format: { key: "…{path}…" }` — a key rendered from a template over the
  row; a missing part makes the whole value NULL, so a non-null identity
  fails loudly. A template cannot read another template's key: templates
  render in key order, so the result would depend on how the two keys
  sort, and the pack is refused when it loads.

A derived key replaces the wire value of the same name, so a key written
with a value that is never an object (a non-object constant, a `format`
key, the explode `index`, the unpivot `into` and `label`, a coalesce key)
can only be read whole: a column, a `format` placeholder or a `coalesce`
path that reads below it is refused when the pack loads. The explode `into` key is exempt, because an element
may be an object whose fields the columns read. Explode and unpivot are
also refused on `page_number` and `keyset` tables, and so is a step whose
listed paths repeat or nest (`payload` and `payload.items`): no answer
holds an array or a scalar at one path and a value inside it.

Explode and unpivot copy the source row once per row they yield, so a page
inside `max_response_bytes` could otherwise ask for far more memory than it
carried. The rows one page derives may number no more than `max_rows` and
weigh no more than `max_response_bytes`, counted before each copy is made
by a lower bound on the copy's compact JSON size, so a page that merely
copies its rows once is never refused. Exceeding either fails the scan with
`ScanBoundsExceeded` naming the bound; the page is never cut short.

A `filters:` mapping on a column the derivation writes is refused when the
pack loads, and so is one on a column holding the parent of an exploded or
unpivoted path: the gateway evaluates a pushed-down predicate against wire
rows, which do not carry derived values. A filter on any other column
stays legal, because every derived row inherits that value unchanged.

A consumer cannot skip the derivation or paginate on its output:
`ActionScan::rows` returns the derived rows, and `ActionScan::advance`
reads the raw page from the response itself, so an explode or unpivot
that yields nothing from a non-empty page cannot end a listing early. A
derivation that meets a row it cannot rewrite fails the scan with
`RowDerivationFailed`, naming the table, step, path, page and row and the
JSON kind found — never the value. The scan cache keys each entry by
table, so two tables reading one answer into different rows never replay
each other's batches.

## Compatibility and schema drift

Each pack table pins the full relational contract and an expected
action-contract fingerprint captured from a live gateway (a canonicalized
BLAKE3 hash of the discovered output schema; every *provider* pack is
pinned, with the schemas committed next to each pack under
`fixtures/<provider>/contracts/`, all captured from a live gateway — the
synthetic `mock` pack is the one built-in that pins nothing, having no
upstream contract to drift against).
Split-action
tables pin BOTH the opening action and the continuation action; where the
two publish the same output schema, the continuation pin guards the row
shape of pages 2..N and its input-side claim is gated separately (see
[Bounds, retries, and errors](#bounds-retries-and-errors)). At registration a pinned
table's fingerprint is compared against the discovered contract and any
difference — breaking or additive, since a hash cannot tell them apart —
fails with a targeted error instead of silently changing a table's
schema; upgrading the gateway means re-capturing the contract and
re-pinning. (Additive upstream fields in *row data* are still simply
ignored by conversion — the fingerprint gates the declared schema, not
the rows.) The gate's coverage is exactly the upstream **declaration**:
mapped columns that a provider's schema leaves to `additionalProperties`
passthrough sit outside the fingerprint, and drift there surfaces at scan
time under the conversion rules instead (a shape change fails loudly; a
removed nullable field reads as NULL). Each pack pins its uncovered-column
set in a test, so that gap is a reviewed fact rather than an implicit one. Bindings may pin `source_pack_version` so a Skardi upgrade
cannot silently change a bound table's schema either.

## Observability

Every scan completion emits a structured tracing event with the gateway,
binding, table, action, cache hit/miss, pages fetched, rows returned, and
duration — identifying fields and counters only. Scan failures emit the
same identity plus the error; for failure diagnosability the error message
may quote a bounded (at most 512-character) snippet of the gateway's
*error* response — which can echo request identifiers such as an owner or
repo name — and, on pagination-loop detection, the offending cursor. The
client logs each retry with the operation and status. Tokens,
authorization headers, provider credentials, successful-response bodies,
and row data are never logged; conversion and row-path failures report
JSON *kinds*, never values.
