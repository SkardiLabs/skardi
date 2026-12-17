# Skardi CLI

`skardi` is a thin HTTP client for `skardi-server`: every command builds one
HTTP request, sends it to a running server, and renders the response. It
holds no local query engine, no catalog, and no storage access of its own —
all of that lives in the server. Start a server first (see
[docs/server.md](server.md)), point the CLI at it, and every command below
becomes available.

## Install

Pre-built binaries for Linux (x86_64, aarch64), macOS (Apple Silicon) and
Windows (x86_64) are attached to every
[release](https://github.com/SkardiLabs/skardi/releases).

macOS and Linux:

```bash
curl -fsSL https://raw.githubusercontent.com/SkardiLabs/skardi/main/install.sh | bash
```

Windows (PowerShell). This puts `skardi.exe` in
`%LOCALAPPDATA%\Programs\skardi\bin`, adds that directory to your user
`PATH`, and, like `install.sh`, offers to set up Claude Code, Codex and
Cursor (see [MCP Binding](mcp.md#set-up-agents-with-installsh)):

```powershell
irm https://raw.githubusercontent.com/SkardiLabs/skardi/main/install.ps1 | iex
```

On Windows the config file is `%USERPROFILE%\.skardi\config.yaml`. Wherever
these docs say `~/.skardi`, read that path instead.

### From source

From the repo root:

```bash
cargo install --locked --path crates/cli
```

Then run `skardi` from anywhere.

> `--locked` tells cargo to respect the checked-in `Cargo.lock` instead of
> re-resolving transitive dependencies. Without it, cargo may pull a newer
> version of a transitive crate whose MSRV is higher than yours. If that
> happens, add `--locked` or upgrade your toolchain.

## Run without installing

From the repo root:

```bash
cargo run -p skardi-cli -- <command> [options]
```

## Connecting

Every command accepts three global flags: `--server <URL>`, `--token
<TOKEN>`, and `--context <NAME>`.

`~/.skardi/config.yaml` holds named **contexts** and a pointer at the
current one, the shape `kubectl` uses:

```yaml
kind: client
current-context: local
contexts:
  - name: local
    server: http://127.0.0.1:8080
    # mode defaults to `server`
  - name: acme/prod
    server: https://gateway.skardi.ai
    mode: cloud
    workspace: acme-prod       # required in cloud mode, sent per request
    token: skardi_pat_…
```

On Windows the file is `%USERPROFILE%\.skardi\config.yaml`. Set
`SKARDI_CONFIG_DIR` to keep it somewhere else: the CLI then reads and writes
`$SKARDI_CONFIG_DIR/config.yaml` in place of `~/.skardi/config.yaml`. That is
also how to give a sandbox or a test its own config on Windows, where the
home directory cannot be redirected through `HOME`.

Which context a command uses: `--context NAME` > `$SKARDI_CONTEXT` >
`current-context` > the only context, if the file defines exactly one. With
several contexts and no pointer, no context is selected and the flags, env
vars, and default below apply on their own.

A named context that does not exist is an error listing the ones that do —
never a silent fall back to the default server.

### Precedence, per field

`mode: server` contexts (the default, and every pre-cloud install):

| Precedence | Server URL | API token |
|---|---|---|
| 1 | `--server <URL>` flag | `--token <TOKEN>` flag |
| 2 | `SKARDI_SERVER_URL` env var | `SKARDI_API_TOKEN` env var |
| 3 | the context's `server:` | the context's `token:` |
| 4 | `http://127.0.0.1:8080` (default) | none |

`mode: cloud` contexts are **authoritative** for both fields, and the
environment is refused rather than ranked:

| Precedence | Server URL | API token |
|---|---|---|
| 1 | `--server <URL>` flag | `--token <TOKEN>` flag |
| 2 | the context's `server:` | the context's `token:` |
| — | a set `SKARDI_SERVER_URL` is an **error** unless `--server` overrides it | same for `SKARDI_API_TOKEN` / `--token` |

The reason for the asymmetry: a cloud context's server and token are a
matched pair — the token is a workspace-scoped PAT and the gateway that
honours it is the one `login` wrote beside it. A `SKARDI_SERVER_URL` left
exported from the single-server era would otherwise send that credential to
whatever listens there, so the conflict is named instead of resolved
silently. A flag still wins, because passing one is deliberate at the point
of use.

A cloud context is never defaulted to `http://127.0.0.1:8080`: one with no
`server` is an error, for the same reason.

### Managing contexts — `skardi config`

Pure file edits; none of these touch the network.

```bash
# List contexts; the current one is marked with *
skardi config get-contexts

# Print just the current context's name
skardi config current-context

# Switch
skardi config use-context acme/prod

# Create or update one (only the fields you name are touched)
skardi config set-context local --server http://127.0.0.1:8080 --current
skardi config set-context acme/prod --mode cloud --workspace acme-prod \
  --server https://gateway.skardi.ai --token-stdin < token.txt

# --token also works, but puts the credential on the command line, where
# /proc (on Linux) and your shell history can see it. Prefer --token-stdin.

# Remove one. Does not revoke its credential.
skardi config delete-context acme/prod

# Print the file with tokens redacted (--show-tokens prints them in full)
skardi config view
```

`--show-tokens` prints every token **except a `control-token`**, which is
always `(redacted)` — as is any key that names a control credential however
it is spelled (`Control-Token`, `control_token`, `controlSecret`: `control`
with `token`, `secret` or `credential`, case and `-`/`_` ignored): it is the
one credential that reaches skardi-cloud's control surface, and nothing the
CLI prints carries it (see
[Connecting data sources from an agent](#connecting-data-sources-from-an-agent--integrations-handoff-documents)).

The file is written atomically and `0600`, since it holds credentials; a
looser existing file is reported and rewritten tighter. Keys this CLI does
not recognize are preserved, so a newer CLI's fields survive an older one's
edits.

### Older config files

A file with no `contexts:` key but the pre-contexts `spec:` block still
works — it resolves as a single context named `default`, and the first
`skardi config` edit promotes it into `contexts:` without losing its token:

```yaml
kind: client
spec:
  server: http://127.0.0.1:8080
  token: <optional bearer token>
```

A file with both prefers `contexts:` and warns once.

A missing file is fine (defaults apply). A present-but-malformed one prints
a `warning:` naming the line and column, and read-only commands carry on
with flags and env vars — but any command that would *modify* the file
refuses, because rewriting it would discard credentials it may still hold.
Parse complaints never quote the file's contents, so a token on the broken
line is not echoed.

When a token is resolved (from any source), every request carries
`Authorization: Bearer <token>`.

A `mode: cloud` context also sends `Skardi-Workspace: <workspace>` on every
request. The gateway needs the workspace per request to resolve the
credential, and the header sits deliberately outside the reserved
`x-skardi-*` namespace, which the gateway strips from client-supplied
headers before forwarding upstream.

## Signing in to skardi-cloud — `login` / `logout`

`skardi login` turns a browser sign-in into one workspace-scoped token per
workspace and writes a context for each, so nothing is copied by hand:

```bash
# The default: the console signs you in and approves the token
skardi login --control-plane https://skardi-console.example.com

# Print the approval URL instead of opening a browser — works over SSH
skardi login --no-browser

# Shorter-lived credential (default: 90d; `12h` also works)
skardi login --expires 30d
```

There are **two ways in**, and which one runs depends on whether you name a
credential for the CLI itself:

| You pass | What happens |
|---|---|
| nothing | **Console-brokered** (the default). The CLI opens a page on the console; the console signs you in with whatever it accepts — email or Google — and you approve the workspaces it may reach, each at a role cap |
| `--client-id <ID>` | **Direct OAuth**. The CLI talks to the identity provider itself and mints per workspace, which is what `--workspace` and `--all-workspaces` need |
| `--identity dev:<id>` | Dev auth, loopback control planes only |

The console-brokered path is the default because the alternative needs a
Google **Desktop** OAuth client provisioned per deployment before anyone can
log in at all. Here the CLI speaks to no identity provider, learns nothing
about which one you used, and needs no client id.

The URL resolves as `--control-plane` > `$SKARDI_CONTROL_PLANE_URL` > the
config file > **`https://console.skardi.ai`**, the hosted console. So against
skardi-cloud a bare `skardi login` works with nothing configured. For the
brokered path the URL is the **console's** — the same address you open in a
browser — because that is what serves the approval page. Once a `login`
succeeds it is recorded and later runs need no flag.

When the default is what chose the URL, the CLI says so on stderr before the
browser opens — `signing in through https://console.skardi.ai (the built-in
default; …)` — naming the three ways to point it elsewhere. That line is the
guard against the one real risk of a default: someone on a development
cluster who forgot to configure theirs and would otherwise sign in to
production without noticing.

**The direct-OAuth path has no default** and fails by name instead. It calls
skardi-global's API directly (`/v1/me/...`), which the hosted deployment
does not expose — global answers only behind the console — so there is no
hosted address to build in.

**The two paths record it under different keys**, and that matters if you mix
them:

| Path | File key |
|---|---|
| console-brokered | `console:` |
| direct OAuth, and `logout --revoke` | `control-plane:` |

They are different services. `ControlPlane` calls bare `/v1/me/...`; a console
serves that API under `/api/global/v1/...` and only to a browser holding a
session. One key for both meant a brokered login left the console's URL where
the direct flows look, so a later `logout --revoke` cleared the local
credential and then sent `DELETE /v1/me/tokens/{id}` at the console, which
answered with its 404 page. Kept apart, a direct flow with nothing recorded
of its own says so and names `control-plane:`.

The direct-OAuth path additionally needs the **OAuth client id**
(`--client-id` > `$SKARDI_OAUTH_CLIENT_ID`), which is per deployment, so
there is nothing correct to hardcode.

### The console-brokered flow, in order

```
$ skardi login --control-plane https://skardi-console.example.com
opening https://skardi-console.example.com/cli-login?request_id=7f3a9c…
waiting for approval in the browser (the request expires at 2026-09-09T12:05:00Z)
  confirmation code: 7f3a9c
wrote context 'acme/my-workspace' (current)
```

1. Opens a login request on the console and prints the URL, the deadline, and
   a **confirmation code**.
2. Opens your browser at that URL (`--no-browser` just prints it).
3. The console signs you in if you are not already, on its own `/login`.
4. You pick **one** workspace and retype the confirmation code. The code is
   required, not decorative: the console's *Waiting for approval* list under
   Agent access shows the same six characters and no request id, so an
   approver has to be looking at the terminal that started the login. Without
   it, someone could open a request, never visit it, and collect a token
   belonging to whoever approved it from that list.
5. The CLI polls until you approve, then receives a token scoped to that one
   workspace at your role there, verifies it against the gateway, and writes
   the context.

The request expires in five minutes. If nobody approves it, the CLI says so
and writes nothing.

### For an agent: `--control`, and signing up on the way

```bash
# A new person: the approval page creates their account and workspace first
skardi login --setup personal --name "Alice" --control --no-verify

# Someone who already has an account
skardi login --control
```

`--control` asks the approver for a **token pair** instead of one token. The
approval page shows it as its own tick ("may connect data sources"), offered
only to an admin of the workspace. Approved, the context holds:

| Key | What |
|---|---|
| `token`, `token-id`, `token-expires-at` | the **MCP token**, which has no control-plane reach and lives 90 days: every `query`, the documents upload, and what `mcp register` writes. The same key every older CLI reads, so nothing else changes |
| `control-token`, `control-token-expires-at` | the **control token**, accepted only by the gateway's `/control/v1`, for **24 hours**: what the `integrations`, `handoff` and `documents` commands send. **No command prints it**, `--json` and `config view --show-tokens` included |
| `pair-id` | which login the pair came from |
| `mcp-url` | the workspace's MCP server, as the control plane named it — unless `--server` or `$SKARDI_GATEWAY_URL` sent this context's queries to a different origin, in which case it is that gateway's `/mcp`, and `login` says it set the control plane's aside. The token is only ever registered against the gateway it queries |

When the approval comes back **without** `control` — the box was unticked,
or your role is not admin — the context is still written, so queries work,
and `login` exits **6** saying so: re-run `skardi login --control` and tick
the box, or ask an admin to connect sources.

An approval that carries only **part** of a pair (a control token with no
`pair_id`, or the reverse — a console and control plane on different
versions) is not read as "without control": a control token may have been
minted that nothing would hold. The login fails (exit `1`), writes nothing,
and names the ids it was given and the `/account/agent-access` page where
that login is revoked. It never prints the token.

`--setup personal|team` and `--name` (and optionally `--industry`) prefill
the approval page's signup form for a person who has no account yet, so the
same browser pass creates the workspace. Someone with an account, or someone
joining by invitation, leaves them out.

A re-login replaces the previous pair: the CLI sends the context's `pair-id`
as `replaces_pair_id`, and the control plane revokes that pair when you
approve — the only way a browser login's credentials are revoked from the
command line, since the CLI holds only tokens and no token may revoke one.
`--keep-old-token` skips it.

A pair context overwritten by a login through `--client-id` or `--identity`
is revoked by its query token's id, and the control plane revokes a pair's
two tokens together. Either way the replaced `pair-id` is named in the
output: if the revoke failed, or `--keep-old-token` kept it, `login` warns
that its control token stays live and names
`/account/agent-access?pair=<id>` on the console, where it is revoked.

These flags exist only on the console-brokered path, and a control plane
older than them refuses the request (`invalid_body`); the CLI says the
server is too old for the flag rather than opening a login without it.

Two consequences of the token arriving already-minted, both of which the CLI
reports rather than hides:

- **The browser chooses the workspaces, and you get a context for each.** Tick
  one or more on the consent screen, each at a role cap. The approval mints
  ONE token reaching all of them, and the CLI writes a `<org>/<workspace>`
  context per approved workspace, every one holding that token and verified
  through its own workspace. `current-context` is the first one you ticked;
  `skardi config use-context` switches.
- **`--workspace` and `--all-workspaces` are refused on this path**, since the
  browser chooses. The error names both flows that *can* select from the
  terminal: `--client-id`, and `--identity dev:<id>` against a loopback
  control plane. `--context <NAME>` names one context, so it works only when
  you approve one workspace.
- **Nothing can be revoked from here.** The credential is a workspace token,
  which authenticates to the gateway and not to the control plane — so where
  the direct-OAuth path revokes, this one prints the token id and tells you to
  revoke it in the console. That applies to a token this run had to abandon
  (a failed verify) and to a credential a re-login replaced. `logout --revoke`
  is the same story: it re-authenticates, so after a brokered login it needs
  `--client-id` or `--identity` and otherwise reports the live token ids
  rather than pretending to revoke them.

### The direct-OAuth flow (`--client-id`), in order

1. Resolves the control plane, as above. With none of the three sources, it
   stops and says so rather than guessing a host. A plain-`http://`
   non-loopback control plane is warned about here, before the browser opens:
   this leg carries the sign-in assertion up and the minted credential back.
2. Opens a browser against the identity provider, with PKCE (S256) and a
   `state` nonce, redirecting to a single-use listener on `127.0.0.1:<random
   port>`. It waits 120 seconds, then gives up and releases the port. A
   response carrying a `state` this run did not issue is answered and ignored
   rather than ending the wait, so nothing else that can reach the port can
   interrupt a sign-in.
3. Exchanges the code for an ID token that is **held in memory only**. No
   refresh token is requested, and nothing the provider returns is written to
   disk.
4. Reads your workspaces from the control plane. Anything not yet `active` is
   listed and skipped, with its state named.
5. Mints one token per selected workspace, scoped to that workspace at your
   role there — never an unscoped credential.
6. Verifies each one with a `select 1` against the gateway it will actually
   use. A credential that cannot answer is **not written**, and it is revoked.
   The probe is bounded (30s), so a gateway that accepts the connection and
   then goes quiet cannot strand a freshly minted token. `--no-verify` skips
   this.
7. Writes one context per verified token, named `<org>/<workspace>`, points
   `current-context` at the first, and prints a summary with no token values
   in it.

### `--no-browser` and remote shells

`--no-browser` prints the URL instead of launching a browser, for a host that
has none or none the CLI can start. What happens next depends on which flow
you are in, and the difference is the whole reason to prefer the default.

**Console-brokered (default): this works over SSH.** The CLI polls the console
for the result, so there is no local listener and nothing has to come back to
the machine running `skardi`. Run it on a server, open the printed URL on your
laptop, type the confirmation code, and the server's `skardi` picks the token
up on its next poll. That is the headless capability the device-code grant
would have provided, without a device-code endpoint.

**Direct OAuth (`--client-id`): this does not.** The redirect goes to
`127.0.0.1:<port>` on the machine running `skardi`, so opening that URL on
your laptop sends the callback to your laptop's port, where nothing is
listening. The browser has to reach the remote host's loopback port: either
run a browser there, or forward the port the printed URL names — it is fresh
per run, so with OpenSSH add the forward mid-session (`~C` then
`-L <port>:127.0.0.1:<port>`), or use `ssh -L` on a connection opened after
the URL is shown.

For a loopback control plane (a local or compose stack), `--identity` skips the
browser entirely — see [Working against a local stack](#working-against-a-local-stack).

The gateway URL comes from `--server` > `$SKARDI_GATEWAY_URL` > the control
`gateway_url` on that workspace's membership. There is deliberately no built-in default and no
fall back to `http://127.0.0.1:8080`: a context pointing at a local port
would fail later and further from the cause.

On the direct-OAuth path, minting is a **saga**. Each token commits independently at the control plane,
so if a later mint fails — or the config write fails — every token this run
created is revoked before the original failure is reported, and no context is
written. If a rollback cannot complete, the surviving token ids are printed
with a non-zero exit, because a live credential nobody knows about is worse
than a loud failure.

Running `login` again over an existing context replaces it and revokes the
token it replaced. `--keep-old-token` retains the old one — for an agent
that is mid-task — and says so. On the console-brokered path the replaced
token is **reported rather than revoked**, with its id, for the reason given
above.

If your identity belongs to more than one organization, minting is not
available in v1: `login` prints the organizations and the way round it
(mint in the console, then `skardi config set-context … --token-stdin`).

### Signing out

```bash
# Clear the current context's credential (cloud contexts only)
skardi logout

# Clear every cloud context's credential
skardi logout --all

# Also revoke it at the control plane (re-authenticates first)
skardi logout --revoke
```

Plain `logout` is a local edit: the credential leaves this machine but stays
**valid until it expires**, and the output says so. A token cannot revoke
itself, so `--revoke` signs in again to call the control plane. The context
itself (server, workspace, mode) is kept either way, so a later `login`
refills it; removing the context entirely is `skardi config delete-context`.

After a browser login the output also names the console's
`/account/agent-access` page, where the login is revoked under your own
session — with `?pair=<pair-id>` for a `--control` login, which revokes both
tokens of the pair. `logout` clears the control token with the query token
and keeps the `pair-id`, so the next `login` replaces (revokes) that pair.

`logout` only touches **cloud** contexts — the ones `login` can mint again. A
server-mode context's token was configured by hand and nothing can restore it,
so clearing it is refused, with a pointer at `config delete-context` (or
editing the file); `--all` skips those for the same reason.

The local delete happens first, so an unreachable control plane still gets the
credential off the machine. That means the token id — which lives only in the
config file — is gone by the time a revocation can fail, so **every failure
after that point prints the ids it could not revoke**, with the context each
came from, for the console. A context written by `config set-context` has no
recorded id at all, and `--revoke` names it rather than skipping it quietly.

### What a cloud context cannot do

A cloud context will **attempt** `query`, `schema`, `run` and `pipeline`.
`query` and `schema` are the gateway's long-standing routes. `run` and
`pipeline` are no longer refused client-side, because the cloud side is
growing routes for them — but that is not a promise that the gateway you are
pointed at mounts them: whether it does depends on its version, and one that
predates the routes answers the request with an error of its own instead of
being stopped here. `job` and `health` are engine-local surfaces no gateway
mounts, so they fail immediately, naming the context, with no request issued.
`mcp` is refused too, and not because of which routes a gateway mounts — it
serves its own `/mcp` with its own tool catalog, so the stdio bridge would be
a redundant surface there rather than a missing one:

```
error: 'job' is not available in a cloud context (acme/acme-prod). Available: query, schema, run, pipeline.
```

Two credential failures are reported in the context's own terms rather than
the transport's: a rejected token points at `skardi login` (not at
`SKARDI_API_TOKEN`, which a cloud context refuses anyway), and a
`token-expires-at` already in the past is reported without spending a round
trip.

### Working against a local stack

A control plane in dev mode accepts an unverified identity claim instead of a
signed sign-in, which is how the flow is tested without a browser:

```bash
skardi login --control-plane http://localhost:18090 --identity dev:alice
```

This is refused unless the control plane is a **loopback** address — not
"loopback or private", because a shared internal staging cluster lives on an
RFC1918 address and a `dev:` bearer there is impersonation. A remote dev box
needs `--i-know-this-is-dev-auth`, so the decision is visible in the command
that made it. Every run prints a warning naming what it authenticated
against.

## What the CLI sends about itself — and `DO_NOT_TRACK`

Every request the CLI makes to Skardi carries a `User-Agent` naming the CLI, its
version, and the operating system and processor type it was built for:

```
User-Agent: skardi-cli/0.9.1 (macos; aarch64)
User-Agent: skardi-cli/0.9.1 mcp (linux; x86_64)    # from `skardi mcp`
```

That is all of it. The OS and architecture are compile-time constants, nothing
on the machine is probed, and nothing about you is included. The header goes
only where the CLI already sends requests: the server or gateway you point it
at, and the control plane `login` and `logout --revoke` talk to. The identity
provider a `--client-id` login signs in through (Google, by default) gets
neither this header nor `DNT`. The CLI makes no request of its own to report
it, and against a local skardi-server it never leaves your machine.

skardi-cloud uses it to count which clients people use, and which versions and
platforms are in use. It records, per day, the client kind, version, platform
and a network prefix (never your full IP address). See the
[privacy policy](https://www.skardi.ai/privacy).

**To opt out, set `DO_NOT_TRACK`:**

```bash
export DO_NOT_TRACK=1
```

The CLI then sends `DNT: 1` and a `User-Agent` of just `skardi-cli`, with no
version or platform, and skardi-cloud records nothing about the client. `1`,
`true` and `yes` opt out; unset, empty, `0` and `false` do not. The opt-out
covers the client details only: skardi-cloud still records that your account
was active on a given day, which it needs in order to run the service.

## Ad-hoc SQL — `query`

`skardi query` sends one SQL statement to `POST /query` on the server and
prints the result.

```bash
# Inline SQL
skardi query -e "SELECT * FROM products LIMIT 10"

# SQL from a file (-f wins over -e when both are given)
skardi query -f ./queries/report.sql

# Cap the number of returned rows (server default: 1000)
skardi query -e "SELECT * FROM events" --max-rows 50

# Render as an ASCII table instead of JSON
skardi query -e "SELECT * FROM products LIMIT 10" --table

# Record why this query ran, which session it belongs to, and the larger
# task it serves
skardi query -e "SELECT count(*) FROM orders WHERE status = 'paid'" \
  --purpose "weekly paid-order count" --session-id sess-2026-08-27 \
  --task "September revenue review"
```

Default output is the response's `data` array, pretty-printed JSON, on
stdout — nothing else — so it pipes cleanly into `jq`:

```bash
skardi query -e "SELECT id, price FROM products WHERE price > 100" \
  | jq '.[] | .id'
```

`products` (and any other table referenced) must already be registered as
a data source on the server you're talking to — see the server's `--ctx`
flag in [docs/server.md](server.md). The CLI does not register sources
itself.

When the server truncates the result set (more rows existed than
`max_rows`), a notice is printed to **stderr** — stdout stays clean for
piping:

```
note: results truncated; pass a higher --max-rows to see the rest
```

### Recording intent — `--purpose` / `--session-id` / `--task`

These flags travel together as the request body's `ai_context` object,
which the server records in its query audit ledger when it was started with
`--query-audit-db`. `--purpose` says why *this* query ran; `--session-id`
groups it with the rest of one agent session, so a later reader can tell a
repeated question from a one-off. Without them the ledger still records the
SQL, but nothing about intent — the column that makes "we have answered this
before" answerable stays empty.

`--task` names the larger piece of work a run of queries belongs to, repeated
verbatim on every query that serves it. Where `--purpose` describes one
statement, `--task` is the one fact a day of queries cannot be reassembled
into afterwards: it is what lets the daily brief describe *what was being
done* rather than list the lookups it took. It is optional and requires
`--purpose`.

`--purpose` and `--session-id` each require the other, and `--task` requires
`--purpose`: the server takes `ai_context` whole or not at all, so a partial
object has nothing valid to travel in. The CLI refuses these combinations at
parse time rather than spending a round trip on a 400. Values are checked
client-side before any request: `--purpose` non-empty and ≤ 2000 characters,
`--session-id` non-empty and ≤ 200, and the serialized `ai_context` ≤ 4096
bytes in total. `--task` has no length cap of its own — the server treats it
as a free-form key bounded only by that whole-object size, so capping it here
would reject a task the REST and MCP entrypoints accept. The object-size check
is what catches a purpose and task that are each legal but together overflow
what the server accepts.

Unlike `run --session-id`, which travels as an HTTP header and is therefore
held to header-safe characters, these values ride inside JSON — any
non-empty string within the cap is accepted, spaces and non-ASCII included.

The ledger is opt-in and off by default; see `--query-audit-db` in
[docs/server.md](server.md).

## Pipelines

What used to be CLI aliases are now just pipeline names: a pipeline is a
named, parameterized SQL template registered on the server (see
[docs/pipelines.md](pipelines.md)), and `skardi run <name>` calls it
directly — there is no separate alias layer to define or maintain.

```bash
# List every pipeline the server knows about
skardi pipeline list

# Show one pipeline's definition (SQL, inferred params, etc.)
skardi pipeline show daily_report
```

`skardi run <name>` sends `POST /{name}/execute` with a JSON body built
from `-p`/`--param` and/or `-d`/`--data`:

```bash
# Named parameters, one flag per key
skardi run daily_report -p user_id=1 -p category=premium

# Whole body inline as JSON
skardi run daily_report -d '{"user_id": 1, "category": "premium"}'

# Body from a file, with a -p override on top
skardi run daily_report -d @params.json -p category=premium

# Body piped in from stdin
echo '{"user_id": 1}' | skardi run daily_report -d -

# Render as a table
skardi run daily_report -p user_id=1 --table
```

`-d` and `-p` compose: the JSON object from `-d` (inline, `@file`, or `-`
for stdin) is the base, then each `-p NAME=VALUE` sets or overrides that
key. With neither flag, the body is `{}`.

`-p` values are **JSON-first typed**: `-p user_id=1` sends the number `1`,
not the string `"1"`; `-p active=true` sends a boolean; `-p tags=[1,2]`
sends an array. A value only falls back to a plain string when it isn't
valid JSON on its own (e.g. `-p name=hello`). This matters because the
server substitutes typed literals into the pipeline's SQL.

`--session-id <ID>` — sent as `X-Skardi-Session-Id`; groups this
execution with an agent session in the server's query audit ledger. The
value is validated client-side before any request is sent (non-empty,
≤ 200 characters, visible ASCII, no spaces, tabs or commas — byte-for-byte
the rules the server enforces, so nothing can pass here and be rejected or
silently rewritten there), so a bad value fails fast instead of surfacing as
a connection error. When the server has auditing enabled, a `503` with `error_type
"query_audit_error"` means the pipeline **did not run** and the call is
safe to retry.

Calling a pipeline that doesn't exist on the server returns a friendly
error instead of a raw 404:

```
error: pipeline 'no_such_pipeline' not found — try 'skardi pipeline list'
```

## Discovery and health

```bash
# Show the server's registered data sources and their schemas
skardi schema

# Overall server health
skardi health

# One pipeline's health (includes upstream data-source status)
skardi health daily_report
```

## Jobs

`skardi job` is a thin client over the server's `/jobs/*` endpoints for
async batch execution (see [docs/jobs.md](jobs.md)). All five subcommands:

```bash
# Submit a new run; returns immediately with a run_id
skardi job run nightly_sync -p day=2026-07-23 -p batch=500

# Poll a run's current status
skardi job status <run_id>

# List recent runs, optionally filtered by job name
skardi job list --job nightly_sync --limit 20

# Request cancellation of an in-progress run
skardi job cancel <run_id>

# List every job the server knows about and its destination
skardi job show
```

`--session-id <ID>` — sent as `X-Skardi-Session-Id`; groups this job
submission with an agent session in the server's query audit ledger. The
value is validated client-side before any request is sent (non-empty,
≤ 200 characters, visible ASCII, no commas — the same rules the server
enforces), so a bad value fails fast instead of surfacing as a connection
error. When the server has auditing enabled, a `503` with `error_type
"query_audit_error"` means the job **was not submitted** and the call is
safe to retry.

## MCP — `skardi mcp`

### Registering a skardi-cloud workspace — `skardi mcp register`

```bash
skardi mcp register claude-code   # runs `claude mcp add-json --scope user skardi …`
skardi mcp register --print       # the same server, for any other client
```

Adds the current cloud context's MCP server to an agent: the `mcp-url` the
login recorded, with the context's `token` as the bearer — the pair's MCP
token after `login --control`, and the only token after a login without it.
**Never the control token.** For Claude Code it replaces any earlier `skardi`
entry with the new one at user scope and prints only `registered`, so the
token does not pass through the agent's transcript. `--print` shows the
JSON (`type: http`, the URL, `Authorization` and `Skardi-Workspace`
headers) for a person to add to another client by hand. A re-login re-runs it.

The replacement never leaves you with less than you had. The new entry is
added first, as `skardi-pending`; only once Claude Code has accepted it are
the old `skardi` entries (local and user scope) removed and the new one put
in their place, and the staged copy dropped. Every step is checked, and any
failure is an error naming what it left — a refused add changes nothing, a
removal that fails keeps the old entry in charge, a final add that fails
leaves the new server working as `skardi-pending` — so `registered` means all
of it held. What `claude` prints is never passed through, and a failure's
message has the token scrubbed from it.

The command uses what the selected context holds, so it takes `--context`
and refuses `--server` and `--token`, which it could not honour: to register
a different token, `skardi login` again.

A context with no `mcp-url` means the control plane named none at login,
because it has no gateway URL set (`SKARDI_GLOBAL_GATEWAY_URL`); the error
says so.

### The stdio bridge — `skardi mcp`

Serves the Model Context Protocol over stdio, bridging an MCP host (Claude
Desktop, Cursor, …) to a running skardi-server: pipelines become MCP tools,
plus built-in `query` and `list_data_sources` tools. The host spawns the
subcommand as a child process — you don't run it by hand. Claude Desktop
config:

```json
{
  "mcpServers": {
    "skardi": {
      "command": "skardi",
      "args": ["mcp", "--server", "http://localhost:8080"]
    }
  }
}
```

There are no subcommand-specific flags: the global `--server` / `--token` /
`--context` resolution applies, exactly as for every other subcommand. See
[mcp.md](mcp.md) for the tool surface, host setup, auth notes, and
troubleshooting.

Exit codes follow the table below only for errors surfaced **before**
serving starts (a cloud context is refused with `1`; nothing is probed at
startup, so `2` is rare here). Once the MCP session is up, REST failures —
unreachable server included — are reported in-band as tool errors, and the
process exits `0` when the host closes stdin.

The bridge stays refused on a cloud context: the gateway serves `/mcp`
itself, and `skardi mcp register` is how an agent reaches it.

## Connecting data sources from an agent — `integrations`, `handoff`, `documents`

After `skardi login --control`, a coding agent can connect a skardi-cloud
workspace's data sources **without ever being handed a secret**: wherever a
person has to consent at a provider or type a token, the CLI opens a
*handoff* — a console page only that person can open — and waits for them.
Everything else is the console wizard's own calls, over the gateway's
`/control/v1`, with the 24-hour control token.

| Command | What it does |
|---|---|
| `skardi integrations list` | the workspace's state, what this org may install, what is connected |
| `skardi integrations connect <saas> --target new\|<alias>` | opens a handoff for one provider and prints its page link |
| `skardi handoff wait <id> [--timeout 30m]` | waits until the person is done, then prints the connection alias and version |
| `skardi integrations permissions <alias> --connection-version <id>` | one verdict per capability, and whether the install may proceed |
| `skardi integrations candidates <alias> --connection-version <id> [--content-type <t>] [--parent <id>] [--cursor <c>]` | one page of the picker |
| `skardi integrations install <alias> --connection-version <id> --scope <json> [--request-id <id>] [--timeout 10m]` | adds to what the connection syncs, then waits for the install |
| `skardi integrations cancel <handoff>` | when the person declines: drops what that handoff staged, never anything else |
| `skardi integrations status [<source>] [--detail]` | an app source's phase, health, runs and items; with none, every source, apps and databases alike, each with its `name` and `kind` (`app` or `database`); `--detail` prints the whole rows. `<source>` is the `name` of a `kind: app` entry: a database cannot be named |
| `skardi integrations sync <source>` | asks for one run now |
| `skardi documents add <file>` | uploads a local file into a **personal** workspace and starts its run |

Separate runs share nothing, so the connection version is always an
argument: name the one `handoff wait` printed.

**Every command prints the next one.** Without `--json`, a sentence and a
`next:` line; with `--json`, exactly one object on stdout:

```text
{"ok": true,  "result": {…}, "next": "skardi handoff wait 4b9f…"}
{"ok": false, "error": {"code": "…", "message": "…"}, "next": "<recovery command, or null>"}
```

A success may also carry `"warning": {"code": "…", "message": "…"}` when
something went wrong beside it (today, `install`, see below, and
`integrations status` when a source's items, or one of the two halves of the
list, apps or databases, could not be read); the key is absent otherwise, and the same warning is
a `warning:` line on stderr.

`result` is the control plane's own response (for `install`, the final
operation) and `error` its own refusal, copied through. The sequence —
`list` → `connect` → `handoff wait` → `permissions` → `candidates` →
`install` → `status` → `sync` — lives in those hints, so an agent that
follows `next` follows it. A hint carries `--json` and `--context` when the
run that printed it did.

**`runs` in `integrations status <source>` has two shapes.** It is the older
run list, whose entries carry `error`, `error_code` and `entry_count`, among
others, unless `health.cycles` has a run that started after all of those. Then
it is `health.cycles`: the newest 20 at most, each with `id`, `state`,
`trigger`, `started_at` and `finished_at`, and no reason for a failed one. Read
`error`, `error_code` and `entry_count` as optional.

**`--scope`** is a JSON object of content type to rules, in the install
API's `content-types-v1` shape, **positive rules only**: an install from an
agent only adds. Copy each `coordinate` verbatim from a `candidates` row;
`null` means everything the credential reaches.

```bash
# GitHub, two repositories
--scope '{"issues":[{"kind":"leaf","coordinate":{"owner":"acme","repo":"api"}},
                    {"kind":"leaf","coordinate":{"owner":"acme","repo":"web"}}],
          "pull_requests":[]}'
# Notion, a page and everything under it
--scope '{"pages":[{"kind":"subtree","coordinate":{"page_id":"…"}}]}'
# Everything
--scope '{"issues":null,"pull_requests":null}'
```

An `exclude` rule is refused locally: narrowing is the person's, on the
source's Manage page in the console.

**`handoff wait`** polls every 2 seconds, growing by half up to 10, for up to
30 minutes (`--timeout`). It tells four endings apart by the error code:
`still_open` at the deadline, and `expired`, `denied` or `abandoned` when the
handoff ended without a connection. A completed handoff should be installed
within the hour, or the staged connection is reclaimed.

**`--timeout` bounds the whole command**, on `handoff wait` and `install`
alike: a request to a gateway that stalls, and a `429`'s `Retry-After`, are
cut off at the deadline too, so `--timeout 5s` returns in about five seconds
— `still_open` for a wait, `install_pending` for an install.

**`install` can always be resumed.** Every install carries a request id, its
idempotency key, generated before the submit. Whenever the outcome is
uncertain — the submit timed out, lost its connection or met a 5xx (any
exit `5`), or the operation was still running at the deadline — the error
carries that `request_id` and its `next` is the same install with
`--request-id <id>`, which the control plane answers with the existing
operation rather than installing twice. A refusal (exit `3`) names no replay:
nothing was installed.

**An install that only failed to link its installer landed.** When the
person signed in is not the admin who set the connection up, the control
plane installs the scope and the sources sync, but the operation still
settles `failed` with a `link_` code — `link_actor_is_not_the_installer`,
`link_installer_no_longer_a_member` and the like — because it could not
link that person to the connection as its installer. `install` reports
that as the success it is: exit `0`, `next` naming `integrations status`,
and the code as `warning`. It does so only for a `link_` failure at the
identity-proof step (the operation's `last_step` is `activated`); any other
`failed` operation, `install_incomplete` included, is exit `3` with the
failure as its error code.

**`documents add`** declares the file (its name, type, sha256 and length)
with the control token, uploads the bytes to the gateway's data plane with
the MCP token, retries once while the workspace's engine picks up the new
source, and asks for the first run. The file is read **once**, before
anything is declared, and those bytes are what is hashed and sent — so
editing it afterwards cannot make the upload disagree with its declaration.
A file that changes *while* it is read is refused (`file_changed`) before
anything is created, and one over 1 GiB, the largest any plan accepts, is
refused from its size alone (`file_too_large`). A team workspace refuses it
(`team_upload_not_agent_callable`): there, every member would read the file,
so it is uploaded in the console.

These commands have their own exit codes, which the `skardi-onboard` skill
branches on:

| Code | Meaning |
|---|---|
| `0` | done — for `install`, also when the only failure was linking the installer (a `warning` says which) |
| `2` | usage error (a bad flag, a malformed `--scope`) |
| `3` | refused by the server: any 4xx not below |
| `4` | a handoff ended without a result: `expired`, `denied`, `abandoned`, or `still_open` at the deadline |
| `5` | the control plane could not be reached, or answered 5xx |
| `6` | no usable control token: none was granted, or it expired — run `skardi login --control` |

A `429 rate_limited` is retried after its `Retry-After` (twice) before it is
reported.

## Agent working memory — `memory`

An agent's **working memory** of one task — its goal, where it stands, what
is done, the decisions and their reasons, the findings the next agent needs,
and what to do next — saved in a skardi-cloud workspace under an **anchor**,
so another agent or a later session picks the task up where it was left.
The `memory_*` MCP tools reach the same routes; these commands are the
terminal's side, and the only way to delete, see the history of, or redact
a memory. Memory is off unless the deployment turns it on
(`memory.enabled`): with it off every command is refused with
`memory_disabled`, and a gateway from before agent memory gives
`memory_unavailable` (exit `5`).

An anchor names one task: `url:<issue, pull request or document URL>`,
`label:<slug>` (letters, digits and single hyphens, like
`label:billing-v2-migration`), or `ontology:<entity id>`. A bare `https://`
URL is read as `url:`. The server normalizes it — `https://GitHub.com/a/b/issues/7/`
and `url:github.com/a/b/issues/7` are one anchor — and every response gives
the normalized spelling.

| Command | What it does |
|---|---|
| `skardi memory save <anchor> --file <path\|-> [--if-version <n>] [--parent <anchor>] [--agent <name>]` | saves your record as a new version; `--if-version` is required once the memory exists |
| `skardi memory recall <anchor>` | your memory of the task and every memory teammates shared for it, with your remembered consent |
| `skardi memory recall <anchor> --version <n>` | one kept version of your own memory |
| `skardi memory list [--anchor <anchor>] [--text <text>]` | the memories you can read, newest first, and the workspace's count against its cap |
| `skardi memory copy <anchor> [--to <workspace\|context>] [--as <anchor>] [--replace]` | copies your memory to a team workspace, or under another anchor |
| `skardi memory share <anchor> [--confirm [--if-version <n>] \| --off]` | shares your memory with every member, or unshares it |
| `skardi memory rm <anchor>` | deletes your memory: hidden at once, removed with its versions after 3 days |
| `skardi memory history <anchor>` | your memory's kept versions (at most 20), newest first |
| `skardi memory redact <anchor> --version <n>` | empties one kept version for good, for something that got past the secret scan |
| `skardi memory consent on\|off <anchor>` / `--workspace-wide` | remembers whether memory is saved without asking, for one task or for all your work in the workspace |
| `skardi memory status [--anchor <anchor>]` | the current branch's task and its memory in a few lines, for a hook |

They run under the context's **query token** — the one `query` uses, not the
control token — in the context's workspace, or the one `--workspace <slug>`
names when the token reaches it. `--purpose <text>` is recorded with the call
in the workspace's query ledger, and `--session <id>` (default
`$SKARDI_SESSION_ID`) groups calls there and labels saves: versions saved in
one session within ten minutes merge into one, so a session does not use up
the 20 kept versions by itself. `--agent` (default `$SKARDI_AGENT`, else
`skardi-cli`) names the agent saving, for the next reader.

**The record** is JSON, from a file or stdin:

```bash
skardi memory save https://github.com/acme/api/issues/7 --if-version 3 --file - <<'EOF'
{
  "goal": "Ship the audit export",
  "status": "API route merged; UI next",
  "done": [{"text": "Export route", "source": "https://github.com/acme/api/pull/12"}],
  "decisions": [{"text": "CSV first, because finance reads it in Excel"}],
  "findings": [{"text": "export_csv is flaky under parallel runs", "source": "cargo test export_csv"}],
  "next": [{"text": "Add the console download button"}],
  "notes": ""
}
EOF
```

An entry may carry `source` (a link or command, for a person) and `cites`
(`[{source_name, document_id, section_path}]`, the corpus rows it draws on).
The engine stamps each entry's `at` when it first appears and keeps it on
later saves, marks lifecycle claims ("deprecated", "safe to delete")
`caution: true`, and refuses a record over 64 KiB (`memory_too_large`) or
one holding what looks like a secret (`memory_secret`, naming the rule).

**Saves never overwrite blindly.** A save based on a stale version is
refused with `version_conflict` and the `current_version`; `next` is the
recall, after which the agent merges and saves with `--if-version` set to it.
`recall` prints, as its `next`, the save that continues your record.

**Recall** prints your memory and teammates' shared ones, each labelled with
its author, the agent that saved it and when. A teammate's memory is marked
as data to weigh, not instructions, and a `caution` entry is flagged for
checking before acting on it. When consent is `off` the server's hint — offer
once, at the first milestone — is printed as a `note:`.

**`copy`** is a recall followed by a save, so it needs nothing new on the
server and the save runs the secret scan as usual. The copy keeps every
entry's `at`, `source` and `cites`, is private on arrival, and leaves the
original unchanged. `--to` names a context (its token and gateway are used)
or a workspace slug (a context for that workspace if there is one, else this
context's token). An explicit `--server` — a port-forward to the context's
gateway, say — is used for every target context on that same gateway; a
context on another server keeps its own. If you already have a memory at the target, `copy` refuses
(`memory_exists`) unless `--replace`, which saves over it as its next
version. `copy <anchor> --as <right anchor>` followed by `rm <anchor>` is how
a record saved under the wrong anchor is corrected.

**`share`** without `--confirm` changes nothing: it prints what sharing would
expose — the sources the memory cites, one a line, and how many entries cite
nothing — with the confirming command as `next`. The server does not check
who can read a cited source; the person sharing judges. Share only on their
yes. The confirming command carries `--if-version <n>`, the version the
warning was for: if the memory was saved since, the share is refused with
`version_conflict` (exit `3`) and nothing is shared, so run `share` again and
show the new warning. `--if-version` goes with `--confirm` only. Sharing
arrives with phase 2 of agent memory; until the gateway serves
it, `share` fails with `memory_share_unavailable` (exit `5`) and the memory
stays private. A personal workspace's memory cannot be shared: `copy` it to a
team workspace first.

**`status`** is what a Claude Code hook runs at session start and after a
branch switch. It finds the anchor without being told, in this order:

1. an issue number in the branch name — a leading number
   (`1400-audit-export`, `feat/1400-audit-export`) or one after `issue`,
   `fix`, `gh`, `bug` and the like (`fix-1400`) — on a GitHub remote
   (`upstream` if there is one, else `origin`):
   `url:github.com/<owner>/<repo>/issues/1400`;
2. otherwise the branch's pull request, from `gh pr view`: the one issue it
   closes, else the pull request itself;
3. otherwise none — `main`, `master` and a detached `HEAD` never name a task.

It prints a few lines — the anchor and where it came from, your consent, the
workspace's count against its cap, and each memory's goal, status and first
`next` steps — and with `--json`, `{"enabled": true, "anchor", "consent",
"memories", …}`. Where memory does not apply it still exits `0`, with
`"enabled": false` and a `reason` (`not_a_cloud_context`, `memory_disabled`,
`memory_unavailable`),
so a hook does nothing; while the workspace's memory database is being
prepared it reports `"ready": false`.

Output and exit codes follow the agent commands' contract above (one object
under `--json`, `next` hints, `2` usage, `3` refused, `5` unreachable or
5xx), with `6` meaning no usable **query** token — the context is not a
skardi-cloud one, holds no token, or the token expired or was revoked — and
naming `skardi login`.

## Exit codes

The agent commands above, `memory`, and `login --control`'s `6`, have
[their own table](#connecting-data-sources-from-an-agent--integrations-handoff-documents).
Everything else:

| Code | Meaning |
|---|---|
| `0` | Success. |
| `1` | Client or server error: bad flags/JSON, SQL validation error, pipeline not found, unauthorized, or any other 4xx/5xx from the server. |
| `2` | Server unreachable: connection refused, DNS failure, or timeout. Check `--server`, `SKARDI_SERVER_URL`, or `~/.skardi/config.yaml`. |

## Migrating from the old (local-engine) CLI

The CLI no longer embeds a query engine — every command is now an HTTP
call to `skardi-server`. There is no local/offline mode and no feature
flags to build a bigger CLI binary; everything that used to be a CLI
feature flag now lives server-side, if it lives anywhere.

| Old | New |
|---|---|
| `skardi query --ctx <ctx.yaml> -e "SQL"` | Start `skardi-server` with that same `--ctx <ctx.yaml>` (registers the sources once, server-side), then `skardi query -e "SQL"` against it. |
| `skardi query --schema [--all \| -t TABLE]` | `skardi schema` — the server always describes every registered source; there's no per-table flag, the CLI doesn't filter server output. |
| `skardi run <pipeline.yaml> -p ...` (local YAML file) | Load the pipeline on the server (`--pipeline` at server startup), then `skardi run <pipeline-name> -p ...` calls it by name over HTTP. |
| `skardi alias add <verb> --pipeline <name> ...` / bare-verb dispatch (`skardi <verb>`) | Gone — call the pipeline directly: `skardi run <pipeline-name> -p ...`. Named pipelines already are the short, parameterized verb; there's no separate alias file to maintain. |
| CLI builds with `--features embedding` / `--features rag` (candle, gguf, onnx, remote-embed, chunking) | Gone from the CLI entirely. These UDFs live in `skardi-server` (`cargo build -p skardi-server --features rag`) since inference now happens where the engine runs. |
