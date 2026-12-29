# Microsoft Teams Source Pack

The built-in `microsoft_teams` source pack exposes a Microsoft 365 user's
**held Teams meetings**, read from their Outlook calendar, as one SQL
table through an [Open Connector gateway](open-connector.md): `meetings`.
The Microsoft OAuth token lives in Open Connector; Skardi holds only the
gateway runtime token.

**This is the first cut: `meetings` only.** Teams' meeting notes and
action items come from Microsoft Graph's meeting AI insights, a later
phase; this pack has no `meeting_notes` or `meeting_action_items` table
yet.

**The table is the meeting-minutes contract's, not Graph's.** Every
meeting pack ([Zoom](open-connector-zoom.md),
[Feishu meetings](open-connector-feishu-meetings.md), Google Meet,
Microsoft Teams) writes `meetings` with the same column names, so "which
meetings did I have last week" is asked once, not once per tool. A column
is filled from exactly one field of the calendar event; a column the event
has no field for is NULL on every Teams row.

**The wire contract is Open Connector's.** The action
`microsoft_teams.list_teams_meetings` reads one page of Graph's
`GET /me/calendarView`, keeps only held Teams meetings (online meeting
provider `teamsForBusiness`, a join URL, not cancelled), adds UTC
`startUtc`/`endUtc`, and answers `{events, nextLink}` with `nextLink`
always present and `null` on the last page. Each event is otherwise
Graph's own object. Everything below is reconciled against a local gateway
built from
[SkardiLabs/open-connector#36](https://github.com/SkardiLabs/open-connector/pull/36)
at `f79bdff1e` (reviewed, not merged yet). **Nothing here has run against
a real Microsoft tenant**; the verification section at the end says what
has and has not been observed.

## Binding

```yaml
spec:
  data_sources:
    - name: saas
      type: open_connector
      connection_string: http://open-connector:3000
      hierarchy_level: catalog
      open_connector:
        runtime_token_env: OPEN_CONNECTOR_TOKEN
        bindings:
          - name: teams                      # schema name in SQL
            source_pack: microsoft_teams
            connection_alias: owen-teams     # the OC connection holding the user's token
            # The calendar window, RFC 3339. Both are required: Graph's
            # calendarView lists the events that overlap it.
            resource:
              startDateTime: "2026-11-01T00:00:00Z"
              endDateTime: "2026-11-15T00:00:00Z"
            tables: [meetings]
```

```sql
SELECT meeting_id, series_id, title, started_at, organizer_email, attendee_emails
FROM saas.teams.meetings
ORDER BY started_at DESC;

-- The occurrences of one recurring meeting.
SELECT meeting_id, started_at
FROM saas.teams.meetings
WHERE series_id = 'AAMkAGSyntheticSeries0001='
ORDER BY started_at;
```

## Tables

### `meetings` — `microsoft_teams.list_teams_meetings`

One row per held Teams meeting in the window. calendarView expands a
recurring meeting into its occurrences, so each occurrence (and each
exception, an occurrence someone moved or edited) is its own row with its
own id; a one-off meeting is one row.

| Column | Type | From |
| --- | --- | --- |
| `provider` | utf8, not null | the constant `microsoft_teams` |
| `meeting_id` | utf8, not null | `id` — the event id, an immutable id (see below) |
| `series_id` | utf8 | `seriesMasterId` — the series master's event id on an occurrence or exception; NULL on a one-off meeting |
| `title` | utf8 | `subject` |
| `started_at`, `ended_at` | timestamp (ms, UTC) | `startUtc`, `endUtc` — RFC 3339 with `Z`, to the second |
| `organizer_email` | utf8 | `organizer.emailAddress.address` |
| `organizer_id` | utf8 | **always NULL** — a calendar event names its organizer by address and name only |
| `attendee_emails` | list\<utf8\> | `attendees[].emailAddress.address` — **the invitees** (see below) |
| `attendee_ids` | list\<utf8\> | **always NULL** — attendees are named by address and name only |
| `url` | utf8 | `onlineMeeting.joinUrl` — the Teams join link |
| `calendar_event_id` | utf8 | `id` — the meeting is the calendar event, so this is `meeting_id` again |

- **`attendee_emails` are invitees, not participants.** They are the
  event's attendee list as the organizer set it — required, optional and
  resource (room) attendees alike, whatever each answered — not who joined
  the call. The organizer is not in it unless they invited themselves. An
  event with no attendees is an empty list; an attendee whose address is
  JSON null is a NULL item.
- **Ids are immutable ids.** The action asks Graph for
  `IdType="ImmutableId"` beside `outlook.timezone="UTC"`, so an event's id
  survives the event moving between calendar folders.
- **Times are UTC, or the scan fails.** The action renders Graph's
  `start`/`end` as `startUtc`/`endUtc` only when Graph answered in UTC, as
  asked; any other time zone is a provider error, never a wrong time.
- Cursor pagination: `nextLink` in, `$.nextLink` out, `top` 50 (the
  action's default). `top` counts calendar events Graph reads per page
  **before** the gateway drops the ones that are not held Teams meetings,
  so a page can hold fewer rows, or none, and still carry a `nextLink`. The
  walk ends only on a `null` `nextLink`.
- Resources: `startDateTime`, `endDateTime` (both required). The pack sends
  them on every page; on a later page the gateway follows Graph's
  `nextLink`, which carries the window itself.
- No filter pushdown: predicates run in DataFusion over the fetched window.

## How the contract shape is produced

The pack uses two pieces of the loader:

- `derive.constants` — `provider: microsoft_teams` on every row, and an
  explicit `null` for `organizer_id` and `attendee_ids`, so the columns
  exist on every row and nothing reads them from a wire key Graph might one
  day grow. See
  [Row derivation: `derive:`](open-connector.md#row-derivation-derive).
- A **dotted `key`** on `utf8_list_from_object_key`:
  `attendee_emails` is `{ path: attendees, type: utf8_list_from_object_key,
  key: emailAddress.address }`, which plucks `emailAddress.address` from
  each attendee. A key without a dot plucks one top-level key, as before;
  an element where the dotted path does not resolve (a missing
  `emailAddress` or `address`, or an `emailAddress` that is not an object)
  fails the scan, exactly as a missing top-level key does.

## Authorization and limits

- Scope: `Calendars.Read` (delegated), the action's only required scope,
  plus `User.Read` and `offline_access` for sign-in and refresh. No
  admin-consent scope.
- The member reads their own calendar (`/me/calendarView`): the Teams
  meetings on it, organised by them or by someone else.
- A cancelled meeting, a meeting with no join link and any non-Teams event
  (an in-person meeting, another provider's online meeting) is not a row.

## Verification

What has been observed, against a local gateway built from
SkardiLabs/open-connector `f79bdff1e` (open-connector#36) on 2026-12-09,
without Microsoft credentials:

- Discovery of `microsoft_teams.list_teams_meetings`; its output and input
  schemas captured under
  `crates/skardi/src/sources/providers/open_connector/packs/fixtures/microsoft_teams/contracts/`
  and the output schema pinned by fingerprint.
- Both input sets the pack generates (`startDateTime`+`endDateTime`+`top`,
  the same plus `nextLink`) accepted by the strict schema, reaching the
  credential wall (`authorization_failed`, HTTP 403 with `data.status` 401);
  an undeclared key and a missing `endDateTime` refused as `invalid_input`.

**UNPROBED**, pending a run of the Teams probe against a real tenant (the
U-numbers are the Teams assessment's):

- **U2** — `teamsForBusiness` plus a join URL is exactly the Teams
  meetings: none left out, nothing else let in.
- **U9** — both `Prefer` values in one header take effect. If only the
  time zone does, `meeting_id` is a mutable id that changes when the event
  moves folder.
- **U14** — calendarView's default and maximum page size.
- **U13** — what a stale `nextLink` answers; the scan fails with the
  gateway's code either way, never truncates.
- **U18** — whether channel meetings and Meet Now reach the calendar as
  events with a join URL.
- Every attendee carries `emailAddress.address`; the action's schema
  declares it but does not require it, and an attendee without it fails
  the scan.

Not observed at all: real rows through skardi-server, real multi-page
pagination and a real final page. The fixtures under
`crates/skardi/src/sources/providers/open_connector/packs/fixtures/microsoft_teams/`
are **synthetic**: shaped by the captured schema and the action's executor
source, with invented ids (`AAMkAGSyntheticEvent0001=`), `@example.com`
addresses and subjects like "Weekly sync". Meetings are customer content;
once the probe has run, the fixtures' shapes are checked against its
report, and nothing real replaces them unredacted.
