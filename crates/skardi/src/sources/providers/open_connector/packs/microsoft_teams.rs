//! Microsoft Teams source pack: the member's held Teams meetings, read from
//! their Outlook calendar over the Open Connector
//! `microsoft_teams.list_teams_meetings` action, landed as the
//! meeting-minutes contract's `meetings` table that every meeting pack
//! writes (skardi-cloud `skardi-source-contract/src/meetings.rs`).
//!
//! **First cut: `meetings` only.** Teams' notes and action items come from
//! Graph's meeting AI insights, a later phase; this pack declares no
//! `meeting_notes` or `meeting_action_items` table, and no artifact table of
//! any kind.
//!
//! **The tool is the author and this pack keeps its record.** A column is
//! filled from exactly one field of the action's answer; a contract column
//! the calendar event has no field for is an explicit NULL on every row.
//!
//! **The wire contract is Open Connector's.** Captured from a local gateway
//! built from SkardiLabs/open-connector `f79bdff1e` (open-connector#36,
//! reviewed, not merged yet) on 2026-12-09: discovery of the action, its
//! output and input schemas saved under
//! `fixtures/microsoft_teams/contracts/`. The action reads one Graph
//! `GET /me/calendarView` page, keeps the events that are held Teams
//! meetings — `onlineMeetingProvider` `teamsForBusiness`, a non-empty
//! `onlineMeeting.joinUrl`, `isCancelled` false — adds `startUtc` and
//! `endUtc`, and answers `{events, nextLink}` with `nextLink` always
//! present and null on the last page. Each event is otherwise Graph's own
//! object, passed through (camelCase). Inputs are strict
//! (`additionalProperties: false`): on that gateway an undeclared key
//! (`pageSize`) and a missing `endDateTime` were refused as `invalid_input`,
//! while the window with `top`, and the same with `nextLink`, reached the
//! credential wall (`authorization_failed`, "Connect microsoft_teams with
//! OAuth first.", HTTP 403 with `data.status` 401).
//!
//! Design decisions (the first-cut design's §5.2):
//!
//! - **One row per held Teams meeting in the window.** calendarView expands
//!   a recurring meeting into its occurrences, each an event with its own
//!   id; a single meeting is one event. So `meeting_id` is the event `id`
//!   and a series is not one meeting.
//! - **`series_id` is `seriesMasterId`**: the series master's event id on an
//!   occurrence or an exception, null on a single meeting. Two occurrences
//!   of one series share it; nothing else groups them.
//! - **`calendar_event_id` is the event `id` too.** The meeting IS the
//!   calendar event here, so the two contract columns hold one value.
//! - **Ids are immutable ids.** The action sends
//!   `Prefer: outlook.timezone="UTC", IdType="ImmutableId"`, so an id
//!   survives the event moving between folders (UNPROBED U9, below).
//! - **Times are the gateway's `startUtc`/`endUtc`**, RFC 3339 with `Z`, to
//!   the second, read as `timestamp_ms_utc`. Graph's own `start`/`end` are a
//!   local date-time plus a zone name; the gateway renders them only when
//!   the zone is UTC and fails the call otherwise, so a wrong time is never
//!   a row.
//! - **`organizer_email` is `organizer.emailAddress.address`.** A calendar
//!   event names people by address and display name only, so
//!   `organizer_id` and `attendee_ids` are explicit-NULL constants.
//! - **`attendee_emails` are the INVITEES**: `attendees[].emailAddress.address`
//!   — required, optional and resource (room) attendees alike, as the
//!   organizer set the list — not who joined. The list is plucked with the
//!   dotted key `emailAddress.address`, which `utf8_list_from_object_key`
//!   gained for this column. An attendee whose address is JSON null is a
//!   null item; an attendee with no `emailAddress.address` at all fails the
//!   scan, as a missing plucked key always has (UNPROBED, below).
//! - **`url` is `onlineMeeting.joinUrl`**, which the action guarantees on
//!   every event it answers.
//! - **Cursor pagination on Graph's `nextLink`.** `nextLink` in, `$.nextLink`
//!   out, the end spelled as `null`. `top` 50 is the action's default
//!   (UNPROBED U14). `top` counts calendar events Graph reads per page
//!   before the gateway drops the ones that are not held Teams meetings, so
//!   a page can be short, or empty, and still carry a `nextLink`: only the
//!   null link ends the walk, and the cursor strategy has no short-page
//!   rule to misread one. The window resources are sent on every page; the
//!   gateway reads only the link once it has one.
//! - **The window is required**, `startDateTime`/`endDateTime`, RFC 3339,
//!   as resources: Graph lists the events that overlap it.
//! - **Nullability follows the contract**: `provider` and `meeting_id`
//!   non-null, everything else nullable.
//! - **`error_path: None`**: the gateway's Graph client throws on a Graph
//!   error, so provider failures arrive as gateway failure envelopes.
//! - **Scope**: `Calendars.Read`, the action's only required scope, plus
//!   the sign-in pair `User.Read` and `offline_access`.
//!
//! **UNPROBED, with the probe that settles each.** Nothing here has run
//! against a real Microsoft tenant. The U-numbers are those of the Teams
//! assessment's §5.2 (2026-11-24); the probe is
//! `scripts/meetings-probe/teams.sh` in skardi-cloud.
//!
//! 1. **U2, the Teams-only filter.** `onlineMeetingProvider ==
//!    teamsForBusiness` with a non-null `onlineMeeting.joinUrl` is exactly
//!    the Teams meetings — no Teams meeting left out, nothing else let in.
//!    Probe: a mixed calendar with a Zoom add-in meeting and a Skype-era
//!    meeting.
//! 2. **U9, both `Prefer` values in one header.** `outlook.timezone="UTC"`
//!    and `IdType="ImmutableId"` together give UTC times AND immutable ids.
//!    If Graph honours only the first, `meeting_id` is a mutable id that
//!    changes when the event moves folder. Probe: compare ids with and
//!    without `IdType`.
//! 3. **U14, the page size.** calendarView's default and maximum `$top`;
//!    the action declares 1..1000 and defaults to 50. Probe: `$top` 1000 and
//!    1001, and no `$top`.
//! 4. **U13, a stale `nextLink`**: its status. Whatever it is, the scan fails
//!    with the gateway's code rather than truncating. Probe: replay a link
//!    after an hour.
//! 5. **U18, which meeting kinds reach the calendar**: channel meetings and
//!    Meet Now, as events with a `joinUrl` or not.
//! 6. **Every attendee carries `emailAddress.address`** (not in the
//!    assessment's list). The action's schema declares the key but does not
//!    require it; an attendee without it fails the whole scan. Probe: the
//!    probe report's attendee key set.
//!
//! The fixtures are SYNTHETIC: shaped by the captured schema and the
//! executor source (`src/providers/microsoft_teams/executors.ts`), every
//! value invented — ids (`AAMkAGSyntheticEvent0001=`), addresses
//! (`ada@example.com`), join links (`meeting_synthetic0001`) and subjects
//! ("Weekly sync"). Meetings are customer content; once the probe has run,
//! the fixtures' shapes are checked against its report, never replaced by
//! real rows unredacted.

use std::sync::OnceLock;

use crate::sources::providers::open_connector::error::OpenConnectorError;
use crate::sources::providers::open_connector::source_pack::SourcePack;

use super::loader;

static PACK: OnceLock<Result<SourcePack, String>> = OnceLock::new();

/// The Microsoft Teams pack, parsed once from the embedded YAML asset.
///
/// # Examples
///
/// ```
/// use skardi::sources::providers::open_connector::packs::microsoft_teams;
///
/// let pack = microsoft_teams::pack().expect("the shipped asset is valid");
/// let names: Vec<&str> = pack.tables.iter().map(|t| t.id).collect();
/// assert_eq!(names, ["microsoft_teams.meetings"]);
/// ```
pub fn pack() -> Result<&'static SourcePack, OpenConnectorError> {
    loader::builtin(
        "microsoft_teams.yaml",
        include_str!("microsoft_teams.yaml"),
        &PACK,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sources::hierarchy::HierarchyLevel;
    use crate::sources::providers::open_connector::action_registry::fingerprint_schema;
    use crate::sources::providers::open_connector::pagination::PaginationStrategy;
    use crate::sources::providers::open_connector::source_pack::SourcePackTable;
    use crate::sources::providers::open_connector::testutil::{
        EnvVarGuard, MockGateway, MockResponse, collect, column_values, convert_first_page,
        discovery_ok, envelope_ok, execute_inputs, fingerprint_uncovered_columns, input_keys, utf8,
    };
    use crate::sources::providers::open_connector::{
        OpenConnectorConfig, OpenConnectorGateways, register_open_connector_tables,
    };
    use arrow::array::{Array, ListArray, StringArray, TimestampMillisecondArray};
    use arrow::record_batch::RecordBatch;
    use datafusion::prelude::SessionContext;
    use serde_json::{Value, json};

    const PACK_NAME: &str = "microsoft_teams";
    const ACTION: &str = "microsoft_teams.list_teams_meetings";
    const SERIES: &str = "AAMkAGSyntheticSeries0001=";
    /// Page 1's `nextLink`, as `fixtures/microsoft_teams/meetings.json` has it.
    const PAGE_2_LINK: &str = "https://graph.microsoft.com/v1.0/me/calendarView?startDateTime=2026-11-01T00%3a00%3a00Z&endDateTime=2026-11-15T00%3a00%3a00Z&%24top=50&%24skiptoken=synthetic-page-2";
    /// `2026-11-02T09:00:00Z`.
    const STARTED_MS: i64 = 1_793_610_000_000;

    const OUTPUT_CONTRACT: &str =
        include_str!("fixtures/microsoft_teams/contracts/list_teams_meetings.json");
    const INPUT_CONTRACT: &str =
        include_str!("fixtures/microsoft_teams/contracts/inputs/list_teams_meetings.json");
    const PAGE_1: &str = include_str!("fixtures/microsoft_teams/meetings.json");
    const PAGE_2: &str = include_str!("fixtures/microsoft_teams/meetings_page_2.json");

    fn meetings() -> &'static SourcePackTable {
        pack()
            .expect("embedded asset is test-pinned to parse")
            .tables
            .iter()
            .find(|t| t.id == "microsoft_teams.meetings")
            .expect("the meetings table")
    }

    fn fixture(text: &str) -> Value {
        serde_json::from_str(text).expect("fixture parses")
    }

    fn timestamps<'a>(batch: &'a RecordBatch, name: &str) -> &'a TimestampMillisecondArray {
        batch
            .column_by_name(name)
            .unwrap_or_else(|| panic!("column {name}"))
            .as_any()
            .downcast_ref()
            .unwrap_or_else(|| panic!("column {name} is not a timestamp"))
    }

    fn list<'a>(batch: &'a RecordBatch, name: &str) -> &'a ListArray {
        batch
            .column_by_name(name)
            .unwrap_or_else(|| panic!("column {name}"))
            .as_any()
            .downcast_ref()
            .unwrap_or_else(|| panic!("column {name} is not a list"))
    }

    /// The strings of one list cell.
    fn list_values(batch: &RecordBatch, name: &str, row: usize) -> Vec<String> {
        let cell = list(batch, name).value(row);
        let strings = cell
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap_or_else(|| panic!("column {name} is not a list of strings"));
        (0..strings.len())
            .map(|i| strings.value(i).to_string())
            .collect()
    }

    /// One utf8 column, NULLs kept.
    fn strings(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
        let column = utf8(batch, name);
        (0..column.len())
            .map(|i| (!column.is_null(i)).then(|| column.value(i).to_string()))
            .collect()
    }

    // ── Contract tests: SYNTHETIC fixtures (the module doc says how they
    // are shaped). ──

    #[test]
    fn contract_fingerprint_matches_the_capture() {
        // Pin <-> captured-contract lock through the SAME function
        // registration uses; the mismatch output is also how the pin is
        // (re)taken after an upstream change.
        let t = meetings();
        let schema: Value = serde_json::from_str(OUTPUT_CONTRACT).expect("contract parses");
        let actual = fingerprint_schema(Some(&schema));
        assert_eq!(
            t.expected_fingerprint,
            Some(actual.as_str()),
            "{}: pinned fingerprint vs the captured contract",
            t.id
        );

        // Every wire-mapped column resolves under the event's declared
        // `properties` — the dotted `organizer.emailAddress.address` and
        // `onlineMeeting.joinUrl` included — so the fingerprint gate guards
        // each. Only the derived columns cannot (no contract declares a
        // pack's own label); pinned so a change stays visible.
        assert_eq!(
            fingerprint_uncovered_columns(OUTPUT_CONTRACT, t.row_path, t.fields),
            ["provider", "organizer_id", "attendee_ids"],
            "fingerprint coverage changed"
        );

        // The fingerprint hashes the OUTPUT schema only, and the input
        // schema is strict: every key the table sends must be declared, and
        // every key the action requires must be sent.
        let inputs: Value = serde_json::from_str(INPUT_CONTRACT).expect("input contract parses");
        let properties = &inputs["properties"];
        assert_eq!(inputs["additionalProperties"], json!(false));
        let PaginationStrategy::Cursor {
            cursor_param,
            next_cursor_path,
            page_size_param,
            page_size,
            has_more_path,
            ..
        } = t.pagination
        else {
            panic!("meetings walks Graph's nextLink as a cursor");
        };
        assert_eq!(
            (
                cursor_param,
                next_cursor_path,
                page_size_param,
                has_more_path
            ),
            ("nextLink", "$.nextLink", Some("top"), None)
        );
        let mut sent: Vec<&str> = t
            .required_resources
            .iter()
            .chain(t.optional_resources)
            .copied()
            .collect();
        sent.extend(t.fixed_inputs.iter().map(|(key, _)| *key));
        sent.extend(t.filters.iter().map(|f| f.input_field));
        sent.push(cursor_param);
        sent.extend(page_size_param);
        sent.sort_unstable();
        assert_eq!(sent, ["endDateTime", "nextLink", "startDateTime", "top"]);
        for key in &sent {
            assert!(
                !properties[*key].is_null(),
                "`{key}` is not declared by the action's input schema"
            );
        }
        for entry in inputs["required"].as_array().expect("required inputs") {
            let entry = entry.as_str().expect("required entries are strings");
            assert!(
                t.required_resources.contains(&entry),
                "the action requires `{entry}`, which no binding is made to send"
            );
        }
        let top = &properties["top"];
        assert_eq!(page_size, 50, "the action's default (UNPROBED U14)");
        assert_eq!(top["default"], json!(page_size));
        assert!(u64::from(page_size) >= top["minimum"].as_u64().expect("minimum"));
        assert!(u64::from(page_size) <= top["maximum"].as_u64().expect("maximum"));
    }

    #[test]
    fn series_and_single_instance_rows() {
        // A single meeting (`seriesMasterId` null) beside an occurrence and
        // an exception of one series: three rows, three ids, and only the
        // two of the series share a `series_id`.
        let batch = convert_first_page(meetings(), &fixture(PAGE_1));
        assert_eq!(batch.num_rows(), 3);
        let ids = strings(&batch, "meeting_id");
        assert_eq!(
            ids,
            [
                Some("AAMkAGSyntheticEvent0001=".to_string()),
                Some("AAMkAGSyntheticEvent0002=".to_string()),
                Some("AAMkAGSyntheticEvent0003=".to_string()),
            ]
        );
        assert_eq!(
            strings(&batch, "series_id"),
            [None, Some(SERIES.to_string()), Some(SERIES.to_string())]
        );
        // The meeting is the calendar event: one id, two columns.
        assert_eq!(strings(&batch, "calendar_event_id"), ids);

        assert!((0..3).all(|i| utf8(&batch, "provider").value(i) == PACK_NAME));
        assert_eq!(
            strings(&batch, "title"),
            [
                Some("Design review".to_string()),
                Some("Weekly sync".to_string()),
                Some("Weekly sync (moved)".to_string()),
            ]
        );
        assert_eq!(timestamps(&batch, "started_at").value(0), STARTED_MS);
        assert_eq!(
            timestamps(&batch, "ended_at").value(0),
            STARTED_MS + 45 * 60 * 1000
        );
        assert_eq!(
            utf8(&batch, "url").value(1),
            "https://teams.microsoft.com/l/meetup-join/19%3ameeting_synthetic0002%40thread.v2/0"
        );
        assert!(
            (0..3).all(|i| utf8(&batch, "organizer_email").value(i) == "olive@example.com"),
            "organizer.emailAddress.address on every row"
        );
    }

    #[test]
    fn invitee_addresses_fill_attendee_emails() {
        // Every attendee on the event — required, optional and the room —
        // by address, in Graph's order: the invitees, whatever they
        // answered, not who joined.
        let batch = convert_first_page(meetings(), &fixture(PAGE_1));
        assert_eq!(
            list_values(&batch, "attendee_emails", 0),
            ["ada@example.com", "ben@example.com", "room4@example.com"]
        );
        assert_eq!(
            list_values(&batch, "attendee_emails", 2),
            ["ada@example.com", "cy@example.com"]
        );

        // No attendees is an empty list, not NULL; no `attendees` key is
        // NULL; a JSON-null address is a null item.
        let batch = convert_first_page(meetings(), &fixture(PAGE_2));
        assert!(!list(&batch, "attendee_emails").is_null(0));
        assert!(list_values(&batch, "attendee_emails", 0).is_empty());
        assert!(utf8(&batch, "title").is_null(0), "a null subject is NULL");

        let mut page = fixture(PAGE_1);
        let events = page["events"].as_array_mut().expect("events");
        events[0]
            .as_object_mut()
            .expect("event")
            .remove("attendees");
        events[1]["attendees"][0]["emailAddress"]["address"] = Value::Null;
        let batch = convert_first_page(meetings(), &page);
        assert!(list(&batch, "attendee_emails").is_null(0));
        let second = list(&batch, "attendee_emails").value(1);
        assert_eq!(second.len(), 1);
        assert!(second.is_null(0));
    }

    #[test]
    fn organizer_id_and_attendee_ids_are_null() {
        // A calendar event names people by address only. The two id
        // columns are NULL on every row, even if the wire ever grows keys of
        // those names: the derived constants win over the wire.
        let mut page = fixture(PAGE_1);
        page["events"][0]["organizer_id"] = json!("wire-organizer-id");
        page["events"][0]["attendee_ids"] = json!(["wire-attendee-id"]);
        for page in [page, fixture(PAGE_2)] {
            let batch = convert_first_page(meetings(), &page);
            assert!(batch.num_rows() > 0);
            for row in 0..batch.num_rows() {
                assert!(utf8(&batch, "organizer_id").is_null(row), "row {row}");
                assert!(list(&batch, "attendee_ids").is_null(row), "row {row}");
            }
        }
    }

    #[test]
    fn the_meetings_table_carries_the_contracts_column_names_in_order() {
        // The cloud's recipe, item tables and ontology recipe name these
        // columns; the list is the contract's, the same for every meeting
        // pack. And this cut is the one table.
        let t = meetings();
        let names: Vec<&str> = t.fields.iter().map(|f| f.name).collect();
        assert_eq!(
            names,
            [
                "provider",
                "meeting_id",
                "series_id",
                "title",
                "started_at",
                "ended_at",
                "organizer_email",
                "organizer_id",
                "attendee_emails",
                "attendee_ids",
                "url",
                "calendar_event_id",
            ]
        );
        let non_null: Vec<&str> = t
            .fields
            .iter()
            .filter(|f| !f.nullable)
            .map(|f| f.name)
            .collect();
        assert_eq!(non_null, ["provider", "meeting_id"]);
        assert!(
            t.error_path.is_none(),
            "the executor throws on Graph errors"
        );
        assert_eq!(t.action_id, ACTION);
        assert_eq!(t.row_path, "$.events");
        assert_eq!(t.required_resources, ["startDateTime", "endDateTime"]);
        assert!(t.optional_resources.is_empty());
        assert!(t.fixed_inputs.is_empty());
        assert_eq!(pack().expect("parses").tables.len(), 1);
    }

    // ── Integration: the pack against a mock gateway, end to end. ───────

    const WINDOW: &str =
        r#"{ startDateTime: "2026-11-01T00:00:00Z", endDateTime: "2026-11-15T00:00:00Z" }"#;

    /// Discovery serving the captured contracts, so every mock registration
    /// passes the fingerprint gate.
    fn teams_discovery(path: &str) -> MockResponse {
        let output_schema = if path.strip_prefix("/v1/actions/") == Some(ACTION) {
            OUTPUT_CONTRACT
        } else {
            r#"{"type": "object"}"#
        };
        MockResponse::ok(&discovery_ok("{}", output_schema, true, None))
    }

    async fn setup(gateway: MockGateway, token_env: &'static str) -> (MockGateway, SessionContext) {
        let config: OpenConnectorConfig = serde_yaml::from_str(&format!(
            r#"
runtime_token_env: {token_env}
bindings:
  - name: teams
    source_pack: {PACK_NAME}
    resource: {WINDOW}
    tables: [meetings]
"#
        ))
        .expect("config parses");
        let _token = EnvVarGuard::set(token_env, "test-token");
        let gateways = OpenConnectorGateways::default();
        let mut ctx = SessionContext::new();
        register_open_connector_tables(
            &mut ctx,
            "saas",
            &gateway.url,
            Some(&config),
            false,
            HierarchyLevel::Catalog,
            Some(&gateways),
        )
        .await
        .expect("gateway registration succeeds");
        (gateway, ctx)
    }

    /// A gateway answering the listing from `answer`, keyed by the request's
    /// `nextLink` (absent on the first page).
    async fn gateway_with(answer: fn(Option<&str>) -> MockResponse) -> MockGateway {
        MockGateway::start(move |req| {
            if req.method == "GET" && req.path == "/v1/health" {
                return MockResponse::ok("{}");
            }
            if req.method == "GET" && req.path.starts_with("/v1/actions/") {
                return teams_discovery(&req.path);
            }
            if req.method == "POST" && req.path.strip_prefix("/v1/actions/") == Some(ACTION) {
                let body: Value = serde_json::from_str(&req.body).unwrap_or_default();
                return answer(body["input"].get("nextLink").and_then(Value::as_str));
            }
            MockResponse::new(404, "{}")
        })
        .await
    }

    #[tokio::test]
    async fn two_pages_then_a_null_cursor() {
        // Page 1 hands back Graph's nextLink; page 2 answers `nextLink:
        // null` and the walk ends. Each request carries the window and
        // `top`, the second also the link, and nothing else.
        let gateway = gateway_with(|link| match link {
            None => MockResponse::ok(&envelope_ok(PAGE_1)),
            Some(PAGE_2_LINK) => MockResponse::ok(&envelope_ok(PAGE_2)),
            Some(_) => MockResponse::new(400, "an unexpected nextLink"),
        })
        .await;
        let (gateway, ctx) = setup(gateway, "SKARDI_TEST_OC_TEAMS_TWO_PAGES").await;

        let batches = collect(
            &ctx,
            "SELECT meeting_id, provider FROM saas.teams.meetings ORDER BY meeting_id",
        )
        .await;
        assert_eq!(
            column_values(&batches, "meeting_id"),
            [
                "AAMkAGSyntheticEvent0001=",
                "AAMkAGSyntheticEvent0002=",
                "AAMkAGSyntheticEvent0003=",
                "AAMkAGSyntheticEvent0004=",
            ]
        );
        assert_eq!(column_values(&batches, "provider"), [PACK_NAME; 4]);

        let inputs = execute_inputs(&gateway, ACTION);
        assert_eq!(inputs.len(), 2, "two pages, then the null link ends it");
        assert_eq!(inputs[1]["nextLink"], PAGE_2_LINK);
        for (page, (input, keys)) in inputs
            .iter()
            .zip([
                vec!["endDateTime", "startDateTime", "top"],
                vec!["endDateTime", "nextLink", "startDateTime", "top"],
            ])
            .enumerate()
        {
            assert_eq!(input["top"], 50, "page {}", page + 1);
            assert_eq!(input["startDateTime"], "2026-11-01T00:00:00Z");
            assert_eq!(input["endDateTime"], "2026-11-15T00:00:00Z");
            assert_eq!(input_keys(input), keys, "page {} keys", page + 1);
        }
    }

    #[tokio::test]
    async fn an_empty_page_with_a_next_link_keeps_the_walk_going() {
        // The gateway drops non-Teams events AFTER Graph paginates, so a
        // page of only non-Teams events answers no events and a nextLink.
        // That is not the end: the rows behind it are still read.
        let gateway = gateway_with(|link| match link {
            None => MockResponse::ok(&envelope_ok(
                &json!({"events": [], "nextLink": PAGE_2_LINK}).to_string(),
            )),
            Some(PAGE_2_LINK) => MockResponse::ok(&envelope_ok(PAGE_2)),
            Some(_) => MockResponse::new(400, "an unexpected nextLink"),
        })
        .await;
        let (gateway, ctx) = setup(gateway, "SKARDI_TEST_OC_TEAMS_EMPTY_PAGE").await;

        let batches = collect(&ctx, "SELECT meeting_id FROM saas.teams.meetings").await;
        assert_eq!(
            column_values(&batches, "meeting_id"),
            ["AAMkAGSyntheticEvent0004="]
        );
        assert_eq!(execute_inputs(&gateway, ACTION).len(), 2);
    }

    #[tokio::test]
    async fn a_type_mismatch_fails_the_scan() {
        // A number where the subject's string was is upstream drift: the
        // scan fails naming the column, the path and the JSON kind — never
        // the value — rather than returning a row or a NULL.
        let gateway = gateway_with(|_| {
            MockResponse::ok(&envelope_ok(include_str!(
                "fixtures/microsoft_teams/meeting_type_mismatch.json"
            )))
        })
        .await;
        let (_gateway, ctx) = setup(gateway, "SKARDI_TEST_OC_TEAMS_MISMATCH").await;
        let err = ctx
            .sql("SELECT meeting_id, title FROM saas.teams.meetings")
            .await
            .expect("plan")
            .collect()
            .await
            .expect_err("a number where Utf8 is declared must fail the scan");
        let message = err.to_string();
        for part in ["title", "$.subject", "a number"] {
            assert!(message.contains(part), "`{part}` is named: {message}");
        }
        assert!(
            !message.contains("271828"),
            "the value is never echoed: {message}"
        );
    }
}
