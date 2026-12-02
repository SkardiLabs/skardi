//! `DocumentsTable` — a read-only DataFusion `TableProvider` exposing a folder
//! of files as `(file, page)` rows: a fixed schema and a single-partition scan
//! that yields one `RecordBatch` per parsed file. The parse runs on its own OS
//! thread (see [`super::parse::parse_source_stream`]), never on an async worker.

use std::any::Any;
use std::fmt::{self, Formatter};
use std::sync::atomic::Ordering;
use std::sync::{Arc, LazyLock};

use anyhow::Error as AnyError;

use arrow::array::{ArrayRef, Int32Array, RecordBatch, RecordBatchOptions, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::TableType;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use datafusion::prelude::Expr;
use futures::stream::unfold;

use super::parse::{ParseOptions, ParseStream, ParsedPage, ScanHooks, spawn_parse_thread};

/// The fixed row schema produced by every `documents` source (spec §2).
static DOCUMENTS_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        Field::new("doc_id", DataType::Utf8, false),
        Field::new("path", DataType::Utf8, false),
        Field::new("page", DataType::Int32, false),
        Field::new("markdown", DataType::Utf8, false),
        Field::new("tables_json", DataType::Utf8, false),
        Field::new("page_image_ref", DataType::Utf8, true),
        Field::new("image_refs", DataType::Utf8, false),
        Field::new("file_type", DataType::Utf8, false),
    ]))
});

/// Read-only `TableProvider` over a directory / object-store prefix of files.
#[derive(Debug)]
pub struct DocumentsTable {
    root: String,
    opts: ParseOptions,
}

impl DocumentsTable {
    pub fn new(root: String, opts: ParseOptions) -> Self {
        Self { root, opts }
    }

    fn full_schema() -> SchemaRef {
        DOCUMENTS_SCHEMA.clone()
    }
}

#[async_trait]
impl TableProvider for DocumentsTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        Self::full_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let full = Self::full_schema();
        let projection = projection
            .cloned()
            .unwrap_or_else(|| (0..full.fields().len()).collect());
        let projected_schema = Arc::new(full.project(&projection)?);

        let properties = PlanProperties::new(
            EquivalenceProperties::new(projected_schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Both,
            Boundedness::Bounded,
        );

        Ok(Arc::new(DocumentsScanExec {
            root: self.root.clone(),
            opts: self.opts.clone(),
            projected_schema,
            projection,
            limit,
            properties: Arc::new(properties),
            hooks: ScanHooks::default(),
        }))
    }
}

/// Single-partition scan that parses the source and emits one `RecordBatch`
/// per file.
#[derive(Debug)]
struct DocumentsScanExec {
    root: String,
    opts: ParseOptions,
    projected_schema: SchemaRef,
    projection: Vec<usize>,
    limit: Option<usize>,
    properties: Arc<PlanProperties>,
    hooks: ScanHooks,
}

/// Where a scan stream stands: the parse thread starts at the first poll, so a
/// plan that is executed but never polled parses nothing.
enum ScanState {
    NotStarted,
    Running(ParseStream),
    /// `LIMIT` is reached: the parse was told to finish after the file in
    /// hand. Its remaining rows are dropped, but its end-of-scan verdict
    /// (an error such as every image write failing) still ends the query.
    Draining(ParseStream),
    Done,
}

impl DocumentsScanExec {
    /// The scan as a stream of one batch per parsed file.
    ///
    /// Dropping the stream drops the receiver, which tells the parse thread to
    /// stop before its next file. `limit` is applied across files; once it is
    /// reached the parse is told to finish, and the stream waits for its
    /// verdict before it ends.
    fn scan_stream(&self) -> SendableRecordBatchStream {
        let root = self.root.clone();
        let opts = self.opts.clone();
        let hooks = self.hooks.clone();
        let schema = self.projected_schema.clone();
        let projection = self.projection.clone();
        let initial = if self.limit == Some(0) {
            ScanState::Done
        } else {
            ScanState::NotStarted
        };

        let batches = unfold((initial, self.limit), move |(state, remaining)| {
            let root = root.clone();
            let opts = opts.clone();
            let hooks = hooks.clone();
            let schema = schema.clone();
            let projection = projection.clone();
            async move {
                let mut parse = match state {
                    ScanState::Done => return None,
                    ScanState::NotStarted => spawn_parse_thread(&root, &opts, hooks),
                    ScanState::Running(parse) => parse,
                    ScanState::Draining(mut parse) => {
                        // Only the verdict matters now.
                        while let Some(file) = parse.files.recv().await {
                            if let Err(e) = file {
                                return Some((Err(parse_failed(e)), (ScanState::Done, remaining)));
                            }
                        }
                        return None;
                    }
                };
                match parse.files.recv().await? {
                    Ok(mut rows) => {
                        let remaining = remaining.map(|max| {
                            rows.truncate(max);
                            max - rows.len()
                        });
                        let batch = build_batch(&schema, &projection, &rows);
                        let next = if remaining == Some(0) {
                            parse.finish.store(true, Ordering::SeqCst);
                            ScanState::Draining(parse)
                        } else {
                            ScanState::Running(parse)
                        };
                        Some((batch, (next, remaining)))
                    }
                    // The thread sends nothing after an error.
                    Err(e) => Some((Err(parse_failed(e)), (ScanState::Done, remaining))),
                }
            }
        });

        Box::pin(RecordBatchStreamAdapter::new(
            self.projected_schema.clone(),
            batches,
        ))
    }
}

fn parse_failed(e: AnyError) -> DataFusionError {
    DataFusionError::Execution(format!("documents parse failed: {e:#}"))
}

/// Build one projected batch from a file's parsed rows.
fn build_batch(
    schema: &SchemaRef,
    projection: &[usize],
    rows: &[ParsedPage],
) -> DataFusionResult<RecordBatch> {
    let arrays: Vec<ArrayRef> = projection
        .iter()
        .map(|&col_idx| build_column(col_idx, rows))
        .collect();

    if arrays.is_empty() {
        // Empty projection (e.g. `count(*)`): supply the row count explicitly
        // so aggregates see the real cardinality.
        let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
        RecordBatch::try_new_with_options(schema.clone(), arrays, &options)
            .map_err(|e| DataFusionError::Execution(format!("building RecordBatch: {}", e)))
    } else {
        RecordBatch::try_new(schema.clone(), arrays)
            .map_err(|e| DataFusionError::Execution(format!("building RecordBatch: {}", e)))
    }
}

/// Build the Arrow array for the schema column at `col_idx` from parsed rows.
fn build_column(col_idx: usize, rows: &[ParsedPage]) -> ArrayRef {
    match col_idx {
        0 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.doc_id.as_str()),
        )),
        1 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.path.as_str()),
        )),
        2 => Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.page))),
        3 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.markdown.as_str()),
        )),
        4 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.tables_json.as_str()),
        )),
        5 => Arc::new(StringArray::from_iter(
            rows.iter().map(|r| r.page_image_ref.clone()),
        )),
        6 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| image_refs_json(&r.image_refs)),
        )),
        7 => Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.file_type.as_str()),
        )),
        other => unreachable!("documents schema has 8 columns, got index {other}"),
    }
}

/// Render the page's image refs as a JSON array string.
fn image_refs_json(refs: &[String]) -> String {
    serde_json::to_string(refs).unwrap_or_else(|_| "[]".to_string())
}

impl DisplayAs for DocumentsScanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => write!(
                f,
                "DocumentsScanExec: root={}, projected_cols={:?}, limit={:?}",
                self.root, self.projection, self.limit
            ),
            DisplayFormatType::TreeRender => write!(f, "DocumentsScanExec({})", self.root),
        }
    }
}

impl ExecutionPlan for DocumentsScanExec {
    fn name(&self) -> &str {
        "DocumentsScanExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.projected_schema.clone()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> datafusion::error::Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "DocumentsScanExec has one partition, asked for {partition}"
            )));
        }
        Ok(self.scan_stream())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    #[tokio::test]
    async fn documents_table_queryable() -> datafusion::error::Result<()> {
        let opts = ParseOptions::from_map(None);
        let table = DocumentsTable::new("tests/fixtures/documents".into(), opts);
        let ctx = SessionContext::new();
        ctx.register_table("documents", Arc::new(table))?;
        let batches = ctx
            .sql("SELECT path, page FROM documents ORDER BY page")
            .await?
            .collect()
            .await?;
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn documents_table_count_star() -> datafusion::error::Result<()> {
        let opts = ParseOptions::from_map(None);
        let table = DocumentsTable::new("tests/fixtures/documents".into(), opts);
        let ctx = SessionContext::new();
        ctx.register_table("documents", Arc::new(table))?;
        let batches = ctx
            .sql("SELECT count(*) AS n FROM documents")
            .await?
            .collect()
            .await?;
        let n = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(n, 2);
        Ok(())
    }

    #[tokio::test]
    async fn documents_table_select_star_builds_every_column() -> datafusion::error::Result<()> {
        // `documents_table_queryable` only projects `path, page`, so most of
        // `build_column`'s per-index branches (and `image_refs_json`) never
        // run. `SELECT *` forces every column through the projection.
        let opts = ParseOptions::from_map(None);
        let table = DocumentsTable::new("tests/fixtures/documents".into(), opts);
        let ctx = SessionContext::new();
        ctx.register_table("documents", Arc::new(table))?;
        let batches = ctx.sql("SELECT * FROM documents").await?.collect().await?;
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
        let schema = batches[0].schema();
        for name in [
            "doc_id",
            "path",
            "page",
            "markdown",
            "tables_json",
            "page_image_ref",
            "image_refs",
            "file_type",
        ] {
            assert!(
                schema.field_with_name(name).is_ok(),
                "missing column {name}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn documents_table_explain_renders_scan_exec() -> datafusion::error::Result<()> {
        // Exercises `DisplayAs::fmt_as` (Default format) and `ExecutionPlan::name`,
        // neither of which a plain SELECT's row-fetch path touches.
        let opts = ParseOptions::from_map(None);
        let table = DocumentsTable::new("tests/fixtures/documents".into(), opts);
        let ctx = SessionContext::new();
        ctx.register_table("documents", Arc::new(table))?;
        let batches = ctx
            .sql("EXPLAIN SELECT * FROM documents")
            .await?
            .collect()
            .await?;
        let plan_text: String = batches
            .iter()
            .map(|b| {
                arrow::util::pretty::pretty_format_batches(&[b.clone()])
                    .unwrap()
                    .to_string()
            })
            .collect();
        assert!(
            plan_text.contains("DocumentsScanExec"),
            "expected DocumentsScanExec in plan: {plan_text}"
        );
        Ok(())
    }

    // ─── The scan streams per file, off the async workers ──────────────

    use std::fs;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use futures::StreamExt;

    /// A directory of `n` one-line text files: they take the direct text
    /// path, so these tests need neither PDFium nor an OCR server.
    fn text_files(n: usize) -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        for i in 0..n {
            fs::write(
                dir.path().join(format!("file-{i:02}.txt")),
                format!("text {i}"),
            )
            .expect("write fixture");
        }
        dir
    }

    fn scan_exec(root: &Path, hooks: ScanHooks, limit: Option<usize>) -> DocumentsScanExec {
        let schema = DocumentsTable::full_schema();
        let projection: Vec<usize> = (0..schema.fields().len()).collect();
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Both,
            Boundedness::Bounded,
        );
        DocumentsScanExec {
            root: root.to_str().expect("utf-8 path").to_string(),
            opts: ParseOptions::from_map(None),
            projected_schema: schema,
            projection,
            limit,
            properties: Arc::new(properties),
            hooks,
        }
    }

    fn slow(delay_ms: u64, started: &Arc<AtomicUsize>) -> ScanHooks {
        ScanHooks {
            per_file_delay: Some(Duration::from_millis(delay_ms)),
            files_started: Some(started.clone()),
            ..ScanHooks::default()
        }
    }

    /// On a runtime with a single worker, a ticker task keeps running while
    /// the scan parses three files of 200 ms each. With the parse on the
    /// worker itself (before this change) the ticker could not run at all
    /// until the whole chunk was parsed.
    #[tokio::test(flavor = "current_thread")]
    async fn a_slow_parse_does_not_stall_other_tasks_on_the_runtime() {
        let dir = text_files(3);
        let started = Arc::new(AtomicUsize::new(0));
        let exec = scan_exec(dir.path(), slow(200, &started), None);

        let ticks = Arc::new(AtomicUsize::new(0));
        let ticker_ticks = ticks.clone();
        let ticker = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(10)).await;
                ticker_ticks.fetch_add(1, Ordering::SeqCst);
            }
        });

        let mut stream = exec
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        let mut rows = 0;
        let mut batches = 0;
        while let Some(batch) = stream.next().await {
            rows += batch.expect("batch").num_rows();
            batches += 1;
        }
        ticker.abort();

        assert_eq!(rows, 3);
        assert_eq!(batches, 3, "one batch per file");
        let ticks = ticks.load(Ordering::SeqCst);
        // About 60 ticks fit in 600 ms; 20 leaves room for a slow machine.
        assert!(
            ticks >= 20,
            "the runtime was blocked: {ticks} ticks in ~600 ms"
        );
    }

    /// Dropping the stream after the first file stops the parse thread
    /// before it starts more than the file already in hand: at most the
    /// delivered file, one waiting in the channel and one being parsed.
    #[tokio::test]
    async fn dropping_the_stream_stops_the_parse_before_the_next_file() {
        let dir = text_files(8);
        let started = Arc::new(AtomicUsize::new(0));
        let exec = scan_exec(dir.path(), slow(100, &started), None);

        let mut stream = exec
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        let first = stream.next().await.expect("a first file").expect("batch");
        assert_eq!(first.num_rows(), 1);
        drop(stream);

        // Long enough for the remaining seven files (700 ms) had the scan
        // gone on.
        tokio::time::sleep(Duration::from_millis(1000)).await;
        let started = started.load(Ordering::SeqCst);
        assert!(
            started <= 3,
            "the parse went on after the stream was dropped: {started} of 8 files started"
        );
    }

    /// `LIMIT` ends the stream once reached, which stops the parse the same
    /// way instead of parsing the whole source and truncating.
    #[tokio::test]
    async fn a_limit_stops_the_parse_once_reached() {
        let dir = text_files(8);
        let started = Arc::new(AtomicUsize::new(0));
        let exec = scan_exec(dir.path(), slow(100, &started), Some(2));

        let mut stream = exec
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            rows += batch.expect("batch").num_rows();
        }
        drop(stream);
        assert_eq!(rows, 2);

        tokio::time::sleep(Duration::from_millis(1000)).await;
        let started = started.load(Ordering::SeqCst);
        assert!(started <= 4, "{started} of 8 files started for LIMIT 2");
    }

    /// `LIMIT` reached by the only file still waits for the scan's verdict:
    /// a scan-wide failure after that file ends the query with it, as the
    /// collecting scan did (Codex review on #333).
    #[tokio::test]
    async fn a_limit_keeps_the_end_of_scan_verdict() {
        let dir = text_files(1);
        let hooks = ScanHooks {
            fail_at_end: true,
            ..ScanHooks::default()
        };
        let exec = scan_exec(dir.path(), hooks, Some(1));
        let mut stream = exec
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        let first = stream.next().await.expect("the file").expect("its batch");
        assert_eq!(first.num_rows(), 1);
        let verdict = stream
            .next()
            .await
            .expect("the verdict")
            .expect_err("the end-of-scan failure");
        assert!(
            verdict.to_string().contains("end-of-scan verdict"),
            "{verdict}"
        );
        assert!(stream.next().await.is_none());
    }

    /// A consumer that leaves is noticed before every file, not only when a
    /// file has rows to send: files that yield nothing do not keep the parse
    /// going (Codex review on #333).
    #[tokio::test]
    async fn dropping_the_stream_stops_the_parse_even_over_files_without_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        for i in 0..8 {
            // Empty text: no row unless `retain_empty_text`.
            fs::write(dir.path().join(format!("empty-{i}.txt")), "").expect("write");
        }
        let started = Arc::new(AtomicUsize::new(0));
        let exec = scan_exec(dir.path(), slow(100, &started), None);
        let mut stream = exec
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        // Start the parse, see nothing arrive, and leave.
        assert!(
            tokio::time::timeout(Duration::from_millis(150), stream.next())
                .await
                .is_err()
        );
        drop(stream);
        tokio::time::sleep(Duration::from_millis(1000)).await;
        let started = started.load(Ordering::SeqCst);
        assert!(
            started <= 3,
            "{started} of 8 empty files started after the drop"
        );
    }

    /// `LIMIT 0` parses nothing: the stream ends before starting the parse.
    #[tokio::test]
    async fn a_zero_limit_starts_no_parse() {
        let dir = text_files(2);
        let started = Arc::new(AtomicUsize::new(0));
        let exec = scan_exec(dir.path(), slow(0, &started), Some(0));
        let mut stream = exec
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        assert!(stream.next().await.is_none());
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(started.load(Ordering::SeqCst), 0);
        assert!(exec.execute(1, Arc::new(TaskContext::default())).is_err());
    }

    /// A consumer that leaves while the source is still being listed ends
    /// the listing there (Codex review on #333): a large prefix is not walked
    /// to its end for nobody.
    #[tokio::test]
    async fn dropping_the_stream_during_the_listing_ends_it() {
        let dir = text_files(3);
        let listed = Arc::new(AtomicUsize::new(0));
        let hooks = ScanHooks {
            listing_delay: Some(Duration::from_millis(500)),
            listings_done: Some(listed.clone()),
            ..ScanHooks::default()
        };
        let exec = scan_exec(dir.path(), hooks, None);
        let mut stream = exec
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        assert!(
            tokio::time::timeout(Duration::from_millis(100), stream.next())
                .await
                .is_err()
        );
        drop(stream);
        tokio::time::sleep(Duration::from_millis(1000)).await;
        assert_eq!(
            listed.load(Ordering::SeqCst),
            0,
            "the listing ran on after the drop"
        );
    }

    /// A scan that fails as a whole (here: a root that does not exist) ends
    /// the stream with that error, not with an empty result.
    #[tokio::test]
    async fn a_failed_scan_is_a_stream_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let missing = dir.path().join("does-not-exist");
        let exec = scan_exec(&missing, ScanHooks::default(), None);
        let mut stream = exec
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        let error = stream
            .next()
            .await
            .expect("an item")
            .expect_err("the scan must fail");
        assert!(
            error.to_string().contains("documents parse failed"),
            "{error}"
        );
        assert!(stream.next().await.is_none(), "nothing after the error");
    }

    /// A panic on the parse thread is an error, never a quiet end of the
    /// stream that would read as "no more files".
    #[tokio::test]
    async fn a_panicking_parse_is_a_stream_error() {
        let dir = text_files(2);
        let hooks = ScanHooks {
            panic_on_file: true,
            ..ScanHooks::default()
        };
        let exec = scan_exec(dir.path(), hooks, None);
        let mut stream = exec
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        let error = stream
            .next()
            .await
            .expect("an item")
            .expect_err("a panic must surface");
        let error = error.to_string();
        assert!(error.contains("panicked while parsing file-"), "{error}");
        assert!(
            error.contains("parser crash"),
            "the panic message is kept: {error}"
        );
    }
}
