//! liteparse wrapper — internal to the `documents` connector.
//!
//! Walks a source root, runs every matching file through `liteparse`, and
//! produces one [`ParsedPage`] per `(file, page)`. This module is consumed
//! only by the `DocumentsTable` provider; `llm_extract` (a separate primitive)
//! consumes the source's output through SQL, not this module.

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::future::pending;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
#[cfg(test)]
use std::time::Duration;

use anyhow::{Context, Error, Result, anyhow};
use liteparse::config::ImageMode as LpImageMode;
use liteparse::types::PdfInput;
use liteparse::{LiteParse, LiteParseConfig, OutputFormat};
use tokio::select;
use tokio::sync::mpsc;
#[cfg(test)]
use tokio::time;

use crate::sources::providers::blob::{BlobEntry, BlobStore, ListOptions, Loc, ReadOptions};

/// How raster images on a page are surfaced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImageMode {
    /// Extract image bytes and write crops to `image_store`.
    Embedded,
    /// Emit references in the markdown but do not extract pixels.
    Placeholder,
    /// Strip image references entirely.
    Off,
}

/// OCR strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OcrMode {
    /// Use liteparse's per-page complexity check; OCR only pages that need it.
    Auto,
    /// Always OCR.
    On,
    /// Never OCR.
    Off,
}

/// One parsed `(file, page)` row.
#[derive(Debug, Clone)]
pub struct ParsedPage {
    /// Stable id for the file (hash of the relative path).
    pub doc_id: String,
    /// Path relative to the source root (e.g. `batch-a/catalog.pdf`).
    pub path: String,
    /// 1-based page index within the file.
    pub page: i32,
    /// liteparse reconstructed markdown for the page.
    pub markdown: String,
    /// JSON array of reconstructed tables (may be `"[]"`).
    pub tables_json: String,
    /// URI of the rendered full-page image, when produced.
    pub page_image_ref: Option<String>,
    /// JSON array of URIs of cropped images on the page (`"[]"` ok).
    pub image_refs: Vec<String>,
    /// `pdf` / `docx` / `xlsx` / `image` / …
    pub file_type: String,
}

/// Parse-time options, derived from the context-YAML `options` map.
#[derive(Debug, Clone)]
pub struct ParseOptions {
    pub recursive: bool,
    pub include_globs: Vec<String>,
    pub image_mode: ImageMode,
    pub image_store: Option<String>,
    pub ocr: OcrMode,
    pub render_page_images: bool,
    /// Keep one row with empty markdown for an empty or whitespace-only text
    /// file. For example, `options: { retain_empty_text: "true" }` preserves a
    /// rendered document's catalog identity even when it has no body.
    pub retain_empty_text: bool,
    /// Optional HTTP OCR server URL. liteparse is built here without the
    /// bundled Tesseract engine (see Cargo.toml), so OCR is only actually
    /// performed when this is set; otherwise `on`/`auto` degrade to no-OCR.
    pub ocr_server_url: Option<String>,
}

impl Default for ParseOptions {
    fn default() -> Self {
        // Defaults per spec §3: recurse, all supported types, no image
        // extraction, OCR auto, no full-page renders.
        Self {
            recursive: true,
            include_globs: default_globs(),
            image_mode: ImageMode::Off,
            image_store: None,
            ocr: OcrMode::Auto,
            render_page_images: false,
            retain_empty_text: false,
            ocr_server_url: None,
        }
    }
}

/// The default set of supported file globs.
///
/// The last three take the direct-ingest path in [`super::text`] and never
/// reach liteparse, which cannot read them at all — see that module for why.
/// They are listed here because a caller who asks for the defaults wants
/// "everything this connector can read", and that now includes text.
fn default_globs() -> Vec<String> {
    [
        "*.pdf",
        "*.docx",
        "*.xlsx",
        "*.pptx",
        "*.doc",
        "*.xls",
        "*.ppt",
        "*.odt",
        "*.ods",
        "*.odp",
        "*.png",
        "*.jpg",
        "*.jpeg",
        "*.tif",
        "*.tiff",
        "*.bmp",
        "*.gif",
        "*.md",
        "*.markdown",
        "*.txt",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect()
}

impl ParseOptions {
    /// Build options from the context-YAML `options` map, applying spec defaults
    /// for any key that is absent.
    pub fn from_map(o: Option<&HashMap<String, String>>) -> Self {
        let mut opts = ParseOptions::default();
        let Some(map) = o else {
            return opts;
        };

        if let Some(v) = map.get("recursive") {
            opts.recursive = parse_bool(v, opts.recursive);
        }
        if let Some(v) = map.get("include_globs") {
            let globs: Vec<String> = v
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            if !globs.is_empty() {
                opts.include_globs = globs;
            }
        }
        if let Some(v) = map.get("image_mode") {
            opts.image_mode = match v.trim().to_ascii_lowercase().as_str() {
                "embedded" | "embed" => ImageMode::Embedded,
                "off" | "none" => ImageMode::Off,
                _ => ImageMode::Placeholder,
            };
        }
        if let Some(v) = map.get("image_store") {
            let v = v.trim();
            if !v.is_empty() {
                opts.image_store = Some(v.to_string());
            }
        }
        if let Some(v) = map.get("ocr") {
            opts.ocr = match v.trim().to_ascii_lowercase().as_str() {
                "on" | "true" => OcrMode::On,
                "off" | "false" => OcrMode::Off,
                _ => OcrMode::Auto,
            };
        }
        if let Some(v) = map.get("render_page_images") {
            opts.render_page_images = parse_bool(v, opts.render_page_images);
        }
        if let Some(v) = map.get("retain_empty_text") {
            opts.retain_empty_text = parse_bool(v, opts.retain_empty_text);
        }
        if let Some(v) = map.get("ocr_server_url") {
            let v = v.trim();
            if !v.is_empty() {
                opts.ocr_server_url = Some(v.to_string());
            }
        }
        opts
    }
}

/// Whether OCR can actually run in this build for the given options. liteparse
/// is compiled without the bundled Tesseract engine, so OCR requires an HTTP
/// OCR server URL. Used to keep `on`/`auto` from hard-failing when no engine is
/// reachable (liteparse errors if `ocr_enabled` is set with no engine).
fn ocr_engine_available(opts: &ParseOptions) -> bool {
    opts.ocr_server_url.is_some()
}

fn parse_bool(v: &str, default: bool) -> bool {
    match v.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => true,
        "false" | "0" | "no" | "off" => false,
        _ => default,
    }
}

/// Map our public `ImageMode` onto liteparse's config enum.
fn lp_image_mode(mode: ImageMode) -> LpImageMode {
    match mode {
        ImageMode::Embedded => LpImageMode::Embed,
        ImageMode::Placeholder => LpImageMode::Placeholder,
        ImageMode::Off => LpImageMode::Off,
    }
}

/// Stable id for a file derived from its relative path.
pub(super) fn doc_id_for(rel_path: &str) -> String {
    blake3::hash(rel_path.as_bytes()).to_hex().to_string()
}

/// File extension (lowercased) → coarse `file_type` label.
pub(super) fn file_type_for(path: &Path) -> String {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    match ext.as_str() {
        "png" | "jpg" | "jpeg" | "tif" | "tiff" | "bmp" | "gif" => "image".to_string(),
        // One format, one label. `.markdown` is a second spelling of the same
        // thing, and a corpus holding both spellings under two `file_type`s
        // would silently halve every `WHERE file_type = 'md'` written against
        // it. The spelling survives in `path`, which is where a question about
        // the original filename belongs.
        "markdown" => "md".to_string(),
        other => other.to_string(),
    }
}

/// Case-insensitive glob match options (so `*.pdf` matches `FILE.PDF`).
fn glob_options() -> glob::MatchOptions {
    glob::MatchOptions {
        case_sensitive: false,
        require_literal_separator: false,
        require_literal_leading_dot: false,
    }
}

/// Does `file_name` match any of the `include_globs`? Empty globs match all.
/// Backed by the `glob` crate's `Pattern`; an invalid pattern is logged and
/// treated as non-matching.
fn matches_globs(file_name: &str, globs: &[String]) -> bool {
    if globs.is_empty() {
        return true;
    }
    globs.iter().any(|g| glob_match(g, file_name))
}

/// Match a single glob pattern against a file name (case-insensitive).
fn glob_match(pattern: &str, name: &str) -> bool {
    match glob::Pattern::new(pattern) {
        Ok(p) => p.matches_with(name, glob_options()),
        Err(e) => {
            tracing::warn!("documents: invalid include_glob '{}': {}", pattern, e);
            false
        }
    }
}

/// List the documents to parse under `prefix`, honoring `recursive` +
/// `include_globs`, and excluding anything under the `image_store` location so
/// crops written by a prior scan are never re-ingested (self-ingestion guard).
///
/// Backed by [`BlobStore::list`]; a missing/unreadable local root fails the scan
/// loudly (see `list_local`). Glob matching is on the entry's basename.
async fn list_docs(
    store: &BlobStore,
    prefix: &Loc,
    opts: &ParseOptions,
    image_store: Option<&Loc>,
) -> Result<Vec<BlobEntry>> {
    let entries = store
        .list(
            prefix,
            ListOptions {
                recursive: opts.recursive,
                follow_symlinks: true,
            },
        )
        .await?;
    Ok(entries
        .into_iter()
        .filter(|entry| {
            let name = entry.rel_key.rsplit('/').next().unwrap_or(&entry.rel_key);
            if !matches_globs(name, &opts.include_globs) {
                return false;
            }
            if let Some(base) = image_store {
                if loc_is_under(&entry.loc, base) {
                    return false;
                }
            }
            true
        })
        .collect())
}

/// Whether `entry` lives under the `base` location — used to exclude the
/// `image_store` prefix from listing when it overlaps the source. Cross-backend
/// (local vs S3) or cross-bucket pairs never overlap.
fn loc_is_under(entry: &Loc, base: &Loc) -> bool {
    match (entry, base) {
        (Loc::Local(e), Loc::Local(b)) => e.starts_with(b),
        (
            Loc::S3 {
                bucket: eb,
                key: ek,
            },
            Loc::S3 {
                bucket: bb,
                key: bk,
            },
        ) => {
            if eb != bb {
                return false;
            }
            let (ek, bk): (&str, &str) = (ek.as_ref(), bk.as_ref());
            let trimmed = bk.trim_end_matches('/');
            trimmed.is_empty() || ek == trimmed || ek.starts_with(&format!("{trimmed}/"))
        }
        _ => false,
    }
}

/// The header every OCR request for a file carries: the file's `doc_id`
/// (blake3 hex of its relative path, so always a valid header value). An OCR
/// service can then account its work per file, for example to bound the
/// pages or time one file may take.
pub const OCR_DOCUMENT_HEADER: &str = "X-Skardi-Document";

/// The liteparse config for one file: [`build_config`] plus the file's
/// [`OCR_DOCUMENT_HEADER`] when an OCR server is configured.
fn config_for_file(opts: &ParseOptions, rel_path: &str) -> LiteParseConfig {
    let mut cfg = build_config(opts);
    if cfg.ocr_server_url.is_some() {
        cfg.ocr_server_headers
            .push((OCR_DOCUMENT_HEADER.to_string(), doc_id_for(rel_path)));
    }
    cfg
}

/// Build the liteparse config for a parse run.
fn build_config(opts: &ParseOptions) -> LiteParseConfig {
    let mut cfg = LiteParseConfig {
        output_format: OutputFormat::Markdown,
        image_mode: lp_image_mode(opts.image_mode),
        quiet: true,
        ..Default::default()
    };
    // liteparse `LiteParseConfig::default()` turns OCR on only when the bundled
    // tesseract feature is compiled in (it is not, here). Force it off as the
    // baseline; we re-enable below only when an engine is actually reachable.
    cfg.ocr_enabled = false;
    cfg.ocr_server_url = opts.ocr_server_url.clone();
    // `On` enables OCR up front, but only if an engine is available — otherwise
    // liteparse would hard-error ("OCR enabled but no engine"). With no engine,
    // degrade to no-OCR rather than failing the whole scan.
    if matches!(opts.ocr, OcrMode::On) && ocr_engine_available(opts) {
        cfg.ocr_enabled = true;
    }
    cfg
}

/// Running tally of `image_store` write attempts across a scan.
///
/// An individual failed write is not fatal — the affected row simply carries no
/// `page_image_ref` / crop ref. But that degradation is invisible in the result
/// set, so the counts are aggregated here and inspected once at the end of the
/// scan (see [`parse_source_blocking`]) rather than only appearing as one
/// `warn!` per object.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct WriteTally {
    attempted: usize,
    failed: usize,
}

impl WriteTally {
    fn record(&mut self, ok: bool) {
        self.attempted += 1;
        if !ok {
            self.failed += 1;
        }
    }

    /// Every attempted write failed — indistinguishable, from the rows alone,
    /// from `image_store` never having been configured.
    fn all_failed(&self) -> bool {
        self.attempted > 0 && self.failed == self.attempted
    }
}

/// Parse a single file (given its raw bytes) into its pages. Errors propagate to
/// the caller, which isolates them per-file. `write_store` is the resolved
/// `image_store` backend (present when `image_store` is configured); crops/page
/// renders are written through it for both local and S3 targets, and each
/// attempt is recorded in `writes`.
///
/// Inputs are fed to liteparse as `PdfInput::Bytes`, so routing to LibreOffice
/// for non-PDF inputs is by content sniff (see the design doc), not extension.
async fn parse_file(
    bytes: &[u8],
    rel_path: &str,
    opts: &ParseOptions,
    write_store: Option<&BlobStore>,
    writes: &mut WriteTally,
) -> Result<Vec<ParsedPage>> {
    let mut cfg = config_for_file(opts, rel_path);

    // OCR Auto: ask liteparse which pages need OCR and only enable it when at
    // least one does. liteparse applies OCR per-page internally on text-sparse
    // pages once enabled, so a global flag is sufficient here. Skip entirely
    // when no OCR engine is reachable — enabling OCR would hard-fail the parse.
    if matches!(opts.ocr, OcrMode::Auto) && ocr_engine_available(opts) {
        let probe = LiteParse::new(cfg.clone());
        match probe.is_complex(PdfInput::Bytes(bytes.to_vec())).await {
            Ok(stats) => {
                if stats.iter().any(|s| s.needs_ocr) {
                    cfg.ocr_enabled = true;
                }
            }
            Err(e) => {
                tracing::warn!("documents: complexity probe failed for {}: {}", rel_path, e);
            }
        }
    }

    let parser = LiteParse::new(cfg.clone());
    let result = parser
        .parse_input(PdfInput::Bytes(bytes.to_vec()))
        .await
        .with_context(|| format!("liteparse failed for {}", rel_path))?;

    let file_type = file_type_for(Path::new(rel_path));
    let doc_id = doc_id_for(rel_path);

    // Optionally render full-page images for `page_image_ref` (multimodal use,
    // e.g. llm_extract's image escalation). Rendering uses pdfium directly
    // (bundled), so it needs no external OCR/Tesseract — only LibreOffice for
    // non-PDF inputs, same as parsing. Map page_num -> written/ref URI.
    let mut page_image_refs: HashMap<u32, String> = HashMap::new();
    if opts.render_page_images {
        match parser
            .screenshot_input(PdfInput::Bytes(bytes.to_vec()), None)
            .await
        {
            Ok(shots) => {
                for shot in shots {
                    let uri = page_image_uri(opts.image_store.as_deref(), rel_path, shot.page_num);
                    if let Some(store) = write_store {
                        let res = write_crop(store, &uri, &shot.image_bytes).await;
                        writes.record(res.is_ok());
                        if let Err(e) = res {
                            tracing::warn!(
                                "documents: failed to write page image {}: {:#}",
                                uri,
                                e
                            );
                            continue;
                        }
                    }
                    page_image_refs.insert(shot.page_num, uri);
                }
            }
            Err(e) => {
                tracing::warn!(
                    "documents: page-image rendering failed for {}: {}",
                    rel_path,
                    e
                );
            }
        }
    }

    let mut pages = Vec::with_capacity(result.pages.len());
    for page in &result.pages {
        // Per-page markdown: format just this page so the row carries markdown,
        // not the cross-page concatenation in `result.text`.
        let markdown = liteparse::output::markdown::format_markdown(
            std::slice::from_ref(page),
            &result.outline,
            cfg.image_mode,
        );

        // Reconstruct tables from the page markdown (liteparse renders tables as
        // GFM pipe tables; we lift them back out into structured JSON).
        let tables_json = tables_from_markdown(&markdown);

        // Image refs for this page, if image extraction is on. When an
        // `image_store` is configured we also write the crop bytes there and
        // record only the refs for crops we could materialize.
        let image_refs: Vec<String> = if opts.image_mode == ImageMode::Embedded {
            let mut refs = Vec::new();
            for img in result
                .images
                .iter()
                .filter(|img| img.page as usize == page.page_number)
            {
                let uri =
                    image_ref_uri(opts.image_store.as_deref(), rel_path, &img.id, &img.format);
                if let Some(store) = write_store {
                    let res = write_crop(store, &uri, &img.bytes).await;
                    writes.record(res.is_ok());
                    if let Err(e) = res {
                        tracing::warn!("documents: failed to write image crop {}: {:#}", uri, e);
                        continue;
                    }
                }
                refs.push(uri);
            }
            refs
        } else {
            Vec::new()
        };

        pages.push(ParsedPage {
            doc_id: doc_id.clone(),
            path: rel_path.to_string(),
            page: page.page_number as i32,
            markdown,
            tables_json,
            page_image_ref: page_image_refs.get(&(page.page_number as u32)).cloned(),
            image_refs,
            file_type: file_type.clone(),
        });
    }

    Ok(pages)
}

/// Build a URI for an extracted image crop. `format` is liteparse's
/// `ExtractedImage::format` (currently always `"png"`) and is appended as the
/// file extension so the written bytes' type is recoverable from the name
/// alone — consumers like `llm_extract`'s image fetch or an S3 MIME sniffer
/// infer content-type from the extension.
fn image_ref_uri(store: Option<&str>, rel_path: &str, image_id: &str, format: &str) -> String {
    let stem = rel_path.replace('/', "_");
    match store {
        Some(s) => format!(
            "{}/{}_{}.{}",
            s.trim_end_matches('/'),
            stem,
            image_id,
            format
        ),
        None => format!("{}_{}.{}", stem, image_id, format),
    }
}

/// Build a URI for a rendered full-page image.
fn page_image_uri(store: Option<&str>, rel_path: &str, page: u32) -> String {
    let stem = rel_path.replace('/', "_");
    match store {
        Some(s) => format!("{}/{}_page_{}.png", s.trim_end_matches('/'), stem, page),
        None => format!("{}_page_{}.png", stem, page),
    }
}

/// Write an extracted image crop / page render to the resolved `image_store`
/// backend. The ref URI is parsed into a [`Loc`] and handed to
/// [`BlobStore::put`], so both local and S3 targets perform a real write.
async fn write_crop(store: &BlobStore, uri: &str, bytes: &[u8]) -> Result<()> {
    let loc = Loc::parse(uri).with_context(|| format!("parsing image_store uri {uri}"))?;
    store.put(&loc, bytes).await
}

/// Lift GFM pipe tables out of page markdown into a JSON array. Each table is
/// `{"header": [...], "rows": [[...], ...]}`. Returns `"[]"` when none found.
///
/// liteparse renders reconstructed tables as standard GFM pipe tables (a header
/// row, a `---|---` separator, then body rows), so a structural scan recovers
/// them without a full markdown parser.
fn tables_from_markdown(markdown: &str) -> String {
    let lines: Vec<&str> = markdown.lines().collect();
    let mut tables: Vec<serde_json::Value> = Vec::new();

    let mut i = 0;
    while i + 1 < lines.len() {
        let header = lines[i].trim();
        let sep = lines[i + 1].trim();
        if is_table_row(header) && is_separator_row(sep) {
            let headers = split_table_row(header);
            let mut rows: Vec<Vec<String>> = Vec::new();
            let mut j = i + 2;
            while j < lines.len() && is_table_row(lines[j].trim()) {
                rows.push(split_table_row(lines[j].trim()));
                j += 1;
            }
            tables.push(serde_json::json!({ "header": headers, "rows": rows }));
            i = j;
        } else {
            i += 1;
        }
    }

    serde_json::to_string(&tables).unwrap_or_else(|_| "[]".to_string())
}

/// A markdown line that looks like a pipe-table row (contains a `|`).
fn is_table_row(line: &str) -> bool {
    line.contains('|') && !line.is_empty()
}

/// The `|---|:--:|` separator row beneath a table header.
fn is_separator_row(line: &str) -> bool {
    if !line.contains('|') || !line.contains('-') {
        return false;
    }
    split_table_row(line)
        .iter()
        .all(|cell| !cell.is_empty() && cell.chars().all(|c| matches!(c, '-' | ':' | ' ')))
}

/// Split a pipe-table row into trimmed cell strings, dropping the empty
/// leading/trailing cells produced by border pipes.
fn split_table_row(line: &str) -> Vec<String> {
    let trimmed = line.trim().trim_matches('|');
    trimmed.split('|').map(|c| c.trim().to_string()).collect()
}

/// Parse every matching file under `root` into `(file, page)` rows.
///
/// Per-file errors are logged (`tracing::warn`) and skipped; remaining files
/// still produce rows. An empty / unmatched source returns zero rows.
///
/// This is the collecting form, for callers outside an async context. The
/// DataFusion scan uses [`parse_source_stream`], which never blocks an async
/// worker and delivers rows per file.
pub fn parse_source(root: &str, opts: &ParseOptions) -> Result<Vec<ParsedPage>> {
    let root = root.to_string();
    let opts = opts.clone();

    // liteparse's parse APIs are async (PDFium FFI + optional OCR), so the
    // scan loop owns its own current-thread runtime and must run on a thread
    // that is not inside one: a dedicated OS thread.
    thread::scope(|scope| {
        scope
            .spawn(move || -> Result<Vec<ParsedPage>> {
                let mut rows = Vec::new();
                parse_source_blocking(
                    &root,
                    &opts,
                    &ScanHooks::default(),
                    &|| ScanControl::Go,
                    None,
                    &mut |mut file_rows| {
                        rows.append(&mut file_rows);
                        FileSink::Continue
                    },
                )?;
                Ok(rows)
            })
            .join()
            .map_err(|_| anyhow!("documents parse thread panicked"))?
    })
}

/// Rows of one parsed file, or the error that ended the scan.
pub type FileRowsResult = Result<Vec<ParsedPage>>;

/// Parse every matching file under `root` on a dedicated OS thread, delivering
/// the rows of each file as soon as that file is parsed.
///
/// The returned receiver yields one `Ok(rows)` per file that produced rows,
/// then at most one `Err` if the scan as a whole failed (an unresolvable
/// root, a failed listing, every file failing, every image write failing),
/// and then closes. A panic on the parse thread is delivered as an `Err`,
/// never as a silent early end.
///
/// The channel holds one file, so at most about two files' rows are in memory
/// at once. When the receiver is dropped the parse thread stops before the
/// next file: a file already being parsed (OCR included) runs to its end,
/// nothing after it is fetched or parsed.
///
/// ```no_run
/// use skardi::sources::providers::documents::{ParseOptions, parse_source_stream};
///
/// # async fn example() -> anyhow::Result<()> {
/// let mut files = parse_source_stream("/data/scans", &ParseOptions::default());
/// while let Some(file) = files.recv().await {
///     for page in file? {
///         println!("{} page {}: {} chars", page.path, page.page, page.markdown.len());
///     }
/// }
/// # Ok(())
/// # }
/// ```
pub fn parse_source_stream(root: &str, opts: &ParseOptions) -> mpsc::Receiver<FileRowsResult> {
    spawn_parse_thread(root, opts, ScanHooks::default()).files
}

/// Test-only instrumentation of the scan loop; zero-sized in normal builds.
#[derive(Debug, Clone, Default)]
pub(super) struct ScanHooks {
    /// Sleep this long before parsing each file, standing in for a slow parse.
    #[cfg(test)]
    pub(super) per_file_delay: Option<Duration>,
    /// Incremented when the loop starts fetching a file.
    #[cfg(test)]
    pub(super) files_started: Option<Arc<AtomicUsize>>,
    /// Panic when the loop starts a file, standing in for a parser crash.
    #[cfg(test)]
    pub(super) panic_on_file: bool,
    /// Fail the end-of-scan checks, standing in for a scan-wide verdict
    /// such as every image write failing.
    #[cfg(test)]
    pub(super) fail_at_end: bool,
    /// Wait this long before listing the source, standing in for a slow
    /// listing of a large prefix.
    #[cfg(test)]
    pub(super) listing_delay: Option<Duration>,
    /// Incremented when the source listing completes.
    #[cfg(test)]
    pub(super) listings_done: Option<Arc<AtomicUsize>>,
}

impl ScanHooks {
    async fn before_listing(&self) {
        #[cfg(test)]
        if let Some(delay) = self.listing_delay {
            time::sleep(delay).await;
        }
    }

    fn listing_done(&self) {
        #[cfg(test)]
        if let Some(counter) = &self.listings_done {
            counter.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn end_of_scan(&self) -> Result<()> {
        #[cfg(test)]
        if self.fail_at_end {
            anyhow::bail!("documents scan hook: end-of-scan verdict");
        }
        Ok(())
    }

    fn file_started(&self) {
        #[cfg(test)]
        {
            if let Some(counter) = &self.files_started {
                counter.fetch_add(1, Ordering::SeqCst);
            }
            if let Some(delay) = self.per_file_delay {
                thread::sleep(delay);
            }
            if self.panic_on_file {
                panic!("documents scan hook: parser crash");
            }
        }
    }
}

/// What the scan loop does after handing a file's rows to its sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FileSink {
    Continue,
    /// The consumer is gone: stop before the next file.
    Stop,
}

/// What the scan loop is told before each file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ScanControl {
    Go,
    /// Parse no more files, but still run the end-of-scan checks: the
    /// consumer has what it needs (a `LIMIT`) and waits for the verdict.
    Finish,
    /// The consumer is gone: stop at once, nobody reads the verdict.
    Abandon,
}

/// A running parse: its files, and the switch that ends it after the file in
/// hand while keeping its end-of-scan verdict.
pub(super) struct ParseStream {
    pub(super) files: mpsc::Receiver<FileRowsResult>,
    pub(super) finish: Arc<AtomicBool>,
}

thread_local! {
    /// The file the scan loop on this thread is parsing, for a panic report.
    static CURRENT_FILE: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// What a parse thread's panic says: its message and the file in hand.
fn panic_report(payload: &(dyn Any + Send)) -> Error {
    let message = payload
        .downcast_ref::<&str>()
        .map(|message| (*message).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "no message".to_string());
    match CURRENT_FILE.with(|current| current.borrow().clone()) {
        Some(file) => anyhow!("documents parse thread panicked while parsing {file}: {message}"),
        None => anyhow!("documents parse thread panicked: {message}"),
    }
}

pub(super) fn spawn_parse_thread(root: &str, opts: &ParseOptions, hooks: ScanHooks) -> ParseStream {
    let (tx, rx) = mpsc::channel::<FileRowsResult>(1);
    let finish = Arc::new(AtomicBool::new(false));
    let root = root.to_string();
    let opts = opts.clone();
    let thread_tx = tx.clone();
    let thread_finish = Arc::clone(&finish);
    let spawned = thread::Builder::new()
        .name("documents-parse".to_string())
        .spawn(move || {
            let tx = thread_tx;
            let control = || {
                if tx.is_closed() {
                    ScanControl::Abandon
                } else if thread_finish.load(Ordering::SeqCst) {
                    ScanControl::Finish
                } else {
                    ScanControl::Go
                }
            };
            let body = AssertUnwindSafe(|| {
                parse_source_blocking(
                    &root,
                    &opts,
                    &hooks,
                    &control,
                    Some(&tx),
                    &mut |file_rows| {
                        // `blocking_send` fails only when the receiver is gone.
                        match tx.blocking_send(Ok(file_rows)) {
                            Ok(()) => FileSink::Continue,
                            Err(_) => FileSink::Stop,
                        }
                    },
                )
            });
            let outcome = match catch_unwind(body) {
                Ok(Ok(())) => return,
                Ok(Err(e)) => e,
                Err(payload) => panic_report(payload.as_ref()),
            };
            // The receiver may already be gone; then nobody needs the error.
            let _ = tx.blocking_send(Err(outcome));
        });
    if let Err(e) = spawned {
        // The channel is empty here, so `try_send` cannot be refused for space.
        let _ = tx.try_send(Err(anyhow!(
            "documents: failed to start the parse thread: {e}"
        )));
    }
    ParseStream { files: rx, finish }
}

/// The actual blocking parse loop, run on a thread that owns a tokio runtime.
///
/// The read `path` and write `image_store` backends are resolved **here**, on
/// this thread, so any S3 `object_store` client is built on the same runtime it
/// is polled from (avoids reqwest connection-pool cross-runtime hazards).
fn parse_source_blocking(
    root: &str,
    opts: &ParseOptions,
    hooks: &ScanHooks,
    control: &dyn Fn() -> ScanControl,
    consumer: Option<&mpsc::Sender<FileRowsResult>>,
    sink: &mut dyn FnMut(Vec<ParsedPage>) -> FileSink,
) -> Result<()> {
    let (read_store, prefix_loc) = BlobStore::resolve(root)
        .with_context(|| format!("documents: resolving source path {root}"))?;

    let (write_store, image_base) = match opts.image_store.as_deref() {
        Some(s) => {
            let (ws, loc) = BlobStore::resolve(s)
                .with_context(|| format!("documents: resolving image_store {s}"))?;
            (Some(ws), Some(loc))
        }
        None => (None, None),
    };

    scan_each(
        &read_store,
        &prefix_loc,
        write_store.as_ref(),
        image_base.as_ref(),
        opts,
        hooks,
        control,
        consumer,
        sink,
    )
}

/// [`scan_each`] collecting every row; for tests that drive the real loop
/// over an in-memory object store.
#[cfg(test)]
fn scan_blocking(
    read_store: &BlobStore,
    prefix_loc: &Loc,
    write_store: Option<&BlobStore>,
    image_base: Option<&Loc>,
    opts: &ParseOptions,
) -> Result<Vec<ParsedPage>> {
    let mut rows = Vec::new();
    scan_each(
        read_store,
        prefix_loc,
        write_store,
        image_base,
        opts,
        &ScanHooks::default(),
        &|| ScanControl::Go,
        None,
        &mut |mut file_rows| {
            rows.append(&mut file_rows);
            FileSink::Continue
        },
    )?;
    Ok(rows)
}

/// List -> read -> parse over already-resolved backends: the scan loop behind
/// [`parse_source`] and [`parse_source_stream`]. Hands each file's rows to
/// `sink` as soon as the file is parsed. Builds its own current-thread
/// runtime, so it must be called from a thread that is not inside one (the
/// dedicated parse thread).
///
/// Before each file it asks `control`: [`ScanControl::Abandon`] (or a
/// [`FileSink::Stop`] answer to a send) returns `Ok` without the end-of-scan
/// checks, because the consumer is gone; [`ScanControl::Finish`] parses no
/// more files but still runs the checks over the files parsed, because the
/// consumer waits for the verdict.
fn scan_each(
    read_store: &BlobStore,
    prefix_loc: &Loc,
    write_store: Option<&BlobStore>,
    image_base: Option<&Loc>,
    opts: &ParseOptions,
    hooks: &ScanHooks,
    control: &dyn Fn() -> ScanControl,
    consumer: Option<&mpsc::Sender<FileRowsResult>>,
    sink: &mut dyn FnMut(Vec<ParsedPage>) -> FileSink,
) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("failed to build tokio runtime for documents parse")?;

    // The listing of a large prefix can take a while: a consumer that leaves
    // meanwhile ends it, through the channel's own close signal.
    let listed = runtime.block_on(async {
        let listing = async {
            hooks.before_listing().await;
            list_docs(read_store, prefix_loc, opts, image_base).await
        };
        let abandoned = async {
            match consumer {
                Some(consumer) => consumer.closed().await,
                None => pending::<()>().await,
            }
        };
        select! {
            listed = listing => Some(listed),
            () = abandoned => None,
        }
    });
    let Some(entries) = listed else {
        return Ok(());
    };
    let entries = entries?;
    hooks.listing_done();
    let total = entries.len();

    let mut ok_files = 0usize;
    let mut writes = WriteTally::default();
    for BlobEntry {
        loc,
        rel_key: rel_path,
        ..
    } in entries
    {
        // Checked before every file, so a consumer that left or has enough
        // stops the scan here even when the files before yielded no rows.
        match control() {
            ScanControl::Go => {}
            ScanControl::Finish => break,
            ScanControl::Abandon => return Ok(()),
        }
        CURRENT_FILE.with(|current| *current.borrow_mut() = Some(rel_path.clone()));
        hooks.file_started();
        let bytes = match runtime.block_on(read_store.get(&loc, ReadOptions::follow())) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("documents: fetch failed for {}: {:#}", rel_path, e);
                continue;
            }
        };
        // Markdown and plain text are content already, so they take a path
        // that never constructs a `LiteParse` — see `super::text`. Dispatched
        // on the extension BEFORE the parser is built, because liteparse
        // cannot read these formats at all: handed one, it sniffs the bytes as
        // `PlainText`, renames the input `input.txt`, finds no conversion
        // route for that extension, and fails the file.
        let parsed = if super::text::is_text_path(&rel_path) {
            super::text::parse_text(&bytes, &rel_path, opts.retain_empty_text)
        } else {
            runtime.block_on(parse_file(
                &bytes,
                &rel_path,
                opts,
                write_store,
                &mut writes,
            ))
        };
        match parsed {
            Ok(page_rows) => {
                ok_files += 1;
                if !page_rows.is_empty() && sink(page_rows) == FileSink::Stop {
                    tracing::debug!(
                        "documents: the consumer stopped the scan after {}; the remaining files \
                         were not parsed",
                        rel_path
                    );
                    return Ok(());
                }
            }
            Err(e) => {
                tracing::warn!("documents: skipping {}: {:#}", rel_path, e);
            }
        }
    }

    hooks.end_of_scan()?;

    // Wholesale-failure guard: a non-empty listing where *every* object failed to
    // fetch/parse (e.g. credentials expired after listing) is a hard error, not a
    // silent empty result that looks like an empty corpus. An empty listing
    // (total == 0) stays a valid, currently-empty corpus.
    if total > 0 && ok_files == 0 {
        anyhow::bail!(
            "documents: all {total} matched object(s) failed to fetch/parse — treating as a \
             hard error rather than an empty result (check credentials/permissions)"
        );
    }

    // Same reasoning applied to the write side. Individual crop/page-image write
    // failures only `warn!` and drop the ref, which is invisible in the result
    // set: rows come back with `page_image_ref = NULL` exactly as if
    // `render_page_images` were off. The registration preflight covers `s3://`
    // targets at startup, but not credentials that expire mid-scan, and not a
    // local `image_store` at all — so a wholesale write failure is escalated
    // here rather than silently degrading every row.
    if writes.all_failed() {
        anyhow::bail!(
            "documents: all {} image_store write(s) failed — refusing to return rows whose \
             page_image_ref/image_refs would silently be empty (check write permissions on \
             image_store: s3:PutObject for s3://, filesystem permissions for a local path)",
            writes.attempted
        );
    }
    if writes.failed > 0 {
        tracing::warn!(
            "documents: {}/{} image_store write(s) failed; the affected rows carry no \
             page_image_ref/image_refs (individual failures logged above)",
            writes.failed,
            writes.attempted
        );
    }

    Ok(())
}

/// Validate the configured modes are satisfiable, surfacing problems at
/// registration rather than mid-scan.
///
/// OCR semantics for this build: liteparse is linked with
/// `default-features = false`, so its bundled Tesseract engine is **compiled
/// out** — OCR is only ever performed through liteparse's HTTP OCR engine
/// (`ocr_server_url`). There is therefore no `tesseract` binary involved, and
/// we do not look for one.
///
/// * `ocr = on`  — OCR is mandatory, so an `ocr_server_url` MUST be configured.
///   Missing it is a hard error here (rather than silently producing empty
///   pages mid-scan).
/// * `ocr = auto` — OCR is best-effort. With no `ocr_server_url`, no engine is
///   available, so parsing proceeds without OCR (logged); complex/scanned pages
///   simply yield whatever native text exists.
/// * `ocr = off` — never OCR.
///
/// Non-PDF inputs are converted to PDF by liteparse via LibreOffice/ImageMagick
/// at parse time; a missing converter is warned about (not fatal) so PDF-only
/// corpora still work.
pub fn preflight(opts: &ParseOptions) -> Result<()> {
    // OCR engine contract.
    match opts.ocr {
        OcrMode::On if !ocr_engine_available(opts) => {
            anyhow::bail!(
                "documents: ocr=on requires an `ocr_server_url` option (this build links \
                 liteparse without the bundled Tesseract engine, so OCR is only available via \
                 an HTTP OCR server). Set `ocr_server_url`, or use ocr=auto/off."
            );
        }
        OcrMode::Auto if !ocr_engine_available(opts) => {
            // Best-effort: no engine configured, so OCR is unavailable. Parsing
            // will proceed on native text only.
            tracing::info!(
                "documents: ocr=auto but no `ocr_server_url` configured; \
                 proceeding without OCR (native text only)"
            );
        }
        _ => {}
    }

    // Office/ODF/image conversion needs LibreOffice (and ImageMagick for some
    // image inputs). Only relevant when the globs admit non-PDF inputs. Not
    // fatal: a PDF-only directory still works when LibreOffice is absent.
    // Text is excluded as well as PDF: it is read directly and converts
    // nothing, so a text-only source must not warn about a LibreOffice it has
    // no use for.
    let needs_conversion = opts.include_globs.iter().any(|g| {
        let g = g.to_ascii_lowercase();
        !(g.ends_with(".pdf")
            || g.ends_with(".md")
            || g.ends_with(".markdown")
            || g.ends_with(".txt")
            || g == "*"
            || g == "*.*")
    });
    if needs_conversion && !tool_available("soffice") && !tool_available("libreoffice") {
        tracing::warn!(
            "documents: LibreOffice (soffice) not found; non-PDF inputs cannot be converted"
        );
    }

    Ok(())
}

/// Is `name` an executable on PATH? Used to decide whether optional converters
/// (LibreOffice/ImageMagick) are present so tests/preflight can degrade or skip.
fn tool_available(name: &str) -> bool {
    let path = match std::env::var_os("PATH") {
        Some(p) => p,
        None => return false,
    };
    std::env::split_paths(&path).any(|dir| {
        let candidate = dir.join(name);
        candidate.is_file()
    })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn parses_two_page_pdf_into_rows() {
        let opts = ParseOptions {
            recursive: true,
            include_globs: vec!["*.pdf".into()],
            image_mode: ImageMode::Off,
            image_store: None,
            ocr: OcrMode::Off,
            render_page_images: false,
            retain_empty_text: false,
            ocr_server_url: None,
        };
        let rows = parse_source("tests/fixtures/documents", &opts).unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| r.file_type == "pdf"));
        assert!(rows.iter().all(|r| !r.markdown.is_empty()));
        assert_eq!(rows[0].page, 1);
    }

    /// The direct-ingest path end to end, through the same entry point the
    /// table uses — the dispatch, the globs and the row shape together.
    ///
    /// Worth having beside the unit tests in `text.rs`: those exercise the
    /// chunker on strings, and this is the one that would fail if
    /// `parse_source_blocking` stopped routing text away from liteparse.
    #[test]
    fn markdown_and_text_are_ingested_directly_beside_pdfs() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("readme.md"), b"# Title\n\nbody text\n").unwrap();
        fs::write(dir.path().join("notes.markdown"), b"# Other\n\nmore\n").unwrap();
        fs::write(dir.path().join("log.txt"), b"plain line one\n\nline two\n").unwrap();
        fs::write(dir.path().join("empty.md"), b"").unwrap();
        fs::write(dir.path().join("whitespace.md"), b"   \n\n\t\n").unwrap();
        let opts = ParseOptions {
            include_globs: vec!["*.md".into(), "*.markdown".into(), "*.txt".into()],
            ocr: OcrMode::Off,
            ..ParseOptions::default()
        };

        let rows = parse_source(dir.path().to_str().unwrap(), &opts).unwrap();

        assert_eq!(rows.len(), 3, "one section each: {rows:#?}");
        let mut types: Vec<&str> = rows.iter().map(|r| r.file_type.as_str()).collect();
        types.sort_unstable();
        assert_eq!(types, ["md", "md", "txt"], "`.markdown` reports `md`");
        assert!(rows.iter().all(|r| r.page == 1));
        assert!(rows.iter().all(|r| r.tables_json == "[]"));
        assert!(rows.iter().all(|r| r.page_image_ref.is_none()));
        // The body is the file verbatim — nothing was reconstructed.
        let readme = rows.iter().find(|r| r.path == "readme.md").unwrap();
        assert_eq!(readme.markdown, "# Title\n\nbody text\n");

        let options = HashMap::from([
            ("include_globs".into(), "*.md,*.markdown,*.txt".into()),
            ("ocr".into(), "off".into()),
            ("retain_empty_text".into(), "true".into()),
        ]);
        let retained = parse_source(
            dir.path().to_str().unwrap(),
            &ParseOptions::from_map(Some(&options)),
        )
        .unwrap();
        assert_eq!(retained.len(), 5, "empty text must retain its catalog row");
        for path in ["empty.md", "whitespace.md"] {
            let row = retained.iter().find(|row| row.path == path).unwrap();
            assert_eq!(row.doc_id, doc_id_for(path));
            assert_eq!(row.page, 1);
            assert!(row.markdown.is_empty());
            assert_eq!(row.file_type, "md");
            assert_eq!(row.tables_json, "[]");
            assert!(row.page_image_ref.is_none());
            assert!(row.image_refs.is_empty());
        }
        assert_eq!(
            retained
                .iter()
                .find(|row| row.path == "readme.md")
                .unwrap()
                .markdown,
            readme.markdown,
            "retaining empty text must not change populated files"
        );
    }

    /// The failure this whole path exists to avoid: liteparse cannot read
    /// text, so a `.md` reaching `parse_file` fails, and with one file in the
    /// source the wholesale-failure guard makes that a hard error.
    ///
    /// Asserted from the other side — the file parses and the scan succeeds —
    /// because a test that pinned the old error would have to be deleted to
    /// make this change, rather than proving it.
    #[test]
    fn a_text_only_source_scans_successfully_where_liteparse_would_hard_error() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("only.md"), b"# One\n\njust this\n").unwrap();
        let opts = ParseOptions {
            include_globs: vec!["*.md".into()],
            ocr: OcrMode::Off,
            ..ParseOptions::default()
        };

        let rows = parse_source(dir.path().to_str().unwrap(), &opts).unwrap();
        assert_eq!(rows.len(), 1);
    }

    /// A text file that cannot be ingested is a per-file skip like any other,
    /// and — as the only file — trips the wholesale-failure guard rather than
    /// returning an empty corpus.
    #[test]
    fn a_non_utf8_text_file_is_a_skip_and_the_lone_file_hard_errors() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("latin.txt"), b"caf\xe9 notes").unwrap();
        let opts = ParseOptions {
            include_globs: vec!["*.txt".into()],
            ocr: OcrMode::Off,
            ..ParseOptions::default()
        };

        let err = parse_source(dir.path().to_str().unwrap(), &opts).unwrap_err();
        assert!(
            format!("{err:#}").contains("failed to fetch/parse"),
            "expected the wholesale-failure guard: {err:#}"
        );
    }

    /// The defaults admit text, so a caller who asks for "everything this
    /// connector reads" gets it — and `file_type_for` folds the second
    /// spelling.
    #[test]
    fn the_default_globs_admit_text_and_markdown_has_one_file_type() {
        let globs = default_globs();
        for expected in ["*.md", "*.markdown", "*.txt"] {
            assert!(globs.contains(&expected.to_string()), "{expected} missing");
        }
        assert_eq!(file_type_for(Path::new("a.markdown")), "md");
        assert_eq!(file_type_for(Path::new("a.md")), "md");
        assert_eq!(file_type_for(Path::new("a.txt")), "txt");
        assert_eq!(file_type_for(Path::new("a.pdf")), "pdf");
    }

    /// Text converts nothing, so a text-only source must not be told it needs
    /// a LibreOffice it has no use for.
    #[test]
    fn preflight_does_not_want_libreoffice_for_a_text_only_source() {
        let opts = ParseOptions {
            include_globs: vec!["*.md".into(), "*.txt".into()],
            ocr: OcrMode::Off,
            ..ParseOptions::default()
        };
        assert!(preflight(&opts).is_ok());
    }

    #[test]
    fn missing_root_fails_scan_instead_of_returning_empty() {
        // A typo'd/unreadable root should error the scan, not silently look
        // like a valid empty corpus (skardi#145 review).
        let opts = ParseOptions {
            recursive: true,
            include_globs: vec!["*.pdf".into()],
            image_mode: ImageMode::Off,
            image_store: None,
            ocr: OcrMode::Off,
            render_page_images: false,
            retain_empty_text: false,
            ocr_server_url: None,
        };
        let err = parse_source("tests/fixtures/documents/does-not-exist", &opts).unwrap_err();
        assert!(
            format!("{err:#}").contains("cannot read root directory"),
            "unexpected error: {err:#}"
        );
    }

    #[test]
    fn all_files_failing_to_parse_is_a_hard_error() {
        // Wholesale-failure guard: a non-empty listing where *every* matched file
        // fails to parse must be a hard error, not a silent empty result (which
        // would masquerade as an empty corpus). Two `.pdf` files of non-PDF
        // garbage make liteparse error on each, so total>0 && ok_files==0.
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.pdf"), b"not a real pdf at all").unwrap();
        std::fs::write(dir.path().join("b.pdf"), b"also garbage bytes").unwrap();
        let opts = ParseOptions {
            include_globs: vec!["*.pdf".into()],
            ocr: OcrMode::Off,
            ..ParseOptions::default()
        };
        let err = parse_source(dir.path().to_str().unwrap(), &opts).unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("failed to fetch/parse"),
            "expected wholesale-failure hard error, got: {msg}"
        );
    }

    #[test]
    fn ocr_requests_name_their_file() {
        let with_server = ParseOptions {
            ocr_server_url: Some("http://127.0.0.1:18070/ocr".into()),
            ..ParseOptions::default()
        };
        let cfg = config_for_file(&with_server, "batch-a/scan.pdf");
        assert_eq!(
            cfg.ocr_server_headers,
            vec![(
                OCR_DOCUMENT_HEADER.to_string(),
                doc_id_for("batch-a/scan.pdf")
            )]
        );
        // The same id the rows carry, so the service's per-file account and
        // the corpus rows can be joined.
        assert_eq!(doc_id_for("batch-a/scan.pdf").len(), 64);

        let without = config_for_file(&ParseOptions::default(), "batch-a/scan.pdf");
        assert!(without.ocr_server_headers.is_empty());
    }

    /// The public streaming form: one item per file that produced rows, then
    /// the channel closes; a source that fails as a whole ends with its error.
    #[tokio::test]
    async fn parse_source_stream_yields_each_file_then_closes() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["a.txt", "b.md"] {
            fs::write(dir.path().join(name), format!("text of {name}")).unwrap();
        }
        let mut rx = parse_source_stream(dir.path().to_str().unwrap(), &ParseOptions::default());
        let mut paths = Vec::new();
        while let Some(item) = rx.recv().await {
            let rows = item.expect("a file's rows");
            assert_eq!(rows.len(), 1);
            paths.push(rows[0].path.clone());
        }
        paths.sort();
        assert_eq!(paths, ["a.txt", "b.md"]);

        let missing = dir.path().join("missing");
        let mut rx = parse_source_stream(missing.to_str().unwrap(), &ParseOptions::default());
        assert!(rx.recv().await.expect("an item").is_err());
        assert!(rx.recv().await.is_none());
    }

    #[test]
    fn glob_match_basics() {
        assert!(glob_match("*.pdf", "a.pdf"));
        assert!(glob_match("*.pdf", "DIR.PDF"));
        assert!(!glob_match("*.pdf", "a.docx"));
        assert!(glob_match("*", "anything.xyz"));
        assert!(glob_match("foo*bar", "fooXYZbar"));
        assert!(!glob_match("foo*bar", "fooXYZ"));
    }

    #[test]
    fn glob_match_invalid_pattern_warns_and_returns_false() {
        // An unparseable glob (unclosed character class) must not panic or
        // propagate an error — it's logged and treated as a non-match.
        assert!(!glob_match("[", "anything"));
    }

    #[test]
    fn matches_globs_empty_list_matches_everything() {
        assert!(matches_globs("whatever.xyz", &[]));
    }

    #[test]
    fn from_map_defaults_and_overrides() {
        let d = ParseOptions::from_map(None);
        assert!(d.recursive);
        assert_eq!(d.ocr, OcrMode::Auto);

        let mut m = HashMap::new();
        m.insert("recursive".to_string(), "false".to_string());
        m.insert("include_globs".to_string(), "*.pdf, *.png".to_string());
        m.insert("image_mode".to_string(), "embedded".to_string());
        m.insert("ocr".to_string(), "off".to_string());
        let o = ParseOptions::from_map(Some(&m));
        assert!(!o.recursive);
        assert_eq!(
            o.include_globs,
            vec!["*.pdf".to_string(), "*.png".to_string()]
        );
        assert_eq!(o.image_mode, ImageMode::Embedded);
        assert_eq!(o.ocr, OcrMode::Off);
    }

    #[test]
    fn from_map_covers_remaining_option_keys() {
        // image_mode fallback ("placeholder" for anything not embedded/off),
        // image_store, render_page_images, ocr_server_url, and ocr="on" are
        // not exercised by `from_map_defaults_and_overrides` above.
        let mut m = HashMap::new();
        m.insert("image_mode".to_string(), "placeholder".to_string());
        m.insert("image_store".to_string(), "/tmp/store".to_string());
        m.insert("render_page_images".to_string(), "true".to_string());
        m.insert("ocr".to_string(), "on".to_string());
        m.insert(
            "ocr_server_url".to_string(),
            "http://ocr.example/ocr".to_string(),
        );
        let o = ParseOptions::from_map(Some(&m));
        assert_eq!(o.image_mode, ImageMode::Placeholder);
        assert_eq!(o.image_store, Some("/tmp/store".to_string()));
        assert!(o.render_page_images);
        assert_eq!(o.ocr, OcrMode::On);
        assert_eq!(o.ocr_server_url, Some("http://ocr.example/ocr".to_string()));

        // image_mode="off" and blank image_store/ocr_server_url values.
        let mut m2 = HashMap::new();
        m2.insert("image_mode".to_string(), "off".to_string());
        m2.insert("image_store".to_string(), "   ".to_string());
        m2.insert("ocr_server_url".to_string(), "".to_string());
        let o2 = ParseOptions::from_map(Some(&m2));
        assert_eq!(o2.image_mode, ImageMode::Off);
        assert_eq!(o2.image_store, None);
        assert_eq!(o2.ocr_server_url, None);
    }

    #[test]
    fn parse_bool_falls_back_to_default_on_unrecognized_value() {
        assert!(parse_bool("not-a-bool", true));
        assert!(!parse_bool("not-a-bool", false));
        assert!(parse_bool("YES", false));
        assert!(!parse_bool("No", true));
    }

    #[test]
    fn lp_image_mode_maps_all_variants() {
        assert_eq!(lp_image_mode(ImageMode::Embedded), LpImageMode::Embed);
        assert_eq!(
            lp_image_mode(ImageMode::Placeholder),
            LpImageMode::Placeholder
        );
        assert_eq!(lp_image_mode(ImageMode::Off), LpImageMode::Off);
    }

    #[test]
    fn image_ref_uri_and_page_image_uri_without_store() {
        // `store: None` (no image_store configured) is a distinct branch from
        // the `Some(store)` path every other test exercises.
        assert_eq!(
            image_ref_uri(None, "batch-a/catalog.pdf", "img0", "png"),
            "batch-a_catalog.pdf_img0.png"
        );
        assert_eq!(
            page_image_uri(None, "batch-a/catalog.pdf", 3),
            "batch-a_catalog.pdf_page_3.png"
        );
        // `Some(store)` with a trailing slash — trimmed, not doubled.
        assert_eq!(
            image_ref_uri(Some("/tmp/out/"), "a.pdf", "img0", "png"),
            "/tmp/out/a.pdf_img0.png"
        );
    }

    #[test]
    fn write_tally_only_escalates_on_wholesale_failure() {
        // Nothing attempted (no image_store, or nothing to write) is not a failure.
        let empty = WriteTally::default();
        assert!(!empty.all_failed());

        // Partial failure degrades those rows but must not fail the scan.
        let mut partial = WriteTally::default();
        partial.record(true);
        partial.record(false);
        assert_eq!((partial.attempted, partial.failed), (2, 1));
        assert!(
            !partial.all_failed(),
            "a partial write failure must not fail the whole scan"
        );

        // Every write failing is indistinguishable from an unconfigured
        // image_store in the rows, so it escalates.
        let mut total = WriteTally::default();
        total.record(false);
        total.record(false);
        assert!(total.all_failed());
    }

    #[tokio::test]
    async fn wholesale_image_store_write_failure_is_an_error() {
        // A read-only local `image_store` gets no preflight at all (that only
        // covers `s3://`), so this guard is the only thing standing between a
        // permission problem and every row silently losing its image refs.
        let src = tempfile::tempdir().unwrap();
        std::fs::copy(
            "tests/fixtures/documents/two_pages.pdf",
            src.path().join("a.pdf"),
        )
        .unwrap();

        let store_dir = tempfile::tempdir().unwrap();
        let store_path = store_dir.path().join("readonly");
        std::fs::create_dir(&store_path).unwrap();
        // Drop write permission so every `write_crop` fails.
        let mut perms = std::fs::metadata(&store_path).unwrap().permissions();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            perms.set_mode(0o500);
        }
        std::fs::set_permissions(&store_path, perms).unwrap();

        let opts = ParseOptions {
            recursive: false,
            include_globs: vec!["*.pdf".into()],
            image_store: Some(store_path.to_string_lossy().into_owned()),
            render_page_images: true,
            ocr: OcrMode::Off,
            ..ParseOptions::default()
        };

        let err = parse_source(src.path().to_str().unwrap(), &opts)
            .expect_err("every image_store write failing must be a hard error");
        let msg = err.to_string();
        assert!(
            msg.contains("image_store write(s) failed"),
            "unexpected error: {msg}"
        );

        // Restore permissions so the tempdir can be cleaned up.
        let mut perms = std::fs::metadata(&store_path).unwrap().permissions();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            perms.set_mode(0o700);
        }
        std::fs::set_permissions(&store_path, perms).unwrap();
    }

    #[test]
    fn s3_image_refs_round_trip_back_into_a_loc() {
        // The refs this module *writes* into `page_image_ref` / `image_refs` are
        // the same strings `llm_extract`'s image fetch later resolves. If the two
        // ever disagree, multimodal escalation silently breaks on S3 — so pin the
        // round-trip here rather than only asserting the string shape.
        let store = "s3://my-bucket/extracted";

        let page_uri = page_image_uri(Some(store), "nested/sub/report.pdf", 2);
        assert_eq!(
            page_uri,
            "s3://my-bucket/extracted/nested_sub_report.pdf_page_2.png"
        );
        assert_eq!(
            Loc::parse(&page_uri).unwrap(),
            Loc::S3 {
                bucket: "my-bucket".into(),
                key: "extracted/nested_sub_report.pdf_page_2.png".into(),
            },
            "page_image_ref must parse back to the object it was written to"
        );

        let crop_uri = image_ref_uri(Some(store), "nested/sub/report.pdf", "img0", "png");
        assert_eq!(
            Loc::parse(&crop_uri).unwrap(),
            Loc::S3 {
                bucket: "my-bucket".into(),
                key: "extracted/nested_sub_report.pdf_img0.png".into(),
            },
            "image_refs entries must parse back to the object they were written to"
        );

        // A trailing slash on the configured store must not produce a `//` key,
        // which S3 treats as a distinct (empty-named) path segment.
        let slashed = page_image_uri(Some("s3://my-bucket/extracted/"), "a.pdf", 1);
        assert_eq!(
            Loc::parse(&slashed).unwrap(),
            Loc::S3 {
                bucket: "my-bucket".into(),
                key: "extracted/a.pdf_page_1.png".into(),
            }
        );
    }

    #[tokio::test]
    async fn list_docs_filters_by_glob_and_respects_recursive() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("top.pdf"), b"x").unwrap();
        std::fs::write(dir.path().join("skip.txt"), b"x").unwrap();
        let sub = dir.path().join("sub");
        std::fs::create_dir(&sub).unwrap();
        std::fs::write(sub.join("nested.pdf"), b"x").unwrap();

        let store = BlobStore::Local;
        let prefix = Loc::Local(dir.path().to_path_buf());

        let opts = ParseOptions {
            recursive: true,
            include_globs: vec!["*.pdf".into()],
            ..ParseOptions::default()
        };
        let rels: Vec<String> = list_docs(&store, &prefix, &opts, None)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.rel_key)
            .collect();
        assert_eq!(rels, vec!["sub/nested.pdf", "top.pdf"]); // .txt filtered out

        let opts_flat = ParseOptions {
            recursive: false,
            ..opts.clone()
        };
        let rels: Vec<String> = list_docs(&store, &prefix, &opts_flat, None)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.rel_key)
            .collect();
        assert_eq!(rels, vec!["top.pdf"]);
    }

    #[tokio::test]
    async fn list_docs_excludes_image_store_prefix() {
        // A crop written under a nested image_store must not be re-ingested.
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.pdf"), b"x").unwrap();
        let crops = dir.path().join("crops");
        std::fs::create_dir(&crops).unwrap();
        std::fs::write(crops.join("a.pdf_img0.png"), b"x").unwrap();

        let store = BlobStore::Local;
        let prefix = Loc::Local(dir.path().to_path_buf());
        let image_store = Loc::Local(crops.clone());
        let opts = ParseOptions {
            recursive: true,
            include_globs: vec!["*.pdf".into(), "*.png".into()],
            ..ParseOptions::default()
        };

        // Without exclusion the crop would appear; with it, only the source doc.
        let with_excl: Vec<String> = list_docs(&store, &prefix, &opts, Some(&image_store))
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.rel_key)
            .collect();
        assert_eq!(with_excl, vec!["a.pdf"]);

        let without_excl: Vec<String> = list_docs(&store, &prefix, &opts, None)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.rel_key)
            .collect();
        assert_eq!(without_excl, vec!["a.pdf", "crops/a.pdf_img0.png"]);
    }

    #[tokio::test]
    async fn list_docs_reads_hostile_names_at_their_listed_location() {
        use super::super::HOSTILE_OBJECT_NAMES;
        use object_store::path::Path as OsPath;
        use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
        use std::sync::Arc;

        // Raw writers store each fixture name verbatim: `OsPath::parse` keeps the
        // string as-is (no percent-encoding, no Unicode normalisation). Assert
        // that explicitly so a name `parse` cannot represent fails loudly here
        // instead of being skipped.
        let mut seeded: Vec<(OsPath, Vec<u8>)> = Vec::new();
        for name in HOSTILE_OBJECT_NAMES {
            let key = format!("docs/{name}");
            let path = OsPath::parse(&key)
                .unwrap_or_else(|e| panic!("Path::parse rejects fixture name {name:?}: {e}"));
            assert_eq!(path.as_ref(), key, "Path::parse altered {name:?}");
            seeded.push((path, name.as_bytes().to_vec()));
        }
        // The shape an encoding writer (`OsPath::child` / `OsPath::from`)
        // produces: the stored key literally contains `%E5…`.
        let encoded = OsPath::from("docs/enc/团体.pdf");
        assert!(encoded.as_ref().starts_with("docs/enc/%E5"), "{encoded}");
        seeded.push((encoded.clone(), b"ENC".to_vec()));
        seeded.push((OsPath::parse("docs/plain.pdf").unwrap(), b"ASCII".to_vec()));

        let mem = Arc::new(object_store::memory::InMemory::new());
        for (key, body) in &seeded {
            mem.put(key, PutPayload::from(body.clone())).await.unwrap();
        }
        let store = BlobStore::Remote(mem as Arc<dyn ObjectStore>);
        let prefix = Loc::parse("s3://bk/docs").unwrap();
        let opts = ParseOptions {
            recursive: true,
            include_globs: vec!["*.pdf".into()],
            ..ParseOptions::default()
        };

        let entries = list_docs(&store, &prefix, &opts, None).await.unwrap();
        let mut got: Vec<(String, Vec<u8>)> = Vec::new();
        for entry in &entries {
            // The provider's fetch: the listed location, never a rebuilt name.
            let bytes = store
                .get(&entry.loc, ReadOptions::follow())
                .await
                .unwrap_or_else(|e| panic!("fetch {:?}: {e:#}", entry.rel_key));
            got.push((entry.rel_key.clone(), bytes));
        }
        got.sort();

        let mut want: Vec<(String, Vec<u8>)> = seeded
            .iter()
            .map(|(k, body)| {
                let rel = k.as_ref().strip_prefix("docs/").unwrap().to_string();
                (rel, body.clone())
            })
            .collect();
        want.sort();
        // Every name, including the NFC/NFD pair as two distinct entries.
        assert_eq!(got.len(), HOSTILE_OBJECT_NAMES.len() + 2);
        assert_eq!(got, want);
    }

    /// End to end through the provider's real scan loop (list -> read ->
    /// liteparse -> rows) over an in-memory object store: every hostile fixture
    /// name, stored under its raw key, must come out as rows whose `path` is
    /// the raw name. Before the fix every non-ASCII / `%` / `#` / `?` / `[ ]`
    /// name was listed, fetched at a re-encoded key, and skipped.
    #[test]
    fn scan_parses_hostile_names_from_an_object_store_into_rows() {
        use super::super::HOSTILE_OBJECT_NAMES;
        use object_store::path::Path as OsPath;
        use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
        use std::collections::BTreeMap;
        use std::sync::Arc;

        let pdf = std::fs::read("tests/fixtures/documents/two_pages.pdf").unwrap();
        let mem = Arc::new(object_store::memory::InMemory::new());
        let seed = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for name in HOSTILE_OBJECT_NAMES {
            let key = format!("docs/{name}");
            let path = OsPath::parse(&key)
                .unwrap_or_else(|e| panic!("Path::parse rejects fixture name {name:?}: {e}"));
            assert_eq!(path.as_ref(), key, "Path::parse altered {name:?}");
            seed.block_on(mem.put(&path, PutPayload::from(pdf.clone())))
                .unwrap();
        }
        drop(seed);

        let opts = ParseOptions {
            recursive: true,
            include_globs: vec!["*.pdf".into()],
            image_mode: ImageMode::Off,
            image_store: None,
            ocr: OcrMode::Off,
            render_page_images: false,
            retain_empty_text: false,
            ocr_server_url: None,
        };
        let store = BlobStore::Remote(mem as Arc<dyn ObjectStore>);
        let prefix = Loc::parse("s3://bk/docs").unwrap();
        let rows = scan_blocking(&store, &prefix, None, None, &opts).unwrap();

        let mut pages_by_path: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
        for row in &rows {
            assert_eq!(row.doc_id, doc_id_for(&row.path), "{:?}", row.path);
            assert_eq!(row.file_type, "pdf", "{:?}", row.path);
            assert!(!row.markdown.is_empty(), "{:?}", row.path);
            pages_by_path
                .entry(row.path.as_str())
                .or_default()
                .push(row.page);
        }
        let mut want: Vec<&str> = HOSTILE_OBJECT_NAMES.to_vec();
        want.sort_unstable();
        // Every name, raw (NFC and NFD as two documents), each fully parsed.
        assert_eq!(pages_by_path.keys().copied().collect::<Vec<_>>(), want);
        for (path, pages) in &pages_by_path {
            assert_eq!(pages, &vec![1, 2], "{path:?}");
        }
    }

    #[test]
    fn loc_is_under_matches_backends() {
        // Local nesting.
        assert!(loc_is_under(
            &Loc::Local("/root/crops/x.png".into()),
            &Loc::Local("/root/crops".into())
        ));
        assert!(!loc_is_under(
            &Loc::Local("/root/a.pdf".into()),
            &Loc::Local("/root/crops".into())
        ));
        // S3 same bucket, prefix-scoped.
        let e = |k: &str| Loc::S3 {
            bucket: "b".into(),
            key: k.into(),
        };
        assert!(loc_is_under(&e("corpus/crops/x.png"), &e("corpus/crops")));
        assert!(!loc_is_under(&e("corpus/a.pdf"), &e("corpus/crops")));
        // Different bucket / backend never overlap.
        assert!(!loc_is_under(
            &Loc::S3 {
                bucket: "b1".into(),
                key: "k".into()
            },
            &Loc::S3 {
                bucket: "b2".into(),
                key: "k".into()
            }
        ));
        assert!(!loc_is_under(&Loc::Local("/x".into()), &e("corpus")));
    }

    #[test]
    fn doc_id_is_stable_and_path_relative() {
        let a = doc_id_for("batch-a/catalog.pdf");
        let b = doc_id_for("batch-a/catalog.pdf");
        let c = doc_id_for("batch-b/catalog.pdf");
        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn tables_from_markdown_extracts_gfm_tables() {
        let md = "Intro text.\n\n\
                  | Name | Qty |\n\
                  | --- | --- |\n\
                  | Widget | 10 |\n\
                  | Gadget | 20 |\n\n\
                  Trailing prose.";
        let json = tables_from_markdown(md);
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v.as_array().unwrap().len(), 1);
        assert_eq!(v[0]["header"], serde_json::json!(["Name", "Qty"]));
        assert_eq!(v[0]["rows"][0], serde_json::json!(["Widget", "10"]));
        assert_eq!(v[0]["rows"][1], serde_json::json!(["Gadget", "20"]));
    }

    #[test]
    fn tables_from_markdown_empty_when_none() {
        assert_eq!(
            tables_from_markdown("just some prose\nno tables here"),
            "[]"
        );
    }

    #[tokio::test]
    async fn write_crop_writes_local_file() {
        let dir = tempfile::tempdir().unwrap();
        let uri = format!("{}/sub/crop_p1_0.png", dir.path().display());
        write_crop(&BlobStore::Local, &uri, b"\x89PNGfake")
            .await
            .unwrap();
        assert_eq!(std::fs::read(&uri).unwrap(), b"\x89PNGfake");
    }

    #[test]
    fn preflight_errors_when_ocr_on_without_engine() {
        // ocr=on but no ocr_server_url: this build has no bundled Tesseract, so
        // OCR is impossible. preflight must hard-fail with a clear message
        // rather than letting the scan silently produce empty pages.
        let opts = ParseOptions {
            ocr: OcrMode::On,
            ocr_server_url: None,
            ..ParseOptions::default()
        };
        let err = preflight(&opts).unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("ocr=on"), "unexpected error: {msg}");
        assert!(msg.contains("ocr_server_url"), "unexpected error: {msg}");
    }

    #[test]
    fn preflight_ok_when_ocr_on_with_engine() {
        let opts = ParseOptions {
            ocr: OcrMode::On,
            ocr_server_url: Some("http://ocr.internal:8080/ocr".into()),
            include_globs: vec!["*.pdf".into()],
            ..ParseOptions::default()
        };
        assert!(preflight(&opts).is_ok());
    }

    #[test]
    fn preflight_ok_when_ocr_auto_without_engine() {
        // auto degrades to no-OCR (best-effort), not an error.
        let opts = ParseOptions {
            ocr: OcrMode::Auto,
            ocr_server_url: None,
            include_globs: vec!["*.pdf".into()],
            ..ParseOptions::default()
        };
        assert!(preflight(&opts).is_ok());
    }

    #[test]
    fn preflight_ok_when_ocr_off() {
        let opts = ParseOptions {
            ocr: OcrMode::Off,
            include_globs: vec!["*.pdf".into()],
            ..ParseOptions::default()
        };
        assert!(preflight(&opts).is_ok());
    }

    #[test]
    fn render_page_images_sets_page_image_ref_and_writes_files() {
        // PDF page rendering uses pdfium directly (bundled with the documents
        // build), so this needs no external tools.
        let store = tempfile::tempdir().unwrap();
        let opts = ParseOptions {
            include_globs: vec!["*.pdf".into()],
            ocr: OcrMode::Off,
            render_page_images: true,
            image_store: Some(store.path().to_str().unwrap().to_string()),
            ..ParseOptions::default()
        };
        let rows = parse_source("tests/fixtures/documents", &opts).unwrap();
        assert_eq!(rows.len(), 2);
        for r in &rows {
            let uri = r
                .page_image_ref
                .as_ref()
                .expect("page_image_ref should be set when render_page_images=true");
            assert!(
                std::path::Path::new(uri).exists(),
                "rendered page image not written: {uri}"
            );
            // Written file should be a non-empty PNG.
            let bytes = std::fs::read(uri).unwrap();
            assert!(bytes.starts_with(b"\x89PNG"), "not a PNG: {uri}");
        }
    }

    #[test]
    fn render_page_images_without_store_still_sets_ref() {
        // No image_store: ref is still populated (a relative URI) but nothing is
        // written to disk.
        let opts = ParseOptions {
            include_globs: vec!["*.pdf".into()],
            ocr: OcrMode::Off,
            render_page_images: true,
            image_store: None,
            ..ParseOptions::default()
        };
        let rows = parse_source("tests/fixtures/documents", &opts).unwrap();
        assert!(rows.iter().all(|r| r.page_image_ref.is_some()));
    }

    /// `image` file_type label and that an image source is parseable when OCR is
    /// off (liteparse converts the image to a 1-page PDF via ImageMagick). Skips
    /// when the conversion tool is absent — common in minimal CI/dev envs.
    #[test]
    fn scanned_png_parses_or_skips() {
        if !libreoffice_available() && !imagemagick_available() {
            eprintln!("skipping scanned_png_parses_or_skips: no image->PDF converter found");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::copy(
            "tests/fixtures/documents/scanned.png",
            dir.path().join("scanned.png"),
        )
        .unwrap();
        let opts = ParseOptions {
            include_globs: vec!["*.png".into()],
            ocr: OcrMode::Off,
            ..ParseOptions::default()
        };
        let rows = parse_source(dir.path().to_str().unwrap(), &opts).unwrap();
        assert!(rows.iter().all(|r| r.file_type == "image"));
    }

    fn libreoffice_available() -> bool {
        tool_available("soffice") || tool_available("libreoffice")
    }

    fn imagemagick_available() -> bool {
        tool_available("magick") || tool_available("convert")
    }

    /// `.docx` with a real table → non-empty `tables_json`, against REAL
    /// liteparse output (Office is converted to PDF via LibreOffice, then
    /// parsed). Skips when LibreOffice is absent (e.g. this dev box); runs in
    /// CI images that ship it.
    #[test]
    fn docx_table_yields_tables_json_or_skips() {
        if !libreoffice_available() {
            eprintln!("skipping docx_table_yields_tables_json_or_skips: LibreOffice not found");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::copy(
            "tests/fixtures/documents/table.docx",
            dir.path().join("table.docx"),
        )
        .unwrap();
        let opts = ParseOptions {
            include_globs: vec!["*.docx".into()],
            ocr: OcrMode::Off,
            ..ParseOptions::default()
        };
        let rows = parse_source(dir.path().to_str().unwrap(), &opts).unwrap();
        assert!(!rows.is_empty(), "docx should produce at least one page");
        assert!(rows.iter().all(|r| r.file_type == "docx"));
        assert!(
            rows.iter().any(|r| r.tables_json != "[]"),
            "expected a non-empty tables_json from the docx table"
        );
    }

    /// `.xlsx` with cells → non-empty `tables_json`, against REAL liteparse
    /// output. Skips when LibreOffice is absent.
    #[test]
    fn xlsx_sheet_yields_tables_json_or_skips() {
        if !libreoffice_available() {
            eprintln!("skipping xlsx_sheet_yields_tables_json_or_skips: LibreOffice not found");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::copy(
            "tests/fixtures/documents/sheet.xlsx",
            dir.path().join("sheet.xlsx"),
        )
        .unwrap();
        let opts = ParseOptions {
            include_globs: vec!["*.xlsx".into()],
            ocr: OcrMode::Off,
            ..ParseOptions::default()
        };
        let rows = parse_source(dir.path().to_str().unwrap(), &opts).unwrap();
        assert!(!rows.is_empty(), "xlsx should produce at least one page");
        assert!(rows.iter().all(|r| r.file_type == "xlsx"));
        assert!(
            rows.iter().any(|r| r.tables_json != "[]"),
            "expected a non-empty tables_json from the xlsx sheet"
        );
    }

    /// End-to-end `image_mode=embedded`: an image converted to a 1-page PDF
    /// carries a full-page raster, which liteparse extracts; assert the crop
    /// file is actually written to the image_store. Skips without ImageMagick.
    #[test]
    fn embedded_image_mode_writes_crops_or_skips() {
        if !imagemagick_available() {
            eprintln!("skipping embedded_image_mode_writes_crops_or_skips: ImageMagick not found");
            return;
        }
        let src = tempfile::tempdir().unwrap();
        std::fs::copy(
            "tests/fixtures/documents/scanned.png",
            src.path().join("scanned.png"),
        )
        .unwrap();
        let store = tempfile::tempdir().unwrap();
        let opts = ParseOptions {
            include_globs: vec!["*.png".into()],
            ocr: OcrMode::Off,
            image_mode: ImageMode::Embedded,
            image_store: Some(store.path().to_str().unwrap().to_string()),
            ..ParseOptions::default()
        };
        let rows = parse_source(src.path().to_str().unwrap(), &opts).unwrap();
        // The converted PDF embeds the source raster; expect at least one ref,
        // and every recorded ref must correspond to a written crop file.
        let refs: Vec<&String> = rows.iter().flat_map(|r| r.image_refs.iter()).collect();
        assert!(
            !refs.is_empty(),
            "embedded mode over an image PDF should yield image_refs"
        );
        for uri in refs {
            assert!(
                std::path::Path::new(uri).exists(),
                "image crop not written: {uri}"
            );
        }
    }
}
