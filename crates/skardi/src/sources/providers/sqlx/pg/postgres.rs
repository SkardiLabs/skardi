use super::dialect::GovernedPostgresDialect;
use super::pool_cache::{PoolKey, SharedPools};
use crate::sources::DataSourceType;
use crate::sources::hierarchy::{
    CONNECT_TIMEOUT, HierarchyLevel, MAX_RETRIES, SourceLabel, build_catalog,
    parse_allowed_schemas, retry_with_timeout_budget,
};
use crate::sources::providers::sqlx::pg::knn_table_function::{PgKnnEntry, fetch_table_columns};
use crate::sources::providers::{CountSafeTable, DatasetEntry, DatasetRegistry};
use anyhow::{Context, Result};
use arrow::array::{ListArray, RecordBatch, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::Constraints;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, dml::InsertOp};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    execution_plan::{Boundedness, EmissionType},
};
use datafusion::prelude::SessionContext;
use datafusion::sql::TableReference;
use datafusion::sql::unparser::Unparser;
use datafusion_table_providers::postgres::DynPostgresConnectionPool;
use datafusion_table_providers::sql::arrow_sql_gen::statement::InsertBuilder;
use datafusion_table_providers::sql::db_connection_pool::postgrespool::PostgresConnectionPool;
use datafusion_table_providers::sql::sql_provider_datafusion::SqlTable;
use futures::{StreamExt, stream};
use secrecy::{ExposeSecret, SecretString};
use sqlx::{PgPool, Postgres, Transaction, postgres::PgPoolOptions};
use std::any::Any;
use std::collections::HashMap;
use std::env;
use std::fmt;
use std::num::NonZeroU32;
use std::sync::{Arc, LazyLock};
use std::time::Duration;
use url::{Url, form_urlencoded};

/// Read pools shared by every Postgres source in the process with the same
/// [`PoolKey`]. See [`init_postgres_pools`].
static READ_POOLS: LazyLock<SharedPools<PostgresConnectionPool>> =
    LazyLock::new(SharedPools::default);
/// sqlx (write/introspection) pools, shared the same way as [`READ_POOLS`].
static SQLX_POOLS: LazyLock<SharedPools<PgPool>> = LazyLock::new(SharedPools::default);

/// Register PostgreSQL tables or a whole database (catalog) into a DataFusion [`SessionContext`].
///
/// Single-table mode reuses datafusion-table-providers' `SqlTable` for reads and sqlx for writes
/// (INSERT/UPDATE/DELETE), fixing issues with auto-generated columns. Catalog mode registers one provider per table;
/// read-write uses one shared sqlx pool cloned per table wrapper.
///
/// # Arguments
/// * `session_ctx` - DataFusion session context to register tables into
/// * `name` - Name to register the table as
/// * `connection_string` - PostgreSQL connection string (e.g., "postgresql://host:port/db")
///   Note: Username and password should NOT be included in the connection string.
///   Use `user_env` and `pass_env` options instead.
/// * `options` - Optional configuration (e.g., table name, schema)
/// * `read_write` - If true, register as read-write table provider (allows INSERT/UPDATE/DELETE)
/// * `hierarchy_level` - [`HierarchyLevel::Table`] (default) or [`HierarchyLevel::Catalog`]
///
/// # Options
/// * `table` - Table name (required in table mode)
/// * `schema` - Schema name (default: "public")
/// * `allowed_schemas` - Comma-separated schema allow-list (catalog mode only)
/// * `governed_array_key_budget` - Measured array-overlap/unnest crossover (optional)
/// * `user_env` - Environment variable name for username (optional)
/// * `pass_env` - Environment variable name for password (optional)
///
/// PostgreSQL URL query parameters can also set `connection_pool_size` (read
/// maximum), `write_connection_pool_size` (write/introspection maximum),
/// `write_connection_idle_timeout_seconds` (how long an idle write/introspection
/// connection is kept, default 60) and `connection_init_timeout_seconds`
/// (per-attempt construction/introspection budget). Each is a positive integer.
/// Unset options preserve the pool defaults and the five-second initialization
/// budget.
///
/// Sources share pools: every source in the process with the same connection
/// target (host, port, database, credentials and URL parameters) and the same
/// access mode uses one read pool and one write/introspection pool, whatever
/// the number of tables registered on it.
pub async fn register_postgres_tables(
    session_ctx: &mut SessionContext,
    name: &str,
    connection_string: &str,
    options: Option<&HashMap<String, String>>,
    read_write: bool,
    pg_knn_registry: Option<&DatasetRegistry>,
    hierarchy_level: HierarchyLevel,
) -> Result<()> {
    let mode_str = if read_write {
        "read-write"
    } else {
        "read-only"
    };
    match hierarchy_level {
        HierarchyLevel::Catalog => {
            register_postgres_catalog(
                session_ctx,
                name,
                connection_string,
                options,
                read_write,
                pg_knn_registry,
                mode_str,
            )
            .await
        }
        HierarchyLevel::Table => {
            register_single_postgres_table(
                session_ctx,
                name,
                connection_string,
                options,
                read_write,
                pg_knn_registry,
                mode_str,
            )
            .await
        }
    }
}

/// Get both connection pools needed for a Postgres source.
///
/// Returns the read pool, write/introspection pool and per-attempt initialization
/// budget. A pooler may queue initialization behind an active transaction, so its
/// explicit budget must cover both client construction and later introspection.
///
/// Pools are shared per connection target, not built per source: before this,
/// an engine with fifty tables registered on one database held fifty read pools
/// and fifty sqlx pools against it. The key holds every resolved connection
/// parameter (host, port, database, credentials, TLS and session options, pool
/// sizes) plus the access mode, so only sources whose connections would be
/// identical share. Neither pool applies per-table session state — the schema is
/// part of each statement's table reference — so sharing cannot leak one
/// table's settings into another's queries.
async fn init_postgres_pools(
    connection_string: &str,
    options: Option<&HashMap<String, String>>,
    read_write: bool,
    label: SourceLabel<'_>,
) -> Result<(Arc<PostgresConnectionPool>, Arc<PgPool>, Option<Duration>)> {
    let settings = PostgresPoolSettings::parse(connection_string)?;
    let init_timeout = settings.init_timeout.unwrap_or(CONNECT_TIMEOUT);
    let mut pool_params = parse_connection_params(connection_string, options)?;
    let key = pool_key(&pool_params, read_write);
    // Waiting for another registration that is creating the same pool is
    // bounded by what creating it ourselves could have taken.
    let wait = init_timeout * MAX_RETRIES;
    pool_params.remove("write_connection_pool_size");
    pool_params.remove("write_connection_idle_timeout_seconds");
    pool_params.remove("connection_init_timeout_seconds");
    let mut created_read = false;
    let read_pool = READ_POOLS
        .get_or_create(key.clone(), wait, || {
            created_read = true;
            retry_with_timeout_budget(label, "read pool creation", init_timeout, || async {
                PostgresConnectionPool::new(pool_params.clone())
                    .await
                    .map_err(|e| anyhow::anyhow!(e))
            })
        })
        .await
        .with_context(|| {
            format!(
                "Failed to create PostgreSQL connection pool for '{}'",
                label.name
            )
        })?;

    // Always get the sqlx pool: needed for schema introspection (handles pgvector and other
    // custom types), and reused for writes and KNN registry population when applicable.
    let sqlx_url = build_sqlx_connection_url(connection_string, options)?;
    let mut created_sqlx = false;
    let sqlx_pool = SQLX_POOLS
        .get_or_create(key, wait, || {
            created_sqlx = true;
            retry_with_timeout_budget(label, "sqlx pool creation", init_timeout, || async {
                settings
                    .sqlx_options()
                    .connect(&sqlx_url)
                    .await
                    .map_err(|e| anyhow::anyhow!(e))
            })
        })
        .await
        .with_context(|| format!("Failed to create sqlx PgPool for '{}'", label.name))?;

    // Name the target field by field: never the password or the full DSN.
    let param = |name: &str| {
        pool_params
            .get(name)
            .map_or("", |value| value.expose_secret())
    };
    let mode = if read_write {
        "read-write"
    } else {
        "read-only"
    };
    if created_read || created_sqlx {
        tracing::info!(
            "{}: created shared PostgreSQL pools (read: {}, sqlx: {}) for host={} port={} database={} user={} mode={}; live pools in process: read={} sqlx={}",
            label,
            if created_read { "new" } else { "reused" },
            if created_sqlx { "new" } else { "reused" },
            param("host"),
            param("port"),
            param("db"),
            param("user"),
            mode,
            READ_POOLS.live_pools(),
            SQLX_POOLS.live_pools(),
        );
    } else {
        tracing::debug!(
            "{}: reusing shared PostgreSQL pools for host={} port={} database={} user={} mode={}",
            label,
            param("host"),
            param("port"),
            param("db"),
            param("user"),
            mode,
        );
    }

    Ok((read_pool, sqlx_pool, settings.init_timeout))
}

/// Defaults filled in before keying, so that spelling a default out (for
/// example `:5432`, or `connection_pool_size=10`) does not split a target from
/// sources that leave it implicit. Each matches what both pools use when the
/// parameter is absent: PostgreSQL's port, the bb8 and sqlx pool maximum, and
/// [`DEFAULT_WRITE_IDLE_TIMEOUT`]. The host is not defaulted: the read pool and
/// the sqlx pool resolve a missing host differently, so it stays as written.
const POOL_KEY_DEFAULTS: &[(&str, &str)] = &[
    ("port", "5432"),
    ("connection_pool_size", "10"),
    ("write_connection_pool_size", "10"),
    ("write_connection_idle_timeout_seconds", "60"),
];

/// The sharing key for a source's pools: every resolved connection parameter,
/// with defaults made explicit, plus the access mode. The initialization budget
/// only bounds how long construction may take and does not change what a
/// connection can do, so it does not split a target.
fn pool_key(pool_params: &HashMap<String, SecretString>, read_write: bool) -> PoolKey {
    let mut effective = pool_params.clone();
    for (name, default) in POOL_KEY_DEFAULTS {
        effective
            .entry(name.to_string())
            .or_insert_with(|| SecretString::new(default.to_string().into_boxed_str()));
    }
    PoolKey::new(&effective, &["connection_init_timeout_seconds"], read_write)
}

/// Build a [`TableProvider`] for one table and optionally register it in the KNN registry.
///
/// `knn_key` is the lookup key inserted into the registry (e.g. the DataFusion source name in
/// single-table mode, or `"catalog.schema.table"` in catalog mode).
async fn build_and_register_table(
    read_pool: &Arc<PostgresConnectionPool>,
    sqlx_pool: &Arc<PgPool>,
    schema: &str,
    table_name: &str,
    read_write: bool,
    pg_knn_registry: Option<&DatasetRegistry>,
    knn_key: &str,
    init_timeout: Option<Duration>,
    array_key_budget: Option<usize>,
) -> Result<Arc<dyn TableProvider>> {
    let table_reference = TableReference::partial(schema, table_name);
    let label = SourceLabel::new(DataSourceType::Postgres, HierarchyLevel::Table, knn_key);
    let build = || async {
        let table_provider = build_postgres_table_provider(
            read_pool,
            table_reference.clone(),
            read_write,
            sqlx_pool,
            array_key_budget,
        )
        .await?;
        if let Some(registry) = pg_knn_registry {
            register_table_in_knn_registry(
                sqlx_pool,
                registry,
                knn_key,
                schema,
                table_name,
                array_key_budget,
            )
            .await
            .with_context(|| format!("Failed to register '{}' in pg_knn registry", knn_key))?;
        }
        Ok(table_provider)
    };
    match init_timeout {
        Some(budget) => {
            retry_with_timeout_budget(label, "table introspection", budget, build).await
        }
        // Preserve the existing table-registration behavior for consumers that
        // have not opted into an initialization budget.
        None => build().await,
    }
}

/// Register one logical table (`options.table`) under `name` in the default catalog.
async fn register_single_postgres_table(
    session_ctx: &mut SessionContext,
    name: &str,
    connection_string: &str,
    options: Option<&HashMap<String, String>>,
    read_write: bool,
    pg_knn_registry: Option<&DatasetRegistry>,
    mode_str: &str,
) -> Result<()> {
    tracing::info!(
        "Registering PostgreSQL table (sqlx): {} ({})",
        name,
        mode_str,
    );

    let schema_name = options
        .and_then(|opts| opts.get("schema"))
        .map(|s| s.clone())
        .unwrap_or_else(|| "public".to_string());
    let table_name = options.and_then(|opts| opts.get("table")).ok_or_else(|| {
        anyhow::anyhow!("PostgreSQL single-table registration requires 'table' option")
    })?;

    let label = SourceLabel::new(DataSourceType::Postgres, HierarchyLevel::Table, name);
    let (read_pool, sqlx_pool, init_timeout) =
        init_postgres_pools(connection_string, options, read_write, label).await?;

    let table_provider = build_and_register_table(
        &read_pool,
        &sqlx_pool,
        &schema_name,
        table_name,
        read_write,
        pg_knn_registry,
        name,
        init_timeout,
        array_key_budget(options)?,
    )
    .await?;

    session_ctx
        .register_table(name, table_provider)
        .with_context(|| format!("Failed to register table '{}' with DataFusion", name))?;

    tracing::info!(
        "Successfully registered PostgreSQL table '{}.{}' as '{}' ({})",
        schema_name,
        table_name,
        name,
        mode_str,
    );

    Ok(())
}

/// Register an entire Postgres database (catalog) as a named DataFusion catalog.
async fn register_postgres_catalog(
    session_ctx: &mut SessionContext,
    catalog_name: &str,
    connection_string: &str,
    options: Option<&HashMap<String, String>>,
    read_write: bool,
    pg_knn_registry: Option<&DatasetRegistry>,
    mode_str: &str,
) -> Result<()> {
    tracing::info!(
        "Registering PostgreSQL catalog (sqlx): {} ({})",
        catalog_name,
        mode_str,
    );

    let label = SourceLabel::new(
        DataSourceType::Postgres,
        HierarchyLevel::Catalog,
        catalog_name,
    );
    let (read_pool, sqlx_pool, init_timeout) =
        init_postgres_pools(connection_string, options, read_write, label).await?;

    let allowed_schemas = parse_allowed_schemas(options);
    let schema_tables = retry_with_timeout_budget(
        label,
        "information_schema introspection",
        init_timeout.unwrap_or(CONNECT_TIMEOUT),
        || async { list_postgres_tables_in_catalog(&sqlx_pool, allowed_schemas.as_deref()).await },
    )
    .await
    .with_context(|| {
        format!(
            "Failed to list PostgreSQL tables for catalog-wide registration in source '{}'",
            catalog_name
        )
    })?;

    if schema_tables.is_empty() {
        tracing::warn!(
            "No tables found in PostgreSQL catalog for source '{}'",
            catalog_name
        );
    }

    let table_count = schema_tables.len();
    let array_key_budget = array_key_budget(options)?;
    let catalog_name_owned = catalog_name.to_string();
    let knn_registry = pg_knn_registry.map(Arc::clone);

    build_catalog(
        session_ctx,
        catalog_name,
        schema_tables,
        |schema, table_name| {
            let read_pool = Arc::clone(&read_pool);
            let sqlx_pool = Arc::clone(&sqlx_pool);
            let catalog_name = catalog_name_owned.clone();
            let knn_registry = knn_registry.clone();
            async move {
                let knn_key = format!("{}.{}.{}", catalog_name, schema, table_name);
                build_and_register_table(
                    &read_pool,
                    &sqlx_pool,
                    &schema,
                    &table_name,
                    read_write,
                    knn_registry.as_ref(),
                    &knn_key,
                    init_timeout,
                    array_key_budget,
                )
                .await
            }
        },
    )
    .await?;

    tracing::info!(
        "Registered PostgreSQL catalog '{}' with {} table(s) ({})",
        catalog_name,
        table_count,
        mode_str
    );

    Ok(())
}

/// Build a DataFusion [`TableProvider`] for one Postgres table.
///
/// Uses `fetch_table_columns` to build the Arrow schema from `information_schema`, mapping
/// unknown Postgres types (e.g. pgvector's `vector`) to `Utf8` instead of hard-erroring.
/// In read-write mode the provider is wrapped in [`SqlxPostgresTableProvider`].
async fn build_postgres_table_provider(
    read_pool: &Arc<PostgresConnectionPool>,
    table_reference: TableReference,
    read_write: bool,
    sqlx_pool: &Arc<PgPool>,
    array_key_budget: Option<usize>,
) -> Result<Arc<dyn TableProvider>> {
    let schema_name = table_reference
        .schema()
        .ok_or_else(|| {
            anyhow::anyhow!(
                "Table reference '{}' must include a schema",
                table_reference
            )
        })?
        .to_string();
    let table_name = table_reference.table().to_string();

    // Infer schema from information_schema so that unknown Postgres types (e.g. pgvector's
    // `vector`) are mapped to Utf8 instead of causing a hard error.
    let columns = fetch_table_columns(sqlx_pool, &schema_name, &table_name)
        .await
        .with_context(|| {
            format!(
                "Failed to infer schema for '{}.{}' from information_schema",
                schema_name, table_name
            )
        })?;

    if columns.is_empty() {
        return Err(anyhow::anyhow!(
            "No columns found for '{}.{}' in information_schema",
            schema_name,
            table_name
        ));
    }

    let schema: SchemaRef = Arc::new(Schema::new(
        columns
            .iter()
            .map(|(col, dtype)| Field::new(col.clone(), dtype.clone(), true))
            .collect::<Vec<_>>(),
    ));

    let dyn_pool: Arc<DynPostgresConnectionPool> =
        Arc::clone(read_pool) as Arc<DynPostgresConnectionPool>;
    // `SqlTable` unparses an EMPTY projection — what DataFusion asks for on an
    // ungrouped `count(*)` — as `SELECT 1`, and reports a one-column Int64
    // schema for it while the logical scan has no columns at all. The plan
    // then fails to execute with `(physical) 1 vs (logical) 0`. Wrapping here,
    // rather than inside `SqlxPostgresTableProvider`, covers BOTH
    // registrations: the read-only one returns this provider directly, and the
    // read-write one delegates its `scan` to it.
    let read_provider: Arc<dyn TableProvider> = Arc::new(CountSafeTable {
        inner: Arc::new(
            SqlTable::new_with_schema("postgres", &dyn_pool, schema, table_reference.clone())
                .with_dialect(Arc::new(GovernedPostgresDialect::new(array_key_budget))),
        ),
    });

    if !read_write {
        return Ok(read_provider);
    }

    let auto_generated_columns =
        detect_auto_generated_columns(sqlx_pool, &schema_name, &table_name).await?;

    if !auto_generated_columns.is_empty() {
        tracing::debug!(
            "Detected auto-generated columns for '{}.{}': {:?}",
            schema_name,
            table_name,
            auto_generated_columns
        );
    }

    Ok(Arc::new(SqlxPostgresTableProvider {
        read_provider,
        sqlx_pool: Arc::clone(sqlx_pool),
        table_reference,
        auto_generated_columns,
    }))
}

/// Fetch column metadata for one table and insert a [`PgKnnEntry`] into the registry.
///
/// `entry_name` is the key callers use to look up the entry (e.g. the DataFusion source name
/// in single-table mode, or `"catalog.schema.table"` in catalog mode).
async fn register_table_in_knn_registry(
    pool: &Arc<PgPool>,
    registry: &DatasetRegistry,
    entry_name: &str,
    schema_name: &str,
    table_name: &str,
    governed_array_key_budget: Option<usize>,
) -> Result<()> {
    let columns = fetch_table_columns(pool, schema_name, table_name)
        .await
        .with_context(|| {
            format!(
                "Failed to fetch columns for pg_knn registry entry '{}'",
                entry_name
            )
        })?;

    let qualified_table = format!(
        "\"{}\".\"{}\"",
        schema_name.replace('"', "\"\""),
        table_name.replace('"', "\"\"")
    );

    let entry = PgKnnEntry {
        pool: Arc::clone(pool),
        qualified_table,
        columns,
        governed_array_key_budget,
    };

    registry
        .write()
        .map_err(|e| anyhow::anyhow!("pg_knn registry lock poisoned: {}", e))?
        .insert(entry_name.to_string(), DatasetEntry::Postgres(entry));

    tracing::info!(
        "Registered '{}' in pg_knn registry for vector search",
        entry_name
    );

    Ok(())
}

// TODO: this function builds on sqlx directly, which keeps it decoupled from
// datafusion-table-providers' internal connection types. The MySQL counterpart
// (`list_mysql_tables_in_catalog`) still downcasts to an internal `MySQLConnection`.
// Upstream a typed introspection accessor so both paths can drop the coupling.
async fn list_postgres_tables_in_catalog(
    pool: &PgPool,
    allowed_schemas: Option<&[String]>,
) -> Result<Vec<(String, String)>> {
    const BASE_QUERY: &str = "SELECT table_schema, table_name
         FROM information_schema.tables
         WHERE table_type IN ('BASE TABLE', 'VIEW')
           AND table_schema NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
           AND table_schema NOT LIKE 'pg_temp_%'";

    let rows: Vec<(String, String)> = match allowed_schemas {
        Some(allowed) => {
            sqlx::query_as(&format!(
                "{BASE_QUERY} AND table_schema = ANY($1) ORDER BY table_schema, table_name"
            ))
            .bind(allowed)
            .fetch_all(pool)
            .await?
        }
        None => {
            sqlx::query_as(&format!("{BASE_QUERY} ORDER BY table_schema, table_name"))
                .fetch_all(pool)
                .await?
        }
    };
    Ok(rows)
}

// ─── SqlxPostgresTableProvider ──────────────────────────────────────────────

/// A read-write PostgreSQL table provider that delegates reads to
/// datafusion-table-providers' `SqlTable` and uses sqlx for writes.
///
/// This fixes the auto-generated column bug (datafusion-table-providers#538)
/// by excluding auto-generated columns from INSERT statements.
#[derive(Debug)]
struct SqlxPostgresTableProvider {
    /// Read provider from datafusion-table-providers (SqlTable or federated)
    read_provider: Arc<dyn TableProvider>,
    /// sqlx connection pool for write operations, shared with every source on
    /// the same target. Held as an `Arc` so the shared-pool cache can see when
    /// the last user is gone.
    sqlx_pool: Arc<PgPool>,
    /// Fully qualified table reference (schema.table)
    table_reference: TableReference,
    /// Column names that are auto-generated (SERIAL, IDENTITY, sequences)
    auto_generated_columns: Vec<String>,
}

#[async_trait]
impl TableProvider for SqlxPostgresTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.read_provider.schema()
    }

    fn table_type(&self) -> TableType {
        self.read_provider.table_type()
    }

    fn constraints(&self) -> Option<&Constraints> {
        self.read_provider.constraints()
    }

    /// Report what the read provider can express, but never `Exact`.
    ///
    /// **Why forward at all.** `TableProvider`'s default answers
    /// `Unsupported` for every filter, so a wrapper that forwards `scan`
    /// but not this one is handed an EMPTY filter slice: DataFusion keeps a
    /// `Filter` node above the scan and evaluates every predicate locally,
    /// after dragging the whole table across the wire. Reads through this
    /// provider pushed down NOTHING — not `WHERE id = 1`, nothing — while
    /// the same source registered read-only (a bare `SqlTable`, which does
    /// implement this) pushed down normally. Same source, same SQL,
    /// different plan, decided only by whether writes were enabled.
    ///
    /// **Why the verdict is clamped to `Inexact`.** This provider also
    /// implements [`TableProvider::delete_from`] and
    /// [`TableProvider::update`], and DataFusion builds their `WHERE` from
    /// the filters it hands those methods. An `Exact` verdict tells the
    /// optimizer the scan applies the predicate itself, so `PushDownFilter`
    /// REMOVES the `Filter` node — and the DML methods are then invoked
    /// with an empty filter list. Measured, on the CI fixtures:
    ///
    /// ```text
    /// UPDATE users SET email = '…' WHERE name = 'Alice Smith'
    ///   -- reaches Postgres as:
    /// UPDATE public.users SET "email" = '…'
    /// ```
    ///
    /// Every row, silently. `DELETE` degrades the same way. `Inexact` keeps
    /// the `Filter` node in the plan, so the DML planner still has the
    /// predicate to hand over, while the scan still receives the filters and
    /// still renders them into the SQL it sends — the pushdown is real, it
    /// is merely also re-checked locally, which costs a redundant pass over
    /// rows Postgres has already narrowed.
    ///
    /// This matches the rule the DynamoDB and MongoDB providers already
    /// follow for the same reason. It is a house rule for any provider that
    /// serves DML through these methods, not a Postgres quirk.
    ///
    /// **Known limitation.** Because the `Filter` node survives, a predicate
    /// that CANNOT be evaluated locally still fails here: the Postgres FTS
    /// scalars (`to_tsvector`, `websearch_to_tsquery`) are registered to
    /// error rather than return NULL, so a full-text query against a
    /// read-write registration errors even with this fix. Full-text search
    /// needs a read-only registration, which is what a serving engine uses.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        Ok(self
            .read_provider
            .supports_filters_pushdown(filters)?
            .into_iter()
            .map(|verdict| match verdict {
                TableProviderFilterPushDown::Exact => TableProviderFilterPushDown::Inexact,
                other => other,
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.read_provider
            .scan(state, projection, filters, limit)
            .await
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        op: InsertOp,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(SqlxPostgresInsertExec::new(
            Arc::clone(&self.sqlx_pool),
            self.table_reference.clone(),
            self.auto_generated_columns.clone(),
            input,
            op,
        )))
    }

    async fn delete_from(
        &self,
        _state: &dyn Session,
        filters: Vec<Expr>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let table = self.table_reference.to_quoted_string();
        let where_clause = build_where_clause(&filters)?;
        let sql = format!("DELETE FROM {table}{where_clause}");
        Ok(Arc::new(SqlxPostgresDmlExec::new(
            Arc::clone(&self.sqlx_pool),
            sql,
        )))
    }

    async fn update(
        &self,
        _state: &dyn Session,
        assignments: Vec<(String, Expr)>,
        filters: Vec<Expr>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if assignments.is_empty() {
            return Err(DataFusionError::Plan(
                "UPDATE requires at least one assignment".to_string(),
            ));
        }

        let dialect = GovernedPostgresDialect::default();
        let unparser = Unparser::new(&dialect);
        let set_clause = assignments
            .iter()
            .map(|(col, expr)| {
                let val = unparser
                    .expr_to_sql(expr)
                    .map_err(|e| {
                        DataFusionError::Plan(format!(
                            "Failed to unparse assignment expression for column '{col}': {e}"
                        ))
                    })?
                    .to_string();
                Ok(format!("{} = {val}", quote_pg_ident(col)))
            })
            .collect::<DataFusionResult<Vec<_>>>()?
            .join(", ");

        let table = self.table_reference.to_quoted_string();
        let where_clause = build_where_clause(&filters)?;
        let sql = format!("UPDATE {table} SET {set_clause}{where_clause}");
        Ok(Arc::new(SqlxPostgresDmlExec::new(
            Arc::clone(&self.sqlx_pool),
            sql,
        )))
    }
}

// ─── INSERT execution plan ──────────────────────────────────────────────────

/// An `ExecutionPlan` that collects input record batches and executes INSERT
/// statements via sqlx, excluding auto-generated columns.
struct SqlxPostgresInsertExec {
    sqlx_pool: Arc<PgPool>,
    table_reference: TableReference,
    auto_generated_columns: Vec<String>,
    input: Arc<dyn ExecutionPlan>,
    op: InsertOp,
    /// Output schema: single `count` column
    output_schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl SqlxPostgresInsertExec {
    fn new(
        sqlx_pool: Arc<PgPool>,
        table_reference: TableReference,
        auto_generated_columns: Vec<String>,
        input: Arc<dyn ExecutionPlan>,
        op: InsertOp,
    ) -> Self {
        let output_schema = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::UInt64,
            false,
        )]));
        let properties = PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&output_schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Self {
            sqlx_pool,
            table_reference,
            auto_generated_columns,
            input,
            op,
            output_schema,
            properties: Arc::new(properties),
        }
    }
}

impl fmt::Debug for SqlxPostgresInsertExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SqlxPostgresInsertExec(table={})", self.table_reference)
    }
}

impl DisplayAs for SqlxPostgresInsertExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SqlxPostgresInsertExec")
    }
}

impl ExecutionPlan for SqlxPostgresInsertExec {
    fn name(&self) -> &str {
        "SqlxPostgresInsertExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output_schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(
                "SqlxPostgresInsertExec expects exactly one child".to_string(),
            ));
        }
        Ok(Arc::new(Self::new(
            Arc::clone(&self.sqlx_pool),
            self.table_reference.clone(),
            self.auto_generated_columns.clone(),
            children.into_iter().next().expect("len == 1 checked above"),
            self.op,
        )))
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let pool = Arc::clone(&self.sqlx_pool);
        let table_ref = self.table_reference.clone();
        let auto_gen_cols = self.auto_generated_columns.clone();
        let op = self.op;
        let output_schema = Arc::clone(&self.output_schema);

        // Collect from all input partitions to handle multi-partition plans
        let input_partitions = self.input.properties().partitioning.partition_count();
        let mut input_streams: Vec<SendableRecordBatchStream> = Vec::new();
        for p in 0..input_partitions {
            input_streams.push(self.input.execute(p, Arc::clone(&context))?);
        }

        let future = async move {
            let mut total_rows: u64 = 0;

            // The input is drained before the transaction begins, up to
            // `INSERT_BUFFER_BYTES` of statements. The input may be slow: a
            // document scan yields one batch per file and runs OCR between
            // them. A transaction begun at the first batch would sit `idle in
            // transaction` through every later file's parse, holding a pooled
            // connection and any lock the destination takes on its first
            // write (skardi-cloud's corpus trigger takes a per-table advisory
            // lock until commit). Statements are built as batches arrive
            // (unsupported input is refused before anything is opened) and
            // sent in one short transaction, as the SQLite insert does. A
            // document chunk (at most 64 MiB of files) normally stays below
            // the bound, but extracted text can outgrow its source (an xlsx or
            // docx is a ZIP); an input that reaches the bound begins there and
            // streams the rest, logging that it did, so memory stays bounded.
            let bound = insert_buffer_bytes();
            let mut pending: Vec<String> = Vec::new();
            let mut pending_bytes = 0usize;
            let mut tx: Option<Transaction<'static, Postgres>> = None;
            for mut input_stream in input_streams {
                while let Some(batch_result) = input_stream.next().await {
                    let batch = batch_result?;
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    // Project out auto-generated columns
                    let filtered_batch = filter_batch_columns(&batch, &auto_gen_cols)?;
                    total_rows += filtered_batch.num_rows() as u64;
                    // Rendered in slices of rows, so one large batch never
                    // becomes one statement far past the bound.
                    for (offset, len) in row_slices(filtered_batch.num_rows()) {
                        let insert_sql =
                            build_insert_sql(&table_ref, &filtered_batch.slice(offset, len))?;
                        pending_bytes += insert_sql.len();
                        pending.push(insert_sql);
                        if pending_bytes >= bound {
                            if tx.is_none() {
                                // Once per insert. Extracted text can outgrow its
                                // source (an xlsx or docx is a ZIP), so even a
                                // document chunk can get here.
                                tracing::warn!(
                                    table = %table_ref,
                                    bound,
                                    held_bytes = pending_bytes,
                                    "postgres insert: its statements passed the buffer bound before \
                                     its input ended; the transaction is open while the rest is read \
                                     (raise {INSERT_BUFFER_BYTES_ENV} to keep it closed)"
                                );
                                tx = Some(begin_insert(&pool, &table_ref, op).await?);
                            }
                            let open = tx.as_mut().expect("the transaction was begun above");
                            send_inserts(open, &mut pending).await?;
                            pending_bytes = 0;
                        }
                    }
                }
            }

            // An append with no rows touches nothing and opens no
            // transaction; an overwrite with no rows still empties the table.
            if tx.is_none() && (!pending.is_empty() || matches!(op, InsertOp::Overwrite)) {
                tx = Some(begin_insert(&pool, &table_ref, op).await?);
            }
            if let Some(open) = tx.as_mut() {
                send_inserts(open, &mut pending).await?;
            }
            if let Some(tx) = tx {
                tx.commit().await.map_err(|e| {
                    DataFusionError::Execution(format!("Failed to commit transaction: {e}"))
                })?;
            }

            let count_array = Arc::new(UInt64Array::from(vec![total_rows]));
            RecordBatch::try_new(output_schema, vec![count_array]).map_err(DataFusionError::from)
        };

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.output_schema),
            stream::once(future),
        )))
    }
}

/// How many bytes of INSERT statements an insert holds before it begins its
/// transaction (see `SqlxPostgresInsertExec::execute`), when
/// [`INSERT_BUFFER_BYTES_ENV`] does not say otherwise.
pub const DEFAULT_INSERT_BUFFER_BYTES: usize = 128 * 1024 * 1024;

/// Engine setting for the bound above, in bytes. A host with more memory per
/// insert (an ETL worker with a 3Gi limit) can raise it if the warning the
/// insert logs on crossing it shows up.
pub const INSERT_BUFFER_BYTES_ENV: &str = "SKARDI_POSTGRES_INSERT_BUFFER_BYTES";

static INSERT_BUFFER_BYTES: LazyLock<usize> =
    LazyLock::new(|| insert_buffer_bytes_from(env::var(INSERT_BUFFER_BYTES_ENV).ok().as_deref()));

/// The bound from the setting's raw value: a positive byte count, or the
/// default (with a warning naming the bad value).
fn insert_buffer_bytes_from(raw: Option<&str>) -> usize {
    match raw.map(str::trim) {
        None | Some("") => DEFAULT_INSERT_BUFFER_BYTES,
        Some(raw) => match raw.parse::<usize>() {
            Ok(bytes) if bytes > 0 => bytes,
            _ => {
                tracing::warn!(
                    "{INSERT_BUFFER_BYTES_ENV}={raw:?} is not a positive byte count; using {DEFAULT_INSERT_BUFFER_BYTES}"
                );
                DEFAULT_INSERT_BUFFER_BYTES
            }
        },
    }
}

/// The bound in force: small in tests, so one can cross it.
fn insert_buffer_bytes() -> usize {
    if cfg!(test) {
        4 * 1024
    } else {
        *INSERT_BUFFER_BYTES
    }
}

/// The most rows one INSERT statement carries: a batch is rendered in slices
/// of this many rows, so its statements stay near the buffer bound's scale
/// even when the batch itself is far larger. One row larger than the bound
/// is still one statement.
const INSERT_SLICE_ROWS: usize = 1024;

/// `(offset, len)` of each slice of `rows` rows, at most [`INSERT_SLICE_ROWS`]
/// long.
fn row_slices(rows: usize) -> impl Iterator<Item = (usize, usize)> {
    (0..rows)
        .step_by(INSERT_SLICE_ROWS)
        .map(move |offset| (offset, INSERT_SLICE_ROWS.min(rows - offset)))
}

/// Send and drop the pending statements inside `tx`.
async fn send_inserts(
    tx: &mut Transaction<'static, Postgres>,
    pending: &mut Vec<String>,
) -> DataFusionResult<()> {
    for insert_sql in pending.drain(..) {
        sqlx::query(&insert_sql)
            .execute(&mut **tx)
            .await
            .map_err(|e| DataFusionError::Execution(format!("Failed to execute INSERT: {e}")))?;
    }
    Ok(())
}

/// Begin the insert's transaction; an overwrite empties the table inside it.
async fn begin_insert(
    pool: &PgPool,
    table_ref: &TableReference,
    op: InsertOp,
) -> DataFusionResult<Transaction<'static, Postgres>> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| DataFusionError::Execution(format!("Failed to begin transaction: {e}")))?;
    if matches!(op, InsertOp::Overwrite) {
        let delete_sql = format!("DELETE FROM {}", table_ref.to_quoted_string());
        sqlx::query(&delete_sql)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                DataFusionError::Execution(format!(
                    "Failed to delete existing data for overwrite: {e}"
                ))
            })?;
    }
    Ok(tx)
}

/// The upstream primitive-list builder replaces NULL children with their
/// storage values, while its reader cannot decode them. Refuse that unsupported
/// input before building SQL instead of silently inserting a zero.
fn build_insert_sql(table: &TableReference, batch: &RecordBatch) -> DataFusionResult<String> {
    for (index, column) in batch.columns().iter().enumerate() {
        if !matches!(column.data_type(), DataType::List(child) if child.data_type() == &DataType::Int64)
        {
            continue;
        }
        let lists = column.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
            DataFusionError::Internal("bigint list column has no ListArray".into())
        })?;
        // Iterate logical list rows: slices may retain unrelated NULL children
        // outside their offsets, and an outer NULL is a supported SQL NULL.
        if lists.iter().flatten().any(|values| values.null_count() > 0) {
            return Err(DataFusionError::NotImplemented(format!(
                "PostgreSQL bigint[] INSERT does not support NULL elements (column {})",
                batch.schema().field(index).name()
            )));
        }
    }
    let batches = vec![batch.clone()];
    InsertBuilder::new(table, &batches)
        .build_postgres(None)
        .map_err(|e| DataFusionError::Execution(format!("Failed to build INSERT statement: {e}")))
}

/// Project out auto-generated columns from a RecordBatch.
fn filter_batch_columns(
    batch: &RecordBatch,
    auto_generated_columns: &[String],
) -> DataFusionResult<RecordBatch> {
    if auto_generated_columns.is_empty() {
        return Ok(batch.clone());
    }

    let schema = batch.schema();
    let indices: Vec<usize> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| !auto_generated_columns.contains(f.name()))
        .map(|(i, _)| i)
        .collect();

    batch.project(&indices).map_err(DataFusionError::from)
}

// ─── DML execution plan (DELETE / UPDATE) ───────────────────────────────────

/// A leaf `ExecutionPlan` that executes a pre-built Postgres DML statement
/// via sqlx and returns a single row `{ count: u64 }` with affected rows.
struct SqlxPostgresDmlExec {
    sqlx_pool: Arc<PgPool>,
    sql: String,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl SqlxPostgresDmlExec {
    fn new(sqlx_pool: Arc<PgPool>, sql: String) -> Self {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "count",
            DataType::UInt64,
            false,
        )]));
        let properties = PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Self {
            sqlx_pool,
            sql,
            schema,
            properties: Arc::new(properties),
        }
    }
}

impl fmt::Debug for SqlxPostgresDmlExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SqlxPostgresDmlExec(sql={})", self.sql)
    }
}

impl DisplayAs for SqlxPostgresDmlExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SqlxPostgresDmlExec")
    }
}

impl ExecutionPlan for SqlxPostgresDmlExec {
    fn name(&self) -> &str {
        "SqlxPostgresDmlExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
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
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let pool = Arc::clone(&self.sqlx_pool);
        let sql = self.sql.clone();
        let schema = Arc::clone(&self.schema);

        let future = async move {
            let result = sqlx::query(&sql).execute(&*pool).await.map_err(|e| {
                DataFusionError::Execution(format!("Postgres DML execute error: {e}"))
            })?;
            let rows_affected = result.rows_affected();
            let count_array = Arc::new(UInt64Array::from(vec![rows_affected]));
            RecordBatch::try_new(Arc::clone(&schema), vec![count_array])
                .map_err(DataFusionError::from)
        };

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream::once(future),
        )))
    }
}

// ─── SQL helpers ────────────────────────────────────────────────────────────

/// Builds a ` WHERE expr1 AND expr2 ...` clause from DataFusion filter expressions.
/// Returns an empty string when `filters` is empty.
fn build_where_clause(filters: &[Expr]) -> DataFusionResult<String> {
    if filters.is_empty() {
        return Ok(String::new());
    }
    let dialect = GovernedPostgresDialect::default();
    let unparser = Unparser::new(&dialect);
    let parts = filters
        .iter()
        .map(|e| {
            unparser.expr_to_sql(e).map(|s| s.to_string()).map_err(|e| {
                DataFusionError::Plan(format!("Failed to unparse filter expression: {e}"))
            })
        })
        .collect::<DataFusionResult<Vec<_>>>()?;
    Ok(format!(" WHERE {}", parts.join(" AND ")))
}

/// No guessed crossover: callers opt in with their measured GIN key budget.
fn array_key_budget(options: Option<&HashMap<String, String>>) -> Result<Option<usize>> {
    options
        .and_then(|options| options.get("governed_array_key_budget"))
        .map(|value| {
            value
                .parse::<usize>()
                .context("PostgreSQL governed_array_key_budget must be a non-negative integer")
        })
        .transpose()
}

/// Quotes a PostgreSQL identifier with double quotes, escaping embedded double-quotes.
fn quote_pg_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

// ─── Connection helpers ─────────────────────────────────────────────────────

const ENGINE_POOL_PARAMETERS: &[&str] = &[
    "connection_pool_size",
    "write_connection_pool_size",
    "write_connection_idle_timeout_seconds",
    "connection_init_timeout_seconds",
];

/// How long an idle write/introspection connection is kept before it is
/// closed. Pools are shared per target and keep no minimum, so a quiet engine
/// holds no connections once this elapses.
const DEFAULT_WRITE_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Default)]
struct PostgresPoolSettings {
    write_max: Option<NonZeroU32>,
    write_idle_timeout: Option<Duration>,
    init_timeout: Option<Duration>,
}

impl PostgresPoolSettings {
    fn parse(connection_string: &str) -> Result<Self> {
        let url = Url::parse(connection_string).context("Invalid PostgreSQL connection string")?;
        let mut settings = Self::default();
        for (key, value) in url.query_pairs() {
            if !ENGINE_POOL_PARAMETERS.contains(&key.as_ref()) {
                continue;
            }
            // Refuse zero before bb8/sqlx builders can panic or create a pool
            // that cannot ever serve a request. Do not include values or DSNs
            // in option validation errors: they may carry credentials.
            let value = value
                .parse::<NonZeroU32>()
                .with_context(|| format!("PostgreSQL option '{key}' must be a positive integer"))?;
            match key.as_ref() {
                "write_connection_pool_size" => settings.write_max = Some(value),
                "write_connection_idle_timeout_seconds" => {
                    settings.write_idle_timeout = Some(Duration::from_secs(u64::from(value.get())));
                }
                "connection_init_timeout_seconds" => {
                    settings.init_timeout = Some(Duration::from_secs(u64::from(value.get())));
                }
                _ => {}
            }
        }
        Ok(settings)
    }

    /// `max_connections`, `acquire_timeout` and `max_lifetime` keep sqlx's
    /// defaults (10, 30 s, 30 min) unless configured; idle connections are
    /// reaped after [`DEFAULT_WRITE_IDLE_TIMEOUT`] instead of sqlx's 10 minutes.
    fn sqlx_options(&self) -> PgPoolOptions {
        let options = PgPoolOptions::new().min_connections(0).idle_timeout(
            self.write_idle_timeout
                .unwrap_or(DEFAULT_WRITE_IDLE_TIMEOUT),
        );
        match self.write_max {
            Some(maximum) => options.max_connections(maximum.get()),
            None => options,
        }
    }
}

/// Build a sqlx-compatible connection URL from the same parameters used by the
/// existing provider. Credentials come from environment variables only.
fn build_sqlx_connection_url(
    connection_string: &str,
    options: Option<&HashMap<String, String>>,
) -> Result<String> {
    let url = Url::parse(connection_string)
        .with_context(|| format!("Invalid PostgreSQL connection string: {connection_string}"))?;

    let host = url.host_str().unwrap_or("localhost");
    let port = url.port().unwrap_or(5432);
    let db = url.path().trim_start_matches('/');

    let user = options
        .and_then(|o| o.get("user_env"))
        .map(|env_key| {
            std::env::var(env_key).with_context(|| {
                format!("Environment variable '{env_key}' not found for PostgreSQL user")
            })
        })
        .transpose()?;

    let pass = options
        .and_then(|o| o.get("pass_env"))
        .map(|env_key| {
            std::env::var(env_key).with_context(|| {
                format!("Environment variable '{env_key}' not found for PostgreSQL password")
            })
        })
        .transpose()?;

    let mut result = String::from("postgres://");
    if let Some(u) = &user {
        result.push_str(
            &percent_encoding::utf8_percent_encode(u, percent_encoding::NON_ALPHANUMERIC)
                .to_string(),
        );
        if let Some(p) = &pass {
            result.push(':');
            result.push_str(
                &percent_encoding::utf8_percent_encode(p, percent_encoding::NON_ALPHANUMERIC)
                    .to_string(),
            );
        }
        result.push('@');
    }
    result.push_str(&format!("{host}:{port}/{db}"));

    // Engine controls are not PostgreSQL connection options. Keep them out of
    // sqlx rather than relying on its handling of unknown URL parameters.
    let query = form_urlencoded::Serializer::new(String::new())
        .extend_pairs(
            url.query_pairs()
                .filter(|(key, _)| !ENGINE_POOL_PARAMETERS.contains(&key.as_ref())),
        )
        .finish();
    if !query.is_empty() {
        result.push('?');
        result.push_str(&query);
    }

    Ok(result)
}

/// Parse PostgreSQL connection string into parameters for PostgresConnectionPool.
/// Same logic as the existing postgres provider.
fn parse_connection_params(
    connection_string: &str,
    options: Option<&HashMap<String, String>>,
) -> Result<HashMap<String, SecretString>> {
    let url = Url::parse(connection_string).with_context(|| {
        format!(
            "Invalid PostgreSQL connection string: {}",
            connection_string
        )
    })?;

    let mut params: HashMap<String, SecretString> = HashMap::new();

    if let Some(host) = url.host_str() {
        params.insert(
            "host".to_string(),
            SecretString::new(host.to_string().into_boxed_str()),
        );
    }

    if let Some(port) = url.port() {
        params.insert(
            "port".to_string(),
            SecretString::new(port.to_string().into_boxed_str()),
        );
    }

    if let Some(opts) = options {
        if let Some(user_env) = opts.get("user_env") {
            let username = std::env::var(user_env).with_context(|| {
                format!(
                    "Environment variable '{}' not found for PostgreSQL user",
                    user_env
                )
            })?;
            params.insert(
                "user".to_string(),
                SecretString::new(username.into_boxed_str()),
            );
        }

        if let Some(pass_env) = opts.get("pass_env") {
            let password = std::env::var(pass_env).with_context(|| {
                format!(
                    "Environment variable '{}' not found for PostgreSQL password",
                    pass_env
                )
            })?;
            params.insert(
                "pass".to_string(),
                SecretString::new(password.into_boxed_str()),
            );
        }
    }

    let db_name = url.path().trim_start_matches('/');
    if !db_name.is_empty() {
        params.insert(
            "db".to_string(),
            SecretString::new(db_name.to_string().into_boxed_str()),
        );
    }

    for (key, value) in url.query_pairs() {
        params.insert(
            key.to_string(),
            SecretString::new(value.to_string().into_boxed_str()),
        );
    }

    Ok(params)
}

/// Query information_schema to detect auto-generated columns (SERIAL, IDENTITY, sequences).
async fn detect_auto_generated_columns(
    pool: &PgPool,
    schema_name: &str,
    table_name: &str,
) -> Result<Vec<String>> {
    let rows: Vec<(String,)> = sqlx::query_as(
        "SELECT column_name FROM information_schema.columns \
         WHERE table_schema = $1 AND table_name = $2 \
         AND (is_identity = 'YES' OR column_default LIKE 'nextval%')",
    )
    .bind(schema_name)
    .bind(table_name)
    .fetch_all(pool)
    .await
    .with_context(|| {
        format!("Failed to detect auto-generated columns for '{schema_name}.{table_name}'")
    })?;

    Ok(rows.into_iter().map(|r| r.0).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sources::providers::sqlx::pg::{
        fts_exec::PgFtsExec, knn_exec::PgKnnExec, register_pg_fts_udfs, register_pg_fts_udtf,
        register_pg_knn_udtf,
    };
    use arrow::array::{
        Array, BooleanArray, Float64Array, Int16Array, Int32Array, Int64Array, ListArray,
        StringArray,
    };
    use arrow::datatypes::Int64Type;
    use datafusion::common::Column;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::logical_expr::{Operator, TableProviderFilterPushDown};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::{collect, displayable};
    use secrecy::ExposeSecret;
    use sqlx::postgres::PgPoolOptions;
    use std::process;
    use std::sync::{Mutex, RwLock};
    use tokio::sync::oneshot;
    use tokio::{task, time};

    // ─── build_sqlx_connection_url tests ────────────────────────────────

    #[test]
    fn test_build_sqlx_connection_url_basic() {
        let url = build_sqlx_connection_url("postgresql://localhost:5432/mydb", None).unwrap();
        assert_eq!(url, "postgres://localhost:5432/mydb");
    }

    #[test]
    fn test_build_sqlx_connection_url_with_query_params() {
        let url = build_sqlx_connection_url(
            "postgresql://localhost:5432/mydb?sslmode=require&connection_pool_size=2&write_connection_pool_size=2&write_connection_idle_timeout_seconds=15&connection_init_timeout_seconds=30",
            None,
        )
        .unwrap();
        assert_eq!(url, "postgres://localhost:5432/mydb?sslmode=require");
    }

    #[test]
    fn postgres_pool_controls_preserve_defaults_and_refuse_invalid_budgets() {
        let defaults = PostgresPoolSettings::parse("postgres://localhost/db").unwrap();
        assert_eq!(defaults.sqlx_options().get_max_connections(), 10);
        assert_eq!(defaults.sqlx_options().get_min_connections(), 0);
        assert_eq!(
            defaults.sqlx_options().get_idle_timeout(),
            Some(Duration::from_secs(60))
        );
        assert_eq!(
            defaults.sqlx_options().get_acquire_timeout(),
            Duration::from_secs(30)
        );
        // The pool key fills in these defaults; they must match the pools'.
        let key_default = |name: &str| {
            POOL_KEY_DEFAULTS
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.parse::<u64>().unwrap())
                .unwrap()
        };
        assert_eq!(
            key_default("write_connection_pool_size"),
            u64::from(defaults.sqlx_options().get_max_connections())
        );
        assert_eq!(
            key_default("write_connection_idle_timeout_seconds"),
            DEFAULT_WRITE_IDLE_TIMEOUT.as_secs()
        );
        assert_eq!(defaults.init_timeout, None);
        let configured = PostgresPoolSettings::parse(
            "postgres://localhost/db?connection_pool_size=2&write_connection_pool_size=2&write_connection_idle_timeout_seconds=15&connection_init_timeout_seconds=30",
        )
        .unwrap();
        assert_eq!(configured.sqlx_options().get_max_connections(), 2);
        assert_eq!(
            configured.sqlx_options().get_idle_timeout(),
            Some(Duration::from_secs(15))
        );
        assert_eq!(configured.init_timeout, Some(Duration::from_secs(30)));
        for key in ENGINE_POOL_PARAMETERS {
            for invalid in ["0", "-1", "not-an-integer", "4294967296"] {
                let dsn = format!("postgres://localhost/db?{key}={invalid}");
                assert!(
                    PostgresPoolSettings::parse(&dsn).is_err(),
                    "invalid {key} must fail before opening a database connection"
                );
            }
        }
    }

    // ─── pool sharing key ───────────────────────────────────────────────

    /// The key `init_postgres_pools` would use for this registration.
    fn key_for(dsn: &str, options: &[(&str, &str)], read_write: bool) -> PoolKey {
        let options: HashMap<String, String> = options
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        pool_key(
            &parse_connection_params(dsn, Some(&options)).unwrap(),
            read_write,
        )
    }

    /// Every table registered on one database with one credential maps to one
    /// key, so all of them get the same pools; anything that changes what a
    /// connection can do maps to a different key.
    #[test]
    fn pool_key_is_per_connection_target_not_per_table() {
        unsafe {
            std::env::set_var("TEST_POOL_KEY_USER_A", "reader");
            std::env::set_var("TEST_POOL_KEY_USER_B", "writer");
            std::env::set_var("TEST_POOL_KEY_PASS_A", "secret-a");
            std::env::set_var("TEST_POOL_KEY_PASS_B", "secret-b");
        }
        let dsn = "postgresql://db.internal:5432/app?sslmode=require";
        let creds = [
            ("user_env", "TEST_POOL_KEY_USER_A"),
            ("pass_env", "TEST_POOL_KEY_PASS_A"),
        ];
        let with = |extra: &[(&'static str, &'static str)]| {
            let mut options = creds.to_vec();
            options.extend_from_slice(extra);
            options
        };
        let base = key_for(dsn, &with(&[("table", "okf_documents")]), false);

        for same in [
            key_for(dsn, &with(&[("table", "okf_chunks")]), false),
            key_for(
                dsn,
                &with(&[("table", "items"), ("schema", "tenant_7")]),
                false,
            ),
            key_for(
                dsn,
                &with(&[("table", "items"), ("governed_array_key_budget", "64")]),
                false,
            ),
            key_for(
                "postgresql://db.internal:5432/app?sslmode=require&connection_init_timeout_seconds=30",
                &with(&[("table", "okf_documents")]),
                false,
            ),
            // Defaults spelled out are the same target as defaults left implicit.
            key_for(
                "postgresql://db.internal/app?sslmode=require&connection_pool_size=10&write_connection_pool_size=10&write_connection_idle_timeout_seconds=60",
                &with(&[("table", "okf_documents")]),
                false,
            ),
        ] {
            assert!(same == base, "tables on one target must share pools");
        }

        let user_b = [
            ("user_env", "TEST_POOL_KEY_USER_B"),
            ("pass_env", "TEST_POOL_KEY_PASS_A"),
            ("table", "okf_documents"),
        ];
        let pass_b = [
            ("user_env", "TEST_POOL_KEY_USER_A"),
            ("pass_env", "TEST_POOL_KEY_PASS_B"),
            ("table", "okf_documents"),
        ];
        let table = with(&[("table", "okf_documents")]);
        for (what, other) in [
            ("user", key_for(dsn, &user_b, false)),
            ("password", key_for(dsn, &pass_b, false)),
            (
                "database",
                key_for(
                    "postgresql://db.internal:5432/other?sslmode=require",
                    &table,
                    false,
                ),
            ),
            (
                "host",
                key_for(
                    "postgresql://db2.internal:5432/app?sslmode=require",
                    &table,
                    false,
                ),
            ),
            (
                "port",
                key_for(
                    "postgresql://db.internal:6432/app?sslmode=require",
                    &table,
                    false,
                ),
            ),
            (
                "TLS mode",
                key_for(
                    "postgresql://db.internal:5432/app?sslmode=disable",
                    &table,
                    false,
                ),
            ),
            (
                "session option",
                key_for(
                    "postgresql://db.internal:5432/app?sslmode=require&application_name=etl",
                    &table,
                    false,
                ),
            ),
            (
                "pool size",
                key_for(
                    "postgresql://db.internal:5432/app?sslmode=require&connection_pool_size=2",
                    &table,
                    false,
                ),
            ),
            ("access mode", key_for(dsn, &table, true)),
        ] {
            assert!(other != base, "a different {what} must not share pools");
        }

        unsafe {
            std::env::remove_var("TEST_POOL_KEY_USER_A");
            std::env::remove_var("TEST_POOL_KEY_USER_B");
            std::env::remove_var("TEST_POOL_KEY_PASS_A");
            std::env::remove_var("TEST_POOL_KEY_PASS_B");
        }
    }

    #[test]
    fn test_build_sqlx_connection_url_with_env_credentials() {
        unsafe {
            std::env::set_var("TEST_SQLX_PG_USER", "testuser");
            std::env::set_var("TEST_SQLX_PG_PASS", "testpass");
        }
        let mut options = HashMap::new();
        options.insert("user_env".to_string(), "TEST_SQLX_PG_USER".to_string());
        options.insert("pass_env".to_string(), "TEST_SQLX_PG_PASS".to_string());

        let url =
            build_sqlx_connection_url("postgresql://localhost:5432/mydb", Some(&options)).unwrap();
        assert_eq!(url, "postgres://testuser:testpass@localhost:5432/mydb");

        unsafe {
            std::env::remove_var("TEST_SQLX_PG_USER");
            std::env::remove_var("TEST_SQLX_PG_PASS");
        }
    }

    #[test]
    fn test_build_sqlx_connection_url_special_chars_in_password() {
        unsafe {
            std::env::set_var("TEST_SQLX_PG_USER2", "user@domain");
            std::env::set_var("TEST_SQLX_PG_PASS2", "p@ss:w0rd/special");
        }
        let mut options = HashMap::new();
        options.insert("user_env".to_string(), "TEST_SQLX_PG_USER2".to_string());
        options.insert("pass_env".to_string(), "TEST_SQLX_PG_PASS2".to_string());

        let url =
            build_sqlx_connection_url("postgresql://localhost:5432/mydb", Some(&options)).unwrap();
        // Special chars should be percent-encoded
        assert!(url.contains("user%40domain"));
        assert!(url.contains("p%40ss%3Aw0rd%2Fspecial"));

        unsafe {
            std::env::remove_var("TEST_SQLX_PG_USER2");
            std::env::remove_var("TEST_SQLX_PG_PASS2");
        }
    }

    #[test]
    fn test_build_sqlx_connection_url_missing_env() {
        let mut options = HashMap::new();
        options.insert("user_env".to_string(), "NONEXISTENT_SQLX_VAR".to_string());

        let result = build_sqlx_connection_url("postgresql://localhost:5432/mydb", Some(&options));
        assert!(result.is_err());
    }

    #[test]
    fn test_build_sqlx_connection_url_default_port() {
        let url = build_sqlx_connection_url("postgresql://myhost/mydb", None).unwrap();
        assert_eq!(url, "postgres://myhost:5432/mydb");
    }

    #[test]
    fn test_build_sqlx_connection_url_invalid() {
        let result = build_sqlx_connection_url("not-a-valid-url", None);
        assert!(result.is_err());
    }

    // ─── parse_connection_params tests ──────────────────────────────────

    #[test]
    fn test_parse_connection_params_basic() {
        let params = parse_connection_params("postgresql://localhost:5432/mydb", None).unwrap();
        assert!(params.contains_key("host"));
        assert!(params.contains_key("port"));
        assert!(params.contains_key("db"));
    }

    #[test]
    fn test_parse_connection_params_no_password() {
        let params = parse_connection_params("postgresql://localhost:5432/mydb", None).unwrap();
        assert!(params.contains_key("host"));
        assert!(!params.contains_key("user"));
        assert!(!params.contains_key("pass"));
    }

    #[test]
    fn test_parse_connection_params_with_query_params() {
        let params = parse_connection_params(
            "postgresql://localhost:5432/db?sslmode=require&connect_timeout=10",
            None,
        )
        .unwrap();
        assert!(params.contains_key("sslmode"));
        assert!(params.contains_key("connect_timeout"));
    }

    #[test]
    fn test_parse_connection_params_invalid() {
        let result = parse_connection_params("not-a-valid-url", None);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_connection_params_with_env_credentials() {
        unsafe {
            std::env::set_var("TEST_SQLX_PARSE_USER", "envuser");
            std::env::set_var("TEST_SQLX_PARSE_PASS", "envpass");
        }
        let mut options = HashMap::new();
        options.insert("user_env".to_string(), "TEST_SQLX_PARSE_USER".to_string());
        options.insert("pass_env".to_string(), "TEST_SQLX_PARSE_PASS".to_string());

        let params =
            parse_connection_params("postgresql://localhost:5432/mydb", Some(&options)).unwrap();

        assert_eq!(params.get("user").unwrap().expose_secret(), "envuser");
        assert_eq!(params.get("pass").unwrap().expose_secret(), "envpass");

        unsafe {
            std::env::remove_var("TEST_SQLX_PARSE_USER");
            std::env::remove_var("TEST_SQLX_PARSE_PASS");
        }
    }

    #[test]
    fn test_parse_connection_params_missing_env_var() {
        let mut options = HashMap::new();
        options.insert(
            "user_env".to_string(),
            "NONEXISTENT_SQLX_PARSE_VAR".to_string(),
        );

        let result = parse_connection_params("postgresql://localhost:5432/mydb", Some(&options));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Environment variable 'NONEXISTENT_SQLX_PARSE_VAR' not found")
        );
    }

    // ─── table/schema option tests ──────────────────────────────────────

    #[test]
    fn test_table_option_extraction() {
        let mut options: HashMap<String, String> = HashMap::new();
        options.insert("table".to_string(), "users".to_string());

        let table_name = options.get("table").unwrap();
        assert_eq!(table_name, "users");
    }

    #[test]
    fn test_schema_option_default() {
        let options: HashMap<String, String> = HashMap::new();
        let schema_name = options
            .get("schema")
            .map(|s| s.clone())
            .unwrap_or_else(|| "public".to_string());

        assert_eq!(schema_name, "public");
    }

    #[test]
    fn test_schema_option_custom() {
        let mut options: HashMap<String, String> = HashMap::new();
        options.insert("schema".to_string(), "custom_schema".to_string());

        let schema_name = options
            .get("schema")
            .map(|s| s.clone())
            .unwrap_or_else(|| "public".to_string());

        assert_eq!(schema_name, "custom_schema");
    }

    #[test]
    fn test_table_reference_creation() {
        let schema = "public";
        let table = "users";
        let reference = TableReference::partial(schema, table);
        assert_eq!(reference.to_string(), "public.users");
    }

    #[test]
    fn test_missing_table_option() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let mut session_ctx = SessionContext::new();
            let result = register_postgres_tables(
                &mut session_ctx,
                "test_table",
                "postgresql://localhost:5432/db",
                None,
                false,
                None,
                HierarchyLevel::default(),
            )
            .await;

            assert!(result.is_err());
            let error_msg = result.unwrap_err().to_string();
            assert!(error_msg.contains("requires 'table' option"));
        });
    }

    // ─── SQL helper tests ───────────────────────────────────────────────

    #[test]
    fn test_build_where_clause_empty() {
        let clause = build_where_clause(&[]).unwrap();
        assert_eq!(clause, "");
    }

    #[test]
    fn test_build_where_clause_single_filter() {
        let filter = Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr {
            left: Box::new(Expr::Column(Column::new_unqualified("id"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                datafusion::common::ScalarValue::Int64(Some(42)),
                None,
            )),
        });
        let clause = build_where_clause(&[filter]).unwrap();
        assert!(clause.starts_with(" WHERE "));
        assert!(clause.contains("id"));
        assert!(clause.contains("42"));
    }

    #[test]
    fn test_build_where_clause_multiple_filters() {
        let filter1 = Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr {
            left: Box::new(Expr::Column(Column::new_unqualified("age"))),
            op: Operator::Gt,
            right: Box::new(Expr::Literal(
                datafusion::common::ScalarValue::Int64(Some(18)),
                None,
            )),
        });
        let filter2 = Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr {
            left: Box::new(Expr::Column(Column::new_unqualified("active"))),
            op: Operator::Eq,
            right: Box::new(Expr::Literal(
                datafusion::common::ScalarValue::Boolean(Some(true)),
                None,
            )),
        });
        let clause = build_where_clause(&[filter1, filter2]).unwrap();
        assert!(clause.starts_with(" WHERE "));
        assert!(clause.contains(" AND "));
    }

    #[test]
    fn test_quote_pg_ident() {
        assert_eq!(quote_pg_ident("name"), "\"name\"");
        assert_eq!(quote_pg_ident("my\"col"), "\"my\"\"col\"");
    }

    #[test]
    fn test_quote_pg_ident_reserved_word() {
        assert_eq!(quote_pg_ident("select"), "\"select\"");
        assert_eq!(quote_pg_ident("user"), "\"user\"");
    }

    // ─── filter_batch_columns tests ─────────────────────────────────────

    #[test]
    fn test_filter_batch_no_auto_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::new_empty(schema);
        let result = filter_batch_columns(&batch, &[]).unwrap();
        assert_eq!(result.num_columns(), 2);
    }

    #[test]
    fn test_filter_batch_with_auto_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("email", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["Alice"])),
                Arc::new(StringArray::from(vec![Some("alice@example.com")])),
            ],
        )
        .unwrap();

        let result = filter_batch_columns(&batch, &["id".to_string()]).unwrap();
        assert_eq!(result.num_columns(), 2);
        assert_eq!(result.schema().field(0).name(), "name");
        assert_eq!(result.schema().field(1).name(), "email");
    }

    #[test]
    fn test_filter_batch_multiple_auto_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("created_at", DataType::Utf8, true),
            Field::new("updated_at", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringArray::from(vec!["Alice"])),
                Arc::new(StringArray::from(vec![Some("2024-01-01")])),
                Arc::new(StringArray::from(vec![Some("2024-01-02")])),
            ],
        )
        .unwrap();

        let result =
            filter_batch_columns(&batch, &["id".to_string(), "created_at".to_string()]).unwrap();
        assert_eq!(result.num_columns(), 2);
        assert_eq!(result.schema().field(0).name(), "name");
        assert_eq!(result.schema().field(1).name(), "updated_at");
    }

    #[test]
    fn test_filter_batch_preserves_data() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("age", DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["Alice", "Bob", "Charlie"])),
                Arc::new(Int32Array::from(vec![30, 25, 35])),
            ],
        )
        .unwrap();

        let result = filter_batch_columns(&batch, &["id".to_string()]).unwrap();
        assert_eq!(result.num_rows(), 3);
        assert_eq!(result.num_columns(), 2);

        // Verify actual data values are preserved
        let name_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(name_col.value(0), "Alice");
        assert_eq!(name_col.value(1), "Bob");
        assert_eq!(name_col.value(2), "Charlie");

        let age_col = result
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(age_col.value(0), 30);
        assert_eq!(age_col.value(1), 25);
        assert_eq!(age_col.value(2), 35);
    }

    #[test]
    fn test_filter_batch_all_columns_auto() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("seq", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![100])),
            ],
        )
        .unwrap();

        let result = filter_batch_columns(&batch, &["id".to_string(), "seq".to_string()]).unwrap();
        assert_eq!(result.num_columns(), 0);
        assert_eq!(result.num_rows(), 1);
    }

    // ─── InsertBuilder integration (batch projection) tests ─────────────

    #[test]
    fn test_insert_builder_with_filtered_batch() {
        // Verify that InsertBuilder generates correct SQL when given a projected batch
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("age", DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["Alice", "Bob"])),
                Arc::new(Int32Array::from(vec![30, 25])),
            ],
        )
        .unwrap();

        let table_ref = TableReference::partial("public", "users");
        let batches = vec![batch];
        let sql = InsertBuilder::new(&table_ref, &batches)
            .build_postgres(None)
            .unwrap();

        // Should include only "name" and "age", not any auto-generated "id"
        assert!(sql.contains("\"name\""));
        assert!(sql.contains("\"age\""));
        assert!(sql.contains("Alice"));
        assert!(sql.contains("Bob"));
        assert!(!sql.contains("\"id\""));
    }

    #[test]
    fn test_insert_builder_with_various_types() {
        // Test InsertBuilder handles multiple Arrow data types correctly
        let schema = Arc::new(Schema::new(vec![
            Field::new("int_col", DataType::Int64, false),
            Field::new("float_col", DataType::Float64, true),
            Field::new("str_col", DataType::Utf8, true),
            Field::new("bool_col", DataType::Boolean, true),
            Field::new("small_int_col", DataType::Int16, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![42])),
                Arc::new(Float64Array::from(vec![3.14])),
                Arc::new(StringArray::from(vec![Some("hello")])),
                Arc::new(BooleanArray::from(vec![Some(true)])),
                Arc::new(Int16Array::from(vec![7])),
            ],
        )
        .unwrap();

        let table_ref = TableReference::partial("public", "test_types");
        let batches = vec![batch];
        let sql = InsertBuilder::new(&table_ref, &batches)
            .build_postgres(None)
            .unwrap();

        assert!(sql.starts_with("INSERT INTO"));
        assert!(sql.contains("\"public\".\"test_types\""));
        assert!(sql.contains("42"));
        assert!(sql.contains("hello"));
    }

    #[test]
    fn test_insert_builder_with_nulls() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("age", DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![Some("Alice"), None])),
                Arc::new(Int32Array::from(vec![None, Some(25)])),
            ],
        )
        .unwrap();

        let table_ref = TableReference::bare("test_nulls");
        let batches = vec![batch];
        let sql = InsertBuilder::new(&table_ref, &batches)
            .build_postgres(None)
            .unwrap();

        assert!(sql.contains("NULL"));
        assert!(sql.contains("Alice"));
        assert!(sql.contains("25"));
    }

    // ─── parse_allowed_schemas tests ────────────────────────────────────

    #[test]
    fn test_parse_allowed_schemas_none_options() {
        let result = parse_allowed_schemas(None);
        assert!(result.is_none());
    }

    #[test]
    fn test_parse_allowed_schemas_missing_key() {
        let options: HashMap<String, String> = HashMap::new();
        let result = parse_allowed_schemas(Some(&options));
        assert!(result.is_none());
    }

    #[test]
    fn test_parse_allowed_schemas_empty_value() {
        let mut options = HashMap::new();
        options.insert("allowed_schemas".to_string(), "".to_string());
        let result = parse_allowed_schemas(Some(&options));
        assert!(result.is_none());
    }

    #[test]
    fn test_parse_allowed_schemas_whitespace_only() {
        let mut options = HashMap::new();
        options.insert("allowed_schemas".to_string(), "  ,  ,  ".to_string());
        let result = parse_allowed_schemas(Some(&options));
        assert!(result.is_none());
    }

    #[test]
    fn test_parse_allowed_schemas_single() {
        let mut options = HashMap::new();
        options.insert("allowed_schemas".to_string(), "public".to_string());
        let result = parse_allowed_schemas(Some(&options)).unwrap();
        assert_eq!(result, vec!["public"]);
    }

    #[test]
    fn test_parse_allowed_schemas_multiple() {
        let mut options = HashMap::new();
        options.insert(
            "allowed_schemas".to_string(),
            "public,private,analytics".to_string(),
        );
        let result = parse_allowed_schemas(Some(&options)).unwrap();
        assert_eq!(result, vec!["public", "private", "analytics"]);
    }

    #[test]
    fn test_parse_allowed_schemas_whitespace_trimming() {
        let mut options = HashMap::new();
        options.insert(
            "allowed_schemas".to_string(),
            " public , private , analytics ".to_string(),
        );
        let result = parse_allowed_schemas(Some(&options)).unwrap();
        assert_eq!(result, vec!["public", "private", "analytics"]);
    }

    #[test]
    fn test_parse_allowed_schemas_empty_segments_filtered() {
        let mut options = HashMap::new();
        options.insert(
            "allowed_schemas".to_string(),
            "public,,analytics".to_string(),
        );
        let result = parse_allowed_schemas(Some(&options)).unwrap();
        assert_eq!(result, vec!["public", "analytics"]);
    }

    // ─── HierarchyLevel tests ────────────────────────────────────────────

    #[test]
    fn test_hierarchy_level_default_is_table() {
        assert_eq!(HierarchyLevel::default(), HierarchyLevel::Table);
    }

    #[test]
    fn test_hierarchy_level_as_str_table() {
        assert_eq!(HierarchyLevel::Table.as_str(), "table");
    }

    #[test]
    fn test_hierarchy_level_as_str_catalog() {
        assert_eq!(HierarchyLevel::Catalog.as_str(), "catalog");
    }

    #[test]
    fn test_hierarchy_level_serde_roundtrip() {
        let table = HierarchyLevel::Table;
        let serialized = serde_json::to_string(&table).unwrap();
        let deserialized: HierarchyLevel = serde_json::from_str(&serialized).unwrap();
        assert_eq!(deserialized, HierarchyLevel::Table);

        let catalog = HierarchyLevel::Catalog;
        let serialized = serde_json::to_string(&catalog).unwrap();
        let deserialized: HierarchyLevel = serde_json::from_str(&serialized).unwrap();
        assert_eq!(deserialized, HierarchyLevel::Catalog);
    }

    #[test]
    fn test_hierarchy_level_serde_lowercase_strings() {
        let table: HierarchyLevel = serde_json::from_str("\"table\"").unwrap();
        assert_eq!(table, HierarchyLevel::Table);

        let catalog: HierarchyLevel = serde_json::from_str("\"catalog\"").unwrap();
        assert_eq!(catalog, HierarchyLevel::Catalog);
    }

    // ─── Catalog dispatch tests (unit) ──────────────────────────────────

    /// Catalog mode should never fail with "requires 'table' option" — that error
    /// is exclusive to single-table mode when no `table` key is provided.
    #[tokio::test]
    async fn test_catalog_mode_error_is_not_missing_table_option() {
        let mut session_ctx = SessionContext::new();
        let result = register_postgres_tables(
            &mut session_ctx,
            "mydb",
            // Use an unreachable address to guarantee a connection failure without hanging.
            "postgresql://127.0.0.1:19999/nonexistent",
            None,
            false,
            None,
            HierarchyLevel::Catalog,
        )
        .await;

        assert!(result.is_err());
        let error_msg = result.unwrap_err().to_string();
        // Catalog path must never surface the single-table "requires 'table' option" message.
        assert!(!error_msg.contains("requires 'table' option"));
    }

    /// Table mode without a `table` option always fails with a descriptive error.
    #[tokio::test]
    async fn test_table_mode_requires_table_option() {
        let mut session_ctx = SessionContext::new();
        let result = register_postgres_tables(
            &mut session_ctx,
            "test_source",
            "postgresql://localhost:5432/db",
            None,
            false,
            None,
            HierarchyLevel::Table,
        )
        .await;

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("requires 'table' option")
        );
    }

    /// Default `HierarchyLevel` routes to table mode.
    #[tokio::test]
    async fn test_hierarchy_level_default_is_table_mode() {
        let mut session_ctx = SessionContext::new();
        let result = register_postgres_tables(
            &mut session_ctx,
            "test_source",
            "postgresql://localhost:5432/db",
            None,
            false,
            None,
            HierarchyLevel::default(),
        )
        .await;

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("requires 'table' option")
        );
    }

    // ─── allowed_schemas filtering logic tests ───────────────────────────
    // Filtering is pushed into SQL via `AND table_schema = ANY($1)` when
    // `allowed_schemas` is Some.  These tests verify that `parse_allowed_schemas`
    // produces the correct bind value that will be passed to the query.

    #[test]
    fn test_allowed_schemas_parsed_values_are_used_as_sql_bind() {
        let mut options = HashMap::new();
        options.insert(
            "allowed_schemas".to_string(),
            "public,analytics".to_string(),
        );
        let allowed = parse_allowed_schemas(Some(&options)).unwrap();
        assert_eq!(allowed, vec!["public", "analytics"]);
    }

    #[test]
    fn test_allowed_schemas_none_means_no_sql_filter() {
        // None → the unrestricted SQL branch is used; no bind parameter.
        assert!(parse_allowed_schemas(None).is_none());
    }

    #[test]
    fn test_allowed_schemas_empty_value_means_no_sql_filter() {
        let mut options = HashMap::new();
        options.insert("allowed_schemas".to_string(), "".to_string());
        assert!(parse_allowed_schemas(Some(&options)).is_none());
    }

    // ─── Integration test helpers ────────────────────────────────────────

    /// Register a PostgreSQL table from the CI docker service.
    /// Expects PG_USER and PG_PASSWORD env vars to be set.
    async fn register_ci_table(ctx: &mut SessionContext, table: &str) {
        let mut options = HashMap::new();
        options.insert("table".to_string(), table.to_string());
        options.insert("schema".to_string(), "public".to_string());
        options.insert("user_env".to_string(), "PG_USER".to_string());
        options.insert("pass_env".to_string(), "PG_PASSWORD".to_string());
        register_postgres_tables(
            ctx,
            table,
            "postgresql://127.0.0.1:5432/mydb?sslmode=disable",
            Some(&options),
            true,
            None,
            HierarchyLevel::Table,
        )
        .await
        .unwrap_or_else(|e| panic!("register {} failed: {}", table, e));
    }

    /// The same table registered READ-ONLY — a bare `SqlTable`, with no
    /// read-write wrapper and so no `Inexact` clamp.
    async fn register_ci_table_read_only(ctx: &mut SessionContext, table: &str) {
        let mut options = HashMap::new();
        options.insert("table".to_string(), table.to_string());
        options.insert("schema".to_string(), "public".to_string());
        options.insert("user_env".to_string(), "PG_USER".to_string());
        options.insert("pass_env".to_string(), "PG_PASSWORD".to_string());
        register_postgres_tables(
            ctx,
            table,
            "postgresql://127.0.0.1:5432/mydb?sslmode=disable",
            Some(&options),
            false,
            None,
            HierarchyLevel::Table,
        )
        .await
        .unwrap_or_else(|e| panic!("register {} read-only failed: {}", table, e));
    }

    async fn query_all(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
        let df = ctx.sql(sql).await.expect("parse sql");
        df.collect().await.expect("collect results")
    }

    fn total_rows(batches: &[RecordBatch]) -> usize {
        batches.iter().map(|b| b.num_rows()).sum()
    }

    fn search_sql(plan: &dyn ExecutionPlan) -> Option<String> {
        if let Some(exec) = plan.as_any().downcast_ref::<PgKnnExec>() {
            return Some(exec.build_query());
        }
        if let Some(exec) = plan.as_any().downcast_ref::<PgFtsExec>() {
            return Some(exec.build_query());
        }
        plan.children()
            .into_iter()
            .find_map(|child| search_sql(child.as_ref()))
    }

    // Covers the real schema/insert/scan path: string snapshots alone cannot
    // detect a List child-name mismatch or SQL that PostgreSQL rejects.
    #[tokio::test]
    async fn bigint_arrays_round_trip_and_membership_pushdown_preserves_nulls() {
        let (Ok(user), Ok(password)) = (std::env::var("PG_USER"), std::env::var("PG_PASSWORD"))
        else {
            return;
        };
        let pool = PgPool::connect(&format!(
            "postgres://{user}:{password}@127.0.0.1:5432/mydb?sslmode=disable"
        ))
        .await
        .expect("CI PostgreSQL service");
        sqlx::raw_sql(
            "CREATE EXTENSION IF NOT EXISTS vector;
             DROP TABLE IF EXISTS public.acl_array_probe;
             CREATE TABLE public.acl_array_probe (
               id BIGINT, readers BIGINT[], other TEXT[],
               body TEXT DEFAULT 'fixture', embedding vector(2) DEFAULT '[0,0]'
             );
             INSERT INTO public.acl_array_probe (id, readers, other) VALUES
               (1, '{10,20}', '{a}'), (2, '{30}', '{b}'), (3, '{}', '{}'),
               (4, NULL, NULL), (NULL, '{20,NULL}', NULL);",
        )
        .execute(&pool)
        .await
        .expect("seed membership fixture");

        let columns = fetch_table_columns(&pool, "public", "acl_array_probe")
            .await
            .unwrap();
        assert_eq!(
            columns[1].1,
            DataType::List(Arc::new(Field::new("item", DataType::Int64, true)))
        );
        assert_eq!(
            columns[2].1,
            DataType::Utf8,
            "other arrays keep their existing mapping"
        );
        // Only the mapping is under test for other array types; their existing
        // Utf8 fallback is not a new array decoder for table/search scans.
        sqlx::query("ALTER TABLE public.acl_array_probe DROP COLUMN other")
            .execute(&pool)
            .await
            .unwrap();

        for budget in [None, Some(1)] {
            let mut options = HashMap::from([
                ("table".to_string(), "acl_array_probe".to_string()),
                ("user_env".to_string(), "PG_USER".to_string()),
                ("pass_env".to_string(), "PG_PASSWORD".to_string()),
            ]);
            if let Some(budget) = budget {
                options.insert("governed_array_key_budget".to_string(), budget.to_string());
            }
            let mut ctx = SessionContext::new();
            let registry = Arc::new(RwLock::new(HashMap::new()));
            register_postgres_tables(
                &mut ctx,
                "probe",
                "postgresql://127.0.0.1:5432/mydb?sslmode=disable",
                Some(&options),
                false,
                Some(&registry),
                HierarchyLevel::Table,
            )
            .await
            .unwrap();
            register_pg_knn_udtf(&ctx, Arc::clone(&registry));
            register_pg_fts_udtf(&ctx, registry);

            for source in [
                "probe",
                "pg_fts('probe', 'body', 'fixture', 20)",
                "pg_knn('probe', 'embedding', [0.0,0.0], '<->', 20)",
            ] {
                for (predicate, expected) in [
                    ("array_has_any(readers, [10,20])", vec![Some(1), None]),
                    (
                        "NOT array_has_any(readers, [10,20])",
                        vec![Some(2), Some(3)],
                    ),
                    ("array_has_any(readers, [10,20]) IS NULL", vec![Some(4)]),
                    ("array_has_any(readers, [])", vec![]),
                ] {
                    let frame = ctx
                        .sql(&format!(
                            "SELECT id FROM {source} WHERE {predicate} ORDER BY id NULLS LAST"
                        ))
                        .await
                        .unwrap();
                    let plan = frame.create_physical_plan().await.unwrap();
                    let rendered = search_sql(plan.as_ref())
                        .unwrap_or_else(|| format!("{}", displayable(plan.as_ref()).indent(false)));
                    if predicate == "array_has_any(readers, [10,20])" {
                        assert!(
                            rendered.contains(if budget.is_some() { "EXISTS" } else { "&&" }),
                            "native SQL missing: {rendered}"
                        );
                    }
                    let batches = query_all(
                        &ctx,
                        &format!(
                            "SELECT id FROM {source} WHERE {predicate} ORDER BY id NULLS LAST"
                        ),
                    )
                    .await;
                    let values = batches
                        .iter()
                        .flat_map(|batch| {
                            batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap()
                                .iter()
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(
                        values, expected,
                        "source={source}, predicate={predicate}, budget={budget:?}"
                    );
                }
            }
        }

        let mut ctx = SessionContext::new();
        let mut options = HashMap::from([
            ("table".to_string(), "acl_array_probe".to_string()),
            ("user_env".to_string(), "PG_USER".to_string()),
            ("pass_env".to_string(), "PG_PASSWORD".to_string()),
        ]);
        options.insert("governed_array_key_budget".to_string(), "1".to_string());
        register_postgres_tables(
            &mut ctx,
            "probe",
            "postgresql://127.0.0.1:5432/mydb?sslmode=disable",
            Some(&options),
            true,
            None,
            HierarchyLevel::Table,
        )
        .await
        .unwrap();
        query_all(
            &ctx,
            "INSERT INTO probe (id, readers) VALUES
             (5, [10, 9223372036854775807]), (6, []), (7, NULL)",
        )
        .await;
        let batches = query_all(&ctx, "SELECT readers FROM probe WHERE id = 5").await;
        let list = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(
            list.data_type(),
            &DataType::List(Arc::new(Field::new("item", DataType::Int64, true)))
        );
        assert_eq!(
            list.value(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(10), Some(i64::MAX)]
        );
        let empty_and_null = query_all(
            &ctx,
            "SELECT readers FROM probe WHERE id IN (6,7) ORDER BY id",
        )
        .await;
        let arrays = empty_and_null[0]
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert!(!arrays.is_null(0));
        assert_eq!(arrays.value_length(0), 0);
        assert!(arrays.is_null(1));
        let row = sqlx::query("SELECT readers FROM public.acl_array_probe WHERE id = 5")
            .fetch_one(&pool)
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "readers",
            columns[1].1.clone(),
            true,
        )]));
        assert_eq!(
            super::super::utils::rows_to_batch(&[row], &schema)
                .unwrap()
                .column(0)
                .to_data(),
            list.to_data()
        );
        // The first batch is a slice whose backing child array has a NULL
        // outside its offsets. It is valid and is inserted before the second
        // batch fails; the whole existing INSERT transaction must roll back.
        let lists = ListArray::from_iter_primitive::<Int64Type, _, _>([
            Some(vec![Some(10), None]),
            Some(vec![Some(8)]),
        ]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("readers", lists.data_type().clone(), true),
        ]));
        let good = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![8])),
                Arc::new(lists.slice(1, 1)),
            ],
        )
        .unwrap();
        let bad = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![9])),
                Arc::new(lists.slice(0, 1)),
            ],
        )
        .unwrap();
        let table = TableReference::partial("public", "acl_array_probe");
        assert!(build_insert_sql(&table, &good).is_ok());
        let input = MemorySourceConfig::try_new_exec(&[vec![good, bad]], schema, None).unwrap();
        let writer = SqlxPostgresInsertExec::new(
            Arc::new(pool.clone()),
            table,
            vec![],
            input,
            InsertOp::Append,
        );
        let error = collect(Arc::new(writer), ctx.task_ctx()).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("bigint[] INSERT does not support NULL elements"),
            "{error}"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM public.acl_array_probe WHERE id IN (8,9)"
            )
            .fetch_one(&pool)
            .await
            .unwrap(),
            0,
            "a rejected NULL child must not leave either batch committed"
        );
        sqlx::query("DROP TABLE public.acl_array_probe")
            .execute(&pool)
            .await
            .unwrap();
    }

    /// The last statement of every backend the server holds for one
    /// `application_name`.
    async fn backends_for(admin: &PgPool, application_name: &str) -> Vec<String> {
        sqlx::query_scalar(
            "SELECT coalesce(query, '') FROM pg_stat_activity WHERE application_name = $1",
        )
        .bind(application_name)
        .fetch_all(admin)
        .await
        .expect("list backends")
    }

    /// Poll until the backends satisfy `done`, or give up after a few seconds
    /// and return the last listing: a closed client socket takes a moment to
    /// leave `pg_stat_activity`.
    async fn settled_backends(
        admin: &PgPool,
        application_name: &str,
        done: impl Fn(&[String]) -> bool,
    ) -> Vec<String> {
        let mut backends = backends_for(admin, application_name).await;
        for _ in 0..50 {
            if done(&backends) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            backends = backends_for(admin, application_name).await;
        }
        backends
    }

    /// Twenty tables on one database with one credential, plus a catalog source
    /// on the same target, share one read pool and one write pool, and dropping
    /// every source closes them.
    ///
    /// Asserted two ways. The cache must hold exactly one live pool of each
    /// kind for the target. On the server, every backend must fit within those
    /// two pools' configured maxima (2 + 2 here); twenty pools per kind would
    /// leave at least forty. The exact count within a pool is not fixed: sqlx
    /// hands a released connection back to its pool from a spawned task, so a
    /// statement issued straight after another (registration runs two or three
    /// introspection queries per table) can find the idle queue still empty and
    /// open a second connection. That is the likely source of the third backend
    /// CI measured with default pool sizes (3, stable for five seconds); the
    /// failure message lists each backend's last statement to tell them apart.
    #[tokio::test]
    #[ignore]
    async fn twenty_tables_on_one_database_share_one_pool_pair() {
        const TABLES: usize = 20;
        const READ_MAX: usize = 2;
        const WRITE_MAX: usize = 2;
        let (user, password) = (
            std::env::var("PG_USER").expect("PG_USER"),
            std::env::var("PG_PASSWORD").expect("PG_PASSWORD"),
        );
        let admin = PgPool::connect(&format!(
            "postgres://{user}:{password}@127.0.0.1:5432/mydb?sslmode=disable"
        ))
        .await
        .expect("CI PostgreSQL service");
        for i in 0..TABLES {
            sqlx::raw_sql(&format!(
                "CREATE TABLE IF NOT EXISTS public.pool_share_probe_{i} (id BIGINT)"
            ))
            .execute(&admin)
            .await
            .expect("create probe table");
        }
        // Unique per run, and part of the pool key, so only this test's pools
        // and backends are counted.
        let application_name = format!("skardi_pool_share_{}", std::process::id());
        // A schema of its own, so the catalog source lists only its tables.
        let catalog_schema = format!("pool_share_catalog_{}", std::process::id());
        sqlx::raw_sql(&format!(
            "CREATE SCHEMA IF NOT EXISTS {catalog_schema};
             CREATE TABLE IF NOT EXISTS {catalog_schema}.first (id BIGINT);
             CREATE TABLE IF NOT EXISTS {catalog_schema}.second (id BIGINT);"
        ))
        .execute(&admin)
        .await
        .expect("create catalog probe schema");
        let ours = |key: &PoolKey| key.param("application_name") == Some(application_name.as_str());
        assert!(backends_for(&admin, &application_name).await.is_empty());

        let dsn = format!(
            "postgresql://127.0.0.1:5432/mydb?sslmode=disable&application_name={application_name}\
             &connection_pool_size={READ_MAX}&write_connection_pool_size={WRITE_MAX}"
        );
        let mut ctx = SessionContext::new();
        for i in 0..TABLES {
            let options = HashMap::from([
                ("table".to_string(), format!("pool_share_probe_{i}")),
                ("user_env".to_string(), "PG_USER".to_string()),
                ("pass_env".to_string(), "PG_PASSWORD".to_string()),
            ]);
            register_postgres_tables(
                &mut ctx,
                &format!("probe_{i}"),
                &dsn,
                Some(&options),
                true,
                None,
                HierarchyLevel::Table,
            )
            .await
            .unwrap_or_else(|e| panic!("register probe_{i}: {e}"));
        }
        // The mixed case: a catalog source on the same target as the table
        // sources goes through the same pools.
        let catalog_options = HashMap::from([
            ("allowed_schemas".to_string(), catalog_schema.clone()),
            ("user_env".to_string(), "PG_USER".to_string()),
            ("pass_env".to_string(), "PG_PASSWORD".to_string()),
        ]);
        register_postgres_tables(
            &mut ctx,
            "probe_catalog",
            &dsn,
            Some(&catalog_options),
            true,
            None,
            HierarchyLevel::Catalog,
        )
        .await
        .expect("register catalog source");
        for i in 0..TABLES {
            query_all(&ctx, &format!("SELECT count(*) FROM probe_{i}")).await;
        }
        query_all(
            &ctx,
            &format!("SELECT count(*) FROM probe_catalog.{catalog_schema}.first"),
        )
        .await;

        assert_eq!(
            (
                READ_POOLS.live_pools_where(ours),
                SQLX_POOLS.live_pools_where(ours)
            ),
            (1, 1),
            "{TABLES} table sources and a catalog source on one target must share one \
             read and one sqlx pool"
        );
        // Wait out the read pool's throwaway connection-test backend.
        let held = settled_backends(&admin, &application_name, |b| {
            b.len() <= READ_MAX + WRITE_MAX
        })
        .await;
        // Only the total is asserted: each pool's own maximum bounds its share.
        // The breakdown in the message tells the pools apart (introspection runs
        // on the sqlx pool, table scans on the read pool).
        let introspection = held
            .iter()
            .filter(|query| query.contains("information_schema"))
            .count();
        assert!(
            !held.is_empty() && held.len() <= READ_MAX + WRITE_MAX,
            "{TABLES} tables on one target must fit in one read pool (max {READ_MAX}) and \
             one sqlx pool (max {WRITE_MAX}); found {} backends, {introspection} last \
             running introspection: {held:?}",
            held.len()
        );

        drop(ctx);
        assert_eq!(
            (
                READ_POOLS.live_pools_where(ours),
                SQLX_POOLS.live_pools_where(ours)
            ),
            (0, 0),
            "the cache must not keep the pools alive"
        );
        let left = settled_backends(&admin, &application_name, |b| b.is_empty()).await;
        assert!(
            left.is_empty(),
            "dropping every source must close the shared pools: {left:?}"
        );

        for i in 0..TABLES {
            sqlx::raw_sql(&format!("DROP TABLE public.pool_share_probe_{i}"))
                .execute(&admin)
                .await
                .expect("drop probe table");
        }
        sqlx::raw_sql(&format!("DROP SCHEMA {catalog_schema} CASCADE"))
            .execute(&admin)
            .await
            .expect("drop catalog probe schema");
    }

    // ─── Scan tests (integration) ───────────────────────────────────────

    #[tokio::test]
    #[ignore]
    async fn test_scan_all_rows() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;

        let batches = query_all(&ctx, "SELECT id, name, email FROM users ORDER BY id").await;
        assert!(total_rows(&batches) >= 3);
    }

    #[tokio::test]
    #[ignore]
    async fn test_scan_with_projection() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;

        let batches = query_all(&ctx, "SELECT name FROM users ORDER BY id").await;
        assert!(total_rows(&batches) >= 3);
        assert_eq!(batches[0].num_columns(), 1);

        let names = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "Alice Smith");
    }

    #[tokio::test]
    #[ignore]
    async fn test_scan_with_filter() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;

        let batches = query_all(&ctx, "SELECT id, name FROM users WHERE id = 2").await;
        assert_eq!(total_rows(&batches), 1);

        let names = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "Bob Johnson");
    }

    #[tokio::test]
    #[ignore]
    async fn test_scan_with_limit() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;

        let batches = query_all(&ctx, "SELECT id FROM users LIMIT 2").await;
        assert_eq!(total_rows(&batches), 2);
    }

    /// An ungrouped `count(*)` is the one query shape that asks the scan for
    /// no columns at all, and it used to be the one shape a Postgres source
    /// could not answer. The assertion is against `count(id)` rather than a
    /// literal, because `id` is `NOT NULL` in the fixture, so the two must
    /// agree whatever the fixture's size — and `count(id)` is exactly the
    /// workaround users were told to write instead.
    #[tokio::test]
    #[ignore]
    async fn count_star_matches_count_of_a_not_null_column() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;

        let star = query_all(&ctx, "SELECT count(*) FROM users").await;
        let column = query_all(&ctx, "SELECT count(id) FROM users").await;
        assert_eq!(scalar_count(&star), scalar_count(&column));
        assert!(
            scalar_count(&star) >= 3,
            "the fixture seeds at least 3 rows"
        );
    }

    /// The same query against a read-only registration, which returns the
    /// read provider directly instead of going through
    /// [`SqlxPostgresTableProvider`]. Both paths have to be covered, and
    /// they are covered by the same wrapper only because it sits on the read
    /// provider itself.
    #[tokio::test]
    #[ignore]
    async fn count_star_works_against_a_read_only_registration() {
        let mut ctx = SessionContext::new();
        register_ci_table_read_only(&mut ctx, "users").await;

        let star = query_all(&ctx, "SELECT count(*) FROM users").await;
        let column = query_all(&ctx, "SELECT count(id) FROM users").await;
        assert_eq!(scalar_count(&star), scalar_count(&column));
    }

    /// A `count(*)` narrowed by a predicate still has an empty projection,
    /// and the filter has to survive the wrapper's detour through one column.
    #[tokio::test]
    #[ignore]
    async fn count_star_still_honours_a_filter() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;

        let filtered = query_all(&ctx, "SELECT count(*) FROM users WHERE id = 1").await;
        assert_eq!(scalar_count(&filtered), 1);
    }

    fn scalar_count(batches: &[RecordBatch]) -> i64 {
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count() is Int64")
            .value(0)
    }

    // ─── Insert test (integration) ──────────────────────────────────────

    #[tokio::test]
    #[ignore]
    async fn test_insert_into() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;

        ctx.sql("INSERT INTO users (name, email) VALUES ('Dave Brown', 'dave_pg@example.com')")
            .await
            .expect("parse insert")
            .collect()
            .await
            .expect("execute insert");

        let batches = query_all(&ctx, "SELECT id, name, email FROM users ORDER BY id").await;
        assert!(total_rows(&batches) >= 4);
    }

    /// Multi-row VALUES with a **nested-array cell** for a pgvector column —
    /// the exact shape the server-side renderer emits when one column of
    /// `{rows}` is itself an array (e.g. `["d1", "doc-a", "books", [1.0,
    /// 0.0, 0.0, 0.0]]`). DataFusion parses the bracket form as a
    /// `List<Float64>` literal, the pgvector schema introspection exposes
    /// the column as Utf8, and `SqlxPostgresInsertExec` re-renders the
    /// batch onto the wire — pgvector then accepts it as the canonical
    /// `'[v1, v2, …]'` text input. Asserts the row count and reads the
    /// embedding back as a vector to confirm the data is searchable, not
    /// just stored as a coerced opaque string.
    #[tokio::test]
    #[ignore]
    async fn test_insert_multi_row_values_with_vector_cell() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "docs").await;

        // Pre-clean so a re-run starts from a known state (`id` is the
        // primary key).
        ctx.sql("DELETE FROM docs WHERE category = 'PgBatchVec'")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        ctx.sql(
            "INSERT INTO docs (id, title, category, embedding) VALUES \
             ('pg-vec-1', 'doc-a', 'PgBatchVec', [1.0, 0.0, 0.0, 0.0]), \
             ('pg-vec-2', 'doc-b', 'PgBatchVec', [0.0, 1.0, 0.0, 0.0]), \
             ('pg-vec-3', 'doc-c', 'PgBatchVec', [0.0, 0.0, 1.0, 0.0])",
        )
        .await
        .expect("parse multi-row insert with nested-array vector cells")
        .collect()
        .await
        .expect("execute multi-row insert with nested-array vector cells");

        let batches = query_all(
            &ctx,
            "SELECT id FROM docs WHERE category = 'PgBatchVec' ORDER BY id",
        )
        .await;
        assert_eq!(
            total_rows(&batches),
            3,
            "all three rows must commit when the embedding column is pgvector"
        );
    }

    /// Multi-row `INSERT INTO ... VALUES (...), (...), (...)` — the shape the
    /// server-side renderer emits when a pipeline parameter is the
    /// array-of-arrays form `{"rows": [[..], [..]]}`. SqlxPostgresInsertExec
    /// re-renders the batch through `InsertBuilder` so the multi-row VALUES
    /// reaches Postgres as one statement inside a transaction.
    #[tokio::test]
    #[ignore]
    async fn test_insert_multi_row_values() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;

        // Pre-clean so a re-run starts from a known state (the seed table has
        // a UNIQUE constraint on `email`).
        ctx.sql("DELETE FROM users WHERE name LIKE 'PgBatch%'")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        ctx.sql(
            "INSERT INTO users (name, email) VALUES \
             ('PgBatch1', 'pgbatch1@example.com'), \
             ('PgBatch2', 'pgbatch2@example.com'), \
             ('PgBatch3', 'pgbatch3@example.com')",
        )
        .await
        .expect("parse multi-row insert")
        .collect()
        .await
        .expect("execute multi-row insert");

        let batches = query_all(
            &ctx,
            "SELECT name FROM users WHERE name LIKE 'PgBatch%' ORDER BY name",
        )
        .await;
        assert_eq!(total_rows(&batches), 3);
    }

    // ─── Delete tests (integration) ─────────────────────────────────────

    #[tokio::test]
    #[ignore]
    async fn test_delete_with_filter() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;

        ctx.sql("INSERT INTO users (name, email) VALUES ('PgDeleteMe', 'pgdeleteme@example.com')")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let before = query_all(&ctx, "SELECT id FROM users WHERE name = 'PgDeleteMe'").await;
        assert_eq!(total_rows(&before), 1);

        ctx.sql("DELETE FROM users WHERE name = 'PgDeleteMe'")
            .await
            .expect("parse delete")
            .collect()
            .await
            .expect("execute delete");

        let after = query_all(&ctx, "SELECT id FROM users WHERE name = 'PgDeleteMe'").await;
        assert_eq!(total_rows(&after), 0);
    }

    #[tokio::test]
    #[ignore]
    async fn test_delete_no_matching_rows() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;

        let before = query_all(&ctx, "SELECT id FROM users WHERE id = 1").await;
        assert_eq!(total_rows(&before), 1);

        ctx.sql("DELETE FROM users WHERE id = 99999")
            .await
            .expect("parse delete")
            .collect()
            .await
            .expect("execute delete");

        let after = query_all(&ctx, "SELECT id FROM users WHERE id = 1").await;
        assert_eq!(total_rows(&after), 1);
    }

    // ─── Update tests (integration) ─────────────────────────────────────

    #[tokio::test]
    #[ignore]
    async fn test_update_single_column_with_filter() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;

        ctx.sql(
            "UPDATE users SET email = 'alice_pg_updated@example.com' WHERE name = 'Alice Smith'",
        )
        .await
        .expect("parse update")
        .collect()
        .await
        .expect("execute update");

        let batches = query_all(&ctx, "SELECT email FROM users WHERE name = 'Alice Smith'").await;
        assert_eq!(total_rows(&batches), 1);

        let emails = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(emails.value(0), "alice_pg_updated@example.com");
    }

    #[tokio::test]
    #[ignore]
    async fn test_update_no_matching_rows() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;

        let before = query_all(&ctx, "SELECT email FROM users WHERE id = 3").await;
        assert_eq!(total_rows(&before), 1);
        let before_email = before[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
            .to_string();

        ctx.sql("UPDATE users SET email = 'nobody@example.com' WHERE id = 99999")
            .await
            .expect("parse update")
            .collect()
            .await
            .expect("execute update");

        let after = query_all(&ctx, "SELECT email FROM users WHERE id = 3").await;
        assert_eq!(total_rows(&after), 1);
        let after_email = after[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
            .to_string();
        assert_eq!(before_email, after_email);
    }

    #[tokio::test]
    #[ignore]
    async fn test_update_multiple_columns() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;

        ctx.sql(
            "INSERT INTO users (name, email) VALUES ('PgMultiUpdate', 'pg_multi_update@example.com')",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

        ctx.sql(
            "UPDATE users
             SET name = 'PgMultiUpdateRenamed',
                 email = 'pg_multi_update_renamed@example.com'
             WHERE name = 'PgMultiUpdate'",
        )
        .await
        .expect("parse update")
        .collect()
        .await
        .expect("execute update");

        let batches = query_all(
            &ctx,
            "SELECT name, email
             FROM users
             WHERE email = 'pg_multi_update_renamed@example.com'",
        )
        .await;
        assert_eq!(total_rows(&batches), 1);

        let names = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let emails = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "PgMultiUpdateRenamed");
        assert_eq!(emails.value(0), "pg_multi_update_renamed@example.com");

        ctx.sql("DELETE FROM users WHERE email = 'pg_multi_update_renamed@example.com'")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }

    // ─── Combined DML test (integration) ────────────────────────────────

    #[tokio::test]
    #[ignore]
    async fn test_insert_update_delete_round_trip() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;

        // 1. Insert
        ctx.sql(
            "INSERT INTO users (name, email) VALUES ('PgRoundTrip', 'pgroundtrip@example.com')",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
        let after_insert = query_all(&ctx, "SELECT id FROM users WHERE name = 'PgRoundTrip'").await;
        assert_eq!(total_rows(&after_insert), 1);

        // 2. Update
        ctx.sql(
            "UPDATE users SET email = 'pgroundtrip_updated@example.com' WHERE name = 'PgRoundTrip'",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
        let batches = query_all(&ctx, "SELECT email FROM users WHERE name = 'PgRoundTrip'").await;
        let emails = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(emails.value(0), "pgroundtrip_updated@example.com");

        // 3. Delete
        ctx.sql("DELETE FROM users WHERE name = 'PgRoundTrip'")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let after_delete = query_all(&ctx, "SELECT id FROM users WHERE name = 'PgRoundTrip'").await;
        assert_eq!(total_rows(&after_delete), 0);
    }

    // ─── Multi-table tests (integration) ────────────────────────────────

    #[tokio::test]
    #[ignore]
    async fn test_scan_orders_table() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "orders").await;

        let batches = query_all(
            &ctx,
            "SELECT id, user_id, product, amount FROM orders ORDER BY id",
        )
        .await;
        assert!(total_rows(&batches) >= 3);
    }

    /// The other half of the documented contract: the predicate the guide
    /// tells users to write DOES work against a read-only source. Without
    /// this, the guidance "use a read-only registration" would be advice
    /// nothing verifies.
    #[tokio::test]
    #[ignore]
    async fn raw_fts_predicate_works_against_a_read_only_registration() {
        let mut ctx = SessionContext::new();
        register_ci_table_read_only(&mut ctx, "articles").await;
        register_pg_fts_udfs(&ctx);

        let batches = query_all(
            &ctx,
            "SELECT id, title FROM articles \
             WHERE to_tsvector('english', body) @@ \
                   websearch_to_tsquery('english', 'database')",
        )
        .await;
        // The seeded corpus has exactly one article about databases.
        assert_eq!(total_rows(&batches), 1);
    }

    /// The documented limitation of `docs/postgres/README.md`'s raw-SQL FTS
    /// section, pinned against a real database.
    ///
    /// A read-write registration reports its filters `Inexact` (see
    /// `supports_filters_pushdown`), which keeps a LOCAL copy of the
    /// predicate in the plan. For an ordinary column that is a redundant
    /// re-check; for the FTS scalars it is fatal, because the local copy
    /// invokes them and they refuse to run. The guide tells users raw FTS
    /// needs a read-only source — this is the test that keeps that true.
    #[tokio::test]
    #[ignore]
    async fn raw_fts_predicate_fails_against_a_read_write_registration() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "articles").await;
        register_pg_fts_udfs(&ctx);

        let err = ctx
            .sql(
                "SELECT id, title FROM articles \
                 WHERE to_tsvector('english', body) @@ \
                       websearch_to_tsquery('english', 'database')",
            )
            .await
            .expect("the statement PLANS — only execution fails")
            .collect()
            .await
            .expect_err("a read-write registration cannot execute this predicate");

        let message = err.to_string();
        assert!(
            message.contains("this query was not pushed down"),
            "the refusal must name the cause: {message}"
        );
    }

    #[tokio::test]
    #[ignore]
    async fn test_cross_table_join() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;
        register_ci_table(&mut ctx, "orders").await;

        let batches = query_all(
            &ctx,
            "SELECT u.name, o.product, o.amount
             FROM users u
             INNER JOIN orders o ON u.id = o.user_id
             ORDER BY o.id",
        )
        .await;
        assert_eq!(total_rows(&batches), 3);
    }

    #[tokio::test]
    #[ignore]
    async fn test_insert_select_aggregation() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;
        register_ci_table(&mut ctx, "orders").await;
        register_ci_table(&mut ctx, "user_order_stats").await;

        ctx.sql("DELETE FROM user_order_stats WHERE user_id = 1")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        ctx.sql(
            "INSERT INTO user_order_stats (user_id, user_name, user_email, total_orders, total_spent, last_order_date)
             SELECT
               u.id,
               u.name,
               u.email,
               CAST(COUNT(o.id) AS INT),
               CAST(SUM(o.amount) AS DECIMAL(10,2)),
               CAST('N/A' AS VARCHAR(50))
             FROM users u
             INNER JOIN orders o ON u.id = o.user_id
             WHERE u.name = 'Alice Smith'
             GROUP BY u.id, u.name, u.email",
        )
        .await
        .expect("parse insert-select")
        .collect()
        .await
        .expect("execute insert-select");

        let batches = query_all(
            &ctx,
            "SELECT user_id, user_name, total_orders FROM user_order_stats WHERE user_id = 1",
        )
        .await;
        assert_eq!(total_rows(&batches), 1);
    }

    #[tokio::test]
    #[ignore]
    async fn test_insert_select_multiple_users() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "users").await;
        register_ci_table(&mut ctx, "orders").await;
        register_ci_table(&mut ctx, "user_order_stats").await;

        ctx.sql(
            "DELETE FROM user_order_stats
             WHERE user_id IN (1, 2, 3)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

        ctx.sql(
            "INSERT INTO user_order_stats (user_id, user_name, user_email, total_orders, total_spent, last_order_date)
             SELECT
               u.id,
               u.name,
               u.email,
               CAST(COUNT(o.id) AS INT),
               CAST(SUM(o.amount) AS DECIMAL(10,2)),
               CAST('N/A' AS VARCHAR(50))
             FROM users u
             INNER JOIN orders o ON u.id = o.user_id
             GROUP BY u.id, u.name, u.email",
        )
        .await
        .expect("parse insert-select all")
        .collect()
        .await
        .expect("execute insert-select all");

        let batches = query_all(
            &ctx,
            "SELECT user_name, total_orders
             FROM user_order_stats
             WHERE user_name IN ('Alice Smith', 'Bob Johnson', 'Carol Williams')
             ORDER BY user_name",
        )
        .await;
        assert!(total_rows(&batches) >= 3);
    }

    #[tokio::test]
    #[ignore]
    async fn test_empty_table_schema_detection() {
        let mut ctx = SessionContext::new();
        register_ci_table(&mut ctx, "user_order_stats").await;

        // user_order_stats starts empty but schema should be detected
        let catalog = ctx.catalog("datafusion").unwrap();
        let schema = catalog.schema("public").unwrap();
        let table = schema.table("user_order_stats").await.unwrap().unwrap();
        let table_schema = table.schema();
        let field_names: Vec<&str> = table_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert!(field_names.contains(&"user_id"));
        assert!(field_names.contains(&"user_name"));
        assert!(field_names.contains(&"total_orders"));
    }

    // ─── read-write filter pushdown ─────────────────────────────────────

    /// A stand-in for `SqlTable`, reporting a fixed verdict so the WRAPPER's
    /// handling is what is under test rather than the inner provider's logic.
    #[derive(Debug)]
    struct PushdownProbe {
        verdict: TableProviderFilterPushDown,
        /// Filters the last `scan` was handed, so a test can assert the
        /// CONSEQUENCE of the forwarding and not merely the verdict.
        seen: Arc<Mutex<Vec<String>>>,
    }

    impl PushdownProbe {
        fn new(verdict: TableProviderFilterPushDown) -> Self {
            Self {
                verdict,
                seen: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    #[async_trait]
    impl TableProvider for PushdownProbe {
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn schema(&self) -> SchemaRef {
            Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, true)]))
        }
        fn table_type(&self) -> TableType {
            TableType::Base
        }
        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
            Ok(vec![self.verdict.clone(); filters.len()])
        }
        async fn scan(
            &self,
            _state: &dyn Session,
            _projection: Option<&Vec<usize>>,
            filters: &[Expr],
            _limit: Option<usize>,
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            *self.seen.lock().unwrap() = filters.iter().map(|f| f.to_string()).collect();
            Ok(Arc::new(EmptyExec::new(self.schema())))
        }
    }

    /// Lazy: constructing a pool performs no I/O, and these tests never
    /// reach a write path.
    fn rw_provider_over(probe: Arc<PushdownProbe>) -> SqlxPostgresTableProvider {
        SqlxPostgresTableProvider {
            read_provider: probe,
            sqlx_pool: Arc::new(
                PgPoolOptions::new()
                    .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
                    .expect("lazy pool"),
            ),
            table_reference: TableReference::bare("docs"),
            auto_generated_columns: Vec::new(),
        }
    }

    /// The wrapper reports what the read provider can express — **except**
    /// that `Exact` is clamped to `Inexact`, because this provider also
    /// serves UPDATE and DELETE through `TableProvider` and an `Exact`
    /// verdict strips the `Filter` node those methods build their `WHERE`
    /// from. See `supports_filters_pushdown`'s doc for the measured
    /// full-table `UPDATE` that results.
    #[rstest::rstest]
    #[case::exact_is_clamped_so_dml_keeps_its_predicate(
        TableProviderFilterPushDown::Exact,
        TableProviderFilterPushDown::Inexact
    )]
    #[case::inexact_passes_through(
        TableProviderFilterPushDown::Inexact,
        TableProviderFilterPushDown::Inexact
    )]
    #[case::unsupported_passes_through(
        TableProviderFilterPushDown::Unsupported,
        TableProviderFilterPushDown::Unsupported
    )]
    #[tokio::test]
    async fn read_write_wrapper_reports(
        #[case] read_provider_says: TableProviderFilterPushDown,
        #[case] wrapper_reports: TableProviderFilterPushDown,
    ) {
        let filter = Expr::Column(Column::from_name("body"));
        let provider = rw_provider_over(Arc::new(PushdownProbe::new(read_provider_says)));
        assert_eq!(
            provider.supports_filters_pushdown(&[&filter]).unwrap(),
            vec![wrapper_reports]
        );
    }

    /// The arity contract: one verdict per filter, in order.
    #[tokio::test]
    async fn read_write_wrapper_answers_once_per_filter() {
        let a = Expr::Column(Column::from_name("body"));
        let b = Expr::Column(Column::from_name("path"));
        let provider = rw_provider_over(Arc::new(PushdownProbe::new(
            TableProviderFilterPushDown::Exact,
        )));
        assert_eq!(
            provider.supports_filters_pushdown(&[&a, &b]).unwrap().len(),
            2
        );
    }

    /// The point of forwarding: a predicate must REACH the read provider's
    /// `scan`, so it lands in the SQL actually sent. Checking the verdict
    /// alone only tests the accessor; an empty slice here is what made
    /// read-write registrations pull whole tables.
    #[tokio::test]
    async fn a_predicate_reaches_the_read_providers_scan_in_read_write_mode() {
        let probe = Arc::new(PushdownProbe::new(TableProviderFilterPushDown::Exact));
        let seen = Arc::clone(&probe.seen);
        let ctx = SessionContext::new();
        ctx.register_table("docs", Arc::new(rw_provider_over(probe)))
            .expect("register");
        ctx.sql("SELECT body FROM docs WHERE body = 'needle'")
            .await
            .expect("plans")
            .collect()
            .await
            .expect("executes");
        let seen = seen.lock().unwrap().clone();
        assert!(
            seen.iter().any(|f| f.contains("needle")),
            "the predicate must reach the read provider's scan; an empty \
             slice means DataFusion is filtering locally: {seen:?}"
        );
    }

    /// The regression guard for the bug this clamp exists to prevent.
    ///
    /// DataFusion derives a DML statement's `WHERE` from the filters it
    /// hands `delete_from` / `update`, and it only has them to hand over
    /// while the `Filter` node is still in the plan. An `Exact` verdict
    /// removes that node, and the measured result was
    /// `UPDATE public.users SET "email" = '…'` — every row — from a
    /// statement written `WHERE name = 'Alice Smith'`.
    ///
    /// Asserting on the physical plan keeps this honest without a database:
    /// the live proof is the `#[ignore]`d Postgres suite above, which CI
    /// runs and which failed on all ten write tests when this was `Exact`.
    #[tokio::test]
    async fn the_filter_node_survives_so_update_and_delete_keep_their_where() {
        let probe = Arc::new(PushdownProbe::new(TableProviderFilterPushDown::Exact));
        let ctx = SessionContext::new();
        ctx.register_table("docs", Arc::new(rw_provider_over(probe)))
            .expect("register");
        let plan = ctx
            .sql("SELECT body FROM docs WHERE body = 'needle'")
            .await
            .expect("plans")
            .create_physical_plan()
            .await
            .expect("physical plan");
        let rendered = format!("{}", displayable(plan.as_ref()).indent(false));
        assert!(
            rendered.contains("FilterExec"),
            "the Filter node must survive, or UPDATE/DELETE lose their \
             WHERE and rewrite the whole table:\n{rendered}"
        );
    }

    // ─── INSERT opens its transaction only once its input is drained ───

    /// An input whose single partition yields `first` at once (when given),
    /// then `batch` only once `gate` fires; with the gate never fired it stays
    /// pending, like a document scan in the middle of a long OCR stretch
    /// after its first file.
    struct GatedExec {
        first: Option<RecordBatch>,
        batch: RecordBatch,
        gate: Mutex<Option<oneshot::Receiver<()>>>,
        properties: Arc<PlanProperties>,
    }

    impl GatedExec {
        fn new(batch: RecordBatch, gate: oneshot::Receiver<()>) -> Self {
            let properties = PlanProperties::new(
                EquivalenceProperties::new(batch.schema()),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            );
            Self {
                first: None,
                batch,
                gate: Mutex::new(Some(gate)),
                properties: Arc::new(properties),
            }
        }

        fn after(first: RecordBatch, batch: RecordBatch, gate: oneshot::Receiver<()>) -> Self {
            Self {
                first: Some(first),
                ..Self::new(batch, gate)
            }
        }
    }

    impl fmt::Debug for GatedExec {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "GatedExec")
        }
    }

    impl DisplayAs for GatedExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "GatedExec")
        }
    }

    impl ExecutionPlan for GatedExec {
        fn name(&self) -> &str {
            "GatedExec"
        }

        fn as_any(&self) -> &dyn Any {
            self
        }

        fn schema(&self) -> SchemaRef {
            self.batch.schema()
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
        ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> DataFusionResult<SendableRecordBatchStream> {
            let gate = self.gate.lock().unwrap().take().expect("executed once");
            let batch = self.batch.clone();
            let output = stream::once(async move {
                // A dropped sender also opens the gate; the tests keep it.
                let _ = gate.await;
                Ok(batch)
            });
            let output = stream::iter(self.first.clone().map(Ok)).chain(output);
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.batch.schema(),
                output,
            )))
        }
    }

    fn one_id_batch(id: i64) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![id]))]).unwrap()
    }

    /// A pool that cannot connect and says so within 50 ms: any `begin`
    /// fails fast instead of waiting.
    fn unreachable_pool() -> PgPool {
        PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(50))
            .connect_lazy("postgres://nobody@127.0.0.1:1/none")
            .expect("lazy pool")
    }

    /// The stand-in input is a well-formed leaf plan, so the insert treats it
    /// like a real scan.
    #[test]
    fn the_gated_input_is_a_leaf_plan() {
        let (_open, gate) = oneshot::channel();
        let input = Arc::new(GatedExec::new(one_id_batch(1), gate));
        assert_eq!(input.name(), "GatedExec");
        assert!(input.children().is_empty());
        assert!(input.as_any().is::<GatedExec>());
        assert_eq!(input.schema(), one_id_batch(1).schema());
        assert_eq!(format!("{input:?}"), "GatedExec");
        let same = Arc::clone(&input).with_new_children(vec![]).unwrap();
        assert_eq!(
            format!("{}", displayable(same.as_ref()).one_line()).trim(),
            "GatedExec"
        );
    }

    /// While the input has yielded nothing, the insert must not have begun a
    /// transaction. Before this fix `BEGIN` was sent before the first pull,
    /// so against this pool the insert failed within 50 ms ("Failed to begin
    /// transaction") instead of waiting for its input.
    #[tokio::test]
    async fn an_insert_over_a_pending_input_opens_no_transaction() {
        let pool = unreachable_pool();
        let (_open_gate, gate) = oneshot::channel();
        let input = Arc::new(GatedExec::new(one_id_batch(1), gate));
        let writer = SqlxPostgresInsertExec::new(
            Arc::new(pool.clone()),
            TableReference::partial("public", "never_written"),
            vec![],
            input,
            InsertOp::Append,
        );
        let ctx = SessionContext::new();
        let mut output = writer.execute(0, ctx.task_ctx()).expect("execute");
        let waited = time::timeout(Duration::from_millis(300), output.next()).await;
        assert!(
            waited.is_err(),
            "the insert finished before its input yielded: {:?}",
            waited.map(|item| item.map(|r| r.map(|b| b.num_rows())))
        );
        assert_eq!(
            pool.size(),
            0,
            "no connection may be taken for a pending input"
        );
    }

    /// The first batch is not a reason to begin either: a document scan
    /// yields a batch per file and parses the next file after it. Begun at
    /// the first batch, the transaction (and the destination's write lock)
    /// would be held through every later file's OCR. Against this pool a
    /// begin fails within 50 ms, so the insert would have ended at once.
    #[tokio::test]
    async fn an_insert_whose_input_yields_then_waits_opens_no_transaction() {
        let pool = unreachable_pool();
        let (_open_gate, gate) = oneshot::channel();
        let input = Arc::new(GatedExec::after(one_id_batch(1), one_id_batch(2), gate));
        let writer = SqlxPostgresInsertExec::new(
            Arc::new(pool.clone()),
            TableReference::partial("public", "never_written"),
            vec![],
            input,
            InsertOp::Append,
        );
        let ctx = SessionContext::new();
        let mut output = writer.execute(0, ctx.task_ctx()).expect("execute");
        let waited = time::timeout(Duration::from_millis(300), output.next()).await;
        assert!(
            waited.is_err(),
            "the insert began after the first batch: {:?}",
            waited.map(|item| item.map(|r| r.map(|b| b.num_rows())))
        );
        assert_eq!(pool.size(), 0, "no connection while the input is pending");
    }

    /// A batch is rendered in slices of at most `INSERT_SLICE_ROWS` rows.
    #[test]
    fn a_batch_is_rendered_in_bounded_slices() {
        assert_eq!(row_slices(0).count(), 0);
        assert_eq!(row_slices(1).collect::<Vec<_>>(), vec![(0, 1)]);
        assert_eq!(
            row_slices(2500).collect::<Vec<_>>(),
            vec![(0, 1024), (1024, 1024), (2048, 452)]
        );
    }

    /// The setting: a positive byte count, else the default.
    #[test]
    fn the_insert_buffer_bound_is_configurable() {
        assert_eq!(insert_buffer_bytes_from(None), DEFAULT_INSERT_BUFFER_BYTES);
        assert_eq!(
            insert_buffer_bytes_from(Some(" ")),
            DEFAULT_INSERT_BUFFER_BYTES
        );
        assert_eq!(insert_buffer_bytes_from(Some("536870912")), 536_870_912);
        assert_eq!(
            insert_buffer_bytes_from(Some("0")),
            DEFAULT_INSERT_BUFFER_BYTES
        );
        assert_eq!(
            insert_buffer_bytes_from(Some("lots")),
            DEFAULT_INSERT_BUFFER_BYTES
        );
    }

    /// The buffer is bounded: an input whose statements pass
    /// the insert buffer bound begins (here: fails to, at once) without waiting
    /// for the rest of its input, so a large generic insert never holds all
    /// of its statements in memory.
    #[tokio::test]
    async fn a_large_input_begins_once_its_statements_pass_the_bound() {
        let pool = unreachable_pool();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let big = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from_iter_values(0..2000))],
        )
        .unwrap();
        let (_open_gate, gate) = oneshot::channel();
        let writer = SqlxPostgresInsertExec::new(
            Arc::new(pool),
            TableReference::partial("public", "never_written"),
            vec![],
            Arc::new(GatedExec::after(big, one_id_batch(1), gate)),
            InsertOp::Append,
        );
        let ctx = SessionContext::new();
        let mut output = writer.execute(0, ctx.task_ctx()).expect("execute");
        let item = time::timeout(Duration::from_millis(2000), output.next())
            .await
            .expect("the insert began before its input ended")
            .expect("an item");
        let error = item.expect_err("the unreachable pool refuses the begin");
        assert!(
            error.to_string().contains("Failed to begin transaction"),
            "{error}"
        );
    }

    /// An append over an input with no rows touches nothing: no transaction,
    /// a count of zero. Before this fix it began and committed an empty
    /// transaction, which against this pool was an error.
    #[tokio::test]
    async fn an_append_with_no_rows_opens_no_transaction() {
        let pool = unreachable_pool();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let writer = SqlxPostgresInsertExec::new(
            Arc::new(pool.clone()),
            TableReference::partial("public", "never_written"),
            vec![],
            Arc::new(EmptyExec::new(schema)),
            InsertOp::Append,
        );
        let ctx = SessionContext::new();
        let batches = collect(Arc::new(writer), ctx.task_ctx())
            .await
            .expect("an empty append succeeds without a database");
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, 0);
        assert_eq!(pool.size(), 0);
    }

    /// An overwrite with no rows still has to empty the table, so it must
    /// still reach the database (here: fail to, with the begin error).
    #[tokio::test]
    async fn an_overwrite_with_no_rows_still_begins() {
        let pool = unreachable_pool();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let writer = SqlxPostgresInsertExec::new(
            Arc::new(pool),
            TableReference::partial("public", "never_written"),
            vec![],
            Arc::new(EmptyExec::new(schema)),
            InsertOp::Overwrite,
        );
        let ctx = SessionContext::new();
        let error = collect(Arc::new(writer), ctx.task_ctx())
            .await
            .expect_err("the overwrite must try to empty the table");
        assert!(
            error.to_string().contains("Failed to begin transaction"),
            "{error}"
        );
    }

    /// Live: after the input's first batch and while it is pending, the
    /// server shows no session of this insert at all, so none `idle in
    /// transaction`; once the input ends, both rows are committed.
    #[tokio::test]
    #[ignore]
    async fn live_no_session_is_idle_in_transaction_while_the_input_is_pending() {
        let (user, password) = (
            env::var("PG_USER").expect("PG_USER"),
            env::var("PG_PASSWORD").expect("PG_PASSWORD"),
        );
        let base = format!("postgres://{user}:{password}@127.0.0.1:5432/mydb?sslmode=disable");
        let admin = PgPool::connect(&base).await.expect("CI PostgreSQL service");
        let table = format!("insert_gate_probe_{}", process::id());
        sqlx::raw_sql(&format!(
            "CREATE TABLE IF NOT EXISTS public.{table} (id BIGINT)"
        ))
        .execute(&admin)
        .await
        .expect("create probe table");
        let application_name = format!("skardi_insert_gate_{}", process::id());
        let writer_pool =
            PgPool::connect_lazy(&format!("{base}&application_name={application_name}"))
                .expect("writer pool");

        let (open_gate, gate) = oneshot::channel();
        let writer = SqlxPostgresInsertExec::new(
            Arc::new(writer_pool.clone()),
            TableReference::partial("public", table.as_str()),
            vec![],
            Arc::new(GatedExec::after(one_id_batch(41), one_id_batch(42), gate)),
            InsertOp::Append,
        );
        let ctx = SessionContext::new();
        let insert = task::spawn(collect(Arc::new(writer), ctx.task_ctx()));

        time::sleep(Duration::from_millis(500)).await;
        let in_transaction: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE application_name = $1 AND state LIKE 'idle in transaction%'",
        )
        .bind(&application_name)
        .fetch_one(&admin)
        .await
        .expect("read pg_stat_activity");
        assert_eq!(
            in_transaction, 0,
            "a transaction is open across the pending input"
        );
        assert!(
            backends_for(&admin, &application_name).await.is_empty(),
            "the insert connected before its input yielded"
        );

        open_gate.send(()).expect("gate");
        let batches = insert.await.expect("join").expect("insert");
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, 2);
        let stored: i64 = sqlx::query_scalar(&format!(
            "SELECT count(*) FROM public.{table} WHERE id IN (41, 42)"
        ))
        .fetch_one(&admin)
        .await
        .unwrap();
        assert_eq!(stored, 2);
        writer_pool.close().await;
        sqlx::raw_sql(&format!("DROP TABLE public.{table}"))
            .execute(&admin)
            .await
            .unwrap();
    }
}
