use {
    backon::{ExponentialBuilder, Retryable},
    clap::Parser,
    digital_asset_types::dao::asset_data,
    futures::{future::BoxFuture, stream::FuturesUnordered, StreamExt},
    indicatif::HumanDuration,
    log::{debug, error},
    reqwest::{Client, Url as ReqwestUrl},
    sea_orm::{entity::*, sea_query::Expr, QueryFilter, SqlxPostgresConnector},
    serde::{Deserialize, Serialize},
    std::{
        borrow::Cow,
        sync::Arc,
        time::{Duration, SystemTime, UNIX_EPOCH},
    },
    tokio::{
        sync::mpsc::{unbounded_channel, UnboundedSender},
        task::{JoinError, JoinHandle},
        time::Instant,
    },
};

pub const METADATA_JSON_USER_AGENT: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36";

pub fn build_download_client(request_timeout_ms: u64) -> reqwest::Result<Client> {
    Client::builder()
        .timeout(Duration::from_millis(request_timeout_ms))
        .user_agent(METADATA_JSON_USER_AGENT)
        .build()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DownloadMetadataInfo {
    pub asset_data_id: Vec<u8>,
    pub uri: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DownloadMetadataJsonRetryConfig {
    pub retries: u8,
    pub retry_max_delay_ms: u64,
    pub retry_min_delay_ms: u64,
}

impl Default for DownloadMetadataJsonRetryConfig {
    fn default() -> Self {
        Self {
            retries: 1,
            retry_max_delay_ms: 10,
            retry_min_delay_ms: 1,
        }
    }
}

impl DownloadMetadataJsonRetryConfig {
    pub const fn new(retries: usize, retry_max_delay_ms: usize, retry_min_delay_ms: usize) -> Self {
        Self {
            retries: retries as u8,
            retry_max_delay_ms: retry_max_delay_ms as u64,
            retry_min_delay_ms: retry_min_delay_ms as u64,
        }
    }
}

impl DownloadMetadataInfo {
    pub fn new(asset_data_id: Vec<u8>, uri: String) -> Self {
        Self {
            asset_data_id,
            uri: uri.trim().replace('\0', ""),
        }
    }

    pub fn into_inner(self) -> (Vec<u8>, String) {
        (self.asset_data_id, self.uri)
    }
}

pub type DownloadMetadataNotifier = Box<
    dyn Fn(
            DownloadMetadataInfo,
        ) -> BoxFuture<'static, Result<(), Box<dyn std::error::Error + Send + Sync>>>
        + Sync
        + Send,
>;

pub async fn create_download_metadata_notifier(
    download_metadata_json_sender: UnboundedSender<DownloadMetadataInfo>,
) -> DownloadMetadataNotifier {
    Box::new(move |info: DownloadMetadataInfo| -> BoxFuture<'static, Result<(), Box<dyn std::error::Error + Send + Sync>>>
    {
        let task = download_metadata_json_sender.send(info).map_err(Into::into);

        Box::pin(async move { task })
    })
}

#[derive(Parser, Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct MetadataJsonDownloadWorkerArgs {
    /// The number of worker threads
    #[arg(long, env, default_value = "25")]
    pub metadata_json_download_worker_count: usize,
    /// The request timeout in milliseconds
    #[arg(long, env, default_value = "5000")]
    pub metadata_json_download_worker_request_timeout: u64,
}

pub struct StopMetadataJsonDownloadWorker {
    pub exit_tx: tokio::sync::oneshot::Sender<()>,
    pub handle: JoinHandle<()>,
}

impl StopMetadataJsonDownloadWorker {
    pub async fn stop(self) -> Result<(), JoinError> {
        self.exit_tx.send(()).expect("stop signal");

        self.handle.await
    }
}

pub struct MetadataJsonDownloadWorker {
    worker_count: usize,
    pool: sqlx::PgPool,
    retry: Arc<DownloadMetadataJsonRetryConfig>,
    client: reqwest::Client,
}

pub type RunningMetadataJsonDownloadWorker = (
    UnboundedSender<DownloadMetadataInfo>,
    StopMetadataJsonDownloadWorker,
);

impl MetadataJsonDownloadWorker {
    pub fn build() -> MetadataJsonDownloadWorkerBuilder {
        MetadataJsonDownloadWorkerBuilder::default()
    }

    pub fn run(self) -> RunningMetadataJsonDownloadWorker {
        let pool = self.pool;
        let config = self.retry;
        let worker_count = self.worker_count;
        let client = self.client;

        let (sender, mut rx) = unbounded_channel::<DownloadMetadataInfo>();
        let (exit_tx, mut exit_rx) = tokio::sync::oneshot::channel::<()>();

        let handle = tokio::spawn(async move {
            let mut handlers = FuturesUnordered::new();
            let download_config = Arc::clone(&config);

            tokio::select! {
                _ = async {
                    while let Some(download_metadata_info) = rx.recv().await {
                        if handlers.len() >= worker_count {
                            handlers.next().await;
                        }

                        let pool = pool.clone();
                        let client = client.clone();

                        handlers.push(spawn_task(
                            client,
                            pool,
                            download_metadata_info,
                            Arc::clone(&download_config),
                        ));
                    }
                } => {},

                _ = &mut exit_rx => {
                }
            }

            while handlers.next().await.is_some() {}
        });

        (sender, StopMetadataJsonDownloadWorker { handle, exit_tx })
    }
}

#[derive(Default)]
pub struct MetadataJsonDownloadWorkerBuilder {
    worker_count: Option<usize>,
    request_timeout: Option<u64>,
    pool: Option<sqlx::PgPool>,
    retry: Option<Arc<DownloadMetadataJsonRetryConfig>>,
}

impl MetadataJsonDownloadWorkerBuilder {
    pub const fn worker_count(mut self, count: usize) -> Self {
        self.worker_count = Some(count);
        self
    }

    pub const fn request_timeout(mut self, timeout: u64) -> Self {
        self.request_timeout = Some(timeout);
        self
    }

    pub fn pool(mut self, pool: sqlx::PgPool) -> Self {
        self.pool = Some(pool);
        self
    }

    pub fn retry(mut self, retry: Arc<DownloadMetadataJsonRetryConfig>) -> Self {
        self.retry = Some(retry);
        self
    }

    pub fn build(self) -> Result<MetadataJsonDownloadWorker, MetadataJsonDownloadWorkerError> {
        let request_timeout = self
            .request_timeout
            .ok_or(MetadataJsonDownloadWorkerError::Option)?;

        let client = build_download_client(request_timeout)?;

        Ok(MetadataJsonDownloadWorker {
            worker_count: self
                .worker_count
                .ok_or(MetadataJsonDownloadWorkerError::Option)?,
            pool: self.pool.ok_or(MetadataJsonDownloadWorkerError::Option)?,
            retry: self.retry.ok_or(MetadataJsonDownloadWorkerError::Option)?,
            client,
        })
    }
}

#[derive(thiserror::Error, Debug)]
pub enum MetadataJsonDownloadWorkerError {
    #[error("option error")]
    Option,
    #[error("send error")]
    Send,
    #[error("join error: {0}")]
    Join(#[from] tokio::task::JoinError),
    #[error("reqwest: {0}")]
    Reqwest(#[from] reqwest::Error),
}

fn spawn_task(
    client: Client,
    pool: sqlx::PgPool,
    download_metadata_info: DownloadMetadataInfo,
    config: Arc<DownloadMetadataJsonRetryConfig>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let timing = Instant::now();
        let asset_data_id =
            bs58::encode(download_metadata_info.asset_data_id.clone()).into_string();

        let result = tokio::time::timeout(
            Duration::from_millis(1000), // 1 second total timeout
            perform_metadata_json_task(client, pool, &download_metadata_info, config),
        )
        .await;

        match result {
            Ok(Ok(())) => {
                crate::metrics::METADATA_JSON_DOWNLOAD_SUCCESS_COUNT.inc();
            }
            Ok(Err(e)) => {
                error!(target: "eprintln", "# Asset {} failed: {}", asset_data_id, e);
                crate::metrics::METADATA_JSON_DOWNLOAD_ERROR_COUNT.inc();
            }
            Err(_timeout) => {
                error!("Asset {} timed out after 1 second", asset_data_id);
            }
        }

        debug!(
            "Asset {} finished in {}",
            asset_data_id,
            HumanDuration(timing.elapsed())
        );
    })
}

#[derive(thiserror::Error, Debug)]
pub enum FetchMetadataJsonError {
    #[error("reqwest: {0}")]
    GenericReqwest(#[from] reqwest::Error),
    #[error("json parse for url({url}) with {source}")]
    Parse {
        source: reqwest::Error,
        url: ReqwestUrl,
    },
    #[error("json deserialize for url({url}) with {source}")]
    Deserialize {
        source: serde_json::Error,
        url: ReqwestUrl,
    },
    #[error("response {status} for url ({url}) with {source}")]
    Response {
        source: reqwest::Error,
        url: ReqwestUrl,
        status: StatusCode,
    },
    #[error("url parse: {0}")]
    Url(#[from] url::ParseError),
}

#[derive(Debug, derive_more::Display)]
pub enum StatusCode {
    Unknown,
    Code(reqwest::StatusCode),
}

fn decode_and_sanitize_metadata_json(bytes: &[u8]) -> Result<serde_json::Value, serde_json::Error> {
    let value = match serde_json::from_slice::<serde_json::Value>(bytes) {
        Ok(value) => value,
        Err(_) => {
            // Non-UTF-8 body (e.g. Latin-1 `é`); fall back to Windows-1252.
            let (text, _, _) = encoding_rs::WINDOWS_1252.decode(bytes);
            serde_json::from_str::<serde_json::Value>(&text)?
        }
    };

    Ok(sanitize_json_nuls(value))
}

// Strip NUL from keys/strings; Postgres jsonb rejects it.
fn sanitize_json_nuls(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::String(s) => serde_json::Value::String(s.replace('\0', "")),
        serde_json::Value::Array(arr) => {
            serde_json::Value::Array(arr.into_iter().map(sanitize_json_nuls).collect())
        }
        serde_json::Value::Object(map) => serde_json::Value::Object(
            map.into_iter()
                .map(|(k, v)| (k.replace('\0', ""), sanitize_json_nuls(v)))
                .collect(),
        ),
        other => other,
    }
}

const IPFS_GATEWAY: &str = "https://ipfs.filebase.io/ipfs/";
const ARWEAVE_GATEWAY: &str = "https://arweave.net/";

// Public IPFS gateways that are shut down or refuse non-browser clients.
// Metadata hosted on them is fetched through IPFS_GATEWAY instead.
const REPLACED_IPFS_GATEWAYS: &[&str] = &[
    "cloudflare-ipfs.com",
    "cf-ipfs.com",
    "ipfs.io",
    "gateway.ipfs.io",
    "dweb.link",
    "nftstorage.link",
    "w3s.link",
];

// Rewrite `ipfs://`/`ar://` URIs and replaced IPFS gateways to a working HTTP gateway.
fn normalize_metadata_uri(uri: &str) -> Cow<'_, str> {
    let trimmed = uri.trim();

    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        return replace_ipfs_gateway(trimmed).map_or(Cow::Borrowed(uri), Cow::Owned);
    }

    if let Some(rest) = trimmed.strip_prefix("ipfs://") {
        let rest = rest.strip_prefix("ipfs/").unwrap_or(rest);
        return Cow::Owned(format!("{IPFS_GATEWAY}{rest}"));
    }

    if let Some(rest) = trimmed.strip_prefix("ar://") {
        return Cow::Owned(format!("{ARWEAVE_GATEWAY}{rest}"));
    }

    if is_bare_cid(trimmed) {
        return Cow::Owned(format!("{IPFS_GATEWAY}{trimmed}"));
    }

    Cow::Borrowed(uri)
}

// Handles path gateways (`https://ipfs.io/ipfs/<cid>/..`) and subdomain gateways
// (`https://<cid>.ipfs.nftstorage.link/..`) on the replaced hosts only.
fn replace_ipfs_gateway(uri: &str) -> Option<String> {
    let url = ReqwestUrl::parse(uri).ok()?;
    let host = url.host_str()?;

    let mut rest = if REPLACED_IPFS_GATEWAYS.contains(&host) {
        url.path().strip_prefix("/ipfs/")?.to_string()
    } else {
        let (cid, gateway) = host.split_once(".ipfs.")?;
        if !REPLACED_IPFS_GATEWAYS.contains(&gateway) {
            return None;
        }
        format!("{cid}{}", url.path().trim_end_matches('/'))
    };

    if let Some(query) = url.query() {
        rest.push('?');
        rest.push_str(query);
    }

    Some(format!("{IPFS_GATEWAY}{rest}"))
}

// Bare CIDv0 used as the metadata uri (no scheme); validated to avoid false positives.
// CIDv0 is base58btc of a sha2-256 multihash (0x12 0x20 + 32-byte digest).
fn is_bare_cid(uri: &str) -> bool {
    let candidate = uri.split(['/', '?', '#']).next().unwrap_or(uri);

    if candidate.len() != 46 || !candidate.starts_with("Qm") {
        return false;
    }

    matches!(
        bs58::decode(candidate).into_vec().as_deref(),
        Ok([0x12, 0x20, rest @ ..]) if rest.len() == 32
    )
}

async fn fetch_metadata_json(
    client: Client,
    metadata_json_url: &str,
    config: Arc<DownloadMetadataJsonRetryConfig>,
) -> Result<serde_json::Value, FetchMetadataJsonError> {
    (|| async {
        let url = ReqwestUrl::parse(&normalize_metadata_uri(metadata_json_url))?;

        let response = client.get(url.clone()).send().await?;

        match response.error_for_status() {
            Ok(res) => {
                // A uri that serves the artwork itself carries no json to parse.
                if res
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    .map_or(false, |value| value.trim_start().starts_with("image/"))
                {
                    return Ok(serde_json::json!({ "image": url.to_string() }));
                }

                let bytes = res
                    .bytes()
                    .await
                    .map_err(|source| FetchMetadataJsonError::Parse {
                        source,
                        url: url.clone(),
                    })?;

                decode_and_sanitize_metadata_json(&bytes)
                    .map_err(|source| FetchMetadataJsonError::Deserialize { source, url })
            }
            Err(source) => {
                let status = source
                    .status()
                    .map(StatusCode::Code)
                    .unwrap_or(StatusCode::Unknown);

                Err(FetchMetadataJsonError::Response {
                    source,
                    url,
                    status,
                })
            }
        }
    })
    .retry(
        &ExponentialBuilder::default()
            .with_max_times(config.retries.into())
            .with_min_delay(Duration::from_millis(config.retry_min_delay_ms))
            .with_max_delay(Duration::from_millis(config.retry_max_delay_ms)),
    )
    .await
}

#[derive(thiserror::Error, Debug)]
pub enum MetadataJsonTaskError {
    #[error("sea orm: {0}")]
    SeaOrm(#[from] sea_orm::DbErr),
    #[error("metadata json: {0}")]
    Fetch(#[from] FetchMetadataJsonError),
    #[error("asset not found in the db")]
    AssetNotFound,
}

pub async fn perform_metadata_json_task(
    client: Client,
    pool: sqlx::PgPool,
    download_metadata_info: &DownloadMetadataInfo,
    config: Arc<DownloadMetadataJsonRetryConfig>,
) -> Result<(), MetadataJsonTaskError> {
    match fetch_metadata_json(client, &download_metadata_info.uri, config).await {
        Ok(metadata) => {
            let active_model = asset_data::ActiveModel {
                id: Set(download_metadata_info.asset_data_id.clone()),
                metadata: Set(metadata),
                reindex: Set(Some(false)),
                ..Default::default()
            };

            let conn = SqlxPostgresConnector::from_sqlx_postgres_pool(pool);

            active_model.update(&conn).await?;

            Ok(())
        }
        Err(e) => {
            let tried_at = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);

            let metadata = serde_json::json!({
                "_das_status": "unreachable",
                "_das_url": download_metadata_info.uri,
                "_das_reason": e.to_string(),
                "_das_tried_at": tried_at,
            });

            let conn = SqlxPostgresConnector::from_sqlx_postgres_pool(pool);

            asset_data::Entity::update_many()
                .col_expr(asset_data::Column::Metadata, Expr::value(metadata))
                .col_expr(asset_data::Column::Reindex, Expr::value(Some(false)))
                .filter(asset_data::Column::Id.eq(download_metadata_info.asset_data_id.clone()))
                .filter(Expr::cust(
                    r#"(metadata = '"processing"'::jsonb OR metadata->>'_das_status' = 'unreachable')"#,
                ))
                .exec(&conn)
                .await?;

            // A row still holding real json keeps it: the filter above leaves it
            // untouched. Clear reindex so a dead uri is not refetched every sweep.
            asset_data::Entity::update_many()
                .col_expr(asset_data::Column::Reindex, Expr::value(Some(false)))
                .filter(asset_data::Column::Id.eq(download_metadata_info.asset_data_id.clone()))
                .exec(&conn)
                .await?;

            Err(MetadataJsonTaskError::Fetch(e))
        }
    }
}

pub struct DownloadMetadata {
    client: Client,
    pool: sqlx::PgPool,
}

impl DownloadMetadata {
    pub const fn new(client: Client, pool: sqlx::PgPool) -> Self {
        Self { client, pool }
    }

    pub async fn handle_download(
        &self,
        download_metadata_info: &DownloadMetadataInfo,
        config: Arc<DownloadMetadataJsonRetryConfig>,
    ) -> Result<(), MetadataJsonTaskError> {
        let result = tokio::time::timeout(
            Duration::from_millis(1000), // 1 second total timeout
            perform_metadata_json_task(
                self.client.clone(),
                self.pool.clone(),
                download_metadata_info,
                config,
            ),
        )
        .await;

        match result {
            Ok(Ok(())) => Ok(()),
            Ok(e) => e,
            Err(_timeout) => {
                error!("Asset timed out after 1 second");
                Ok(())
            }
        }
    }
}
