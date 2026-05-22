// NFT FCFS Mint Bot — Rust implementation
// Inspired by Zun (@Zun2025) March 2026 thread.
// Optimized for sub-100ms total mint pipeline on hyped FCFS allowlist drops.

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use alloy::network::{EthereumWallet, TransactionBuilder};
use alloy::primitives::{Address, Bytes, U256};
use alloy::providers::{Provider, ProviderBuilder};
use alloy::rpc::types::TransactionRequest;
use alloy::signers::local::PrivateKeySigner;
use alloy::signers::Signer;
use anyhow::{anyhow, Context, Result};
use chrono::{DateTime, Utc};
use clap::Parser;
use futures::future::join_all;
use reqwest::header::{HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use tokio::time::sleep;
use tracing::{debug, error, info, warn};

#[derive(Parser, Debug)]
#[command(name = "mintbot")]
struct Args {
    #[arg(long, default_value = "config/config.yaml")]
    config: String,
}

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize, Clone)]
struct Config {
    targets: Vec<TargetConfig>,
    schedule: ScheduleConfig,
    wallets: Vec<WalletConfig>,
    chains: HashMap<String, ChainConfig>,
    opensea: OpenSeaConfig,
    magiceden: MagicEdenConfig,
}

#[derive(Debug, Deserialize, Clone)]
struct TargetConfig {
    platform: String, // "opensea" | "magiceden" | "direct"
    chain: String,
    contract: String,
    #[serde(default = "default_quantity")]
    quantity: u32,
    #[serde(default)]
    slug: String,
    // direct-mode fields
    #[serde(default)]
    mint_function: String,
    #[serde(default)]
    mint_args: Vec<serde_yaml::Value>,
    #[serde(default)]
    mint_value_eth: f64,
    #[serde(default = "default_max_per_wallet")]
    max_per_wallet: u32,
}

fn default_quantity() -> u32 { 1 }
fn default_max_per_wallet() -> u32 { 1 }

#[derive(Debug, Deserialize, Clone)]
struct ScheduleConfig {
    start_time: Option<String>,
    warmup_lead_seconds: f64,
    hammer_lead_seconds: f64,
    hammer_interval_ms: u64,
    poll_schedule_interval_s: u64,
    max_hammer_attempts: u32,
}

#[derive(Debug, Deserialize, Clone)]
struct WalletConfig {
    name: String,
    private_key: String,
}

#[derive(Debug, Deserialize, Clone)]
struct ChainConfig {
    rpc: String,
    chain_id: u64,
    #[serde(default = "default_eip1559")]
    eip1559: bool,
    max_priority_gwei: f64,
    max_fee_gwei: f64,
    #[serde(default)]
    explorer: String,
    #[serde(default)]
    has_preconf: bool,
}

fn default_eip1559() -> bool { true }

#[derive(Debug, Deserialize, Clone)]
struct OpenSeaConfig {
    gql_endpoint: String,
    app_id: String,
    origin: String,
    #[serde(default)]
    access_token: String,
    #[serde(default)]
    refresh_token: String,
}

#[derive(Debug, Deserialize, Clone)]
struct MagicEdenConfig {
    api_endpoint: String,
    paths: HashMap<String, String>,
}

// ---------------------------------------------------------------------------
// Wallet state
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct LiveWallet {
    name: String,
    address: Address,
    signer: PrivateKeySigner,
    nonce: Arc<RwLock<u64>>,
    balance: Arc<RwLock<U256>>,
}

// ---------------------------------------------------------------------------
// OpenSea internal API client
// ---------------------------------------------------------------------------

struct OpenSeaClient {
    http: reqwest::Client,
    cfg: OpenSeaConfig,
}

#[derive(Serialize)]
struct GqlRequest<'a> {
    query: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    variables: Option<serde_json::Value>,
    #[serde(rename = "operationName", skip_serializing_if = "Option::is_none")]
    operation_name: Option<&'a str>,
}

#[derive(Debug, Clone)]
struct CalldataReady {
    to: Address,
    data: Bytes,
    value: U256,
}

impl OpenSeaClient {
    fn new(cfg: &OpenSeaConfig) -> Result<Self> {
        let mut headers = HeaderMap::new();
        headers.insert("x-app-id", HeaderValue::from_str(&cfg.app_id)?);
        headers.insert("content-type", HeaderValue::from_static("application/json"));
        headers.insert("origin", HeaderValue::from_str(&cfg.origin)?);
        headers.insert("referer", HeaderValue::from_str(&format!("{}/", cfg.origin))?);
        headers.insert(
            "user-agent",
            HeaderValue::from_static(
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 \
                 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36",
            ),
        );
        headers.insert("accept", HeaderValue::from_static("*/*"));
        headers.insert("accept-language", HeaderValue::from_static("en-US,en;q=0.9"));

        // Cookies via header (reqwest cookie store also works but explicit is faster)
        if !cfg.access_token.is_empty() {
            let cookie = format!(
                "access_token={}; refresh_token={}",
                cfg.access_token, cfg.refresh_token
            );
            headers.insert("cookie", HeaderValue::from_str(&cookie)?);
        }

        let http = reqwest::Client::builder()
            .http2_prior_knowledge()
            .http2_keep_alive_interval(Duration::from_secs(10))
            .http2_keep_alive_while_idle(true)
            .timeout(Duration::from_secs(8))
            .connect_timeout(Duration::from_secs(3))
            .tcp_nodelay(true)
            .pool_idle_timeout(Duration::from_secs(120))
            .pool_max_idle_per_host(8)
            .default_headers(headers)
            .build()?;

        Ok(Self {
            http,
            cfg: cfg.clone(),
        })
    }

    /// Keep TLS+HTTP/2 connection hot.
    async fn warm(&self) -> Result<()> {
        let _ = self
            .http
            .post(&self.cfg.gql_endpoint)
            .json(&GqlRequest {
                query: "query Ping { __typename }",
                variables: None,
                operation_name: None,
            })
            .send()
            .await?;
        Ok(())
    }

    /// Batch swap() query for N wallets via field aliasing.
    async fn fetch_swap_batch(
        &self,
        wallets: &[LiveWallet],
        chain: &str,
        contract: &str,
        quantity: u32,
    ) -> Result<HashMap<String, CalldataReady>> {
        let mut q = String::from("query B {\n");
        for (i, w) in wallets.iter().enumerate() {
            q.push_str(&format!(
                r#"  w{i}: swap(
    address: "{addr}"
    fromAssets: [{{ asset: {{ chain: "{chain}", contractAddress: "0x0000000000000000000000000000000000000000" }} }}]
    toAssets: [{{ asset: {{ chain: "{chain}", contractAddress: "{contract}", tokenId: "0" }}, quantity: "{qty}" }}]
    action: MINT
    capabilities: {{ eip7702: false }}
  ) {{
    actions {{
      ... on TransactionAction {{
        __typename
        transactionSubmissionData {{ to data value }}
      }}
    }}
    errors {{ __typename code message }}
  }}
"#,
                i = i,
                addr = format!("{:?}", w.address).to_lowercase(),
                chain = chain,
                contract = contract,
                qty = quantity,
            ));
        }
        q.push_str("}\n");

        let resp = self
            .http
            .post(&self.cfg.gql_endpoint)
            .json(&GqlRequest {
                query: &q,
                variables: None,
                operation_name: Some("B"),
            })
            .send()
            .await?;

        let status = resp.status();
        let body: serde_json::Value = resp.json().await.context("opensea response not json")?;
        if !status.is_success() {
            return Err(anyhow!("opensea HTTP {}: {}", status, body));
        }

        let data = body.get("data").cloned().unwrap_or(serde_json::Value::Null);
        let mut out = HashMap::new();

        for (i, w) in wallets.iter().enumerate() {
            let key = format!("w{i}");
            let node = match data.get(&key) {
                Some(n) => n,
                None => continue,
            };
            // errors per alias?
            if let Some(errs) = node.get("errors").and_then(|e| e.as_array()) {
                if !errs.is_empty() {
                    debug!("wallet {} got errors: {:?}", w.name, errs);
                    continue;
                }
            }
            let actions = node.get("actions").and_then(|a| a.as_array());
            if let Some(actions) = actions {
                for a in actions {
                    if a.get("__typename").and_then(|t| t.as_str()) == Some("TransactionAction") {
                        if let Some(tx) = a.get("transactionSubmissionData") {
                            let to_str = tx.get("to").and_then(|v| v.as_str()).unwrap_or("");
                            let data_str = tx.get("data").and_then(|v| v.as_str()).unwrap_or("");
                            let value_str = tx.get("value").and_then(|v| v.as_str()).unwrap_or("0");
                            if let (Ok(to), Ok(data)) = (
                                Address::from_str(to_str),
                                hex::decode(data_str.trim_start_matches("0x")),
                            ) {
                                let value = U256::from_str(value_str).unwrap_or(U256::ZERO);
                                out.insert(
                                    w.name.clone(),
                                    CalldataReady {
                                        to,
                                        data: Bytes::from(data),
                                        value,
                                    },
                                );
                            }
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    /// Poll dropBySlug to detect mint start time.
    async fn drop_schedule(&self, slug: &str) -> Result<Option<DateTime<Utc>>> {
        let q = r#"
            query DropQuery($slug: String!) {
              dropBySlug(slug: $slug) {
                stages { startTime endTime label index }
                contractAddress
                chain { identifier }
              }
            }
        "#;
        let resp = self
            .http
            .post(&self.cfg.gql_endpoint)
            .json(&GqlRequest {
                query: q,
                variables: Some(serde_json::json!({"slug": slug})),
                operation_name: Some("DropQuery"),
            })
            .send()
            .await?;
        let body: serde_json::Value = resp.json().await?;
        let stages = body
            .get("data")
            .and_then(|d| d.get("dropBySlug"))
            .and_then(|d| d.get("stages"))
            .and_then(|s| s.as_array())
            .cloned()
            .unwrap_or_default();
        let now = Utc::now();
        for s in stages {
            if let Some(start) = s.get("startTime").and_then(|t| t.as_str()) {
                if let Ok(dt) = DateTime::parse_from_rfc3339(start) {
                    let dt: DateTime<Utc> = dt.with_timezone(&Utc);
                    if dt > now {
                        return Ok(Some(dt));
                    }
                }
            }
        }
        Ok(None)
    }
}

// ---------------------------------------------------------------------------
// Magic Eden client
// ---------------------------------------------------------------------------

struct MagicEdenClient {
    http: reqwest::Client,
    cfg: MagicEdenConfig,
}

impl MagicEdenClient {
    fn new(cfg: &MagicEdenConfig) -> Result<Self> {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", HeaderValue::from_static("application/json"));
        headers.insert("origin", HeaderValue::from_static("https://magiceden.io"));
        headers.insert("referer", HeaderValue::from_static("https://magiceden.io/"));
        headers.insert(
            "user-agent",
            HeaderValue::from_static(
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 \
                 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36",
            ),
        );

        let http = reqwest::Client::builder()
            .http2_prior_knowledge()
            .timeout(Duration::from_secs(8))
            .tcp_nodelay(true)
            .default_headers(headers)
            .build()?;
        Ok(Self {
            http,
            cfg: cfg.clone(),
        })
    }

    async fn fetch_calldata(
        &self,
        chain: &str,
        contract: &str,
        wallet: Address,
        quantity: u32,
    ) -> Result<Option<CalldataReady>> {
        let path = self
            .cfg
            .paths
            .get(chain)
            .cloned()
            .unwrap_or_else(|| format!("/{}", chain));
        let url = format!("{}{}/execute/mint/v1", self.cfg.api_endpoint, path);

        let payload = serde_json::json!({
            "items": [{"collection": contract, "quantity": quantity}],
            "taker": format!("{:?}", wallet),
            "source": "magiceden.io",
        });

        let resp = self.http.post(&url).json(&payload).send().await?;
        if !resp.status().is_success() {
            return Ok(None);
        }
        let body: serde_json::Value = resp.json().await?;
        let steps = body.get("steps").and_then(|s| s.as_array());
        if let Some(steps) = steps {
            for step in steps {
                if step.get("kind").and_then(|k| k.as_str()) == Some("transaction") {
                    if let Some(items) = step.get("items").and_then(|i| i.as_array()) {
                        for item in items {
                            if let Some(d) = item.get("data") {
                                let to_str = d.get("to").and_then(|v| v.as_str()).unwrap_or("");
                                let data_str = d.get("data").and_then(|v| v.as_str()).unwrap_or("");
                                let value_v = d.get("value");
                                let value = match value_v {
                                    Some(v) if v.is_string() => {
                                        let s = v.as_str().unwrap();
                                        if let Some(stripped) = s.strip_prefix("0x") {
                                            U256::from_str_radix(stripped, 16)
                                                .unwrap_or(U256::ZERO)
                                        } else {
                                            U256::from_str(s).unwrap_or(U256::ZERO)
                                        }
                                    }
                                    Some(v) if v.is_number() => {
                                        U256::from(v.as_u64().unwrap_or(0))
                                    }
                                    _ => U256::ZERO,
                                };
                                if let (Ok(to), Ok(data)) = (
                                    Address::from_str(to_str),
                                    hex::decode(data_str.trim_start_matches("0x")),
                                ) {
                                    return Ok(Some(CalldataReady {
                                        to,
                                        data: Bytes::from(data),
                                        value,
                                    }));
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(None)
    }
}

// ---------------------------------------------------------------------------
// Direct contract encoder
// ---------------------------------------------------------------------------

fn encode_direct_mint(target: &TargetConfig) -> Result<CalldataReady> {
    use sha3::{Digest, Keccak256};

    // 4-byte selector
    let mut hasher = Keccak256::new();
    hasher.update(target.mint_function.as_bytes());
    let hash = hasher.finalize();
    let selector = &hash[..4];

    // Parse ABI types
    let inner = target
        .mint_function
        .split_once('(')
        .and_then(|(_, rest)| rest.rsplit_once(')').map(|(args, _)| args.to_string()))
        .unwrap_or_default();
    let types: Vec<&str> = if inner.is_empty() {
        vec![]
    } else {
        inner.split(',').map(|s| s.trim()).collect()
    };

    // Simple ABI encoding for common types
    let mut encoded = Vec::new();
    for (i, t) in types.iter().enumerate() {
        let arg = target
            .mint_args
            .get(i)
            .ok_or_else(|| anyhow!("missing arg {} for {}", i, target.mint_function))?;
        match *t {
            "uint256" | "uint" | "uint128" | "uint64" | "uint32" | "uint16" | "uint8" => {
                let v = arg.as_u64().ok_or_else(|| anyhow!("arg {} not u64", i))?;
                let mut buf = [0u8; 32];
                buf[24..].copy_from_slice(&v.to_be_bytes());
                encoded.extend_from_slice(&buf);
            }
            "address" => {
                let s = arg.as_str().ok_or_else(|| anyhow!("arg {} not string", i))?;
                let addr = Address::from_str(s)?;
                let mut buf = [0u8; 32];
                buf[12..].copy_from_slice(addr.as_slice());
                encoded.extend_from_slice(&buf);
            }
            "bool" => {
                let v = arg.as_bool().ok_or_else(|| anyhow!("arg {} not bool", i))?;
                let mut buf = [0u8; 32];
                if v {
                    buf[31] = 1;
                }
                encoded.extend_from_slice(&buf);
            }
            other => return Err(anyhow!("unsupported abi type: {}", other)),
        }
    }

    let mut data = Vec::with_capacity(4 + encoded.len());
    data.extend_from_slice(selector);
    data.extend_from_slice(&encoded);

    let value_wei = (target.mint_value_eth * 1e18) as u128;
    Ok(CalldataReady {
        to: Address::from_str(&target.contract)?,
        data: Bytes::from(data),
        value: U256::from(value_wei),
    })
}

// ---------------------------------------------------------------------------
// Mint orchestrator
// ---------------------------------------------------------------------------

async fn fire_one(
    chain_cfg: &ChainConfig,
    rpc_url: &str,
    wallet: &LiveWallet,
    payload: &CalldataReady,
    explorer: &str,
) -> Result<String> {
    let provider = ProviderBuilder::new()
        .wallet(EthereumWallet::from(wallet.signer.clone()))
        .connect_http(rpc_url.parse()?);

    let nonce = *wallet.nonce.read().await;

    let priority_fee = (chain_cfg.max_priority_gwei * 1e9) as u128;
    let max_fee = (chain_cfg.max_fee_gwei * 1e9) as u128;

    let mut tx = TransactionRequest::default()
        .with_to(payload.to)
        .with_input(payload.data.clone())
        .with_value(payload.value)
        .with_nonce(nonce)
        .with_chain_id(chain_cfg.chain_id)
        .with_gas_limit(350_000);

    if chain_cfg.eip1559 {
        tx = tx
            .with_max_priority_fee_per_gas(priority_fee)
            .with_max_fee_per_gas(max_fee);
    } else {
        tx = tx.with_gas_price(max_fee);
    }

    let sent = provider.send_transaction(tx).await?;
    let hash = *sent.tx_hash();

    // Bump local nonce
    {
        let mut n = wallet.nonce.write().await;
        *n += 1;
    }

    info!(
        "  ✅ {} sent: {}{:#x}",
        wallet.name, explorer, hash
    );
    Ok(format!("{:#x}", hash))
}

async fn warmup_wallets(
    rpc_url: &str,
    wallets: &[LiveWallet],
) -> Result<()> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    let provider = Arc::new(provider);

    let tasks = wallets.iter().map(|w| {
        let p = provider.clone();
        let w = w.clone();
        async move {
            let nonce = p.get_transaction_count(w.address).pending().await;
            let bal = p.get_balance(w.address).await;
            match (nonce, bal) {
                (Ok(n), Ok(b)) => {
                    *w.nonce.write().await = n;
                    *w.balance.write().await = b;
                    info!(
                        "  {} ({:?}) nonce={} bal={}",
                        w.name,
                        w.address,
                        n,
                        format_eth(b)
                    );
                }
                (n, b) => {
                    warn!("  {} warmup failed: nonce={:?} bal={:?}", w.name, n, b);
                }
            }
        }
    });
    join_all(tasks).await;
    Ok(())
}

fn format_eth(wei: U256) -> String {
    let eth = wei.to::<u128>() as f64 / 1e18;
    format!("{:.6}", eth)
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

#[tokio::main(flavor = "multi_thread", worker_threads = 8)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_target(false)
        .init();

    let args = Args::parse();
    let cfg_text = std::fs::read_to_string(&args.config)
        .with_context(|| format!("reading config {}", args.config))?;
    let cfg: Config = serde_yaml::from_str(&cfg_text).context("parsing config yaml")?;

    info!(
        "=== NFT Mint Bot (Rust) — {} targets, {} wallets ===",
        cfg.targets.len(),
        cfg.wallets.iter().filter(|w| !w.private_key.is_empty()).count()
    );

    // Build live wallets
    let mut wallets = Vec::new();
    for w in &cfg.wallets {
        if w.private_key.is_empty() {
            continue;
        }
        let signer: PrivateKeySigner = w.private_key.parse()?;
        let address = signer.address();
        wallets.push(LiveWallet {
            name: w.name.clone(),
            address,
            signer,
            nonce: Arc::new(RwLock::new(0)),
            balance: Arc::new(RwLock::new(U256::ZERO)),
        });
    }
    if wallets.is_empty() {
        return Err(anyhow!("no wallets configured"));
    }

    // Init platform clients
    let need_opensea = cfg.targets.iter().any(|t| t.platform == "opensea");
    let need_me = cfg.targets.iter().any(|t| t.platform == "magiceden");
    let os_client = if need_opensea {
        Some(Arc::new(OpenSeaClient::new(&cfg.opensea)?))
    } else {
        None
    };
    let me_client = if need_me {
        Some(Arc::new(MagicEdenClient::new(&cfg.magiceden)?))
    } else {
        None
    };

    // Resolve mint time
    let fire_at = resolve_fire_time(&cfg, os_client.as_deref()).await?;
    info!(
        "Mint fire time: {} ({}s from now)",
        fire_at.to_rfc3339(),
        (fire_at - Utc::now()).num_seconds()
    );

    // Wait until warm-up window
    let warmup_at = fire_at - chrono::Duration::milliseconds((cfg.schedule.warmup_lead_seconds * 1000.0) as i64);
    sleep_until_utc(warmup_at).await;

    info!("=== WARM-UP PHASE ===");
    let chains_used: Vec<String> = cfg
        .targets
        .iter()
        .map(|t| t.chain.clone())
        .collect::<std::collections::HashSet<_>>()
        .into_iter()
        .collect();
    let mut warmup_tasks = Vec::new();
    for chain in &chains_used {
        let chain_cfg = cfg
            .chains
            .get(chain)
            .ok_or_else(|| anyhow!("chain {} not configured", chain))?;
        let rpc = chain_cfg.rpc.clone();
        let ws = wallets.clone();
        warmup_tasks.push(tokio::spawn(async move {
            let _ = warmup_wallets(&rpc, &ws).await;
        }));
    }
    if let Some(c) = &os_client {
        let c = c.clone();
        warmup_tasks.push(tokio::spawn(async move {
            let _ = c.warm().await;
        }));
    }
    join_all(warmup_tasks).await;

    // Run all targets in parallel
    let mut target_tasks = Vec::new();
    for target in cfg.targets.clone() {
        let cfg = cfg.clone();
        let wallets = wallets.clone();
        let os_client = os_client.clone();
        let me_client = me_client.clone();
        target_tasks.push(tokio::spawn(async move {
            if let Err(e) = run_target(&cfg, target, wallets, os_client, me_client, fire_at).await {
                error!("target failed: {}", e);
            }
        }));
    }
    join_all(target_tasks).await;

    Ok(())
}

async fn resolve_fire_time(
    cfg: &Config,
    os: Option<&OpenSeaClient>,
) -> Result<DateTime<Utc>> {
    if let Some(t) = &cfg.schedule.start_time {
        let dt: DateTime<Utc> = DateTime::parse_from_rfc3339(t)?.with_timezone(&Utc);
        return Ok(dt);
    }
    // Auto-detect from OpenSea drop with slug
    if let Some(os) = os {
        for target in &cfg.targets {
            if target.platform == "opensea" && !target.slug.is_empty() {
                loop {
                    if let Ok(Some(dt)) = os.drop_schedule(&target.slug).await {
                        info!("Auto-detected mint start: {}", dt.to_rfc3339());
                        return Ok(dt);
                    }
                    info!("No upcoming stage; polling again in {}s", cfg.schedule.poll_schedule_interval_s);
                    sleep(Duration::from_secs(cfg.schedule.poll_schedule_interval_s)).await;
                }
            }
        }
    }
    Ok(Utc::now())
}

async fn sleep_until_utc(t: DateTime<Utc>) {
    let now = Utc::now();
    if t > now {
        let wait = (t - now).num_milliseconds().max(0) as u64;
        if wait > 1000 {
            info!("Sleeping {:.1}s until {}", wait as f64 / 1000.0, t.to_rfc3339());
        }
        sleep(Duration::from_millis(wait)).await;
    }
}

async fn run_target(
    cfg: &Config,
    target: TargetConfig,
    wallets: Vec<LiveWallet>,
    os_client: Option<Arc<OpenSeaClient>>,
    me_client: Option<Arc<MagicEdenClient>>,
    fire_at: DateTime<Utc>,
) -> Result<()> {
    let chain_cfg = cfg
        .chains
        .get(&target.chain)
        .ok_or_else(|| anyhow!("chain {} not configured", target.chain))?;

    info!(
        "=== TARGET: {} | chain={} | contract={} ===",
        target.platform, target.chain, target.contract
    );

    if target.platform == "direct" {
        let payload = encode_direct_mint(&target)?;
        sleep_until_utc(fire_at).await;
        info!("=== FIRE PHASE (direct) ===");
        let start = Instant::now();
        let mut tasks = Vec::new();
        for w in &wallets {
            for _ in 0..target.max_per_wallet {
                let chain_cfg = chain_cfg.clone();
                let w = w.clone();
                let payload = payload.clone();
                let explorer = chain_cfg.explorer.clone();
                tasks.push(tokio::spawn(async move {
                    let _ = fire_one(&chain_cfg, &chain_cfg.rpc, &w, &payload, &explorer).await;
                }));
            }
        }
        join_all(tasks).await;
        info!("Direct fire complete in {:?}", start.elapsed());
        return Ok(());
    }

    // OpenSea / Magic Eden — hammer for calldata
    let hammer_at = fire_at
        - chrono::Duration::milliseconds((cfg.schedule.hammer_lead_seconds * 1000.0) as i64);
    sleep_until_utc(hammer_at).await;

    info!("=== HAMMER PHASE ({}) ===", target.platform);
    let interval = Duration::from_millis(cfg.schedule.hammer_interval_ms);
    for attempt in 1..=cfg.schedule.max_hammer_attempts {
        let ready = match target.platform.as_str() {
            "opensea" => {
                let os = os_client
                    .as_ref()
                    .ok_or_else(|| anyhow!("opensea client not initialized"))?;
                os.fetch_swap_batch(&wallets, &target.chain, &target.contract, target.quantity)
                    .await
                    .unwrap_or_default()
            }
            "magiceden" => {
                let me = me_client
                    .as_ref()
                    .ok_or_else(|| anyhow!("magiceden client not initialized"))?;
                let mut out = HashMap::new();
                let tasks = wallets.iter().map(|w| {
                    let me = me.clone();
                    let chain = target.chain.clone();
                    let contract = target.contract.clone();
                    let addr = w.address;
                    let qty = target.quantity;
                    async move { (w.name.clone(), me.fetch_calldata(&chain, &contract, addr, qty).await.ok().flatten()) }
                });
                for (name, opt) in join_all(tasks).await {
                    if let Some(p) = opt {
                        out.insert(name, p);
                    }
                }
                out
            }
            _ => HashMap::new(),
        };

        if !ready.is_empty() {
            info!(
                "Got calldata for {}/{} wallets on attempt {}",
                ready.len(),
                wallets.len(),
                attempt
            );
            sleep_until_utc(fire_at).await;
            info!("=== FIRE PHASE ({}) ===", target.platform);
            let start = Instant::now();
            let mut tasks = Vec::new();
            for w in &wallets {
                if let Some(payload) = ready.get(&w.name) {
                    let chain_cfg = chain_cfg.clone();
                    let w = w.clone();
                    let payload = payload.clone();
                    let explorer = chain_cfg.explorer.clone();
                    let rpc = chain_cfg.rpc.clone();
                    tasks.push(tokio::spawn(async move {
                        let _ = fire_one(&chain_cfg, &rpc, &w, &payload, &explorer).await;
                    }));
                }
            }
            join_all(tasks).await;
            info!("Fire complete in {:?}", start.elapsed());
            return Ok(());
        }

        sleep(interval).await;
    }
    Err(anyhow!(
        "all {} hammer attempts exhausted",
        cfg.schedule.max_hammer_attempts
    ))
}
