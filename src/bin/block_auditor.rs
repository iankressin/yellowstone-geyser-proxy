//! block_auditor — a diagnostic that subscribes to a Yellowstone gRPC endpoint with
//! the SAME probe configuration as the proxy and watches the RAW block stream for
//! incomplete / structurally-anomalous blocks.
//!
//! It reuses the proxy's generated proto (`geyser`) and `auth_interceptor`, and its
//! connect + subscribe path is a verbatim mirror of `src/main.rs` +
//! `geyser_subscription.rs::subscribe()` (same endpoint/TLS, same
//! `max_decoding_message_size(32 MiB)`, same zstd, same `blocks` filter with
//! `include_transactions = true`, same default commitment = processed). So what the
//! auditor sees is what the proxy would have seen.
//!
//! Checks (per block):
//!   * INCOMPLETE_TXS  — `transactions.len() != executed_transaction_count` (PRIMARY:
//!                       a block delivered missing some of its transactions).
//!   * ENTRIES_COUNT_ZERO / ENTRIES_LEN_MISMATCH — the solana#22823 family.
//!   * TX_MISSING_META — a transaction without its `.transaction` / `.meta` payload.
//!   * STRUCT_ANOMALY  — empty blockhash/parent, missing block_height/block_time.
//!   * SLOT_REWIND     — a non-increasing slot (fork replay/reorg; expected at processed).
//!
//! Votes are NOT filtered: `executed_transaction_count` counts votes, so raw
//! `transactions.len()` must equal it for a complete block.
//!
//! Output is quiet by design: one concise line per anomaly + a periodic SUMMARY
//! heartbeat. Build & run (on a host with rustc >= 1.85 and protoc):
//!   cargo build --release --features auditor --bin block_auditor
//!   ./target/release/block_auditor --geyser-url https://go.getblock.io/ \
//!       --geyser-x-access-token <TOKEN>

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use clap::Parser;
use tokio_stream::StreamExt;
use tonic::codegen::CompressionEncoding;
use tonic::metadata::AsciiMetadataValue;
use tonic::transport::{ClientTlsConfig, Endpoint};
use tonic::Streaming;
use tracing::{info, warn};

// Reuse the proxy's own modules verbatim (same proto types & auth the proxy uses).
#[path = "../auth_interceptor.rs"]
mod auth_interceptor;
#[path = "../geyser.rs"]
mod geyser;

use auth_interceptor::AuthInterceptor;
use geyser::api::geyser_client::GeyserClient;
use geyser::api::subscribe_update::UpdateOneof;
use geyser::api::{
    CommitmentLevel, SubscribeRequest, SubscribeRequestFilterBlocks, SubscribeUpdate,
    SubscribeUpdateBlock,
};

#[derive(Parser, Debug)]
#[command(version, about = "Audit a Yellowstone block subscription for incomplete/anomalous blocks")]
struct Cli {
    /// Yellowstone gRPC endpoint, e.g. https://go.getblock.io/
    #[arg(long, value_name = "URL")]
    geyser_url: String,
    /// x-token auth header (provider dependent)
    #[arg(long, value_name = "TOKEN")]
    geyser_x_token: Option<AsciiMetadataValue>,
    /// x-access-token auth header (getblock.io uses this)
    #[arg(long, value_name = "TOKEN")]
    geyser_x_access_token: Option<AsciiMetadataValue>,
    /// Commitment level: processed (default, matches the proxy) | confirmed | finalized
    #[arg(long, default_value = "processed")]
    commitment: String,
    /// Also request the entries vector (enables the entries_len vs entries_count
    /// cross-check). NOTE: the proxy does NOT request entries; leave off to keep the
    /// probe identical to the proxy. (entries_count itself is checked either way.)
    #[arg(long)]
    include_entries: bool,
    /// Heartbeat summary interval, seconds
    #[arg(long, value_name = "SECS", default_value_t = 30)]
    summary_secs: u64,
    /// Optional: replay from a past slot (subject to provider history retention)
    #[arg(long, value_name = "SLOT")]
    from_slot: Option<u64>,
    /// Max anomaly lines per type within one summary window before suppressing (counts still tallied)
    #[arg(long, value_name = "N", default_value_t = 20)]
    max_log_per_type: u64,
}

fn parse_commitment(s: &str) -> anyhow::Result<CommitmentLevel> {
    Ok(match s.to_ascii_lowercase().as_str() {
        "processed" => CommitmentLevel::Processed,
        "confirmed" => CommitmentLevel::Confirmed,
        "finalized" => CommitmentLevel::Finalized,
        other => anyhow::bail!("invalid commitment '{other}' (use processed|confirmed|finalized)"),
    })
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

#[derive(Default)]
struct Counters {
    blocks: u64,
    txs: u64,
    incomplete_txs: u64,
    missing_meta: u64,
    entries_zero: u64,
    entries_mismatch: u64,
    structural: u64,
    slot_rewind: u64,
    max_lag_ms: u64,
    min_slot: u64,
    max_slot: u64,
    logged: HashMap<&'static str, u64>,
}

impl Counters {
    fn note_slot(&mut self, slot: u64) {
        if self.min_slot == 0 || slot < self.min_slot {
            self.min_slot = slot;
        }
        if slot > self.max_slot {
            self.max_slot = slot;
        }
    }

    /// Returns true while we are still under the per-type log budget for this window.
    fn allow(&mut self, key: &'static str, max: u64) -> bool {
        let n = self.logged.entry(key).or_insert(0);
        *n += 1;
        *n <= max
    }

    fn emit_summary(&self, secs: u64, cum: &Counters) {
        let span = format!("{}..{}", self.min_slot, self.max_slot);
        info!(
            blocks = self.blocks,
            slots = %span,
            txs = self.txs,
            max_lag_ms = self.max_lag_ms,
            incomplete_txs = self.incomplete_txs,
            missing_meta = self.missing_meta,
            entries_zero = self.entries_zero,
            entries_mismatch = self.entries_mismatch,
            structural = self.structural,
            slot_rewind = self.slot_rewind,
            cum_blocks = cum.blocks,
            cum_incomplete_txs = cum.incomplete_txs,
            cum_missing_meta = cum.missing_meta,
            cum_entries_mismatch = cum.entries_mismatch,
            "SUMMARY/{}s",
            secs
        );
    }
}

struct State {
    last_slot: u64,
    last_hash: String,
    entries_zero_warned: bool,
    include_entries: bool,
    max_log_per_type: u64,
}

fn audit_block(block: &SubscribeUpdateBlock, st: &mut State, w: &mut Counters, cum: &mut Counters) {
    let slot = block.slot;
    let got = block.transactions.len() as u64;
    let exec = block.executed_transaction_count;
    let max = st.max_log_per_type;

    w.blocks += 1;
    cum.blocks += 1;
    w.txs += got;
    cum.txs += got;
    w.note_slot(slot);

    if let Some(bt) = &block.block_time {
        let lag = now_ms().saturating_sub((bt.timestamp.max(0) as u128) * 1000) as u64;
        if lag > w.max_lag_ms {
            w.max_lag_ms = lag;
        }
    }

    // PRIMARY: block delivered with fewer transactions than it executed.
    if got != exec {
        w.incomplete_txs += 1;
        cum.incomplete_txs += 1;
        if w.allow("incomplete_txs", max) {
            warn!(
                slot,
                got,
                expected = exec,
                missing = exec as i64 - got as i64,
                blockhash = %block.blockhash,
                "INCOMPLETE_TXS"
            );
        }
    }

    // entries (solana#22823 family). entries_count is present regardless of whether the
    // entries vector was requested; the len cross-check only runs with --include-entries.
    if block.entries_count == 0 && exec > 0 {
        w.entries_zero += 1;
        cum.entries_zero += 1;
        if !st.entries_zero_warned {
            st.entries_zero_warned = true;
            warn!(
                slot,
                exec_txs = exec,
                "ENTRIES_COUNT_ZERO (solana#22823; may be constant for this provider — counting only from here)"
            );
        }
    } else if st.include_entries && block.entries_count > 0 {
        let elen = block.entries.len() as u64;
        if elen != block.entries_count {
            w.entries_mismatch += 1;
            cum.entries_mismatch += 1;
            if w.allow("entries_mismatch", max) {
                warn!(slot, entries_len = elen, entries_count = block.entries_count, "ENTRIES_LEN_MISMATCH");
            }
        }
    }

    // transactions delivered without their payload/meta (would break downstream decoding).
    let missing = block
        .transactions
        .iter()
        .filter(|t| t.transaction.is_none() || t.meta.is_none())
        .count() as u64;
    if missing > 0 {
        w.missing_meta += 1;
        cum.missing_meta += 1;
        if w.allow("missing_meta", max) {
            let first = block
                .transactions
                .iter()
                .find(|t| t.transaction.is_none() || t.meta.is_none())
                .map(|t| bs58::encode(&t.signature).into_string())
                .unwrap_or_default();
            warn!(slot, count = missing, first_sig = %first, "TX_MISSING_META");
        }
    }

    // structural sanity
    let mut issues: Vec<&str> = Vec::new();
    if block.blockhash.is_empty() {
        issues.push("empty_blockhash");
    }
    if block.parent_blockhash.is_empty() {
        issues.push("empty_parent_blockhash");
    }
    if block.block_height.is_none() {
        issues.push("no_block_height");
    }
    if block.block_time.is_none() {
        issues.push("no_block_time");
    }
    if !issues.is_empty() {
        w.structural += 1;
        cum.structural += 1;
        if w.allow("structural", max) {
            warn!(slot, issues = ?issues, "STRUCT_ANOMALY");
        }
    }

    // slot rewind: a non-increasing slot => fork replay/reorg at the tip (expected at processed).
    if st.last_slot != 0 && slot <= st.last_slot {
        w.slot_rewind += 1;
        cum.slot_rewind += 1;
        if w.allow("slot_rewind", max) {
            info!(slot, prev_slot = st.last_slot, "SLOT_REWIND (reorg/replay)");
        }
    }
    st.last_slot = slot;
    st.last_hash = block.blockhash.clone();
}

async fn consume(
    mut stream: Streaming<SubscribeUpdate>,
    cli: &Cli,
    state: &mut State,
    cum: &mut Counters,
) -> anyhow::Result<()> {
    let mut window = Counters::default();
    let mut ticker = tokio::time::interval(Duration::from_secs(cli.summary_secs.max(1)));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await; // discard the immediate first tick

    loop {
        tokio::select! {
            biased;
            item = stream.next() => {
                let Some(item) = item else { return Ok(()); };
                let update = item?;
                if let Some(UpdateOneof::Block(block)) = update.update_oneof {
                    audit_block(&block, state, &mut window, cum);
                }
            }
            _ = ticker.tick() => {
                window.emit_summary(cli.summary_secs, cum);
                window = Counters::default();
            }
        }
    }
}

async fn run(cli: Cli, commitment: CommitmentLevel) -> anyhow::Result<()> {
    // --- connect: mirrors src/main.rs ---
    let channel = Endpoint::from_shared(cli.geyser_url.clone())?
        .tls_config(ClientTlsConfig::new().with_native_roots())
        .context("failed to configure TLS for geyser endpoint")?
        .connect()
        .await
        .context("failed to connect to geyser endpoint")?;

    let auth = AuthInterceptor {
        x_token: cli.geyser_x_token.clone(),
        x_access_token: cli.geyser_x_access_token.clone(),
    };

    info!(
        endpoint = %cli.geyser_url,
        commitment = ?commitment,
        include_entries = cli.include_entries,
        summary_secs = cli.summary_secs,
        from_slot = ?cli.from_slot,
        "block auditor started"
    );

    let mut state = State {
        last_slot: 0,
        last_hash: String::new(),
        entries_zero_warned: false,
        include_entries: cli.include_entries,
        max_log_per_type: cli.max_log_per_type,
    };
    let mut cum = Counters::default();
    let mut first = true;

    loop {
        // --- client: mirrors geyser_subscription.rs (32 MiB decode limit, zstd) ---
        let mut client = GeyserClient::with_interceptor(channel.clone(), auth.clone())
            .max_decoding_message_size(32 * 1024 * 1024)
            .accept_compressed(CompressionEncoding::Zstd);

        // --- request: mirrors geyser_subscription.rs::subscribe() (blocks filter,
        //     include_transactions = true, processed commitment), plus optional
        //     include_entries / from_slot for auditing. ---
        let mut blocks = HashMap::new();
        blocks.insert(
            "blocks".to_string(),
            SubscribeRequestFilterBlocks {
                include_transactions: Some(true),
                include_entries: if cli.include_entries { Some(true) } else { None },
                ..SubscribeRequestFilterBlocks::default()
            },
        );
        let req = SubscribeRequest {
            blocks,
            commitment: Some(commitment as i32),
            from_slot: if first { cli.from_slot } else { None },
            ..SubscribeRequest::default()
        };
        first = false;

        match client.subscribe(tokio_stream::once(req)).await {
            Ok(resp) => match consume(resp.into_inner(), &cli, &mut state, &mut cum).await {
                Ok(()) => warn!("stream ended; reconnecting in 2s"),
                Err(e) => warn!(error = %e, "stream error; reconnecting in 2s"),
            },
            Err(status) => warn!(%status, "subscribe failed; retrying in 2s"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_target(false)
        .compact()
        .init();

    let commitment = parse_commitment(&cli.commitment)?;

    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run(cli, commitment))
}
