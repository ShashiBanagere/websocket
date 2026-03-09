use crate::credentials::Credentials;
use crate::error::{Result, WebSocketError};
use crate::protocol::ProtocolParser;
use crate::types::Tick;

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc::UnboundedSender;
use tokio::task::JoinHandle;
use tracing::{error, info};

pub const MAX_TOKENS_PER_CONNECTION: usize = 3000;

const WS_URL: &str = "wss://ws.kite.trade";

/// Reconnect delay in milliseconds (base for exponential backoff)
const RECONNECT_DELAY_MS: u64 = 3000;

// ---------------------------------------------------------------------------
// Token allocation
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ConnectionTokens {
    pub id: usize,
    pub tokens: Vec<u32>,
    pub index_tokens: Vec<u32>,
}

impl ConnectionTokens {
    pub fn total(&self) -> usize {
        self.tokens.len() + self.index_tokens.len()
    }

    pub fn all_tokens(&self) -> Vec<u32> {
        let mut all = self.tokens.clone();
        all.extend(&self.index_tokens);
        all
    }
}

// ---------------------------------------------------------------------------
// Token helpers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct TokenFilter {
    tokens: Vec<u32>,
}

impl TokenFilter {
    pub fn new() -> Self {
        Self { tokens: Vec::new() }
    }

    pub fn add_tokens(mut self, tokens: Vec<u32>) -> Self {
        self.tokens.extend(tokens);
        self
    }

    pub fn remove_tokens(mut self, tokens_to_remove: &[u32]) -> Self {
        let remove_set: HashSet<u32> = tokens_to_remove.iter().copied().collect();
        self.tokens.retain(|t| !remove_set.contains(t));
        self
    }

    pub fn limit(mut self, max_count: usize) -> Self {
        self.tokens.truncate(max_count);
        self
    }

    pub fn deduplicate(mut self) -> Self {
        let mut seen = HashSet::new();
        self.tokens.retain(|t| seen.insert(*t));
        self
    }

    pub fn build(self) -> Vec<u32> {
        self.tokens
    }

    pub fn len(&self) -> usize {
        self.tokens.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tokens.is_empty()
    }
}

// ---------------------------------------------------------------------------
// Token segregation
// ---------------------------------------------------------------------------

/// Pack tokens across connections respecting the 3000-token-per-connection limit.
///
/// Strategy:
/// - Connection 0: index tokens + equity tokens + fill remaining space with options
/// - Connection 1+: remaining options in 3000-token chunks
pub fn segregate_tokens(
    equity_tokens: Vec<u32>,
    option_tokens: Vec<u32>,
    index_tokens: Vec<u32>,
) -> Vec<ConnectionTokens> {
    let mut connections = Vec::new();
    let mut conn_id = 0;

    let indices_and_equities = index_tokens.len() + equity_tokens.len();

    if indices_and_equities > MAX_TOKENS_PER_CONNECTION {
        let available_for_equity =
            MAX_TOKENS_PER_CONNECTION.saturating_sub(index_tokens.len());
        let (first_equities, remaining_equities) =
            equity_tokens.split_at(available_for_equity.min(equity_tokens.len()));

        connections.push(ConnectionTokens {
            id: conn_id,
            tokens: first_equities.to_vec(),
            index_tokens: index_tokens.clone(),
        });
        conn_id += 1;

        for chunk in remaining_equities.chunks(MAX_TOKENS_PER_CONNECTION) {
            connections.push(ConnectionTokens {
                id: conn_id,
                tokens: chunk.to_vec(),
                index_tokens: vec![],
            });
            conn_id += 1;
        }

        for chunk in option_tokens.chunks(MAX_TOKENS_PER_CONNECTION) {
            connections.push(ConnectionTokens {
                id: conn_id,
                tokens: chunk.to_vec(),
                index_tokens: vec![],
            });
            conn_id += 1;
        }
    } else {
        let remaining_space = MAX_TOKENS_PER_CONNECTION - indices_and_equities;
        let options_for_first = remaining_space.min(option_tokens.len());

        let mut first_tokens = equity_tokens;
        first_tokens.extend(&option_tokens[..options_for_first]);

        connections.push(ConnectionTokens {
            id: conn_id,
            tokens: first_tokens,
            index_tokens: index_tokens.clone(),
        });
        conn_id += 1;

        let remaining_options = &option_tokens[options_for_first..];
        for chunk in remaining_options.chunks(MAX_TOKENS_PER_CONNECTION) {
            connections.push(ConnectionTokens {
                id: conn_id,
                tokens: chunk.to_vec(),
                index_tokens: vec![],
            });
            conn_id += 1;
        }
    }

    connections
}

// ---------------------------------------------------------------------------
// Multi-connection manager
// ---------------------------------------------------------------------------

pub struct MultiWebSocket {
    credentials: Credentials,
    connections: Vec<ConnectionTokens>,
    shutdown: Arc<AtomicBool>,
    max_connections: Option<usize>,
}

impl MultiWebSocket {
    pub fn new(
        credentials: Credentials,
        mut connections: Vec<ConnectionTokens>,
        max_connections: Option<usize>,
    ) -> Self {
        if let Some(max) = max_connections {
            connections.truncate(max);
        }
        Self {
            credentials,
            connections,
            shutdown: Arc::new(AtomicBool::new(false)),
            max_connections,
        }
    }

    pub fn with_segregation(
        credentials: Credentials,
        equity_tokens: Vec<u32>,
        option_tokens: Vec<u32>,
        index_tokens: Vec<u32>,
        max_connections: Option<usize>,
    ) -> Self {
        let connections = segregate_tokens(equity_tokens, option_tokens, index_tokens);

        info!("Created {} WebSocket connections:", connections.len());
        for conn in &connections {
            info!(
                "  Connection {}: {} tokens + {} indices = {} total",
                conn.id,
                conn.tokens.len(),
                conn.index_tokens.len(),
                conn.total()
            );
        }

        Self::new(credentials, connections, max_connections)
    }

    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    pub fn connection_count(&self) -> usize {
        self.connections.len()
    }

    pub async fn run(&self, tick_tx: UnboundedSender<Vec<Tick>>) -> Result<()> {
        let mut handles: Vec<JoinHandle<Result<()>>> = Vec::new();

        for conn in &self.connections {
            let credentials = self.credentials.clone();
            let tokens = conn.all_tokens();
            let index_tokens = conn.index_tokens.clone();
            let tick_tx = tick_tx.clone();
            let shutdown = Arc::clone(&self.shutdown);
            let conn_id = conn.id;

            let handle = tokio::spawn(async move {
                let ws =
                    SingleConnection::new(conn_id, credentials, tokens, index_tokens, shutdown);
                ws.run(tick_tx).await
            });

            handles.push(handle);
        }

        let mut errors = Vec::new();
        for (i, handle) in handles.into_iter().enumerate() {
            match handle.await {
                Ok(Ok(())) => info!("Connection {} closed normally", i),
                Ok(Err(e)) => {
                    error!("Connection {} error: {:?}", i, e);
                    errors.push(e);
                }
                Err(e) => {
                    error!("Connection {} task panic: {:?}", i, e);
                }
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.remove(0))
        }
    }
}

// ---------------------------------------------------------------------------
// Single connection
// ---------------------------------------------------------------------------

struct SingleConnection {
    id: usize,
    credentials: Credentials,
    parser: Arc<ProtocolParser>,
    tokens: Vec<u32>,
    shutdown: Arc<AtomicBool>,
}

impl SingleConnection {
    fn new(
        id: usize,
        credentials: Credentials,
        tokens: Vec<u32>,
        index_tokens: Vec<u32>,
        shutdown: Arc<AtomicBool>,
    ) -> Self {
        Self {
            id,
            credentials,
            parser: Arc::new(ProtocolParser::new(index_tokens)),
            tokens,
            shutdown,
        }
    }

    fn build_url(&self) -> String {
        format!(
            "{}?api_key={}&access_token={}",
            WS_URL, self.credentials.api_key, self.credentials.access_token
        )
    }

    async fn run(&self, tick_tx: UnboundedSender<Vec<Tick>>) -> Result<()> {
        use std::time::{Duration, Instant};
        use tracing::warn;

        let mut reconnect_attempts = 0u32;

        loop {
            if self.shutdown.load(Ordering::SeqCst) {
                info!("[Conn {}] Shutdown signal received", self.id);
                return Ok(());
            }

            let connect_start = Instant::now();

            match self.connect_and_stream(&tick_tx).await {
                Ok(()) => {
                    if self.shutdown.load(Ordering::SeqCst) {
                        info!("[Conn {}] Connection closed normally (shutdown)", self.id);
                        return Ok(());
                    }
                    warn!("[Conn {}] Server closed connection, will reconnect", self.id);
                }
                Err(e) => {
                    error!("[Conn {}] WebSocket error: {:?}", self.id, e);
                }
            }

            if connect_start.elapsed() > Duration::from_secs(30) {
                reconnect_attempts = 0;
            }
            reconnect_attempts = reconnect_attempts.saturating_add(1);

            let delay = calculate_backoff(reconnect_attempts);
            warn!(
                "[Conn {}] Reconnecting in {}s (attempt {})",
                self.id,
                delay.as_secs(),
                reconnect_attempts
            );
            tokio::time::sleep(delay).await;
        }
    }

    async fn connect_and_stream(&self, tick_tx: &UnboundedSender<Vec<Tick>>) -> Result<()> {
        use std::time::{Duration, Instant};
        use tracing::{debug, warn};
        use websocket::{ClientBuilder, OwnedMessage};

        let url = self.build_url();
        info!(
            "[Conn {}] Connecting to WebSocket ({} tokens)...",
            self.id,
            self.tokens.len()
        );

        let tokens = self.tokens.clone();
        let parser = Arc::clone(&self.parser);
        let tick_tx = tick_tx.clone();
        let shutdown = Arc::clone(&self.shutdown);
        let conn_id = self.id;

        let result = tokio::task::spawn_blocking(move || {
            let mut client = ClientBuilder::new(&url)
                .map_err(|e| WebSocketError::Config(format!("Failed to create client: {}", e)))?
                .connect_secure(None)
                .map_err(|e| {
                    WebSocketError::WebSocket(websocket::WebSocketError::IoError(
                        std::io::Error::new(std::io::ErrorKind::ConnectionRefused, e.to_string()),
                    ))
                })?;

            info!("[Conn {}] WebSocket connected", conn_id);

            // Subscribe
            let subscribe_msg = serde_json::json!({
                "a": "subscribe",
                "v": tokens
            })
            .to_string();
            client
                .send_message(&OwnedMessage::Text(subscribe_msg))
                .map_err(WebSocketError::WebSocket)?;

            // Set FULL mode
            let mode_msg = serde_json::json!({
                "a": "mode",
                "v": ["full", tokens]
            })
            .to_string();
            client
                .send_message(&OwnedMessage::Text(mode_msg))
                .map_err(WebSocketError::WebSocket)?;

            info!(
                "[Conn {}] Subscribed to {} instruments in FULL mode",
                conn_id,
                tokens.len()
            );

            // Use OS-level poll() to block the thread until data arrives
            // instead of busy-looping on WouldBlock.
            use std::os::unix::io::AsRawFd;
            use websocket::stream::sync::AsTcpStream;
            let tcp_fd = client.stream_ref().as_tcp().as_raw_fd();

            let mut last_message = Instant::now();

            loop {
                if shutdown.load(Ordering::SeqCst) {
                    info!("[Conn {}] Shutdown signal received", conn_id);
                    let _ = client.send_message(&OwnedMessage::Close(None));
                    return Ok(());
                }

                match client.recv_message() {
                    Ok(OwnedMessage::Binary(data)) => {
                        last_message = Instant::now();
                        match parser.parse_message(&data) {
                            Ok(ticks) => {
                                if !ticks.is_empty() && tick_tx.send(ticks).is_err() {
                                    info!("[Conn {}] Tick channel closed", conn_id);
                                    return Ok(());
                                }
                            }
                            Err(e) => {
                                warn!("[Conn {}] Parse error: {:?}", conn_id, e);
                            }
                        }
                    }
                    Ok(OwnedMessage::Text(text)) => {
                        last_message = Instant::now();
                        debug!("[Conn {}] Text message: {}", conn_id, text);
                    }
                    Ok(OwnedMessage::Ping(data)) => {
                        last_message = Instant::now();
                        let _ = client.send_message(&OwnedMessage::Pong(data));
                    }
                    Ok(OwnedMessage::Pong(_)) => {
                        last_message = Instant::now();
                    }
                    Ok(OwnedMessage::Close(frame)) => {
                        warn!("[Conn {}] Received close frame: {:?}", conn_id, frame);
                        return Err(WebSocketError::ProtocolParse(
                            "Connection closed by server".to_string(),
                        ));
                    }
                    Err(websocket::WebSocketError::IoError(ref e))
                        if e.kind() == std::io::ErrorKind::WouldBlock
                            || e.kind() == std::io::ErrorKind::TimedOut =>
                    {
                        if last_message.elapsed() > Duration::from_secs(30) {
                            warn!("[Conn {}] No messages for 30s", conn_id);
                            return Err(WebSocketError::ProtocolParse(
                                "Connection timeout".to_string(),
                            ));
                        }
                        // Block thread at OS level until data arrives (or 1s timeout
                        // to re-check the shutdown flag).
                        let mut pfd = libc::pollfd {
                            fd: tcp_fd,
                            events: libc::POLLIN,
                            revents: 0,
                        };
                        unsafe { libc::poll(&mut pfd, 1, 1000) };
                        continue;
                    }
                    Err(e) => {
                        return Err(WebSocketError::WebSocket(e));
                    }
                }
            }
        })
        .await;

        match result {
            Ok(inner) => inner,
            Err(e) => Err(WebSocketError::Config(format!("Task join error: {}", e))),
        }
    }
}

fn calculate_backoff(attempt: u32) -> std::time::Duration {
    // Exponential: 3s, 6s, 12s, 24s, 48s — capped at 60s
    let multiplier = 2u64.pow(attempt.saturating_sub(1).min(4));
    let ms = (RECONNECT_DELAY_MS * multiplier).min(60_000);
    std::time::Duration::from_millis(ms)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_segregate_packing() {
        let equity: Vec<u32> = (1..=500).collect();
        let options: Vec<u32> = (1001..=4000).collect(); // 3000
        let indices: Vec<u32> = (10001..=10100).collect(); // 100

        let conns = segregate_tokens(equity, options, indices);
        assert_eq!(conns.len(), 2);
        assert_eq!(conns[0].total(), 3000);
        assert_eq!(conns[1].tokens.len(), 600);
    }

    #[test]
    fn test_max_tokens_not_exceeded() {
        for conn in segregate_tokens(
            (1..=500).collect(),
            (1001..=7000).collect(),
            (10001..=10100).collect(),
        ) {
            assert!(conn.total() <= MAX_TOKENS_PER_CONNECTION);
        }
    }

    #[test]
    fn test_single_connection_when_small() {
        let conns = segregate_tokens(
            (1..=500).collect(),
            (1001..=2000).collect(),
            (10001..=10100).collect(),
        );
        assert_eq!(conns.len(), 1);
        assert_eq!(conns[0].total(), 1600);
    }
}
