# kite-websocket

A Rust library for streaming real-time market data from [Zerodha Kite Connect](https://kite.trade/) WebSocket API (`wss://ws.kite.trade`).

Handles multi-connection management, binary protocol parsing, automatic reconnection with exponential backoff, and token segregation across connections.

## Features

- Parses Kite's binary WebSocket protocol (FULL, QUOTE, and INDEX modes)
- Automatically splits tokens across multiple WebSocket connections (3,000 tokens/connection limit)
- Exponential backoff reconnection (3s → 6s → 12s → 24s → 48s → 60s cap)
- OS-level `poll()` for efficient blocking — no busy loops
- Credentials stored securely in macOS Keychain

## Kite Connect Rate Limits

These are enforced by Zerodha on the Kite Connect platform:

| Limit | Value |
|---|---|
| Max instruments per WebSocket connection | **3,000** |
| Max WebSocket connections per session | **3** (standard); higher on request |
| Binary packet size — FULL mode | 184 bytes |
| Binary packet size — INDEX mode | 32 bytes |
| Heartbeat / ping interval | ~2–3 seconds |
| Reconnect after no data | Kite closes after ~5s of silence |

> This library respects the 3,000 token/connection limit automatically via `segregate_tokens`. If you have more tokens, they are distributed across additional connections.

## Installation

Add to your `Cargo.toml`:

```toml
[dependencies]
kite-websocket = { git = "https://github.com/ShashiBanagere/websocket" }
```

## Storing Credentials (macOS Keychain)

The library reads credentials from the macOS Keychain. Store them once:

```sh
security add-generic-password -s kite -a api_key      -w <your_api_key>
security add-generic-password -s kite -a access_token -w <your_access_token>
```

## Usage

### Basic — single instrument group

```rust
use kite_websocket::{
    credentials::load_credentials,
    websocket::MultiWebSocket,
    types::Tick,
};
use tokio::sync::mpsc;

#[tokio::main]
async fn main() {
    let creds = load_credentials("kite").expect("credentials not found in keychain");

    let equity_tokens  = vec![408065, 738561];   // INFY, RELIANCE
    let option_tokens  = vec![11924738, 11924994];
    let index_tokens   = vec![256265, 260105];    // NIFTY 50, NIFTY BANK

    let ws = MultiWebSocket::with_segregation(
        creds,
        equity_tokens,
        option_tokens,
        index_tokens,
        None, // no connection cap
    );

    let (tx, mut rx) = mpsc::unbounded_channel::<Vec<Tick>>();

    tokio::spawn(async move {
        while let Some(ticks) = rx.recv().await {
            for tick in ticks {
                println!("token={} price={:?}", tick.instrument_token(),
                    match &tick {
                        Tick::Full(t)  => t.last_price,
                        Tick::Index(t) => t.last_price,
                    }
                );
            }
        }
    });

    ws.run(tx).await.expect("WebSocket run failed");
}
```

### Manual token allocation

```rust
use kite_websocket::websocket::{ConnectionTokens, MultiWebSocket};

let connections = vec![
    ConnectionTokens { id: 0, tokens: vec![408065, 738561], index_tokens: vec![256265] },
    ConnectionTokens { id: 1, tokens: large_option_batch,   index_tokens: vec![] },
];

let ws = MultiWebSocket::new(creds, connections, None);
```

### Graceful shutdown

```rust
use std::sync::Arc;

let ws = Arc::new(MultiWebSocket::with_segregation(...));
let ws_clone = Arc::clone(&ws);

tokio::spawn(async move {
    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    ws_clone.shutdown();
});

ws.run(tx).await.unwrap();
```

### Token filtering helpers

```rust
use kite_websocket::websocket::TokenFilter;

let tokens = TokenFilter::new()
    .add_tokens(all_nifty_options)
    .remove_tokens(&expired_tokens)
    .deduplicate()
    .limit(3000)
    .build();
```

## Tick Data Structure

```rust
pub enum Tick {
    Full(FullTick),   // equities & derivatives — 184-byte packet
    Index(IndexTick), // indices (NIFTY, BANKNIFTY, etc.) — 32-byte packet
}

pub struct FullTick {
    pub instrument_token: i64,
    pub last_price: Option<f64>,
    pub volume_traded: Option<i64>,
    pub total_buy_quantity: Option<i64>,
    pub total_sell_quantity: Option<i64>,
    pub ohlc: Ohlc,
    pub depth: MarketDepth, // 5-level bid/ask
    pub oi: Option<i64>,
    pub exchange_timestamp: Option<DateTime<Utc>>,
    // ...
}

pub struct IndexTick {
    pub instrument_token: i64,
    pub last_price: Option<f64>,
    pub ohlc: Ohlc,
    pub change: Option<f64>,
    pub exchange_timestamp: Option<DateTime<Utc>>,
}
```

## License

MIT — see [LICENSE](LICENSE). Use it however you want. If it breaks your algo, your P&L, your server, or anything else — that's on you.
