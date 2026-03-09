use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TickMode {
    Full,
    Quote,
    Index,
}

impl TickMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            TickMode::Full => "full",
            TickMode::Quote => "quote",
            TickMode::Index => "index",
        }
    }
}

impl fmt::Display for TickMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl Default for TickMode {
    fn default() -> Self {
        TickMode::Full
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DepthEntry {
    pub quantity: i64,
    pub price: f64,
    pub orders: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MarketDepth {
    pub buy: [DepthEntry; 5],
    pub sell: [DepthEntry; 5],
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Ohlc {
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
}

/// Full tick data (184-byte FULL mode packet)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FullTick {
    pub mode: TickMode,
    pub instrument_token: i64,
    pub last_price: Option<f64>,
    pub last_traded_quantity: Option<i64>,
    pub average_traded_price: Option<f64>,
    pub volume_traded: Option<i64>,
    pub total_buy_quantity: Option<i64>,
    pub total_sell_quantity: Option<i64>,
    pub ohlc: Ohlc,
    pub change: Option<f64>,
    pub last_trade_time: Option<DateTime<Utc>>,
    pub oi: Option<i64>,
    pub oi_day_high: Option<i64>,
    pub oi_day_low: Option<i64>,
    pub exchange_timestamp: Option<DateTime<Utc>>,
    pub timestamp: DateTime<Utc>,
    pub depth: MarketDepth,
}

/// Index tick data (32-byte packet)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexTick {
    pub mode: TickMode,
    pub instrument_token: i64,
    pub last_price: Option<f64>,
    pub ohlc: Ohlc,
    pub change: Option<f64>,
    pub exchange_timestamp: Option<DateTime<Utc>>,
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub enum Tick {
    Full(FullTick),
    Index(IndexTick),
}

impl Tick {
    pub fn instrument_token(&self) -> i64 {
        match self {
            Tick::Full(t) => t.instrument_token,
            Tick::Index(t) => t.instrument_token,
        }
    }
}
