use crate::error::{Result, WebSocketError};
use crate::types::{DepthEntry, FullTick, IndexTick, MarketDepth, Ohlc, Tick, TickMode};
use chrono::{DateTime, TimeZone, Utc};
use std::collections::HashSet;

const FULL_PACKET_SIZE: usize = 184;
const INDEX_PACKET_SIZE: usize = 32;
const DEPTH_ENTRY_SIZE: usize = 12;

pub struct ProtocolParser {
    index_tokens: HashSet<u32>,
}

impl ProtocolParser {
    pub fn new(index_tokens: Vec<u32>) -> Self {
        Self {
            index_tokens: index_tokens.into_iter().collect(),
        }
    }

    pub fn is_index_token(&self, token: u32) -> bool {
        self.index_tokens.contains(&token)
    }

    /// Parse binary WebSocket message into ticks.
    /// Format: 2-byte packet count, then length-prefixed packets.
    /// 1-byte messages are heartbeats.
    pub fn parse_message(&self, data: &[u8]) -> Result<Vec<Tick>> {
        if data.len() <= 1 {
            return Ok(Vec::new());
        }
        if data.len() < 2 {
            return Err(WebSocketError::ProtocolParse(
                "Message too short for packet count".to_string(),
            ));
        }

        let packet_count = i16::from_be_bytes([data[0], data[1]]) as usize;
        let mut ticks = Vec::with_capacity(packet_count);
        let mut offset = 2;
        let now = Utc::now();

        for _ in 0..packet_count {
            if offset + 2 > data.len() {
                break;
            }
            let packet_len = i16::from_be_bytes([data[offset], data[offset + 1]]) as usize;
            offset += 2;
            if offset + packet_len > data.len() {
                break;
            }
            let packet = &data[offset..offset + packet_len];
            match self.parse_packet(packet, now) {
                Ok(tick) => ticks.push(tick),
                Err(e) => {
                    tracing::warn!("Failed to parse packet: {:?}", e);
                }
            }
            offset += packet_len;
        }

        Ok(ticks)
    }

    fn parse_packet(&self, packet: &[u8], now: DateTime<Utc>) -> Result<Tick> {
        if packet.len() < 4 {
            return Err(WebSocketError::ProtocolParse(
                "Packet too short for token".to_string(),
            ));
        }
        let token = read_u32_be(&packet[0..4]);
        if self.is_index_token(token) || packet.len() == INDEX_PACKET_SIZE {
            self.parse_index_packet(packet, token, now)
        } else if packet.len() >= FULL_PACKET_SIZE {
            self.parse_full_packet(packet, token, now)
        } else {
            self.parse_quote_packet(packet, token, now)
        }
    }

    fn parse_full_packet(&self, packet: &[u8], token: u32, now: DateTime<Utc>) -> Result<Tick> {
        if packet.len() < FULL_PACKET_SIZE {
            return Err(WebSocketError::InvalidPacketSize {
                expected: FULL_PACKET_SIZE,
                actual: packet.len(),
            });
        }
        let close = read_i32_be(&packet[40..44]) as f64 / 100.0;
        let last_price = read_i32_be(&packet[4..8]) as f64 / 100.0;

        Ok(Tick::Full(FullTick {
            mode: TickMode::Full,
            instrument_token: token as i64,
            last_price: Some(last_price),
            last_traded_quantity: Some(read_i32_be(&packet[8..12]) as i64),
            average_traded_price: Some(read_i32_be(&packet[12..16]) as f64 / 100.0),
            volume_traded: Some(read_i32_be(&packet[16..20]) as i64),
            total_buy_quantity: Some(read_i32_be(&packet[20..24]) as i64),
            total_sell_quantity: Some(read_i32_be(&packet[24..28]) as i64),
            ohlc: Ohlc {
                open: read_i32_be(&packet[28..32]) as f64 / 100.0,
                high: read_i32_be(&packet[32..36]) as f64 / 100.0,
                low: read_i32_be(&packet[36..40]) as f64 / 100.0,
                close,
            },
            change: if close != 0.0 { Some(last_price - close) } else { None },
            last_trade_time: epoch_to_datetime(read_i32_be(&packet[44..48])),
            oi: Some(read_i32_be(&packet[48..52]) as i64),
            oi_day_high: Some(read_i32_be(&packet[52..56]) as i64),
            oi_day_low: Some(read_i32_be(&packet[56..60]) as i64),
            exchange_timestamp: epoch_to_datetime(read_i32_be(&packet[60..64])),
            timestamp: now,
            depth: parse_market_depth(&packet[64..184]),
        }))
    }

    fn parse_quote_packet(&self, packet: &[u8], token: u32, now: DateTime<Utc>) -> Result<Tick> {
        if packet.len() < 44 {
            return Err(WebSocketError::InvalidPacketSize {
                expected: 44,
                actual: packet.len(),
            });
        }
        let close = read_i32_be(&packet[40..44]) as f64 / 100.0;
        let last_price = read_i32_be(&packet[4..8]) as f64 / 100.0;

        Ok(Tick::Full(FullTick {
            mode: TickMode::Quote,
            instrument_token: token as i64,
            last_price: Some(last_price),
            last_traded_quantity: Some(read_i32_be(&packet[8..12]) as i64),
            average_traded_price: Some(read_i32_be(&packet[12..16]) as f64 / 100.0),
            volume_traded: Some(read_i32_be(&packet[16..20]) as i64),
            total_buy_quantity: Some(read_i32_be(&packet[20..24]) as i64),
            total_sell_quantity: Some(read_i32_be(&packet[24..28]) as i64),
            ohlc: Ohlc {
                open: read_i32_be(&packet[28..32]) as f64 / 100.0,
                high: read_i32_be(&packet[32..36]) as f64 / 100.0,
                low: read_i32_be(&packet[36..40]) as f64 / 100.0,
                close,
            },
            change: if close != 0.0 { Some(last_price - close) } else { None },
            last_trade_time: None,
            oi: None,
            oi_day_high: None,
            oi_day_low: None,
            exchange_timestamp: None,
            timestamp: now,
            depth: MarketDepth::default(),
        }))
    }

    fn parse_index_packet(&self, packet: &[u8], token: u32, now: DateTime<Utc>) -> Result<Tick> {
        if packet.len() < 8 {
            return Err(WebSocketError::InvalidPacketSize {
                expected: 8,
                actual: packet.len(),
            });
        }
        let last_price = read_i32_be(&packet[4..8]) as f64 / 100.0;
        let (ohlc, change, exchange_timestamp) = if packet.len() >= INDEX_PACKET_SIZE {
            let close = read_i32_be(&packet[20..24]) as f64 / 100.0;
            (
                Ohlc {
                    open: read_i32_be(&packet[16..20]) as f64 / 100.0,
                    high: read_i32_be(&packet[8..12]) as f64 / 100.0,
                    low: read_i32_be(&packet[12..16]) as f64 / 100.0,
                    close,
                },
                Some(read_i32_be(&packet[24..28]) as f64 / 100.0),
                epoch_to_datetime(read_i32_be(&packet[28..32])),
            )
        } else {
            (Ohlc::default(), None, None)
        };

        Ok(Tick::Index(IndexTick {
            mode: TickMode::Index,
            instrument_token: token as i64,
            last_price: Some(last_price),
            ohlc,
            change,
            exchange_timestamp,
            timestamp: now,
        }))
    }
}

fn read_u32_be(bytes: &[u8]) -> u32 {
    u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

fn read_i32_be(bytes: &[u8]) -> i32 {
    i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

fn epoch_to_datetime(epoch: i32) -> Option<DateTime<Utc>> {
    if epoch == 0 {
        None
    } else {
        Utc.timestamp_opt(epoch as i64, 0).single()
    }
}

fn parse_market_depth(data: &[u8]) -> MarketDepth {
    let mut depth = MarketDepth::default();
    for i in 0..5 {
        let o = i * DEPTH_ENTRY_SIZE;
        depth.buy[i] = DepthEntry {
            quantity: read_i32_be(&data[o..o + 4]) as i64,
            price: read_i32_be(&data[o + 4..o + 8]) as f64 / 100.0,
            orders: i16::from_be_bytes([data[o + 8], data[o + 9]]) as i64,
        };
    }
    for i in 0..5 {
        let o = 60 + i * DEPTH_ENTRY_SIZE;
        depth.sell[i] = DepthEntry {
            quantity: read_i32_be(&data[o..o + 4]) as i64,
            price: read_i32_be(&data[o + 4..o + 8]) as f64 / 100.0,
            orders: i16::from_be_bytes([data[o + 8], data[o + 9]]) as i64,
        };
    }
    depth
}
