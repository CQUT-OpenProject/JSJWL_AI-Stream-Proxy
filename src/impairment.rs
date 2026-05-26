use crate::codec::encode_message;
use crate::protocol::Message;
use anyhow::bail;
use rand::Rng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::Duration;
use std::time::Instant;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::time::sleep;

/// 网络故障注入配置。
///
/// 支持延迟、抖动、带宽限制、缓冲、断线模拟、
/// 空闲超时、重复事件、拆包/合包和心跳间隔等故障类型。
/// 可通过 `seed` 启用确定性随机，使相同序号的故障注入结果可复现。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImpairmentConfig {
    /// 基础延迟（毫秒）。
    pub delay_ms: u64,
    /// 抖动幅度（毫秒），实际延迟在 `[delay_ms, delay_ms + jitter_ms]` 范围内随机。
    pub jitter_ms: u64,
    /// 缓冲时间（毫秒），消息先缓冲再批量刷新。
    pub buffer_ms: u64,
    /// 缓冲字节数，达到该阈值后刷新。
    pub buffer_bytes: usize,
    /// 带宽限制（字节/秒），`None` 表示不限制。
    pub bandwidth_bytes_per_sec: Option<u64>,
    /// 在此序号之后模拟断线，`None` 表示不断线。
    pub disconnect_after_seq: Option<u64>,
    /// 空闲超时（毫秒），`None` 表示无超时。
    pub idle_timeout_ms: Option<u64>,
    /// 消息重复概率（0.0 ~ 1.0）。
    pub duplicate_rate: f64,
    /// 是否启用拆包（将每个 TCP 写操作拆为两次发送）。
    pub split_packet: bool,
    /// 合包窗口（毫秒），在此窗口内的消息合并为一次 TCP 写操作。
    pub merge_window_ms: u64,
    /// 乱序窗口大小，0 表示关闭；窗口内按反序发送。
    #[serde(default)]
    pub reorder_window_size: usize,
    /// 心跳间隔（毫秒）。
    pub heartbeat_interval_ms: u64,
    /// 随机种子，设置后启用确定性故障注入。
    #[serde(default)]
    pub seed: Option<u64>,
}

impl Default for ImpairmentConfig {
    fn default() -> Self {
        Self {
            delay_ms: 0,
            jitter_ms: 0,
            buffer_ms: 0,
            buffer_bytes: 0,
            bandwidth_bytes_per_sec: None,
            disconnect_after_seq: None,
            idle_timeout_ms: None,
            duplicate_rate: 0.0,
            split_packet: false,
            merge_window_ms: 0,
            reorder_window_size: 0,
            heartbeat_interval_ms: 1000,
            seed: None,
        }
    }
}

impl ImpairmentConfig {
    /// 按 key 计算并等待延迟（包括抖动）。
    ///
    /// 如果设置了 `seed`，抖动值由确定性哈希派生，保证可复现。
    pub async fn apply_delay_for_key(&self, key: u64) {
        let jitter = if self.jitter_ms == 0 {
            0
        } else if self.seed.is_some() {
            self.deterministic_jitter(key)
        } else {
            rand::thread_rng().gen_range(0..=self.jitter_ms)
        };
        let wait_ms = self.delay_ms + jitter;
        if wait_ms > 0 {
            sleep(Duration::from_millis(wait_ms)).await;
        }
    }

    /// 按字节数量计算带宽限制等待时间。
    pub async fn apply_bandwidth(&self, byte_count: usize) {
        if let Some(bytes_per_sec) = self.bandwidth_bytes_per_sec {
            if bytes_per_sec > 0 {
                let secs = byte_count as f64 / bytes_per_sec as f64;
                if secs > 0.0 {
                    sleep(Duration::from_secs_f64(secs)).await;
                }
            }
        }
    }

    /// 判断指定 key 的消息是否应被重复发送。
    pub fn should_duplicate_for_key(&self, key: u64) -> bool {
        if self.duplicate_rate <= 0.0 {
            return false;
        }
        let rate = self.duplicate_rate.clamp(0.0, 1.0);
        if let Some(seed) = self.seed {
            deterministic_unit(seed, key, "duplicate") < rate
        } else {
            rand::thread_rng().gen_bool(rate)
        }
    }

    /// 通过确定性哈希计算指定 key 的抖动值。
    pub fn deterministic_jitter(&self, key: u64) -> u64 {
        if self.jitter_ms == 0 {
            return 0;
        }
        let Some(seed) = self.seed else {
            return rand::thread_rng().gen_range(0..=self.jitter_ms);
        };
        deterministic_u64(seed, key, "jitter") % (self.jitter_ms + 1)
    }
}

/// 下游故障注入器。
///
/// 在向下游客户端发送消息时注入网络故障：延迟、抖动、
/// 带宽限制、缓冲合包、拆包和重复。
#[derive(Debug)]
pub struct DownstreamImpairer {
    config: ImpairmentConfig,
    pending: Vec<Vec<u8>>,
    pending_bytes: usize,
    last_flush: Instant,
    ordinal: u64,
    reorder_pending: Vec<(u64, Vec<u8>)>,
}

impl DownstreamImpairer {
    /// 使用给定配置创建新的下游故障注入器。
    pub fn new(config: ImpairmentConfig) -> Self {
        Self {
            config,
            pending: Vec::new(),
            pending_bytes: 0,
            last_flush: Instant::now(),
            ordinal: 0,
            reorder_pending: Vec::new(),
        }
    }

    /// 发送一条消息，应用所有故障注入策略。
    ///
    /// 包括：延迟/抖动 → 带宽限制 → 缓冲（可选）→ 拆包（可选）→ 重复（可选）。
    pub async fn send<W>(&mut self, writer: &mut W, message: &Message) -> anyhow::Result<()>
    where
        W: AsyncWrite + Unpin,
    {
        let key = self.impairment_key(message);
        self.config.apply_delay_for_key(key).await;
        let encoded = encode_message(message)?;
        self.config.apply_bandwidth(encoded.len()).await;

        if self.uses_reorder(message) {
            self.reorder_pending.push((key, encoded));
            if self.reorder_pending.len() >= self.config.reorder_window_size {
                self.flush_reorder(writer).await?;
            }
            return Ok(());
        }

        self.flush_reorder(writer).await?;

        let uses_buffer = self.config.buffer_ms > 0
            || self.config.buffer_bytes > 0
            || self.config.merge_window_ms > 0;
        if uses_buffer {
            self.pending_bytes += encoded.len();
            self.pending.push(encoded);

            let byte_flush =
                self.config.buffer_bytes > 0 && self.pending_bytes >= self.config.buffer_bytes;
            let time_flush = self.config.buffer_ms > 0
                && self.last_flush.elapsed() >= Duration::from_millis(self.config.buffer_ms);
            if self.config.merge_window_ms > 0 {
                sleep(Duration::from_millis(self.config.merge_window_ms)).await;
            }
            if byte_flush
                || time_flush
                || self.config.merge_window_ms > 0
                || message.is_completion()
            {
                self.flush(writer).await?;
            }
        } else {
            write_packet(writer, &encoded, self.config.split_packet).await?;
        }

        if self.config.should_duplicate_for_key(key) {
            let duplicate = encode_message(message)?;
            write_packet(writer, &duplicate, self.config.split_packet).await?;
        }

        Ok(())
    }

    /// 立即刷新缓冲区中所有待发送的消息。
    pub async fn flush<W>(&mut self, writer: &mut W) -> anyhow::Result<()>
    where
        W: AsyncWrite + Unpin,
    {
        if self.pending.is_empty() {
            return Ok(());
        }
        let merged = merge_packets(&self.pending);
        self.pending.clear();
        self.pending_bytes = 0;
        self.last_flush = Instant::now();
        write_packet(writer, &merged, self.config.split_packet).await?;
        Ok(())
    }

    /// 刷新乱序窗口，窗口内按反序写出。
    pub async fn flush_reorder<W>(&mut self, writer: &mut W) -> anyhow::Result<()>
    where
        W: AsyncWrite + Unpin,
    {
        if self.reorder_pending.is_empty() {
            return Ok(());
        }
        let pending = self.reorder_pending.drain(..).collect::<Vec<_>>();
        for (key, encoded) in pending.into_iter().rev() {
            write_packet(writer, &encoded, self.config.split_packet).await?;
            if self
                .config
                .disconnect_after_seq
                .is_some_and(|limit| key >= limit)
            {
                bail!("simulated disconnect after reordered seq {key}");
            }
            if self.config.should_duplicate_for_key(key) {
                write_packet(writer, &encoded, self.config.split_packet).await?;
            }
        }
        Ok(())
    }

    /// 为消息生成故障注入对应的 key。
    ///
    /// 可重放消息使用其序号，控制类消息使用自增序号。
    fn impairment_key(&mut self, message: &Message) -> u64 {
        if let Some(seq) = message.replay_seq() {
            seq
        } else {
            self.ordinal += 1;
            self.ordinal
        }
    }

    fn uses_reorder(&self, message: &Message) -> bool {
        self.config.reorder_window_size > 1
            && message.replay_seq().is_some()
            && !message.is_completion()
    }
}

/// 确定性哈希，根据 `seed + key + purpose` 生成 `u64`。
///
/// 使用 SHA-256，取前 8 字节作为 `u64`，保证相同输入产生相同输出。
fn deterministic_u64(seed: u64, key: u64, purpose: &str) -> u64 {
    let mut hasher = Sha256::new();
    hasher.update(seed.to_le_bytes());
    hasher.update(key.to_le_bytes());
    hasher.update(purpose.as_bytes());
    let digest = hasher.finalize();
    u64::from_le_bytes(digest[..8].try_into().expect("sha256 digest has 32 bytes"))
}

/// 确定性单位浮点数，用于随机决策（重复概率等）。
fn deterministic_unit(seed: u64, key: u64, purpose: &str) -> f64 {
    deterministic_u64(seed, key, purpose) as f64 / u64::MAX as f64
}

/// 将字节序列一分为二（从中间拆分），用于模拟 TCP 拆包。
pub fn split_packet(bytes: &[u8]) -> Vec<Vec<u8>> {
    if bytes.len() <= 1 {
        return vec![bytes.to_vec()];
    }
    let midpoint = bytes.len() / 2;
    vec![bytes[..midpoint].to_vec(), bytes[midpoint..].to_vec()]
}

/// 将多个数据包合并为单一的字节序列，用于模拟 TCP 合包。
pub fn merge_packets(packets: &[Vec<u8>]) -> Vec<u8> {
    let total = packets.iter().map(Vec::len).sum();
    let mut merged = Vec::with_capacity(total);
    for packet in packets {
        merged.extend_from_slice(packet);
    }
    merged
}

/// 执行一次 TCP 写操作，可选择是否拆包发送。
async fn write_packet<W>(writer: &mut W, bytes: &[u8], split: bool) -> anyhow::Result<()>
where
    W: AsyncWrite + Unpin,
{
    if split {
        for part in split_packet(bytes) {
            writer.write_all(&part).await?;
            writer.flush().await?;
            sleep(Duration::from_millis(1)).await;
        }
    } else {
        writer.write_all(bytes).await?;
        writer.flush().await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::LineCodec;
    use crate::protocol::Message;

    #[test]
    fn split_merge_preserves_json_lines_parseability() {
        let messages = vec![
            Message::Delta {
                stream_id: "s".into(),
                seq: 1,
                data: "a".into(),
                ts_ms: 1,
            },
            Message::Delta {
                stream_id: "s".into(),
                seq: 2,
                data: "b".into(),
                ts_ms: 2,
            },
        ];
        let packets = messages
            .iter()
            .map(encode_message)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let merged = merge_packets(&packets);
        let split = split_packet(&merged);
        let mut codec = LineCodec::new();
        let mut decoded = Vec::new();
        for part in split {
            decoded.extend(codec.push_bytes(&part).unwrap());
        }
        assert_eq!(decoded, messages);
    }

    #[test]
    fn missing_seed_deserializes_as_none() {
        let config: ImpairmentConfig = serde_json::from_str(
            r#"{
              "delay_ms": 1,
              "jitter_ms": 2,
              "buffer_ms": 0,
              "buffer_bytes": 0,
              "bandwidth_bytes_per_sec": null,
              "disconnect_after_seq": null,
              "idle_timeout_ms": null,
              "duplicate_rate": 0.1,
              "split_packet": false,
              "merge_window_ms": 0,
              "reorder_window_size": 0,
              "heartbeat_interval_ms": 1000
            }"#,
        )
        .unwrap();
        assert_eq!(config.seed, None);
    }

    #[tokio::test]
    async fn reorder_window_reverses_each_window() {
        let config = ImpairmentConfig {
            reorder_window_size: 2,
            ..Default::default()
        };
        let mut impairment = DownstreamImpairer::new(config);
        let mut bytes = Vec::new();
        for seq in 1..=4 {
            impairment
                .send(
                    &mut bytes,
                    &Message::Delta {
                        stream_id: "s".into(),
                        seq,
                        data: seq.to_string(),
                        ts_ms: seq as i64,
                    },
                )
                .await
                .unwrap();
        }
        impairment.flush_reorder(&mut bytes).await.unwrap();

        let mut codec = LineCodec::new();
        let seqs = codec
            .push_bytes(&bytes)
            .unwrap()
            .into_iter()
            .filter_map(|message| message.replay_seq())
            .collect::<Vec<_>>();
        assert_eq!(seqs, vec![2, 1, 4, 3]);
    }

    #[tokio::test]
    async fn reorder_disconnect_can_leave_a_lower_sequence_gap() {
        let config = ImpairmentConfig {
            reorder_window_size: 2,
            disconnect_after_seq: Some(4),
            ..Default::default()
        };
        let mut impairment = DownstreamImpairer::new(config);
        let mut bytes = Vec::new();
        for seq in 1..=3 {
            impairment
                .send(
                    &mut bytes,
                    &Message::Delta {
                        stream_id: "s".into(),
                        seq,
                        data: seq.to_string(),
                        ts_ms: seq as i64,
                    },
                )
                .await
                .unwrap();
        }
        let err = impairment
            .send(
                &mut bytes,
                &Message::Delta {
                    stream_id: "s".into(),
                    seq: 4,
                    data: "4".into(),
                    ts_ms: 4,
                },
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("reordered seq 4"));

        let mut codec = LineCodec::new();
        let seqs = codec
            .push_bytes(&bytes)
            .unwrap()
            .into_iter()
            .filter_map(|message| message.replay_seq())
            .collect::<Vec<_>>();
        assert_eq!(seqs, vec![2, 1, 4]);
    }

    #[test]
    fn seeded_jitter_is_stable_by_key() {
        let config = ImpairmentConfig {
            jitter_ms: 40,
            seed: Some(20260522),
            ..Default::default()
        };
        assert_eq!(
            config.deterministic_jitter(8),
            config.deterministic_jitter(8)
        );
        assert_ne!(
            config.deterministic_jitter(8),
            config.deterministic_jitter(9)
        );
    }

    #[test]
    fn seeded_duplicate_decision_is_stable_by_key() {
        let config = ImpairmentConfig {
            duplicate_rate: 0.5,
            seed: Some(20260522),
            ..Default::default()
        };
        assert_eq!(
            config.should_duplicate_for_key(12),
            config.should_duplicate_for_key(12)
        );
    }

    #[test]
    fn deterministic_purposes_are_independent() {
        assert_ne!(
            deterministic_u64(20260522, 3, "jitter"),
            deterministic_u64(20260522, 3, "duplicate")
        );
    }
}
