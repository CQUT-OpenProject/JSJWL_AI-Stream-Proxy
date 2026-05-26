use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

/// 客户端流式接收的统计指标。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientMetrics {
    /// 协议模式。
    pub mode: String,
    /// 运行序号（基准测试迭代用）。
    #[serde(default)]
    pub iteration: u64,
    /// 网络场景名称。
    pub scenario: String,
    /// 首字节（首 token）到达时间（毫秒）。
    pub ttft_ms: u128,
    /// 总耗时（毫秒）。
    pub total_time_ms: u128,
    /// 接收到的事件总数。
    pub event_count: u64,
    /// 去重后的唯一序号数量。
    pub unique_seq_count: u64,
    /// 本次运行期望接收的可重放数据序号数量。
    #[serde(default)]
    pub expected_seq_count: Option<u64>,
    /// 重复事件数量。
    pub duplicate_count: u64,
    /// 丢失的事件数量。
    pub lost_count: u64,
    /// 重连次数。
    pub reconnect_count: u64,
    /// 续传是否成功。
    pub resume_success: bool,
    /// 最终内容 SHA-256 是否与服务端一致。
    pub final_match: bool,
    /// 是否观察到了服务端完成消息。
    pub completion_observed: bool,
    /// 块间隔的 P95 值（毫秒）。
    pub p95_chunk_gap_ms: u128,
    /// ACK 发送次数。
    pub ack_count: u64,
    /// 收到 AckReceipt 回执并形成样本的数量。
    pub ack_receipt_sample_count: u64,
    /// 已发送但尚未收到回执的 ACK 数量。
    pub pending_ack_count: u64,
    /// ACK 回执覆盖率（ack_receipt_sample_count / ack_count）。
    pub ack_receipt_coverage: f64,
    /// 平均 ACK 回执等待时间（毫秒）。
    pub avg_ack_receipt_wait_ms: u128,
    /// ACK 回执等待时间的 P50 百分位（毫秒）。
    pub p50_ack_receipt_wait_ms: u128,
    /// ACK 回执等待时间的 P95 百分位（毫秒）。
    pub p95_ack_receipt_wait_ms: u128,
    /// ACK 回执等待时间的最大值（毫秒）。
    pub max_ack_receipt_wait_ms: u128,
    /// 错误次数。
    pub error_count: u64,
}

impl ClientMetrics {
    /// 构造一个表示运行失败的指标对象。
    pub fn failed(mode: String, scenario: String, elapsed_ms: u128) -> Self {
        Self {
            mode,
            iteration: 0,
            scenario,
            ttft_ms: 0,
            total_time_ms: elapsed_ms,
            event_count: 0,
            unique_seq_count: 0,
            expected_seq_count: None,
            duplicate_count: 0,
            lost_count: 0,
            reconnect_count: 0,
            resume_success: false,
            final_match: false,
            completion_observed: false,
            p95_chunk_gap_ms: 0,
            ack_count: 0,
            ack_receipt_sample_count: 0,
            pending_ack_count: 0,
            ack_receipt_coverage: 0.0,
            avg_ack_receipt_wait_ms: 0,
            p50_ack_receipt_wait_ms: 0,
            p95_ack_receipt_wait_ms: 0,
            max_ack_receipt_wait_ms: 0,
            error_count: 1,
        }
    }
}

/// 计算字符串的 SHA-256 哈希（十六进制小写格式）。
pub fn sha256_hex(text: &str) -> String {
    sha256_bytes_hex(text.as_bytes())
}

/// 计算字节序列的 SHA-256 哈希（十六进制小写格式）。
pub fn sha256_bytes_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    format!("{:x}", hasher.finalize())
}

/// 计算序号列表中的重复次数。
pub fn duplicate_count(seqs: &[u64]) -> u64 {
    let unique = seqs.iter().copied().collect::<BTreeSet<_>>().len() as u64;
    seqs.len() as u64 - unique
}

/// 计算给定序号集合在 `[1, last_seq]` 范围内缺失的序号数量。
pub fn lost_count(seqs: &BTreeSet<u64>, last_seq: u64) -> u64 {
    if last_seq == 0 {
        return 0;
    }
    (1..=last_seq).filter(|seq| !seqs.contains(seq)).count() as u64
}

/// 计算数值列表的指定百分位数。
fn percentile(values: &[u128], p: f64) -> u128 {
    if values.is_empty() {
        return 0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let index = ((sorted.len() as f64 * p).ceil() as usize).saturating_sub(1);
    sorted[index.min(sorted.len() - 1)]
}

/// 计算数值列表的 P50 百分位数。
pub fn p50(values: &[u128]) -> u128 {
    percentile(values, 0.50)
}

/// 计算数值列表的 P95 百分位数。
pub fn p95(values: &[u128]) -> u128 {
    percentile(values, 0.95)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_duplicate_lost_and_final_match() {
        let seqs = vec![1, 2, 2, 4];
        let unique = seqs.iter().copied().collect::<BTreeSet<_>>();
        assert_eq!(duplicate_count(&seqs), 1);
        assert_eq!(lost_count(&unique, 4), 1);
        let partial = (1..=8).collect::<BTreeSet<_>>();
        assert_eq!(lost_count(&partial, 156), 148);
        assert_eq!(sha256_hex("abc"), sha256_hex("abc"));
        assert_ne!(sha256_hex("abc"), sha256_hex("abcd"));
        assert_eq!(sha256_bytes_hex(b"abc"), sha256_hex("abc"));
    }

    #[test]
    fn percentile_works() {
        assert_eq!(p50(&[]), 0);
        assert_eq!(p95(&[]), 0);
        let samples = vec![10_u128, 20, 30, 40, 50];
        assert_eq!(p50(&samples), 30);
        assert_eq!(p95(&samples), 50);
        let two = vec![10_u128, 20];
        assert_eq!(p50(&two), 10);
    }
}
