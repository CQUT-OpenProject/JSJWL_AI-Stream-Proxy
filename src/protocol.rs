use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};
use std::str::FromStr;

/// AI 流式传输的协议模式。
///
/// - `Baseline`：简单流式传输，无 ACK、无续传。
/// - `ResponsesLike`：模拟 OpenAI Responses API 风格，带序号，支持续传。
/// - `Optimized`：带 ACK 确认和已提交序号的优化传输，支持确定性重放。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamMode {
    Baseline,
    ResponsesLike,
    Optimized,
}

impl Display for StreamMode {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Baseline => write!(f, "baseline"),
            Self::ResponsesLike => write!(f, "responses_like"),
            Self::Optimized => write!(f, "optimized"),
        }
    }
}

impl FromStr for StreamMode {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "baseline" => Ok(Self::Baseline),
            "responses_like" => Ok(Self::ResponsesLike),
            "optimized" => Ok(Self::Optimized),
            other => Err(format!("unknown stream mode: {other}")),
        }
    }
}

/// 流式任务类型。
///
/// - `Chat`：文本对话，流式传输 Markdown 文本块。
/// - `Image`：图片生成，流式传输 base64 编码的图片数据。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamTask {
    #[default]
    Chat,
    Image,
}

impl Display for StreamTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Chat => write!(f, "chat"),
            Self::Image => write!(f, "image"),
        }
    }
}

impl FromStr for StreamTask {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "chat" => Ok(Self::Chat),
            "image" => Ok(Self::Image),
            other => Err(format!("unknown stream task: {other}")),
        }
    }
}

/// 流式传输协议中的消息定义。
///
/// 所有消息使用 JSON Lines 格式（每行一个 JSON 对象，以 `\n` 分隔）。
/// 使用 `serde` 的 `tag = "type"` 实现多态反序列化。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Message {
    /// 启动一个新的流式会话。
    Start {
        stream_id: String,
        prompt: String,
        mode: StreamMode,
        #[serde(default)]
        task: StreamTask,
    },
    /// 响应已创建（responses_like 模式专用）。
    ResponseCreated {
        stream_id: String,
        response_id: String,
        sequence_number: u64,
    },
    /// 文本增量数据。
    Delta {
        stream_id: String,
        seq: u64,
        data: String,
        ts_ms: i64,
    },
    /// Responses-Like 风格的文本增量数据。
    ResponsesLikeDelta {
        stream_id: String,
        response_id: String,
        sequence_number: u64,
        delta: String,
        raw_type: String,
    },
    /// 客户端确认，携带已确认序号和已提交序号。
    Ack {
        stream_id: String,
        ack_id: u64,
        ack_seq: u64,
        committed_seq: u64,
        client_ts_ms: i64,
    },
    /// 代理收到 ACK 后立即返回的控制回执，用于度量 client 发出 ACK 到收到 proxy 回执之间的等待时间。
    /// 该回执由 proxy 生成，不由 upstream server 生成。
    AckReceipt {
        stream_id: String,
        ack_id: u64,
        ack_seq: u64,
        committed_seq: u64,
        client_ts_ms: i64,
        proxy_received_ts_ms: i64,
    },
    /// 续传请求，携带需要从此序号之后重放的 `after_seq`。
    Resume {
        stream_id: String,
        after_seq: u64,
        committed_seq: u64,
    },
    /// 心跳保活消息。
    Heartbeat { stream_id: String, ts_ms: i64 },
    /// 图片生成的部分数据。
    ImageGenerationPartial {
        stream_id: String,
        seq: u64,
        partial_image_index: u64,
        b64_json: String,
        output_format: String,
        size: String,
        quality: String,
        background: String,
        ts_ms: i64,
    },
    /// 图片生成完成，携带完整 base64 数据和最终 SHA-256 校验值。
    ImageGenerationCompleted {
        stream_id: String,
        seq: u64,
        b64_json: String,
        output_format: String,
        size: String,
        quality: String,
        background: String,
        final_sha256: String,
        ts_ms: i64,
    },
    /// 流完成，携带最后一个序号和最终内容的 SHA-256 哈希。
    Done {
        stream_id: String,
        last_seq: u64,
        final_sha256: String,
    },
    /// 错误消息。
    Error {
        stream_id: String,
        code: String,
        message: String,
        retryable: bool,
    },
}

impl Message {
    /// 获取该消息所属的流 ID。
    pub fn stream_id(&self) -> &str {
        match self {
            Self::Start { stream_id, .. }
            | Self::ResponseCreated { stream_id, .. }
            | Self::Delta { stream_id, .. }
            | Self::ResponsesLikeDelta { stream_id, .. }
            | Self::Ack { stream_id, .. }
            | Self::AckReceipt { stream_id, .. }
            | Self::Resume { stream_id, .. }
            | Self::Heartbeat { stream_id, .. }
            | Self::ImageGenerationPartial { stream_id, .. }
            | Self::ImageGenerationCompleted { stream_id, .. }
            | Self::Done { stream_id, .. }
            | Self::Error { stream_id, .. } => stream_id,
        }
    }

    /// 获取该消息的可重放序号（若存在）。
    ///
    /// 返回 `None` 表示该消息不参与重放（如控制类消息）。
    pub fn replay_seq(&self) -> Option<u64> {
        match self {
            Self::Delta { seq, .. } => Some(*seq),
            Self::ResponsesLikeDelta {
                sequence_number, ..
            } => Some(*sequence_number),
            Self::ImageGenerationPartial { seq, .. } => Some(*seq),
            Self::ImageGenerationCompleted { seq, .. } => Some(*seq),
            Self::Done { last_seq, .. } => Some(*last_seq),
            _ => None,
        }
    }

    /// 判断该消息是否为流的终态消息（`Done` 或 `Error`）。
    pub fn is_completion(&self) -> bool {
        matches!(self, Self::Done { .. } | Self::Error { .. })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_round_trips_variants() {
        let messages = vec![
            Message::Start {
                stream_id: "s".into(),
                prompt: "p".into(),
                mode: StreamMode::Optimized,
                task: StreamTask::Chat,
            },
            Message::ResponseCreated {
                stream_id: "s".into(),
                response_id: "r".into(),
                sequence_number: 0,
            },
            Message::Delta {
                stream_id: "s".into(),
                seq: 1,
                data: "hello".into(),
                ts_ms: 1,
            },
            Message::ResponsesLikeDelta {
                stream_id: "s".into(),
                response_id: "r".into(),
                sequence_number: 1,
                delta: "hello".into(),
                raw_type: "response.output_text.delta".into(),
            },
            Message::Ack {
                stream_id: "s".into(),
                ack_id: 7,
                ack_seq: 1,
                committed_seq: 1,
                client_ts_ms: 2,
            },
            Message::AckReceipt {
                stream_id: "s".into(),
                ack_id: 7,
                ack_seq: 1,
                committed_seq: 1,
                client_ts_ms: 2,
                proxy_received_ts_ms: 3,
            },
            Message::Resume {
                stream_id: "s".into(),
                after_seq: 1,
                committed_seq: 1,
            },
            Message::Heartbeat {
                stream_id: "s".into(),
                ts_ms: 3,
            },
            Message::ImageGenerationPartial {
                stream_id: "s".into(),
                seq: 2,
                partial_image_index: 1,
                b64_json: "aGVsbG8=".into(),
                output_format: "png".into(),
                size: "3000x2000".into(),
                quality: "standard".into(),
                background: "opaque".into(),
                ts_ms: 4,
            },
            Message::ImageGenerationCompleted {
                stream_id: "s".into(),
                seq: 3,
                b64_json: "aGVsbG8=".into(),
                output_format: "png".into(),
                size: "3000x2000".into(),
                quality: "standard".into(),
                background: "opaque".into(),
                final_sha256: "abc".into(),
                ts_ms: 5,
            },
            Message::Done {
                stream_id: "s".into(),
                last_seq: 1,
                final_sha256: "abc".into(),
            },
            Message::Error {
                stream_id: "s".into(),
                code: "x".into(),
                message: "y".into(),
                retryable: false,
            },
        ];

        for message in messages {
            let json = serde_json::to_string(&message).unwrap();
            let decoded: Message = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, message);
        }

        let mode_json = serde_json::to_string(&StreamMode::ResponsesLike).unwrap();
        assert_eq!(mode_json, "\"responses_like\"");
    }
}
