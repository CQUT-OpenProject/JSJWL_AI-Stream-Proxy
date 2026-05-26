use crate::error::Result;
use crate::protocol::Message;

/// JSON Lines 帧格式编解码器。
///
/// 将 TCP 字节流按 `\n` 分隔符切分为完整的 JSON 行，
/// 容忍半行、多行合并、拆包和合包等 TCP 字节流边界情况。
#[derive(Debug, Default)]
pub struct LineCodec {
    buffer: Vec<u8>,
}

/// 将消息编码为 JSON Lines 格式的字节序列。
///
/// 序列化后追加 `\n` 作为帧分隔符。
pub fn encode_message(message: &Message) -> Result<Vec<u8>> {
    let mut line = serde_json::to_vec(message)?;
    line.push(b'\n');
    Ok(line)
}

impl LineCodec {
    /// 创建新的编解码器实例。
    pub fn new() -> Self {
        Self::default()
    }

    /// 将原始字节推入内部缓冲区，并尝试解析完整的消息。
    ///
    /// 缓冲区中的完整行（以 `\n` 结尾）将被解析为
    /// [`Message`] 并返回。不完整的行保留在缓冲区中等待后续数据。
    pub fn push_bytes(&mut self, bytes: &[u8]) -> Result<Vec<Message>> {
        self.buffer.extend_from_slice(bytes);
        let mut messages = Vec::new();

        while let Some(pos) = self.buffer.iter().position(|byte| *byte == b'\n') {
            let mut line = self.buffer.drain(..=pos).collect::<Vec<_>>();
            line.pop();
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            if line.is_empty() {
                continue;
            }
            let text = std::str::from_utf8(&line)?;
            messages.push(serde_json::from_str(text)?);
        }

        Ok(messages)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{Message, StreamMode, StreamTask};

    fn sample(seq: u64) -> Message {
        Message::Delta {
            stream_id: "s".into(),
            seq,
            data: format!("d{seq}"),
            ts_ms: 1,
        }
    }

    #[test]
    fn encodes_and_decodes_one_message() {
        let bytes = encode_message(&sample(1)).unwrap();
        let mut codec = LineCodec::new();
        assert_eq!(codec.push_bytes(&bytes).unwrap(), vec![sample(1)]);
    }

    #[test]
    fn decodes_multiple_messages_from_one_buffer() {
        let mut bytes = encode_message(&sample(1)).unwrap();
        bytes.extend_from_slice(&encode_message(&sample(2)).unwrap());
        let mut codec = LineCodec::new();
        assert_eq!(
            codec.push_bytes(&bytes).unwrap(),
            vec![sample(1), sample(2)]
        );
    }

    #[test]
    fn decodes_partial_message_after_completion() {
        let bytes = encode_message(&Message::Start {
            stream_id: "s".into(),
            prompt: "hello".into(),
            mode: StreamMode::Baseline,
            task: StreamTask::Chat,
        })
        .unwrap();
        let split_at = bytes.len() / 2;
        let mut codec = LineCodec::new();
        assert!(codec.push_bytes(&bytes[..split_at]).unwrap().is_empty());
        assert_eq!(codec.push_bytes(&bytes[split_at..]).unwrap().len(), 1);
    }

    #[test]
    fn invalid_json_returns_error() {
        let mut codec = LineCodec::new();
        assert!(codec
            .push_bytes(br#"{"type":"delta","seq":"bad"}"#)
            .unwrap()
            .is_empty());
        assert!(codec.push_bytes(b"\n").is_err());
    }
}
