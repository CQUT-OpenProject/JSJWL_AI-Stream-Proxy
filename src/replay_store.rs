use crate::model_sim::now_ms;
use crate::protocol::Message;

/// 重放事件，记录一条消息及其元数据。
#[derive(Debug, Clone)]
pub struct ReplayEvent {
    /// 消息序号。
    pub seq: u64,
    /// 原始消息。
    pub message: Message,
    /// 服务端记录该事件的时间戳（毫秒）。
    pub server_ts_ms: i64,
    /// 该消息已向客户端发送的次数。
    pub sent_to_client_count: u64,
}

/// 重放存储，用于管理流式传输中的事件重放。
///
/// 在代理层记录上游服务端发出的所有可重放消息，
/// 当客户端断线重连并发送续传请求时，按序号重放后续事件。
#[derive(Debug, Clone, Default)]
pub struct ReplayStore {
    events: Vec<ReplayEvent>,
    completed: bool,
    final_sha256: Option<String>,
}

impl ReplayStore {
    /// 向存储中追加一条消息。
    ///
    /// 仅当消息包含可重放序号（`replay_seq() != None`）时才会被记录。
    /// `Done` 消息的序号会 +1，以避免与最后一条数据消息冲突。
    pub fn append(&mut self, message: Message) {
        if let Some(seq) = message.replay_seq() {
            let replay_seq = if matches!(message, Message::Done { .. }) {
                seq + 1
            } else {
                seq
            };
            if let Message::Done { final_sha256, .. } = &message {
                self.completed = true;
                self.final_sha256 = Some(final_sha256.clone());
            }

            self.events.push(ReplayEvent {
                seq: replay_seq,
                message,
                server_ts_ms: now_ms(),
                sent_to_client_count: 0,
            });
        }
    }

    /// 获取所有序号大于 `after_seq` 的重放消息。
    pub fn replay_after(&self, after_seq: u64) -> Vec<Message> {
        self.events
            .iter()
            .filter(|event| event.seq > after_seq)
            .map(|event| event.message.clone())
            .collect()
    }

    /// 标记指定序号的事件已发送一次。
    pub fn mark_sent(&mut self, seq: u64) {
        if let Some(event) = self.events.iter_mut().find(|event| event.seq == seq) {
            event.sent_to_client_count += 1;
        }
    }

    /// 查询流是否已完成（是否收到 `Done` 消息）。
    pub fn is_completed(&self) -> bool {
        self.completed
    }

    /// 获取最终内容的 SHA-256 哈希值（若已收到 `Done` 消息）。
    pub fn final_sha256(&self) -> Option<&str> {
        self.final_sha256.as_deref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replays_events_after_sequence() {
        let mut store = ReplayStore::default();
        for seq in 1..=4 {
            store.append(Message::Delta {
                stream_id: "s".into(),
                seq,
                data: seq.to_string(),
                ts_ms: seq as i64,
            });
        }
        let replay = store.replay_after(2);
        assert_eq!(replay.len(), 2);
        assert_eq!(replay[0].replay_seq(), Some(3));
        assert_eq!(replay[1].replay_seq(), Some(4));
    }
}
