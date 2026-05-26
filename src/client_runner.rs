use crate::codec::{encode_message, LineCodec};
use crate::metrics::{
    duplicate_count, lost_count, p50, p95, sha256_bytes_hex, sha256_hex, ClientMetrics,
};
use crate::model_sim::now_ms;
use crate::protocol::{Message, StreamMode, StreamTask};
use anyhow::{bail, Context};
use base64::Engine;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{timeout, Duration};

/// 客户端运行配置。
#[derive(Debug, Clone)]
pub struct ClientRunConfig {
    /// 代理地址（host:port）。
    pub proxy: String,
    /// 流式协议模式。
    pub mode: StreamMode,
    /// 任务类型（对话/图片）。
    pub task: StreamTask,
    /// 提示词。
    pub prompt: String,
    /// 场景名称（用于指标记录）。
    pub scenario: String,
    /// 流 ID（可选，不指定则自动生成 UUID）。
    pub stream_id: Option<String>,
    /// 最大重连次数。
    pub max_reconnects: u64,
    /// 整体超时（毫秒）。
    pub timeout_ms: u64,
    /// 期望接收的最后一个数据序号，用于未完成传输的丢失统计。
    pub expected_last_seq: Option<u64>,
}

/// 客户端运行期间对外通知的事件。
#[derive(Debug, Clone, serde::Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientRunEvent {
    /// 收到一个文本块。
    Chunk {
        seq: u64,
        data: String,
        elapsed_ms: u128,
    },
    /// 收到图片部分数据。
    ImagePartial {
        seq: u64,
        partial_image_index: u64,
        b64_json: String,
        mime_type: String,
        elapsed_ms: u128,
    },
    /// 图片生成完成。
    ImageCompleted {
        seq: u64,
        b64_json: String,
        mime_type: String,
        sha256: String,
        elapsed_ms: u128,
    },
    /// 发生重连。
    Reconnect {
        reconnect_count: u64,
        elapsed_ms: u128,
    },
    /// 发生错误。
    Error { message: String, elapsed_ms: u128 },
    /// 运行结束，携带最终指标。
    Done { metrics: ClientMetrics },
}

/// 客户端运行时内部状态。
#[derive(Debug)]
struct ClientState {
    stream_id: String,
    mode: StreamMode,
    received_order: Vec<u64>,
    received_unique: BTreeSet<u64>,
    last_seen_seq: u64,
    committed_seq: u64,
    output: String,
    image_bytes: Vec<u8>,
    image_b64_parts: Vec<String>,
    image_sha256: Option<String>,
    reconnect_count: u64,
    event_count: u64,
    ack_count: u64,
    error_count: u64,
    first_token_ms: Option<u128>,
    chunk_times: Vec<u128>,
    final_sha256: Option<String>,
    done_last_seq: u64,
    next_ack_id: u64,
    pending_acks: HashMap<u64, Instant>,
    ack_receipt_wait_samples: Vec<u128>,
    pending_text: BTreeMap<u64, PendingTextChunk>,
}

#[derive(Debug)]
struct PendingTextChunk {
    data: String,
    elapsed_ms: u128,
}

/// 图片部分数据负载。
struct ImagePartialPayload<'a> {
    seq: u64,
    partial_image_index: u64,
    b64_json: &'a str,
    output_format: &'a str,
}

/// 图片完成数据负载。
struct ImageCompletedPayload<'a> {
    seq: u64,
    b64_json: &'a str,
    output_format: &'a str,
    final_sha256: &'a str,
}

impl ClientRunConfig {
    /// 构造运行失败的指标对象。
    pub fn failed_metrics(&self, elapsed_ms: u128) -> ClientMetrics {
        let mut metrics =
            ClientMetrics::failed(self.mode.to_string(), self.scenario.clone(), elapsed_ms);
        metrics.expected_seq_count = self.expected_last_seq;
        metrics.lost_count = self.expected_last_seq.unwrap_or(0);
        metrics
    }
}

/// 运行客户端，连接代理、接收流数据、处理重连/续传，最终返回指标。
///
/// 内部使用 [`run_client_with_events`]，但不对外暴露事件。
pub async fn run_client_collect(config: ClientRunConfig) -> anyhow::Result<ClientMetrics> {
    run_client_with_events(config, |_| {}).await
}

/// 运行客户端并通过回调向外发送实时事件。
///
/// 包括：连接 → 发送 start/resume → 读取流 →
/// 处理 chunk/image/acK/重连 → 最终构建指标。
/// 整体受 `timeout_ms` 约束。
pub async fn run_client_with_events<F>(
    config: ClientRunConfig,
    mut on_event: F,
) -> anyhow::Result<ClientMetrics>
where
    F: FnMut(ClientRunEvent),
{
    let started = Instant::now();
    let result = timeout(
        Duration::from_millis(config.timeout_ms),
        run_client_inner(&config, started, &mut on_event),
    )
    .await;

    match result {
        Ok(Ok(metrics)) => Ok(metrics),
        Ok(Err(err)) => {
            let message = format!("{err:#}");
            on_event(ClientRunEvent::Error {
                message: message.clone(),
                elapsed_ms: started.elapsed().as_millis(),
            });
            Ok(config.failed_metrics(started.elapsed().as_millis()))
        }
        Err(_) => {
            on_event(ClientRunEvent::Error {
                message: "client run timed out".to_string(),
                elapsed_ms: started.elapsed().as_millis(),
            });
            Ok(config.failed_metrics(started.elapsed().as_millis()))
        }
    }
}

/// 运行客户端的内部循环：连接 → 收发 → 重连。
async fn run_client_inner<F>(
    config: &ClientRunConfig,
    started: Instant,
    on_event: &mut F,
) -> anyhow::Result<ClientMetrics>
where
    F: FnMut(ClientRunEvent),
{
    let mut state = ClientState {
        stream_id: config
            .stream_id
            .clone()
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
        mode: config.mode,
        received_order: Vec::new(),
        received_unique: BTreeSet::new(),
        last_seen_seq: 0,
        committed_seq: 0,
        output: String::new(),
        image_bytes: Vec::new(),
        image_b64_parts: Vec::new(),
        image_sha256: None,
        reconnect_count: 0,
        event_count: 0,
        ack_count: 0,
        error_count: 0,
        first_token_ms: None,
        chunk_times: Vec::new(),
        final_sha256: None,
        done_last_seq: 0,
        next_ack_id: 0,
        pending_acks: HashMap::new(),
        ack_receipt_wait_samples: Vec::new(),
        pending_text: BTreeMap::new(),
    };

    let mut attempt = 0_u64;
    loop {
        let is_resume = attempt > 0;
        if is_resume {
            state.reconnect_count += 1;
            on_event(ClientRunEvent::Reconnect {
                reconnect_count: state.reconnect_count,
                elapsed_ms: started.elapsed().as_millis(),
            });
        }

        let mut socket = TcpStream::connect(&config.proxy)
            .await
            .with_context(|| format!("failed to connect proxy {}", config.proxy))?;

        let open_message = if is_resume && config.mode != StreamMode::Baseline {
            Message::Resume {
                stream_id: state.stream_id.clone(),
                after_seq: match config.mode {
                    StreamMode::ResponsesLike => state.last_seen_seq,
                    StreamMode::Optimized => state.committed_seq,
                    StreamMode::Baseline => 0,
                },
                committed_seq: state.committed_seq,
            }
        } else {
            Message::Start {
                stream_id: state.stream_id.clone(),
                prompt: config.prompt.clone(),
                mode: config.mode,
                task: config.task,
            }
        };
        socket.write_all(&encode_message(&open_message)?).await?;
        socket.flush().await?;

        match read_stream(&mut socket, &mut state, started, on_event).await {
            Ok(true) => break,
            Ok(false) => {}
            Err(err) => {
                state.error_count += 1;
                on_event(ClientRunEvent::Error {
                    message: format!("{err:#}"),
                    elapsed_ms: started.elapsed().as_millis(),
                });
            }
        }

        if config.mode == StreamMode::Baseline || attempt >= config.max_reconnects {
            break;
        }
        attempt += 1;
    }

    Ok(build_metrics(config, &state, started))
}

/// 从 TCP 连接中读取并解析流消息，分发到对应的处理器。
///
/// 返回 `Ok(true)` 表示流正常结束（收到 `Done`），
/// `Ok(false)` 表示连接关闭需要重连。
async fn read_stream<F>(
    socket: &mut TcpStream,
    state: &mut ClientState,
    started: Instant,
    on_event: &mut F,
) -> anyhow::Result<bool>
where
    F: FnMut(ClientRunEvent),
{
    let mut codec = LineCodec::new();
    let mut buf = [0_u8; 4096];

    loop {
        let n = socket.read(&mut buf).await?;
        if n == 0 {
            return Ok(false);
        }

        let messages = codec.push_bytes(&buf[..n])?;
        for message in messages {
            match message {
                Message::Delta { seq, data, .. } => {
                    accept_chunk(socket, state, seq, &data, started, on_event).await?;
                }
                Message::ResponsesLikeDelta {
                    sequence_number,
                    delta,
                    ..
                } => {
                    accept_chunk(socket, state, sequence_number, &delta, started, on_event).await?;
                }
                Message::ResponseCreated { .. } | Message::Heartbeat { .. } => {}
                Message::AckReceipt { ack_id, .. } => {
                    if let Some(sent_at) = state.pending_acks.remove(&ack_id) {
                        let micros = sent_at.elapsed().as_micros().max(1);
                        state.ack_receipt_wait_samples.push(micros.div_ceil(1000));
                    }
                }
                Message::ImageGenerationPartial {
                    seq,
                    partial_image_index,
                    b64_json,
                    output_format,
                    ..
                } => {
                    accept_image_partial(
                        socket,
                        state,
                        ImagePartialPayload {
                            seq,
                            partial_image_index,
                            b64_json: &b64_json,
                            output_format: &output_format,
                        },
                        started,
                        on_event,
                    )
                    .await?;
                }
                Message::ImageGenerationCompleted {
                    seq,
                    b64_json,
                    output_format,
                    final_sha256,
                    ..
                } => {
                    accept_image_completed(
                        socket,
                        state,
                        ImageCompletedPayload {
                            seq,
                            b64_json: &b64_json,
                            output_format: &output_format,
                            final_sha256: &final_sha256,
                        },
                        started,
                        on_event,
                    )
                    .await?;
                }
                Message::Done {
                    last_seq,
                    final_sha256,
                    ..
                } => {
                    state.done_last_seq = last_seq;
                    state.final_sha256 = Some(final_sha256);
                    drain_ack_receipts(socket, state).await?;
                    return Ok(true);
                }
                Message::Error { message, .. } => {
                    state.error_count += 1;
                    bail!("proxy/server error: {message}");
                }
                other => bail!("unexpected message from server: {other:?}"),
            }
        }
    }
}

/// 处理图片部分数据事件。
async fn accept_image_partial<F>(
    socket: &mut TcpStream,
    state: &mut ClientState,
    image: ImagePartialPayload<'_>,
    started: Instant,
    on_event: &mut F,
) -> anyhow::Result<()>
where
    F: FnMut(ClientRunEvent),
{
    let (elapsed, is_new) = record_arrival(state, image.seq, started);
    if is_new {
        state.image_b64_parts.push(image.b64_json.to_string());
        update_committed_prefix(state);
        on_event(ClientRunEvent::ImagePartial {
            seq: image.seq,
            partial_image_index: image.partial_image_index,
            b64_json: image.b64_json.to_string(),
            mime_type: mime_type(image.output_format).to_string(),
            elapsed_ms: elapsed,
        });
    }
    send_ack_if_needed(socket, state, image.seq).await
}

/// 处理图片生成完成事件。
async fn accept_image_completed<F>(
    socket: &mut TcpStream,
    state: &mut ClientState,
    image: ImageCompletedPayload<'_>,
    started: Instant,
    on_event: &mut F,
) -> anyhow::Result<()>
where
    F: FnMut(ClientRunEvent),
{
    let (elapsed, is_new) = record_arrival(state, image.seq, started);
    if is_new {
        let full_b64 = if image.b64_json.is_empty() {
            state.image_b64_parts.join("")
        } else {
            image.b64_json.to_string()
        };
        let bytes = base64::engine::general_purpose::STANDARD.decode(&full_b64)?;
        let sha256 = sha256_bytes_hex(&bytes);
        state.image_bytes = bytes;
        state.image_sha256 = Some(sha256.clone());
        state.final_sha256 = Some(image.final_sha256.to_string());
        update_committed_prefix(state);
        on_event(ClientRunEvent::ImageCompleted {
            seq: image.seq,
            b64_json: full_b64,
            mime_type: mime_type(image.output_format).to_string(),
            sha256,
            elapsed_ms: elapsed,
        });
    }
    send_ack_if_needed(socket, state, image.seq).await
}

/// 处理文本块事件。
async fn accept_chunk<F>(
    socket: &mut TcpStream,
    state: &mut ClientState,
    seq: u64,
    data: &str,
    started: Instant,
    on_event: &mut F,
) -> anyhow::Result<()>
where
    F: FnMut(ClientRunEvent),
{
    let (elapsed, is_new) = record_arrival(state, seq, started);

    if is_new {
        if state.mode == StreamMode::Optimized {
            state.pending_text.insert(
                seq,
                PendingTextChunk {
                    data: data.to_string(),
                    elapsed_ms: elapsed,
                },
            );
            drain_pending_text(state, on_event);
        } else {
            state.output.push_str(data);
            state.committed_seq = state.committed_seq.max(seq);
            on_event(ClientRunEvent::Chunk {
                seq,
                data: data.to_string(),
                elapsed_ms: elapsed,
            });
        }
    }

    send_ack_if_needed(socket, state, seq).await
}

/// 记录到达序号，返回 (elapsed_ms, is_new)。
fn record_arrival(state: &mut ClientState, seq: u64, started: Instant) -> (u128, bool) {
    let elapsed = started.elapsed().as_millis();
    if state.first_token_ms.is_none() {
        state.first_token_ms = Some(elapsed);
    }
    state.chunk_times.push(elapsed);
    state.event_count += 1;
    state.received_order.push(seq);
    state.last_seen_seq = state.last_seen_seq.max(seq);
    let is_new = state.received_unique.insert(seq);
    (elapsed, is_new)
}

/// optimized 模式只提交从 1 开始的连续前缀，避免乱序到达时跳过缺口。
fn drain_pending_text<F>(state: &mut ClientState, on_event: &mut F)
where
    F: FnMut(ClientRunEvent),
{
    while let Some(chunk) = state.pending_text.remove(&(state.committed_seq + 1)) {
        state.committed_seq += 1;
        state.output.push_str(&chunk.data);
        on_event(ClientRunEvent::Chunk {
            seq: state.committed_seq,
            data: chunk.data,
            elapsed_ms: chunk.elapsed_ms,
        });
    }
}

fn update_committed_prefix(state: &mut ClientState) {
    while state.received_unique.contains(&(state.committed_seq + 1)) {
        state.committed_seq += 1;
    }
}

/// 在 optimized 模式下向代理发送 ACK 确认。
async fn send_ack_if_needed(
    socket: &mut TcpStream,
    state: &mut ClientState,
    seq: u64,
) -> anyhow::Result<()> {
    if state.mode == StreamMode::Optimized {
        state.next_ack_id += 1;
        let ack_id = state.next_ack_id;
        state.pending_acks.insert(ack_id, Instant::now());
        socket
            .write_all(&encode_message(&Message::Ack {
                stream_id: state.stream_id.clone(),
                ack_id,
                ack_seq: seq,
                committed_seq: state.committed_seq,
                client_ts_ms: now_ms(),
            })?)
            .await?;
        socket.flush().await?;
        state.ack_count += 1;
    }
    Ok(())
}

/// Done 之后的 drain 阶段：继续读取最多 500 ms，收集尚未到达的 AckReceipt。
/// 只处理 AckReceipt 和无害控制消息，不改变正确性结果。
async fn drain_ack_receipts(socket: &mut TcpStream, state: &mut ClientState) -> anyhow::Result<()> {
    if state.mode != StreamMode::Optimized || state.pending_acks.is_empty() {
        return Ok(());
    }
    let drain_deadline = Instant::now() + Duration::from_millis(500);
    let mut codec = LineCodec::new();
    let mut buf = [0_u8; 4096];

    loop {
        if state.pending_acks.is_empty() {
            break;
        }
        let remaining = drain_deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }

        let n = match timeout(
            remaining.min(Duration::from_millis(100)),
            socket.read(&mut buf),
        )
        .await
        {
            Ok(Ok(n)) if n > 0 => n,
            _ => break,
        };

        let messages = codec.push_bytes(&buf[..n])?;
        for message in messages {
            match message {
                Message::AckReceipt { ack_id, .. } => {
                    if let Some(sent_at) = state.pending_acks.remove(&ack_id) {
                        let micros = sent_at.elapsed().as_micros().max(1);
                        state.ack_receipt_wait_samples.push(micros.div_ceil(1000));
                    }
                }
                Message::Error { message, .. } => {
                    bail!("proxy error during drain: {message}");
                }
                _ => {}
            }
        }
    }
    Ok(())
}

/// 根据输出格式返回对应的 MIME 类型。
fn mime_type(output_format: &str) -> &str {
    match output_format {
        "jpeg" | "jpg" => "image/jpeg",
        "webp" => "image/webp",
        _ => "image/png",
    }
}

/// 构建最终运行指标。
fn build_metrics(config: &ClientRunConfig, state: &ClientState, started: Instant) -> ClientMetrics {
    let final_match = state
        .final_sha256
        .as_ref()
        .map(|expected| {
            if config.task == StreamTask::Image {
                state.image_sha256.as_deref() == Some(expected.as_str())
            } else {
                sha256_hex(&state.output) == *expected
            }
        })
        .unwrap_or(false);
    let gaps = state
        .chunk_times
        .windows(2)
        .map(|window| window[1].saturating_sub(window[0]))
        .collect::<Vec<_>>();
    let duplicate_count = duplicate_count(&state.received_order);
    let completion_observed = state.done_last_seq > 0;
    let expected_seq_count = config
        .expected_last_seq
        .or_else(|| completion_observed.then_some(state.done_last_seq));
    let lost_count = lost_count(&state.received_unique, expected_seq_count.unwrap_or(0));
    let ack_receipt_sample_count = state.ack_receipt_wait_samples.len() as u64;
    let pending_ack_count = state.ack_count.saturating_sub(ack_receipt_sample_count);
    let ack_receipt_coverage = if state.ack_count == 0 {
        0.0
    } else {
        ack_receipt_sample_count as f64 / state.ack_count as f64
    };
    let avg_ack_receipt_wait_ms = if state.ack_receipt_wait_samples.is_empty() {
        0
    } else {
        state.ack_receipt_wait_samples.iter().sum::<u128>()
            / state.ack_receipt_wait_samples.len() as u128
    };
    let resume_success = config.mode != StreamMode::Baseline
        && state.reconnect_count > 0
        && final_match
        && state.error_count == 0;

    ClientMetrics {
        mode: config.mode.to_string(),
        iteration: 0,
        scenario: config.scenario.clone(),
        ttft_ms: state.first_token_ms.unwrap_or(0),
        total_time_ms: started.elapsed().as_millis(),
        event_count: state.event_count,
        unique_seq_count: state.received_unique.len() as u64,
        expected_seq_count,
        duplicate_count,
        lost_count,
        reconnect_count: state.reconnect_count,
        resume_success,
        final_match,
        completion_observed,
        p95_chunk_gap_ms: p95(&gaps),
        ack_count: state.ack_count,
        ack_receipt_sample_count,
        pending_ack_count,
        ack_receipt_coverage,
        avg_ack_receipt_wait_ms,
        p50_ack_receipt_wait_ms: p50(&state.ack_receipt_wait_samples),
        p95_ack_receipt_wait_ms: p95(&state.ack_receipt_wait_samples),
        max_ack_receipt_wait_ms: state
            .ack_receipt_wait_samples
            .iter()
            .copied()
            .max()
            .unwrap_or(0),
        error_count: state.error_count,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn optimized_state() -> ClientState {
        ClientState {
            stream_id: "s".into(),
            mode: StreamMode::Optimized,
            received_order: Vec::new(),
            received_unique: BTreeSet::new(),
            last_seen_seq: 0,
            committed_seq: 0,
            output: String::new(),
            image_bytes: Vec::new(),
            image_b64_parts: Vec::new(),
            image_sha256: None,
            reconnect_count: 0,
            event_count: 0,
            ack_count: 0,
            error_count: 0,
            first_token_ms: None,
            chunk_times: Vec::new(),
            final_sha256: None,
            done_last_seq: 0,
            next_ack_id: 0,
            pending_acks: HashMap::new(),
            ack_receipt_wait_samples: Vec::new(),
            pending_text: BTreeMap::new(),
        }
    }

    #[test]
    fn optimized_commits_only_contiguous_text_prefix() {
        let mut state = optimized_state();
        let mut emitted = Vec::new();

        for (seq, data) in [(2, "b"), (1, "a"), (4, "d")] {
            state.received_unique.insert(seq);
            state.pending_text.insert(
                seq,
                PendingTextChunk {
                    data: data.to_string(),
                    elapsed_ms: seq as u128,
                },
            );
            drain_pending_text(&mut state, &mut |event| emitted.push(event));
        }

        assert_eq!(state.committed_seq, 2);
        assert_eq!(state.output, "ab");
        assert!(state.pending_text.contains_key(&4));
        let emitted_seqs = emitted
            .into_iter()
            .filter_map(|event| match event {
                ClientRunEvent::Chunk { seq, .. } => Some(seq),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(emitted_seqs, vec![1, 2]);
    }
}
