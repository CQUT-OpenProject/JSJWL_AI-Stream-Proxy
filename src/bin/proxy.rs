//! # 网络故障注入代理
//!
//! 位于 AI 服务端和客户端之间的中间层代理。
//! 负责：
//! - 转发流式消息
//! - 注入网络故障（延迟、抖动、带宽限制、缓冲、断线、重复、拆包/合包）
//! - 管理重放事件存储，支持客户端断线后的续传重放
//! - 接收客户端 ACK，维护代理层提交进度，并返回 AckReceipt

use ai_stream_proxy::codec::{encode_message, LineCodec};
use ai_stream_proxy::config::load_impairment_config;
use ai_stream_proxy::impairment::{DownstreamImpairer, ImpairmentConfig};
use ai_stream_proxy::model_sim::now_ms;
use ai_stream_proxy::protocol::{Message, StreamMode, StreamTask};
use ai_stream_proxy::replay_store::ReplayStore;
use anyhow::{bail, Context};
use clap::Parser;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{tcp::OwnedReadHalf, tcp::OwnedWriteHalf, TcpListener, TcpStream};
use tokio::sync::{broadcast, Mutex};
use tokio::time::{timeout, Duration, Instant};
use tracing::{error, info};

/// 命令行参数。
#[derive(Debug, Parser)]
struct Args {
    /// 代理监听地址。
    #[arg(long, default_value = "127.0.0.1:8000")]
    listen: String,
    /// 上游 AI 服务端地址。
    #[arg(long, default_value = "127.0.0.1:9000")]
    upstream: String,
    /// 故障注入配置 JSON 文件路径。
    #[arg(long, default_value = "config/normal.json")]
    config: String,
}

/// 代理全局状态，在所有客户端连接间共享。
#[derive(Debug, Clone)]
struct AppState {
    upstream_addr: String,
    config: ImpairmentConfig,
    /// 活跃的流会话映射。
    streams: Arc<Mutex<HashMap<String, Arc<StreamRuntime>>>>,
    /// 已断线的流 ID 集合。
    disconnected_streams: Arc<Mutex<HashSet<String>>>,
}

/// 单个流的运行时状态。
#[derive(Debug)]
struct StreamRuntime {
    stream_id: String,
    mode: StreamMode,
    /// 重放事件存储。
    replay: Mutex<ReplayStore>,
    /// 最后发送的序号。
    last_sent_seq: Mutex<u64>,
    /// 最后收到 ACK 的序号。
    last_ack_seq: Mutex<u64>,
    /// 客户端已提交的序号。
    last_committed_seq: Mutex<u64>,
    /// 向所有下游客户端广播消息的通道。
    tx: broadcast::Sender<Message>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().with_target(false).init();
    let args = Args::parse();
    let config = load_impairment_config(&args.config)?;
    let state = AppState {
        upstream_addr: args.upstream,
        config,
        streams: Arc::new(Mutex::new(HashMap::new())),
        disconnected_streams: Arc::new(Mutex::new(HashSet::new())),
    };

    let listener = TcpListener::bind(&args.listen)
        .await
        .with_context(|| format!("failed to bind {}", args.listen))?;
    info!("proxy listening on {}", args.listen);

    loop {
        let (socket, peer) = listener.accept().await?;
        info!("accepted client connection from {}", peer);
        let state = state.clone();
        tokio::spawn(async move {
            if let Err(err) = handle_client(socket, state).await {
                error!("client handling failed: {err:#}");
            }
        });
    }
}

/// 处理一个客户端连接：读取首条消息，创建/恢复流，启动双向转发。
async fn handle_client(socket: TcpStream, state: AppState) -> anyhow::Result<()> {
    let (mut reader, writer) = socket.into_split();
    let first = read_first_message(&mut reader).await?;
    let (runtime, replay_after) = match first.clone() {
        Message::Start {
            stream_id,
            prompt,
            mode,
            task,
        } => {
            let runtime =
                get_or_start_runtime(&state, stream_id.clone(), prompt, mode, task).await?;
            (runtime, None)
        }
        Message::Resume {
            stream_id,
            after_seq,
            committed_seq,
        } => {
            let runtime = {
                let streams = state.streams.lock().await;
                streams.get(&stream_id).cloned()
            };
            let Some(runtime) = runtime else {
                send_single_error(
                    writer,
                    &stream_id,
                    "stream_not_found",
                    "stream_id does not exist",
                )
                .await?;
                return Ok(());
            };
            let acked_committed_seq = *runtime.last_committed_seq.lock().await;
            let replay_after =
                resolve_replay_after(runtime.mode, after_seq, committed_seq, acked_committed_seq);
            (runtime, Some(replay_after))
        }
        other => bail!("expected Start or Resume, got {other:?}"),
    };

    let mode = runtime.mode;
    let runtime_for_reader = runtime.clone();
    tokio::spawn(async move {
        if let Err(err) = read_client_control(reader, runtime_for_reader).await {
            error!("client control reader failed: {err:#}");
        }
    });

    send_downstream(writer, state, runtime, replay_after, mode).await
}

/// 选择续传重放起点。
///
/// responses_like 按客户端最大已见序号续传；optimized 使用代理已收到 ACK
/// 的连续提交进度约束客户端上报值，宁可多重放，也不跳过未确认缺口。
fn resolve_replay_after(
    mode: StreamMode,
    requested_after_seq: u64,
    reported_committed_seq: u64,
    acked_committed_seq: u64,
) -> u64 {
    match mode {
        StreamMode::Optimized => reported_committed_seq.min(acked_committed_seq),
        StreamMode::ResponsesLike => requested_after_seq,
        StreamMode::Baseline => 0,
    }
}

/// 获取或创建流的运行时，如果流已存在则复用。
///
/// 首次创建时，会连接上游服务端，发送 Start 消息，并启动上游读取任务。
async fn get_or_start_runtime(
    state: &AppState,
    stream_id: String,
    prompt: String,
    mode: StreamMode,
    task: StreamTask,
) -> anyhow::Result<Arc<StreamRuntime>> {
    if let Some(existing) = state.streams.lock().await.get(&stream_id).cloned() {
        return Ok(existing);
    }

    let upstream = TcpStream::connect(&state.upstream_addr)
        .await
        .with_context(|| format!("failed to connect upstream {}", state.upstream_addr))?;
    let (upstream_reader, mut upstream_writer) = upstream.into_split();
    let (tx, _) = broadcast::channel(512);
    let runtime = Arc::new(StreamRuntime {
        stream_id: stream_id.clone(),
        mode,
        replay: Mutex::new(ReplayStore::default()),
        last_sent_seq: Mutex::new(0),
        last_ack_seq: Mutex::new(0),
        last_committed_seq: Mutex::new(0),
        tx,
    });

    state
        .streams
        .lock()
        .await
        .insert(stream_id.clone(), runtime.clone());

    let start = Message::Start {
        stream_id: stream_id.clone(),
        prompt,
        mode,
        task,
    };
    upstream_writer.write_all(&encode_message(&start)?).await?;
    upstream_writer.flush().await?;

    // 从上游读取流式数据
    let runtime_for_upstream = runtime.clone();
    tokio::spawn(async move {
        if let Err(err) = read_upstream(upstream_reader, runtime_for_upstream).await {
            error!("upstream reader failed for {stream_id}: {err:#}");
        }
    });

    Ok(runtime)
}

/// 从上游服务端读取消息，追加到重放存储，广播给所有下游客户端。
async fn read_upstream(
    mut reader: OwnedReadHalf,
    runtime: Arc<StreamRuntime>,
) -> anyhow::Result<()> {
    let mut codec = LineCodec::new();
    let mut buf = [0_u8; 4096];

    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }

        for message in codec.push_bytes(&buf[..n])? {
            if message.replay_seq().is_some() {
                runtime.replay.lock().await.append(message.clone());
            }
            let _ = runtime.tx.send(message.clone());
            if message.is_completion() {
                break;
            }
        }
    }
    Ok(())
}

/// 从下游客户端读取控制消息（ACK、Resume），更新运行时状态并通过广播通道下发 AckReceipt。
async fn read_client_control(
    mut reader: OwnedReadHalf,
    runtime: Arc<StreamRuntime>,
) -> anyhow::Result<()> {
    let mut codec = LineCodec::new();
    let mut buf = [0_u8; 4096];

    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        for message in codec.push_bytes(&buf[..n])? {
            match message {
                Message::Ack {
                    stream_id,
                    ack_id,
                    ack_seq,
                    committed_seq,
                    client_ts_ms,
                } => {
                    *runtime.last_ack_seq.lock().await = ack_seq;
                    *runtime.last_committed_seq.lock().await = committed_seq;
                    let receipt = Message::AckReceipt {
                        stream_id,
                        ack_id,
                        ack_seq,
                        committed_seq,
                        client_ts_ms,
                        proxy_received_ts_ms: now_ms(),
                    };
                    let _ = runtime.tx.send(receipt);
                }
                Message::Resume { committed_seq, .. } => {
                    *runtime.last_committed_seq.lock().await = committed_seq;
                }
                _ => {}
            }
        }
    }
    Ok(())
}

/// 向下游客户端发送流式数据。
///
/// 首先重放续传所需的事件，然后从广播通道接收实时消息并应用故障注入发送。
async fn send_downstream(
    mut writer: OwnedWriteHalf,
    state: AppState,
    runtime: Arc<StreamRuntime>,
    replay_after: Option<u64>,
    _mode: StreamMode,
) -> anyhow::Result<()> {
    let mut impairment_config = state.config.clone();
    if state
        .disconnected_streams
        .lock()
        .await
        .contains(&runtime.stream_id)
    {
        impairment_config.disconnect_after_seq = None;
    }
    let mut impairment = DownstreamImpairer::new(impairment_config);
    let mut rx = runtime.tx.subscribe();
    let mut last_delivered_seq = replay_after.unwrap_or(0);

    // 先重放续传的事件
    let replay = runtime.replay.lock().await.replay_after(last_delivered_seq);
    for message in replay {
        if let Some(seq) = message.replay_seq() {
            last_delivered_seq = last_delivered_seq.max(seq);
        }
        send_one(&mut writer, &state, &runtime, &mut impairment, &message).await?;
        if message.is_completion() {
            return Ok(());
        }
    }

    // 发送实时事件
    loop {
        let message = if let Some(idle_ms) = state.config.idle_timeout_ms {
            match timeout(Duration::from_millis(idle_ms), rx.recv()).await {
                Ok(Ok(message)) => message,
                Ok(Err(broadcast::error::RecvError::Lagged(_))) => continue,
                Ok(Err(broadcast::error::RecvError::Closed)) => break,
                Err(_) => break,
            }
        } else {
            match rx.recv().await {
                Ok(message) => message,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        };

        if let Some(seq) = message.replay_seq() {
            if seq <= last_delivered_seq && !message.is_completion() {
                continue;
            }
            last_delivered_seq = seq;
        }
        send_one(&mut writer, &state, &runtime, &mut impairment, &message).await?;
        if message.is_completion() {
            break;
        }
    }
    Ok(())
}

/// 发送单条消息，更新发送状态，并在达到断线序号时模拟断线。
async fn send_one(
    writer: &mut OwnedWriteHalf,
    state: &AppState,
    runtime: &Arc<StreamRuntime>,
    impairment: &mut DownstreamImpairer,
    message: &Message,
) -> anyhow::Result<()> {
    if let Some(seq) = message.replay_seq() {
        *runtime.last_sent_seq.lock().await = seq;
        runtime.replay.lock().await.mark_sent(seq);
    }

    if let Err(err) = impairment.send(writer, message).await {
        if let (Some(limit), Some(seq)) = (state.config.disconnect_after_seq, message.replay_seq())
        {
            if seq >= limit {
                let mut disconnected = state.disconnected_streams.lock().await;
                if disconnected.insert(runtime.stream_id.clone()) {
                    writer.shutdown().await.ok();
                    bail!("{err:#}");
                }
            }
        }
        return Err(err);
    }

    if let (Some(limit), Some(seq)) = (state.config.disconnect_after_seq, message.replay_seq()) {
        if seq >= limit {
            let mut disconnected = state.disconnected_streams.lock().await;
            if disconnected.insert(runtime.stream_id.clone()) {
                writer.shutdown().await.ok();
                bail!("simulated disconnect after seq {seq}");
            }
        }
    }
    Ok(())
}

/// 带超时地从客户端读取首条消息。
async fn read_first_message(reader: &mut OwnedReadHalf) -> anyhow::Result<Message> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut codec = LineCodec::new();
    let mut buf = [0_u8; 4096];

    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            bail!("timed out waiting for first client message");
        }
        let n = timeout(remaining, reader.read(&mut buf)).await??;
        if n == 0 {
            bail!("connection closed before first client message");
        }
        let messages = codec.push_bytes(&buf[..n])?;
        if let Some(message) = messages.into_iter().next() {
            return Ok(message);
        }
    }
}

/// 向客户端发送单条错误消息。
async fn send_single_error(
    mut writer: OwnedWriteHalf,
    stream_id: &str,
    code: &str,
    message: &str,
) -> anyhow::Result<()> {
    writer
        .write_all(&encode_message(&Message::Error {
            stream_id: stream_id.to_string(),
            code: code.to_string(),
            message: message.to_string(),
            retryable: false,
        })?)
        .await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn optimized_resume_is_bounded_by_proxy_acked_commit() {
        assert_eq!(resolve_replay_after(StreamMode::Optimized, 10, 10, 4), 4);
        assert_eq!(resolve_replay_after(StreamMode::Optimized, 10, 2, 4), 2);
        assert_eq!(resolve_replay_after(StreamMode::Optimized, 10, 4, 0), 0);
    }

    #[test]
    fn responses_like_resume_uses_last_seen_request() {
        assert_eq!(
            resolve_replay_after(StreamMode::ResponsesLike, 10, 4, 2),
            10
        );
    }
}
