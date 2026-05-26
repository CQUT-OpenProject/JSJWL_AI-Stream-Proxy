//! # AI 流式服务端
//!
//! 模拟 AI 流式响应服务端。读取脚本文件，
//! 按字符切分为文本块，通过 TCP 以 JSON Lines 格式逐块发送。
//!
//! 支持两种任务类型：
//! - **对话**（`chat`）：流式发送 Markdown 文本块。
//! - **图片**（`image`）：读取 PNG 图片，base64 编码后分块流式发送。

use ai_stream_proxy::codec::{encode_message, LineCodec};
use ai_stream_proxy::metrics::{sha256_bytes_hex, sha256_hex};
use ai_stream_proxy::model_sim::{chunk_text, now_ms};
use ai_stream_proxy::protocol::{Message, StreamMode, StreamTask};
use anyhow::{bail, Context};
use base64::Engine;
use clap::Parser;
use std::path::PathBuf;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::time::{sleep, Duration};
use tracing::{error, info};

/// 命令行参数。
#[derive(Debug, Parser)]
struct Args {
    /// 监听地址。
    #[arg(long, default_value = "127.0.0.1:9000")]
    listen: String,
    /// 对话脚本文件路径。
    #[arg(long, default_value = "data/long_answer.txt")]
    script: PathBuf,
    /// 图片文件路径。
    #[arg(long, default_value = "assets/bocchi.png")]
    image: PathBuf,
    /// 每次发送的字符数。
    #[arg(long, default_value_t = 12)]
    chunk_size: usize,
    /// 发送间隔（毫秒）。
    #[arg(long, default_value_t = 80)]
    interval_ms: u64,
    /// 在此序号后暂停发送（用于模拟空闲超时）。
    #[arg(long)]
    pause_after_seq: Option<u64>,
    /// 暂停时长（毫秒）。
    #[arg(long, default_value_t = 0)]
    pause_ms: u64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().with_target(false).init();
    let args = Args::parse();
    let listener = TcpListener::bind(&args.listen)
        .await
        .with_context(|| format!("failed to bind {}", args.listen))?;
    info!("server listening on {}", args.listen);

    loop {
        let (socket, peer) = listener.accept().await?;
        info!("accepted server connection from {}", peer);
        let script = args.script.clone();
        let image = args.image.clone();
        let chunk_size = args.chunk_size;
        let interval_ms = args.interval_ms;
        let pause_after_seq = args.pause_after_seq;
        let pause_ms = args.pause_ms;
        tokio::spawn(async move {
            if let Err(err) = handle_connection(
                socket,
                script,
                image,
                chunk_size,
                interval_ms,
                pause_after_seq,
                pause_ms,
            )
            .await
            {
                error!("server connection failed: {err:#}");
            }
        });
    }
}

/// 处理单个客户端连接：解析 Start 消息，按任务类型分发。
async fn handle_connection(
    mut socket: impl AsyncWrite + AsyncRead + Unpin,
    script: PathBuf,
    image: PathBuf,
    chunk_size: usize,
    interval_ms: u64,
    pause_after_seq: Option<u64>,
    pause_ms: u64,
) -> anyhow::Result<()> {
    let start = read_first_message(&mut socket).await?;
    let Message::Start {
        stream_id,
        prompt: _,
        mode,
        task,
    } = start
    else {
        bail!("expected start message");
    };

    if task == StreamTask::Image {
        return stream_image(socket, stream_id, mode, image, interval_ms).await;
    }

    let text = tokio::fs::read_to_string(&script)
        .await
        .with_context(|| format!("failed to read script {}", script.display()))?;
    let chunks = chunk_text(&text, chunk_size);
    let final_sha256 = sha256_hex(&text);
    let response_id = uuid::Uuid::new_v4().to_string();

    if mode == StreamMode::ResponsesLike {
        write_message(
            &mut socket,
            &Message::ResponseCreated {
                stream_id: stream_id.clone(),
                response_id: response_id.clone(),
                sequence_number: 0,
            },
        )
        .await?;
    }

    for (idx, chunk) in chunks.iter().enumerate() {
        let seq = idx as u64 + 1;
        if pause_after_seq == Some(seq.saturating_sub(1)) && pause_ms > 0 {
            sleep(Duration::from_millis(pause_ms)).await;
        }

        let message = match mode {
            StreamMode::Baseline | StreamMode::Optimized => Message::Delta {
                stream_id: stream_id.clone(),
                seq,
                data: chunk.clone(),
                ts_ms: now_ms(),
            },
            StreamMode::ResponsesLike => Message::ResponsesLikeDelta {
                stream_id: stream_id.clone(),
                response_id: response_id.clone(),
                sequence_number: seq,
                delta: chunk.clone(),
                raw_type: "response.output_text.delta".into(),
            },
        };
        write_message(&mut socket, &message).await?;

        if mode == StreamMode::Optimized && seq.is_multiple_of(10) {
            write_message(
                &mut socket,
                &Message::Heartbeat {
                    stream_id: stream_id.clone(),
                    ts_ms: now_ms(),
                },
            )
            .await?;
        }

        sleep(Duration::from_millis(interval_ms)).await;
    }

    write_message(
        &mut socket,
        &Message::Done {
            stream_id,
            last_seq: chunks.len() as u64,
            final_sha256,
        },
    )
    .await?;
    Ok(())
}

/// 图片模式：读取 PNG 文件，base64 编码后分块流式发送。
async fn stream_image(
    mut writer: impl AsyncWrite + Unpin,
    stream_id: String,
    mode: StreamMode,
    image: PathBuf,
    interval_ms: u64,
) -> anyhow::Result<()> {
    let bytes = tokio::fs::read(&image)
        .await
        .with_context(|| format!("failed to read image {}", image.display()))?;
    let final_sha256 = sha256_bytes_hex(&bytes);
    let b64_json = base64::engine::general_purpose::STANDARD.encode(&bytes);
    let response_id = uuid::Uuid::new_v4().to_string();

    if mode == StreamMode::ResponsesLike {
        write_message(
            &mut writer,
            &Message::ResponseCreated {
                stream_id: stream_id.clone(),
                response_id,
                sequence_number: 0,
            },
        )
        .await?;
    }

    let chunk_size = 64 * 1024;
    let chunks = b64_json
        .as_bytes()
        .chunks(chunk_size)
        .map(|chunk| std::str::from_utf8(chunk).map(str::to_string))
        .collect::<Result<Vec<_>, _>>()?;

    for (idx, chunk) in chunks.iter().enumerate() {
        let seq = idx as u64 + 1;
        write_message(
            &mut writer,
            &Message::ImageGenerationPartial {
                stream_id: stream_id.clone(),
                seq,
                partial_image_index: idx as u64 + 1,
                b64_json: chunk.clone(),
                output_format: "png".to_string(),
                size: "3000x2000".to_string(),
                quality: "standard".to_string(),
                background: "opaque".to_string(),
                ts_ms: now_ms(),
            },
        )
        .await?;
        sleep(Duration::from_millis(interval_ms)).await;
    }

    let completed_seq = chunks.len() as u64 + 1;
    write_message(
        &mut writer,
        &Message::ImageGenerationCompleted {
            stream_id: stream_id.clone(),
            seq: completed_seq,
            b64_json: String::new(),
            output_format: "png".to_string(),
            size: "3000x2000".to_string(),
            quality: "standard".to_string(),
            background: "opaque".to_string(),
            final_sha256: final_sha256.clone(),
            ts_ms: now_ms(),
        },
    )
    .await?;
    sleep(Duration::from_millis(interval_ms)).await;

    write_message(
        &mut writer,
        &Message::Done {
            stream_id,
            last_seq: completed_seq,
            final_sha256,
        },
    )
    .await?;
    Ok(())
}

/// 从 TCP 连接中读取第一条消息。
async fn read_first_message(socket: &mut (impl AsyncRead + Unpin)) -> anyhow::Result<Message> {
    let mut codec = LineCodec::new();
    let mut buf = [0_u8; 4096];
    loop {
        let n = socket.read(&mut buf).await?;
        if n == 0 {
            bail!("connection closed before start");
        }
        let messages = codec.push_bytes(&buf[..n])?;
        if let Some(message) = messages.into_iter().next() {
            return Ok(message);
        }
    }
}

/// 编码并发送一条消息到 TCP 连接。
async fn write_message<W>(writer: &mut W, message: &Message) -> anyhow::Result<()>
where
    W: AsyncWrite + Unpin,
{
    writer.write_all(&encode_message(message)?).await?;
    writer.flush().await?;
    Ok(())
}
