//! # 浏览器 Demo 服务端
//!
//! 提供一个简单的 HTTP 服务（基于原始 TCP），服务于前端静态文件
//! 并通过 SSE（Server-Sent Events）实时推送流式传输进度。
//!
//! Demo 页面支持并排对比两种协议模式，可在线调整网络故障注入参数。
//! 每个对比任务依次运行左右两侧协议，而非同时运行，以确保公平。

use ai_stream_proxy::client_runner::{run_client_with_events, ClientRunConfig, ClientRunEvent};
use ai_stream_proxy::impairment::ImpairmentConfig;
use ai_stream_proxy::protocol::{StreamMode, StreamTask};
use anyhow::{bail, Context};
use clap::Parser;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::net::TcpListener as StdTcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, Mutex};
use tokio::time::sleep;

/// 命令行参数。
#[derive(Debug, Parser)]
struct Args {
    /// HTTP 监听地址。
    #[arg(long, default_value = "127.0.0.1:7000")]
    listen: String,
}

/// Demo 服务全局状态。
#[derive(Debug, Clone)]
struct AppState {
    runs: Arc<Mutex<HashMap<String, Arc<RunState>>>>,
}

/// 单次对比运行的运行时状态。
#[derive(Debug)]
struct RunState {
    tx: broadcast::Sender<DemoEvent>,
    /// 已发送的事件历史，用于 SSE 重连回放。
    history: StdMutex<Vec<DemoEvent>>,
}

/// 前端发起的运行请求。
#[derive(Debug, Deserialize)]
struct RunRequest {
    left_mode: StreamMode,
    right_mode: StreamMode,
    #[serde(default)]
    task: StreamTask,
    prompt: String,
    impairment: ImpairmentConfig,
}

/// 运行请求的响应。
#[derive(Debug, Serialize, Clone)]
struct RunResponse {
    run_id: String,
}

/// 通过 SSE 推送到前端的实时事件。
#[derive(Debug, Serialize, Clone)]
#[serde(tag = "type", rename_all = "snake_case")]
enum DemoEvent {
    /// 文本块。
    Chunk {
        side: String,
        seq: u64,
        data: String,
        elapsed_ms: u128,
    },
    /// 图片部分数据。
    ImagePartial {
        side: String,
        seq: u64,
        partial_image_index: u64,
        b64_json: String,
        mime_type: String,
        elapsed_ms: u128,
    },
    /// 图片生成完成。
    ImageCompleted {
        side: String,
        seq: u64,
        b64_json: String,
        mime_type: String,
        sha256: String,
        elapsed_ms: u128,
    },
    /// 重连事件。
    Reconnect {
        side: String,
        reconnect_count: u64,
        elapsed_ms: u128,
    },
    /// 错误。
    Error {
        side: String,
        message: String,
        elapsed_ms: u128,
    },
    /// 单侧完成，携带最终指标。
    Done {
        side: String,
        metrics: ai_stream_proxy::metrics::ClientMetrics,
    },
    /// 两侧对比运行全部完成。
    RunDone,
}

/// 子进程守护。
struct ChildGuard {
    child: Child,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self { child }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    ensure_bins_built()?;
    let state = AppState {
        runs: Arc::new(Mutex::new(HashMap::new())),
    };
    let listener = TcpListener::bind(&args.listen).await?;
    println!("demo listening on http://{}", args.listen);

    loop {
        let (socket, _) = listener.accept().await?;
        let state = state.clone();
        tokio::spawn(async move {
            if let Err(err) = handle_http(socket, state).await {
                eprintln!("demo request failed: {err:#}");
            }
        });
    }
}

/// 简易 HTTP 路由分发。
async fn handle_http(mut socket: TcpStream, state: AppState) -> anyhow::Result<()> {
    let request = read_request(&mut socket).await?;
    match (request.method.as_str(), request.path.as_str()) {
        ("GET", "/") => {
            write_static(
                &mut socket,
                "text/html; charset=utf-8",
                "demo-client/index.html",
            )
            .await
        }
        ("GET", "/styles.css") => {
            write_static(
                &mut socket,
                "text/css; charset=utf-8",
                "demo-client/styles.css",
            )
            .await
        }
        ("GET", "/app.js") => {
            write_static(
                &mut socket,
                "application/javascript; charset=utf-8",
                "demo-client/app.js",
            )
            .await
        }
        ("GET", "/assets/bocchi.png") => {
            write_static(&mut socket, "image/png", "assets/bocchi.png").await
        }
        ("POST", "/api/run") => start_run(&mut socket, state, &request.body).await,
        ("GET", path) if path.starts_with("/api/runs/") && path.ends_with("/events") => {
            stream_events(&mut socket, state, path).await
        }
        _ => write_response(&mut socket, 404, "text/plain; charset=utf-8", b"not found").await,
    }
}

/// POST /api/run —— 启动一次对比运行。
async fn start_run(socket: &mut TcpStream, state: AppState, body: &[u8]) -> anyhow::Result<()> {
    let request: RunRequest = serde_json::from_slice(body)?;
    let run_id = uuid::Uuid::new_v4().to_string();
    let (tx, _) = broadcast::channel(4096);
    let run_state = Arc::new(RunState {
        tx,
        history: StdMutex::new(Vec::new()),
    });
    state
        .runs
        .lock()
        .await
        .insert(run_id.clone(), run_state.clone());
    tokio::spawn(run_pair(run_id.clone(), request, run_state));
    write_json(socket, 200, &RunResponse { run_id }).await
}

/// GET /api/runs/:id/events —— SSE 事件流。
///
/// 先发送历史事件，再实时推送新事件，直到收到 `RunDone`。
async fn stream_events(socket: &mut TcpStream, state: AppState, path: &str) -> anyhow::Result<()> {
    let run_id = path
        .trim_start_matches("/api/runs/")
        .trim_end_matches("/events")
        .trim_matches('/');
    let run_state = {
        let runs = state.runs.lock().await;
        runs.get(run_id).cloned()
    };
    let Some(run_state) = run_state else {
        return write_response(socket, 404, "text/plain; charset=utf-8", b"unknown run").await;
    };
    let history = run_state
        .history
        .lock()
        .map_err(|_| anyhow::anyhow!("run history lock poisoned"))?
        .clone();
    let mut rx = run_state.tx.subscribe();
    socket
        .write_all(
            b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-cache\r\nconnection: close\r\n\r\n",
        )
        .await?;
    for event in history {
        write_sse_event(socket, &event).await?;
        if matches!(event, DemoEvent::RunDone) {
            return Ok(());
        }
    }
    loop {
        match rx.recv().await {
            Ok(event) => {
                write_sse_event(socket, &event).await?;
                if matches!(event, DemoEvent::RunDone) {
                    break;
                }
            }
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => break,
        }
    }
    Ok(())
}

/// 运行对比：先左侧，后右侧，最后发送 RunDone。
async fn run_pair(run_id: String, request: RunRequest, run_state: Arc<RunState>) {
    run_side(
        "left",
        request.left_mode,
        request.task,
        request.prompt.clone(),
        request.impairment.clone(),
        run_state.clone(),
    )
    .await;
    run_side(
        "right",
        request.right_mode,
        request.task,
        request.prompt,
        request.impairment,
        run_state.clone(),
    )
    .await;
    publish_event(&run_state, DemoEvent::RunDone);
    eprintln!("demo run completed: {run_id}");
}

/// 运行单侧协议。
async fn run_side(
    side: &'static str,
    mode: StreamMode,
    task: StreamTask,
    prompt: String,
    impairment: ImpairmentConfig,
    run_state: Arc<RunState>,
) {
    if let Err(err) = run_side_inner(side, mode, task, prompt, impairment, run_state.clone()).await
    {
        publish_event(
            &run_state,
            DemoEvent::Error {
                side: side.to_string(),
                message: format!("{err:#}"),
                elapsed_ms: 0,
            },
        );
    }
}

/// 单侧运行的核心逻辑：启动临时服务端→代理→客户端，通过回调推送事件。
async fn run_side_inner(
    side: &'static str,
    mode: StreamMode,
    task: StreamTask,
    prompt: String,
    impairment: ImpairmentConfig,
    run_state: Arc<RunState>,
) -> anyhow::Result<()> {
    let server_port = free_port()?;
    let proxy_port = free_port()?;
    let server_addr = format!("127.0.0.1:{server_port}");
    let proxy_addr = format!("127.0.0.1:{proxy_port}");
    let run_dir = PathBuf::from("target/demo-runs").join(uuid::Uuid::new_v4().to_string());
    fs::create_dir_all(&run_dir)?;
    let config_path = run_dir.join("impairment.json");
    fs::write(&config_path, serde_json::to_vec_pretty(&impairment)?)?;

    let server = Command::new(sibling_bin("server")?)
        .arg("--listen")
        .arg(&server_addr)
        .arg("--script")
        .arg("data/long_answer.txt")
        .arg("--chunk-size")
        .arg("14")
        .arg("--interval-ms")
        .arg("35")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .context("failed to spawn server")?;
    let _server = ChildGuard::new(server);
    wait_for_port(&server_addr).await?;

    let proxy = Command::new(sibling_bin("proxy")?)
        .arg("--listen")
        .arg(&proxy_addr)
        .arg("--upstream")
        .arg(&server_addr)
        .arg("--config")
        .arg(&config_path)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .context("failed to spawn proxy")?;
    let _proxy = ChildGuard::new(proxy);
    wait_for_port(&proxy_addr).await?;

    let side_string = side.to_string();
    let timeout_ms = if task == StreamTask::Image {
        180_000
    } else {
        30_000
    };
    let metrics = run_client_with_events(
        ClientRunConfig {
            proxy: proxy_addr,
            mode,
            task,
            prompt,
            scenario: "demo".to_string(),
            stream_id: Some(uuid::Uuid::new_v4().to_string()),
            max_reconnects: 3,
            timeout_ms,
            expected_last_seq: None,
        },
        |event| match event {
            ClientRunEvent::Chunk {
                seq,
                data,
                elapsed_ms,
            } => {
                publish_event(
                    &run_state,
                    DemoEvent::Chunk {
                        side: side_string.clone(),
                        seq,
                        data,
                        elapsed_ms,
                    },
                );
            }
            ClientRunEvent::Reconnect {
                reconnect_count,
                elapsed_ms,
            } => {
                publish_event(
                    &run_state,
                    DemoEvent::Reconnect {
                        side: side_string.clone(),
                        reconnect_count,
                        elapsed_ms,
                    },
                );
            }
            ClientRunEvent::Error {
                message,
                elapsed_ms,
            } => {
                publish_event(
                    &run_state,
                    DemoEvent::Error {
                        side: side_string.clone(),
                        message,
                        elapsed_ms,
                    },
                );
            }
            ClientRunEvent::ImagePartial {
                seq,
                partial_image_index,
                b64_json,
                mime_type,
                elapsed_ms,
            } => {
                publish_event(
                    &run_state,
                    DemoEvent::ImagePartial {
                        side: side_string.clone(),
                        seq,
                        partial_image_index,
                        b64_json,
                        mime_type,
                        elapsed_ms,
                    },
                );
            }
            ClientRunEvent::ImageCompleted {
                seq,
                b64_json,
                mime_type,
                sha256,
                elapsed_ms,
            } => {
                publish_event(
                    &run_state,
                    DemoEvent::ImageCompleted {
                        side: side_string.clone(),
                        seq,
                        b64_json,
                        mime_type,
                        sha256,
                        elapsed_ms,
                    },
                );
            }
            ClientRunEvent::Done { .. } => {}
        },
    )
    .await?;

    publish_event(
        &run_state,
        DemoEvent::Done {
            side: side.to_string(),
            metrics,
        },
    );
    let _ = fs::remove_dir_all(run_dir);
    Ok(())
}

/// 发布事件到广播通道并追加到历史。
fn publish_event(run_state: &RunState, event: DemoEvent) {
    if let Ok(mut history) = run_state.history.lock() {
        history.push(event.clone());
    }
    let _ = run_state.tx.send(event);
}

/// 写入 SSE 格式的事件。
async fn write_sse_event(socket: &mut TcpStream, event: &DemoEvent) -> anyhow::Result<()> {
    let json = serde_json::to_string(event)?;
    socket
        .write_all(format!("data: {json}\n\n").as_bytes())
        .await?;
    socket.flush().await?;
    Ok(())
}

/// 简易 HTTP 请求。
#[derive(Debug)]
struct HttpRequest {
    method: String,
    path: String,
    body: Vec<u8>,
}

/// 从 TCP 连接中读取并解析 HTTP 请求。
async fn read_request(socket: &mut TcpStream) -> anyhow::Result<HttpRequest> {
    let mut buffer = Vec::new();
    let mut temp = [0_u8; 4096];
    loop {
        let n = socket.read(&mut temp).await?;
        if n == 0 {
            break;
        }
        buffer.extend_from_slice(&temp[..n]);
        if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
        if buffer.len() > 1024 * 1024 {
            bail!("request headers too large");
        }
    }
    let header_end = buffer
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|pos| pos + 4)
        .context("missing http header terminator")?;
    let headers = String::from_utf8_lossy(&buffer[..header_end]);
    let mut lines = headers.lines();
    let request_line = lines.next().context("missing request line")?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next().context("missing method")?.to_string();
    let path = parts.next().context("missing path")?.to_string();
    let content_length = lines
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.trim().parse::<usize>().ok())
        .unwrap_or(0);

    while buffer.len() < header_end + content_length {
        let n = socket.read(&mut temp).await?;
        if n == 0 {
            break;
        }
        buffer.extend_from_slice(&temp[..n]);
    }
    let body =
        buffer[header_end..header_end + content_length.min(buffer.len() - header_end)].to_vec();
    Ok(HttpRequest { method, path, body })
}

/// 返回静态文件响应。
async fn write_static(
    socket: &mut TcpStream,
    content_type: &str,
    path: &str,
) -> anyhow::Result<()> {
    let bytes = fs::read(path).with_context(|| format!("failed to read {path}"))?;
    write_response(socket, 200, content_type, &bytes).await
}

/// 返回 JSON 响应。
async fn write_json<T: Serialize>(
    socket: &mut TcpStream,
    status: u16,
    value: &T,
) -> anyhow::Result<()> {
    let body = serde_json::to_vec(value)?;
    write_response(socket, status, "application/json; charset=utf-8", &body).await
}

/// 构造并发送 HTTP 响应。
async fn write_response(
    socket: &mut TcpStream,
    status: u16,
    content_type: &str,
    body: &[u8],
) -> anyhow::Result<()> {
    let reason = match status {
        200 => "OK",
        404 => "Not Found",
        _ => "OK",
    };
    socket
        .write_all(
            format!(
                "HTTP/1.1 {status} {reason}\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            )
            .as_bytes(),
        )
        .await?;
    socket.write_all(body).await?;
    socket.flush().await?;
    Ok(())
}

/// 确保所有二进制文件已构建。
fn ensure_bins_built() -> anyhow::Result<()> {
    let status = Command::new("cargo")
        .arg("build")
        .arg("--bins")
        .status()
        .context("failed to run cargo build --bins")?;
    if !status.success() {
        bail!("cargo build --bins failed");
    }
    Ok(())
}

/// 查找同级目录下的二进制文件路径。
fn sibling_bin(name: &str) -> anyhow::Result<PathBuf> {
    let exe = std::env::current_exe()?;
    let dir = exe
        .parent()
        .with_context(|| format!("cannot find parent for {}", exe.display()))?;
    Ok(dir.join(name))
}

/// 获取一个可用的本地端口。
fn free_port() -> anyhow::Result<u16> {
    Ok(StdTcpListener::bind("127.0.0.1:0")?.local_addr()?.port())
}

/// 等待指定地址的端口变为可用。
async fn wait_for_port(addr: &str) -> anyhow::Result<()> {
    for _ in 0..50 {
        if let Ok(stream) = TcpStream::connect(addr).await {
            drop(stream);
            return Ok(());
        }
        sleep(Duration::from_millis(50)).await;
    }
    bail!("timed out waiting for {addr}");
}

#[allow(dead_code)]
fn _exists(path: impl AsRef<Path>) -> bool {
    path.as_ref().exists()
}
