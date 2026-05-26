//! # AI 流式客户端
//!
//! CLI 流式客户端。连接到代理，接收流式数据，
//! 在 optimized 模式下发送 ACK，支持重连/续传，
//! 最终输出指标 JSON 到标准输出。

use ai_stream_proxy::client_runner::{run_client_with_events, ClientRunConfig, ClientRunEvent};
use ai_stream_proxy::protocol::{StreamMode, StreamTask};
use clap::Parser;
use std::io::Write;

/// 命令行参数。
#[derive(Debug, Parser)]
struct Args {
    /// 代理地址。
    #[arg(long, default_value = "127.0.0.1:8000")]
    proxy: String,
    /// 协议模式。
    #[arg(long, default_value = "optimized")]
    mode: StreamMode,
    /// 任务类型。
    #[arg(long, default_value = "chat")]
    task: StreamTask,
    /// 提示词。
    #[arg(long, default_value = "解释 AI 流式响应中的断线恢复")]
    prompt: String,
    /// 场景名称（用于指标记录）。
    #[arg(long, default_value = "manual")]
    scenario: String,
    /// 流 ID（可选）。
    #[arg(long)]
    stream_id: Option<String>,
    /// 最大重连次数。
    #[arg(long, default_value_t = 3)]
    max_reconnects: u64,
    /// 超时时间（毫秒）。
    #[arg(long, default_value_t = 20000)]
    timeout_ms: u64,
    /// 期望接收的最后一个数据序号，用于未完成传输的丢失统计。
    #[arg(long)]
    expected_last_seq: Option<u64>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let config = ClientRunConfig {
        proxy: args.proxy,
        mode: args.mode,
        task: args.task,
        prompt: args.prompt,
        scenario: args.scenario,
        stream_id: args.stream_id,
        max_reconnects: args.max_reconnects,
        timeout_ms: args.timeout_ms,
        expected_last_seq: args.expected_last_seq,
    };
    let metrics = run_client_with_events(config, |event| match event {
        ClientRunEvent::Chunk { data, .. } => {
            eprint!("{data}");
            std::io::stderr().flush().ok();
        }
        ClientRunEvent::ImagePartial {
            partial_image_index,
            ..
        } => eprintln!("received partial image #{partial_image_index}"),
        ClientRunEvent::ImageCompleted { sha256, .. } => {
            eprintln!("received final image sha256={sha256}")
        }
        _ => {}
    })
    .await?;
    println!("{}", serde_json::to_string(&metrics)?);
    Ok(())
}
