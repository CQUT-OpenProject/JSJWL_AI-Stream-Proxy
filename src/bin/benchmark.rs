//! # 基准测试运行器
//!
//! 遍历所有场景×模式组合（5×3），对每种组合启动服务端→代理→客户端，
//! 收集客户端指标，输出 CSV。
//!
//! 场景：normal, buffering, disconnect, idle_timeout, split_merge, out_of_order_disconnect
//! 模式：baseline, responses_like, optimized

use ai_stream_proxy::metrics::ClientMetrics;
use ai_stream_proxy::model_sim::chunk_text;
use anyhow::{bail, Context};
use clap::Parser;
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

const BENCH_SCRIPT: &str = "data/long_answer.txt";
const BENCH_CHUNK_SIZE: usize = 12;

/// 命令行参数。
#[derive(Debug, Parser)]
struct Args {
    /// 输出 CSV 文件路径。
    #[arg(long, default_value = "results/benchmark.csv")]
    out: PathBuf,
    /// 每个测试用例的超时时间（秒）。
    #[arg(long, default_value_t = 30)]
    timeout_secs: u64,
    /// 每个场景×模式组合的运行次数。
    #[arg(long, default_value_t = 1)]
    iterations: u64,
}

/// 子进程守护，在 drop 时自动 kill。
#[derive(Debug)]
struct ChildGuard {
    child: Child,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self { child }
    }

    fn kill_and_wait(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    ensure_bins_built()?;
    if let Some(parent) = args.out.parent() {
        fs::create_dir_all(parent)?;
    }

    let scenarios = [
        "normal",
        "buffering",
        "disconnect",
        "idle_timeout",
        "split_merge",
        "out_of_order_disconnect",
    ];
    let modes = ["baseline", "responses_like", "optimized"];
    let mut rows = Vec::new();

    for scenario in scenarios {
        for mode in modes {
            for iter in 0..args.iterations {
                eprintln!("running scenario={scenario} mode={mode} iter={iter}");
                let mut metrics = run_case(scenario, mode, args.timeout_secs)
                    .with_context(|| format!("benchmark case failed: {scenario}/{mode}"))?;
                metrics.iteration = iter;
                rows.push(metrics);
            }
        }
    }

    write_csv(&args.out, &rows)?;
    Ok(())
}

/// 运行单个测试用例：启动服务端、代理、客户端，收集指标。
fn run_case(scenario: &str, mode: &str, timeout_secs: u64) -> anyhow::Result<ClientMetrics> {
    let server_port = free_port()?;
    let proxy_port = free_port()?;
    let server_addr = format!("127.0.0.1:{server_port}");
    let proxy_addr = format!("127.0.0.1:{proxy_port}");
    let server_bin = sibling_bin("server")?;
    let proxy_bin = sibling_bin("proxy")?;
    let client_bin = sibling_bin("client")?;

    let mut server_cmd = Command::new(server_bin);
    server_cmd
        .arg("--listen")
        .arg(&server_addr)
        .arg("--script")
        .arg(BENCH_SCRIPT)
        .arg("--chunk-size")
        .arg(BENCH_CHUNK_SIZE.to_string())
        .arg("--interval-ms")
        .arg("35")
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // idle_timeout 场景需暂停服务端以触发代理空闲超时
    if scenario == "idle_timeout" {
        server_cmd
            .arg("--pause-after-seq")
            .arg("8")
            .arg("--pause-ms")
            .arg("2500");
    }
    let mut server = ChildGuard::new(server_cmd.spawn().context("failed to spawn server")?);
    sleep(Duration::from_millis(250));

    let config = format!("config/{scenario}.json");
    let mut proxy = ChildGuard::new(
        Command::new(proxy_bin)
            .arg("--listen")
            .arg(&proxy_addr)
            .arg("--upstream")
            .arg(&server_addr)
            .arg("--config")
            .arg(&config)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .context("failed to spawn proxy")?,
    );
    sleep(Duration::from_millis(250));

    let expected_last_seq = expected_chat_seq_count(Path::new(BENCH_SCRIPT), BENCH_CHUNK_SIZE)?;
    let output = run_client_with_timeout(
        Command::new(client_bin)
            .arg("--proxy")
            .arg(&proxy_addr)
            .arg("--mode")
            .arg(mode)
            .arg("--scenario")
            .arg(scenario)
            .arg("--prompt")
            .arg("解释 AI 流式响应中的断线恢复")
            .arg("--timeout-ms")
            .arg((timeout_secs * 1000).to_string())
            .arg("--expected-last-seq")
            .arg(expected_last_seq.to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::null()),
        Duration::from_secs(timeout_secs),
    )?;

    proxy.kill_and_wait();
    server.kill_and_wait();

    let stdout = String::from_utf8(output).context("client stdout was not utf-8")?;
    let Some(last_line) = stdout.lines().last() else {
        bail!("client produced no metrics");
    };
    serde_json::from_str(last_line).context("failed to parse client metrics")
}

fn expected_chat_seq_count(path: &Path, chunk_size: usize) -> anyhow::Result<u64> {
    let text = fs::read_to_string(path)
        .with_context(|| format!("failed to read script {}", path.display()))?;
    Ok(chunk_text(&text, chunk_size).len() as u64)
}

/// 运行客户端命令，带总超时控制。
fn run_client_with_timeout(command: &mut Command, limit: Duration) -> anyhow::Result<Vec<u8>> {
    let mut child = command.spawn().context("failed to spawn client")?;
    let started = Instant::now();
    loop {
        if child.try_wait()?.is_some() {
            let output = child.wait_with_output()?;
            return Ok(output.stdout);
        }
        if started.elapsed() > limit {
            let _ = child.kill();
            let output = child.wait_with_output()?;
            return Ok(output.stdout);
        }
        sleep(Duration::from_millis(50));
    }
}

/// 将指标写入 CSV 文件。
fn write_csv(path: &Path, rows: &[ClientMetrics]) -> anyhow::Result<()> {
    let mut writer = csv::Writer::from_path(path)?;
    for row in rows {
        writer.serialize(row)?;
    }
    writer.flush()?;
    Ok(())
}

/// 获取一个可用的本地端口。
fn free_port() -> anyhow::Result<u16> {
    Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?.port())
}

/// 查找同级目录下的二进制文件路径。
fn sibling_bin(name: &str) -> anyhow::Result<PathBuf> {
    let exe = std::env::current_exe()?;
    let dir = exe
        .parent()
        .with_context(|| format!("cannot find parent for {}", exe.display()))?;
    let candidate = dir.join(name);
    if candidate.exists() {
        return Ok(candidate);
    }
    ensure_bins_built()?;
    if candidate.exists() {
        return Ok(candidate);
    }
    bail!(
        "binary {} was not produced at {}",
        name,
        candidate.display()
    )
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
