//! # ai-stream-proxy
//!
//! 基于 TCP 中间层的 AI 流式响应可靠传输协议库。
//!
//! 本 crate 提供 AI 流式代理的核心协议定义、编解码、故障注入、
//! 指标收集、重放存储以及客户端运行逻辑。

pub mod client_runner;
pub mod codec;
pub mod config;
pub mod error;
pub mod impairment;
pub mod metrics;
pub mod model_sim;
pub mod protocol;
pub mod replay_store;
