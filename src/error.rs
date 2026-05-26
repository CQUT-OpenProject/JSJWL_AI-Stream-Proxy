use thiserror::Error;

/// 应用级错误类型。
#[derive(Debug, Error)]
pub enum AppError {
    /// JSON 行中包含无效的 UTF-8 编码。
    #[error("invalid utf-8 in json line")]
    InvalidUtf8(#[from] std::str::Utf8Error),
    /// JSON 行解析失败。
    #[error("invalid json line: {0}")]
    InvalidJson(#[from] serde_json::Error),
    /// I/O 操作失败。
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    /// 协议错误，携带描述信息。
    #[error("protocol error: {0}")]
    Protocol(String),
}

/// 应用级 `Result` 类型别名，默认错误类型为 [`AppError`]。
pub type Result<T> = std::result::Result<T, AppError>;
