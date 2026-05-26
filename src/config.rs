use crate::impairment::ImpairmentConfig;
use anyhow::Context;
use std::path::Path;

/// 从 JSON 文件中加载网络故障注入配置。
///
/// 读取指定路径的文件内容并反序列化为 [`ImpairmentConfig`]。
pub fn load_impairment_config(path: impl AsRef<Path>) -> anyhow::Result<ImpairmentConfig> {
    let path = path.as_ref();
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read config {}", path.display()))?;
    serde_json::from_str(&text)
        .with_context(|| format!("failed to parse config {}", path.display()))
}
