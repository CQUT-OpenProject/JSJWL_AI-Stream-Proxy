/// 将文本按字符切分为等长的字符串块。
///
/// 当 `chunk_size` 为 0 时，返回包含完整文本的单一向量。
pub fn chunk_text(text: &str, chunk_size: usize) -> Vec<String> {
    if chunk_size == 0 {
        return vec![text.to_string()];
    }

    let chars = text.chars().collect::<Vec<_>>();
    chars
        .chunks(chunk_size)
        .map(|chunk| chunk.iter().collect::<String>())
        .collect()
}

/// 获取当前 UTC 时间的毫秒级时间戳。
pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}
