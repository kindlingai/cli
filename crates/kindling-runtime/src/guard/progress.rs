use super::*;

/// Strips ANSI CSI sequences from a progress line.
fn strip_ansi(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\x1b' && chars.peek() == Some(&'[') {
            chars.next();
            for next in chars.by_ref() {
                if ('@'..='~').contains(&next) {
                    break;
                }
            }
        } else if c != '\r' {
            out.push(c);
        }
    }
    out
}

fn parse_byte_amount(num_str: &str, unit_str: &str) -> Option<u64> {
    let val: f64 = num_str.trim().parse().ok()?;
    if !val.is_finite() || val < 0.0 {
        return None;
    }
    let unit = unit_str
        .trim()
        .trim_end_matches(|c: char| !c.is_ascii_alphabetic());
    let mult: f64 = match unit.to_ascii_lowercase().as_str() {
        "b" | "byte" | "bytes" => 1.0,
        "kb" => 1_000.0,
        "mb" => 1_000_000.0,
        "gb" => 1_000_000_000.0,
        "tb" => 1_000_000_000_000.0,
        "kib" => 1024.0,
        "mib" => (1u64 << 20) as f64,
        "gib" => (1u64 << 30) as f64,
        "tib" => (1u64 << 40) as f64,
        _ => return None,
    };
    let scaled = val * mult;
    if !scaled.is_finite() || scaled > u64::MAX as f64 {
        return None;
    }
    Some(scaled.round() as u64)
}

fn parse_kv_u64(line: &str, keys: &[&str]) -> Option<u64> {
    for token in line.split_whitespace() {
        let trimmed = token.trim_matches(|c: char| matches!(c, ',' | ';' | '(' | ')' | ':'));
        for key in keys {
            if let Some(val) = trimmed.strip_prefix(key)
                && let Ok(n) = val.parse::<u64>()
            {
                return Some(n);
            }
        }
    }
    None
}

/// Line formats: docs/internals.md#guard-fetch-progress-lines
pub fn parse_fetch_progress_line(raw: &str) -> Option<LiveFetchSample> {
    let clean = strip_ansi(raw);
    let line = clean.trim();
    if line.is_empty() {
        return None;
    }

    // 1. JSON progress object.
    if line.starts_with('{')
        && let Ok(val) = serde_json::from_str::<serde_json::Value>(line)
    {
        let total = val
            .get("total")
            .or_else(|| val.get("total_bytes"))
            .and_then(|v| v.as_u64())
            .filter(|&t| t > 0)?;
        let done = val
            .get("done")
            .or_else(|| val.get("done_bytes"))
            .and_then(|v| v.as_u64());
        let repo = val
            .get("repo")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        return Some(LiveFetchSample { repo, done, total });
    }

    // Skip nested `repo > file` steps: don't overwrite repo total.
    if line.contains(" > ") {
        return None;
    }

    let repo = line.strip_prefix("download ").and_then(|rest| {
        let first = rest.split_whitespace().next()?.trim_end_matches(':');
        first.contains('/').then(|| first.to_string())
    });

    // 2. Key-value `total_bytes=<N>` / `total=<N>`.
    if let Some(total) = parse_kv_u64(line, &["total_bytes=", "total="]).filter(|&t| t > 0) {
        let done = parse_kv_u64(line, &["done_bytes=", "done="]);
        return Some(LiveFetchSample { repo, done, total });
    }

    // 3. `download <repo> ...` amount format.
    let rest = line.strip_prefix("download ")?;
    let after_repo = match rest.split_once(char::is_whitespace) {
        Some((_, tail)) => tail.trim(),
        None => return None,
    };
    if after_repo.is_empty() {
        return None;
    }

    // `<done> <unit>/<total> <unit>` or `<done>/<total> <unit>`.
    if let Some((lhs, rhs)) = after_repo.split_once('/') {
        let rhs_tokens: Vec<&str> = rhs.split_whitespace().collect();
        if rhs_tokens.len() >= 2
            && let Some(total) = parse_byte_amount(rhs_tokens[0], rhs_tokens[1]).filter(|&t| t > 0)
        {
            let lhs_tokens: Vec<&str> = lhs.split_whitespace().collect();
            let done = match lhs_tokens.as_slice() {
                [num, unit] => parse_byte_amount(num, unit),
                [num] => parse_byte_amount(num, rhs_tokens[1]),
                _ => None,
            };
            return Some(LiveFetchSample { repo, done, total });
        }
    }

    // Single total: `<repo>: N bytes` or `<repo> 24.2 GB`.
    let tokens: Vec<&str> = after_repo.split_whitespace().collect();
    if tokens.len() >= 2
        && let Some(total) = parse_byte_amount(tokens[0], tokens[1]).filter(|&t| t > 0)
    {
        return Some(LiveFetchSample {
            repo,
            done: None,
            total,
        });
    }

    None
}

#[derive(Default)]
pub(crate) struct FetchTotals {
    totals: BTreeMap<String, u64>,
    dones: BTreeMap<String, u64>,
}

impl FetchTotals {
    pub(crate) fn record(&mut self, line: &str) -> Option<(u64, u64)> {
        let sample = parse_fetch_progress_line(line)?;
        let key = sample.repo.unwrap_or_else(|| "__default__".to_string());
        self.totals.insert(key.clone(), sample.total);
        if let Some(done) = sample.done {
            self.dones.insert(key, done);
        }
        Some(self.progress())
    }

    pub(crate) fn progress(&self) -> (u64, u64) {
        let done = self.dones.values().copied().fold(0u64, u64::saturating_add);
        let total = self
            .totals
            .values()
            .copied()
            .fold(0u64, u64::saturating_add);
        (done, total)
    }
}
