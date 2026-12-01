use std::{
    io::{BufRead, Write},
    time::{Duration, Instant},
};

/// Configuration limits for the MCP wire proxy.
#[derive(Debug, Clone, Copy)]
pub struct WireConfig {
    /// Maximum allowed bytes per single JSON-RPC message line.
    pub max_message_bytes: usize,
    /// Maximum burst capacity of messages in the token bucket.
    pub burst_capacity: f64,
    /// Sustained messages allowed per second.
    pub refill_rate_per_sec: f64,
}

impl Default for WireConfig {
    fn default() -> Self {
        Self {
            max_message_bytes: 1_048_576, // 1 MB max per frame
            burst_capacity: 50.0,
            refill_rate_per_sec: 20.0,
        }
    }
}

/// Token-bucket rate limiter to prevent runaway tool loops from flooding the agent.
pub struct TokenBucket {
    capacity: f64,
    tokens: f64,
    refill_rate: f64,
    last_refill: Instant,
}

impl TokenBucket {
    pub fn new(capacity: f64, refill_rate: f64) -> Self {
        Self {
            capacity,
            tokens: capacity,
            refill_rate,
            last_refill: Instant::now(),
        }
    }

    pub fn allow(&mut self) -> bool {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.refill_rate).min(self.capacity);
        self.last_refill = now;

        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum FrameError {
    EmptyFrame,
    PayloadTooLarge(usize),
    InvalidJsonStructure,
    MissingJsonRpcVersion,
    RateLimitExceeded,
    IoError(String),
}

/// Validates that a raw line is a structurally valid JSON-RPC 2.0 object
/// without needing external JSON crates.
pub fn validate_jsonrpc_frame(raw: &[u8], max_bytes: usize) -> Result<(), FrameError> {
    if raw.len() > max_bytes {
        return Err(FrameError::PayloadTooLarge(raw.len()));
    }

    let text = std::str::from_utf8(raw)
        .map_err(|_| FrameError::InvalidJsonStructure)?
        .trim();

    if text.is_empty() {
        return Err(FrameError::EmptyFrame);
    }

    // Must be a JSON object with balanced braces/quotes
    if !(text.starts_with('{') && text.ends_with('}')) {
        return Err(FrameError::InvalidJsonStructure);
    }

    let mut depth: i32 = 0;
    let mut in_string = false;
    let mut escape = false;

    for ch in text.chars() {
        if escape {
            escape = false;
            continue;
        }
        if ch == '\\' && in_string {
            escape = true;
            continue;
        }
        if ch == '"' {
            in_string = !in_string;
            continue;
        }
        if !in_string {
            match ch {
                '{' | '[' => depth += 1,
                '}' | ']' => {
                    depth -= 1;
                    if depth < 0 {
                        return Err(FrameError::InvalidJsonStructure);
                    }
                }
                _ => {}
            }
        }
    }

    if in_string || depth != 0 {
        return Err(FrameError::InvalidJsonStructure);
    }

    // Verify JSON-RPC 2.0 marker is present
    let compact: String = text.chars().filter(|c| !c.is_whitespace()).collect();
    if !compact.contains("\"jsonrpc\":\"2.0\"") {
        return Err(FrameError::MissingJsonRpcVersion);
    }

    Ok(())
}

/// Statistics collected across a proxy session.
#[derive(Debug, Default, Clone, Copy)]
pub struct WireStats {
    pub frames_forwarded: u64,
    pub frames_dropped: u64,
    pub bytes_forwarded: u64,
    pub total_latency: Duration,
}

/// Reads newline-delimited frames from `reader`, validates and rate-limits each frame,
/// writes valid frames to `writer`, and logs audit events to `audit_log`.
pub fn forward_stream<R: BufRead, W: Write, L: Write>(
    reader: &mut R,
    writer: &mut W,
    audit_log: &mut L,
    direction: &str,
    config: WireConfig,
) -> WireStats {
    let mut stats = WireStats::default();
    let mut limiter = TokenBucket::new(config.burst_capacity, config.refill_rate_per_sec);
    let mut buf = Vec::with_capacity(4096);

    loop {
        buf.clear();
        let bytes_read = match reader.read_until(b'\n', &mut buf) {
            Ok(0) => break, // EOF reached cleanly
            Ok(n) => n,
            Err(e) => {
                let _ = writeln!(audit_log, "[{direction}] IO read error: {e}");
                break;
            }
        };

        let start = Instant::now();

        if !limiter.allow() {
            stats.frames_dropped += 1;
            let _ = writeln!(
                audit_log,
                "[{direction}] DROPPED frame ({bytes_read} B): rate limit exceeded"
            );
            continue;
        }

        match validate_jsonrpc_frame(&buf, config.max_message_bytes) {
            Ok(()) => {
                if let Err(e) = writer.write_all(&buf).and_then(|_| writer.flush()) {
                    let _ = writeln!(audit_log, "[{direction}] IO write error: {e}");
                    break;
                }
                let elapsed = start.elapsed();
                stats.frames_forwarded += 1;
                stats.bytes_forwarded += bytes_read as u64;
                stats.total_latency += elapsed;
                let _ = writeln!(
                    audit_log,
                    "[{direction}] OK ({bytes_read} B) in {} µs",
                    elapsed.as_micros()
                );
            }
            Err(FrameError::EmptyFrame) => continue,
            Err(err) => {
                stats.frames_dropped += 1;
                let _ = writeln!(
                    audit_log,
                    "[{direction}] DROPPED frame ({bytes_read} B): {:?}",
                    err
                );
            }
        }
    }

    stats
}
