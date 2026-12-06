//! Seeded synthetic agent-trace spans (OpenTelemetry / GenAI style) and their request bodies.
//!
//! Every row is a pure function of the seed and its row index, so the same index has the same
//! content whatever the batching, the concurrency or the engine.

use std::collections::BTreeMap;
use std::fmt::Write as _;

const SERVICES: [&str; 16] = [
    "agent-router",
    "planner",
    "retriever",
    "tool-runner",
    "llm-gateway",
    "memory-store",
    "web-search",
    "code-exec",
    "auth",
    "billing",
    "vector-db",
    "evaluator",
    "summarizer",
    "guardrails",
    "scheduler",
    "notifier",
];
const SERVICE_WEIGHTS: [u32; 16] = [20, 12, 10, 10, 18, 6, 5, 4, 3, 2, 3, 2, 2, 1, 1, 1];
const NAMES: [&str; 10] = [
    "llm.chat",
    "llm.completion",
    "llm.embed",
    "tool.call",
    "retrieval.query",
    "http.request",
    "db.query",
    "agent.step",
    "agent.plan",
    "cache.get",
];
const KINDS: [&str; 4] = ["INTERNAL", "CLIENT", "SERVER", "PRODUCER"];
const MODELS: [&str; 8] = [
    "gpt-5",
    "gpt-5-mini",
    "claude-opus-5",
    "claude-sonnet-5",
    "claude-haiku-5",
    "gemini-3-pro",
    "gemini-3-flash",
    "llama-4-70b",
];
const MODEL_PRICE_PER_MTOK: [f64; 8] = [10.0, 1.0, 25.0, 6.0, 1.5, 8.0, 0.6, 0.9];
const VENDORS: [&str; 4] = ["openai", "anthropic", "google", "meta"];

/// The token planted in about one row in a thousand of wide rows, for the text search query.
pub const MARKER: &str = "zebracorn";

/// The splitmix64 finalizer: a bijection of u64.
pub fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// A small seeded generator (splitmix64).
#[derive(Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        mix(self.0)
    }

    /// Uniform in [0, 1).
    pub fn f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    /// Uniform in [0, n).
    pub fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            return 0;
        }
        self.next_u64() % n
    }

    /// Standard normal (Box-Muller).
    pub fn normal(&mut self) -> f64 {
        let u1 = self.f64().max(1e-300);
        let u2 = self.f64();
        (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
    }

    /// Log-normal with the given median and shape.
    pub fn log_normal(&mut self, median: f64, sigma: f64) -> f64 {
        median * (sigma * self.normal()).exp()
    }

    /// Log-uniform integer in [lo, hi].
    pub fn log_uniform(&mut self, lo: u64, hi: u64) -> u64 {
        let (l, h) = ((lo.max(1)) as f64, (hi.max(1)) as f64 + 1.0);
        ((l.ln() + self.f64() * (h.ln() - l.ln())).exp() as u64).clamp(lo, hi)
    }

    fn weighted(&mut self, weights: &[u32]) -> usize {
        let total: u32 = weights.iter().sum();
        let mut pick = self.below(u64::from(total)) as u32;
        for (i, w) in weights.iter().enumerate() {
            if pick < *w {
                return i;
            }
            pick -= w;
        }
        0
    }
}

/// A buffer of pseudo-words that text columns are sliced from.
pub struct Corpus {
    text: Vec<u8>,
}

impl Corpus {
    pub fn new(seed: u64, bytes: usize) -> Self {
        let mut rng = Rng::new(seed ^ 0xC0FFEE);
        let letters = b"etaoinshrdlcumwfgypbvkjxqz";
        let vocab: Vec<Vec<u8>> = (0..8192)
            .map(|_| {
                let len = 2 + rng.below(9) as usize;
                (0..len)
                    .map(|_| {
                        let i = (rng.f64().powi(2) * letters.len() as f64) as usize;
                        letters[i.min(letters.len() - 1)]
                    })
                    .collect()
            })
            .collect();
        let mut text = Vec::with_capacity(bytes + 64);
        while text.len() < bytes {
            let rank = (rng.f64().powf(3.0) * vocab.len() as f64) as usize;
            text.extend_from_slice(&vocab[rank.min(vocab.len() - 1)]);
            let punct = rng.below(14);
            if punct == 0 {
                text.extend_from_slice(b". ");
            } else if punct == 1 {
                text.extend_from_slice(b", ");
            } else {
                text.push(b' ');
            }
        }
        Self { text }
    }

    /// A slice of about `len` bytes starting at a word chosen by `rng`.
    fn slice(&self, rng: &mut Rng, len: usize) -> &[u8] {
        let len = len.min(self.text.len() / 2);
        let max_start = self.text.len() - len;
        let mut start = rng.below(max_start as u64) as usize;
        while start < max_start && start > 0 && self.text[start - 1] != b' ' {
            start += 1;
        }
        &self.text[start..start + len]
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Width {
    Wide,
    Narrow,
}

/// The sums of a set of rows that the correctness check compares with the table.
#[derive(Default, Clone, Debug)]
pub struct Sums {
    pub rows: u64,
    pub ndjson_bytes: u64,
    pub duration_ns: i128,
    pub input_tokens: i128,
    pub by_service: BTreeMap<String, u64>,
}

impl Sums {
    pub fn add(&mut self, other: &Sums) {
        self.rows += other.rows;
        self.ndjson_bytes += other.ndjson_bytes;
        self.duration_ns += other.duration_ns;
        self.input_tokens += other.input_tokens;
        for (k, v) in &other.by_service {
            *self.by_service.entry(k.clone()).or_default() += v;
        }
    }

    pub fn json(&self) -> String {
        let mut s = String::new();
        let _ = write!(
            s,
            "{{\"rows\":{},\"ndjson_bytes\":{},\"sum_duration_ns\":{},\"sum_input_tokens\":{},\"by_service\":{{",
            self.rows, self.ndjson_bytes, self.duration_ns, self.input_tokens
        );
        for (i, (k, v)) in self.by_service.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            let _ = write!(s, "\"{k}\":{v}");
        }
        s.push_str("}}");
        s
    }
}

pub struct Span<'a> {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub name: &'static str,
    pub service: &'static str,
    pub kind: &'static str,
    pub start_time_us: i64,
    pub duration_ns: i64,
    pub status: &'static str,
    pub model: Option<&'static str>,
    pub input_tokens: i32,
    pub output_tokens: i32,
    pub cost: f64,
    pub attributes: String,
    pub input: Option<(&'a [u8], bool)>,
    pub output: Option<&'a [u8]>,
}

pub struct SpanGen {
    pub seed: u64,
    pub corpus: Corpus,
    /// Simulated time of row 0, in microseconds since the epoch.
    pub t0_us: i64,
    /// Rows per simulated second.
    pub density: f64,
}

const SPANS_PER_TRACE: u64 = 8;

impl SpanGen {
    pub fn span_id(&self, index: u64) -> String {
        format!(
            "{:016x}",
            mix(index.wrapping_add(self.seed.wrapping_mul(0x1000_0000_0000)))
        )
    }

    pub fn span(&self, index: u64, width: Width) -> Span<'_> {
        let mut rng = Rng::new(mix(self.seed ^ mix(index)));
        let trace_no = index / SPANS_PER_TRACE;
        let position = index % SPANS_PER_TRACE;
        let trace_id = format!(
            "{:016x}{:016x}",
            mix(self.seed ^ trace_no ^ 0x7472_6163_6500_0001),
            mix(trace_no.wrapping_add(0x7472_6163_6500_0002) ^ self.seed)
        );
        let parent_span_id = (position > 0).then(|| self.span_id(index - position));
        let service = SERVICES[rng.weighted(&SERVICE_WEIGHTS)];
        let name = NAMES[rng.below(NAMES.len() as u64) as usize];
        let kind = KINDS[rng.below(KINDS.len() as u64) as usize];
        let start_time_us = self.t0_us
            + (index as f64 * 1_000_000.0 / self.density) as i64
            + rng.below(1000) as i64;
        let duration_ns = rng.log_normal(50_000_000.0, 1.5).clamp(1_000.0, 120e9) as i64;
        let error_rate = if service == "web-search" || service == "code-exec" {
            0.06
        } else {
            0.015
        };
        let status = if rng.f64() < error_rate {
            "ERROR"
        } else if rng.below(10) == 0 {
            "UNSET"
        } else {
            "OK"
        };
        let is_llm = name.starts_with("llm");
        let model_no = rng.below(MODELS.len() as u64) as usize;
        let (model, input_tokens, output_tokens, cost) = if is_llm {
            let input_tokens = rng.log_normal(800.0, 1.2).clamp(1.0, 200_000.0) as i32;
            let output_tokens = rng.log_normal(200.0, 1.0).clamp(1.0, 32_000.0) as i32;
            let cost =
                f64::from(input_tokens + 4 * output_tokens) * MODEL_PRICE_PER_MTOK[model_no] / 1e6;
            (Some(MODELS[model_no]), input_tokens, output_tokens, cost)
        } else {
            (None, 0, 0, 0.0)
        };
        let attributes = format!(
            "{{\\\"gen_ai.system\\\":\\\"{}\\\",\\\"user.id\\\":\\\"u{}\\\",\\\"session.id\\\":\\\"{:012x}\\\",\\\"http.status_code\\\":{},\\\"retry\\\":{},\\\"region\\\":\\\"{}\\\"}}",
            VENDORS[model_no % VENDORS.len()],
            rng.below(50_000),
            mix(trace_no ^ 0x5e55) & 0xffff_ffff_ffff,
            if status == "ERROR" { 500 } else { 200 },
            rng.below(3),
            ["us-west-2", "us-east-1", "eu-west-1"][rng.below(3) as usize],
        );
        let (input, output) = match width {
            Width::Narrow => (None, None),
            Width::Wide => {
                let mut total;
                loop {
                    total = rng.log_normal(1024.0, 2.337);
                    if (16.0..=204_800.0).contains(&total) {
                        break;
                    }
                }
                let share = 0.3 + 0.6 * rng.f64();
                let input_len = ((total * share) as usize).max(8);
                let output_len = ((total as usize).saturating_sub(input_len)).max(8);
                let marker = mix(index ^ 0x3a3a_3a3a).is_multiple_of(1000);
                let input = self.corpus.slice(&mut rng, input_len);
                let output = self.corpus.slice(&mut rng, output_len);
                (Some((input, marker)), Some(output))
            }
        };
        Span {
            trace_id,
            span_id: self.span_id(index),
            parent_span_id,
            name,
            service,
            kind,
            start_time_us,
            duration_ns,
            status,
            model,
            input_tokens,
            output_tokens,
            cost,
            attributes,
            input,
            output,
        }
    }

    /// A probe row: in its own far-future day partition, with its own service.
    pub fn probe(&self, run: u64, k: u64) -> Span<'_> {
        Span {
            trace_id: format!("{:032x}", u128::from(run) << 64 | u128::from(k)),
            span_id: format!("probe-{run:x}-{k}"),
            parent_span_id: None,
            name: "probe",
            service: "~probe",
            kind: "INTERNAL",
            start_time_us: PROBE_EPOCH_US + (k as i64) * 1000,
            duration_ns: 0,
            status: "OK",
            model: None,
            input_tokens: 0,
            output_tokens: 0,
            cost: 0.0,
            attributes: "{}".to_string(),
            input: None,
            output: None,
        }
    }
}

/// 2100-01-01T00:00:00Z.
pub const PROBE_EPOCH_US: i64 = 4_102_444_800_000_000;

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// `YYYY-MM-DD hh:mm:ss.ffffff` in UTC.
pub fn format_timestamp(out: &mut Vec<u8>, us: i64) {
    let secs = us.div_euclid(1_000_000);
    let micros = us.rem_euclid(1_000_000);
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    let mut s = String::with_capacity(26);
    let _ = write!(
        s,
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{micros:06}",
        sod / 3600,
        (sod / 60) % 60,
        sod % 60
    );
    out.extend_from_slice(s.as_bytes());
}

fn json_opt(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        Some(v) => {
            out.push(b'"');
            out.extend_from_slice(v.as_bytes());
            out.push(b'"');
        }
        None => out.extend_from_slice(b"null"),
    }
}

/// Appends one NDJSON line for `span`.
pub fn ndjson_row(out: &mut Vec<u8>, span: &Span<'_>) {
    out.extend_from_slice(b"{\"trace_id\":\"");
    out.extend_from_slice(span.trace_id.as_bytes());
    out.extend_from_slice(b"\",\"span_id\":\"");
    out.extend_from_slice(span.span_id.as_bytes());
    out.extend_from_slice(b"\",\"parent_span_id\":");
    json_opt(out, span.parent_span_id.as_deref());
    let _ = std::io::Write::write_fmt(
        out,
        format_args!(
            ",\"name\":\"{}\",\"service\":\"{}\",\"kind\":\"{}\",\"start_time\":\"",
            span.name, span.service, span.kind
        ),
    );
    format_timestamp(out, span.start_time_us);
    let _ = std::io::Write::write_fmt(
        out,
        format_args!(
            "\",\"duration_ns\":{},\"status\":\"{}\",\"model\":",
            span.duration_ns, span.status
        ),
    );
    json_opt(out, span.model);
    let _ = std::io::Write::write_fmt(
        out,
        format_args!(
            ",\"input_tokens\":{},\"output_tokens\":{},\"cost\":{:.8},\"attributes\":\"{}\"",
            span.input_tokens, span.output_tokens, span.cost, span.attributes
        ),
    );
    if let Some((input, marker)) = span.input {
        out.extend_from_slice(b",\"input\":\"");
        if marker {
            out.extend_from_slice(MARKER.as_bytes());
            out.push(b' ');
        }
        out.extend_from_slice(input);
        out.push(b'"');
    }
    if let Some(output) = span.output {
        out.extend_from_slice(b",\"output\":\"");
        out.extend_from_slice(output);
        out.push(b'"');
    }
    out.extend_from_slice(b"}\n");
}

fn sql_opt(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        Some(v) => {
            out.push(b'\'');
            out.extend_from_slice(v.as_bytes());
            out.push(b'\'');
        }
        None => out.extend_from_slice(b"NULL"),
    }
}

pub const COLUMNS: &str = "trace_id, span_id, parent_span_id, name, service, kind, start_time, duration_ns, status, model, input_tokens, output_tokens, cost, attributes, input, output";

/// Appends one `(...)` tuple of a SQL `VALUES` list for `span`, as it reads inside a JSON
/// string: the attribute JSON keeps its escaped double quotes.
pub fn sql_row(out: &mut Vec<u8>, span: &Span<'_>) {
    out.push(b'(');
    sql_opt(out, Some(&span.trace_id));
    out.push(b',');
    sql_opt(out, Some(&span.span_id));
    out.push(b',');
    sql_opt(out, span.parent_span_id.as_deref());
    let _ = std::io::Write::write_fmt(
        out,
        format_args!(
            ",'{}','{}','{}',TIMESTAMP '",
            span.name, span.service, span.kind
        ),
    );
    format_timestamp(out, span.start_time_us);
    let _ = std::io::Write::write_fmt(
        out,
        format_args!("',{},'{}',", span.duration_ns, span.status),
    );
    sql_opt(out, span.model);
    let _ = std::io::Write::write_fmt(
        out,
        format_args!(
            ",{},{},{:.8},'{}',",
            span.input_tokens, span.output_tokens, span.cost, span.attributes
        ),
    );
    match span.input {
        Some((input, marker)) => {
            out.push(b'\'');
            if marker {
                out.extend_from_slice(MARKER.as_bytes());
                out.push(b' ');
            }
            out.extend_from_slice(input);
            out.push(b'\'');
        }
        None => out.extend_from_slice(b"NULL"),
    }
    out.push(b',');
    match span.output {
        Some(output) => {
            out.push(b'\'');
            out.extend_from_slice(output);
            out.push(b'\'');
        }
        None => out.extend_from_slice(b"NULL"),
    }
    out.push(b')');
}

impl Sums {
    pub fn count(&mut self, span: &Span<'_>, ndjson_bytes: usize) {
        self.rows += 1;
        self.ndjson_bytes += ndjson_bytes as u64;
        self.duration_ns += i128::from(span.duration_ns);
        self.input_tokens += i128::from(span.input_tokens);
        if let Some(n) = self.by_service.get_mut(span.service) {
            *n += 1;
        } else {
            self.by_service.insert(span.service.to_string(), 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_are_a_function_of_their_index() {
        let gen_a = SpanGen {
            seed: 7,
            corpus: Corpus::new(7, 1 << 20),
            t0_us: 0,
            density: 2000.0,
        };
        let gen_b = SpanGen {
            seed: 7,
            corpus: Corpus::new(7, 1 << 20),
            t0_us: 0,
            density: 2000.0,
        };
        for index in [0u64, 1, 99, 123_456] {
            let (mut a, mut b) = (Vec::new(), Vec::new());
            ndjson_row(&mut a, &gen_a.span(index, Width::Wide));
            ndjson_row(&mut b, &gen_b.span(index, Width::Wide));
            assert_eq!(a, b);
        }
        let ids: std::collections::HashSet<_> = (0..10_000).map(|i| gen_a.span_id(i)).collect();
        assert_eq!(ids.len(), 10_000);
    }

    #[test]
    fn timestamps_are_utc_civil_time() {
        let mut out = Vec::new();
        format_timestamp(&mut out, 1_764_938_096_123_456);
        assert_eq!(String::from_utf8_lossy(&out), "2025-12-05 12:34:56.123456");
        out.clear();
        format_timestamp(&mut out, PROBE_EPOCH_US);
        assert_eq!(String::from_utf8_lossy(&out), "2100-01-01 00:00:00.000000");
    }

    #[test]
    fn wide_text_sizes_follow_the_distribution() {
        let gen_a = SpanGen {
            seed: 1,
            corpus: Corpus::new(1, 8 << 20),
            t0_us: 0,
            density: 2000.0,
        };
        let mut sizes: Vec<usize> = (0..20_000)
            .map(|i| {
                let span = gen_a.span(i, Width::Wide);
                span.input.map_or(0, |(t, _)| t.len()) + span.output.map_or(0, <[u8]>::len)
            })
            .collect();
        sizes.sort_unstable();
        let median = sizes[sizes.len() / 2];
        let p90 = sizes[sizes.len() * 9 / 10];
        assert!((800..1300).contains(&median), "median {median}");
        assert!((15_000..25_000).contains(&p90), "p90 {p90}");
        assert!(sizes[sizes.len() - 1] <= 204_800);
    }
}
