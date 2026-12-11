use muxchan::{ChannelState, Decoded, Encoder, Row, decode};
use std::hint::black_box;
use std::time::{Duration, Instant};

const DEFAULT_ROWS: usize = 700_000;
const CHANNEL_LIMIT: u16 = 4093;
const PAYLOAD_LEN: usize = 24;
const ITERATIONS: usize = 7;
const MEMORY_LIMIT_KIB: u64 = 128 * 1024;

struct BaselineMessage<'a> {
    channel_id: u16,
    priority: u8,
    state: u8,
    sequence: u64,
    offset: u64,
    payload: &'a [u8],
}

struct Baseline<'a> {
    messages: Vec<BaselineMessage<'a>>,
    channels: Vec<Vec<usize>>,
}

fn main() {
    let rows = std::env::args()
        .nth(1)
        .and_then(|value| value.parse().ok())
        .unwrap_or(DEFAULT_ROWS);
    let data = generate(rows);
    let baseline = best_of(ITERATIONS, || {
        let out = black_box(baseline_decode(black_box(&data)));
        baseline_checksum(&out)
    });
    let checked = best_of(ITERATIONS, || {
        let out = black_box(decode(black_box(&data)).expect("generated table must decode"));
        checked_checksum(&out)
    });

    let baseline_rate = data.len() as f64 / baseline.as_secs_f64();
    let checked_rate = data.len() as f64 / checked.as_secs_f64();
    let ratio = checked_rate / baseline_rate;
    let peak_kib = peak_rss_kib();
    let throughput_ok = ratio >= 0.90;
    let memory_ok = peak_kib <= MEMORY_LIMIT_KIB;

    println!("rows={rows}");
    println!("bytes={}", data.len());
    println!("baseline_mib_s={:.2}", baseline_rate / (1024.0 * 1024.0));
    println!("checked_mib_s={:.2}", checked_rate / (1024.0 * 1024.0));
    println!("throughput_ratio={ratio:.4} (target >= 0.90)");
    println!(
        "peak_rss_mib={:.2} (target <= 128)",
        peak_kib as f64 / 1024.0
    );
    if !throughput_ok || !memory_ok {
        eprintln!("benchmark budget exceeded");
        std::process::exit(1);
    }
}

fn generate(rows: usize) -> Vec<u8> {
    let row_bytes = 32 + PAYLOAD_LEN + 8;
    let mut encoder = Encoder::with_capacity(CHANNEL_LIMIT, 32 + rows * row_bytes).unwrap();
    let payload = [0x5au8; PAYLOAD_LEN];
    for index in 0..rows {
        encoder
            .push(Row {
                channel_id: (index % CHANNEL_LIMIT as usize + 1) as u16,
                priority: (index % 8) as u8,
                state: ChannelState::Open,
                payload: &payload,
            })
            .unwrap();
    }
    encoder.finish()
}

#[inline(never)]
fn baseline_decode(data: &[u8]) -> Baseline<'_> {
    let row_count = u32::from_le_bytes(data[8..12].try_into().unwrap()) as usize;
    let limit = u16::from_le_bytes(data[12..14].try_into().unwrap()) as usize;
    let mut slots = vec![u32::MAX; limit + 1];
    let mut messages = Vec::with_capacity(row_count);
    let mut channels: Vec<Vec<usize>> = Vec::new();
    let mut pos = 32;
    for _ in 0..row_count {
        let row_len = u32::from_le_bytes(data[pos + 4..pos + 8].try_into().unwrap()) as usize;
        let routing = u32::from_le_bytes(data[pos + 8..pos + 12].try_into().unwrap());
        let channel_id = routing as u16;
        let priority = (routing >> 16) as u8;
        let state = (routing >> 24) as u8;
        let sequence = u64::from_le_bytes(data[pos + 16..pos + 24].try_into().unwrap());
        let header_guard = u32::from_le_bytes(data[pos + 28..pos + 32].try_into().unwrap());
        if guard32_bench(&data[pos..pos + 28]) != header_guard {
            panic!("baseline guard mismatch");
        }
        let trailer = pos + row_len - 8;
        if &data[trailer..trailer + 4] != b"MEND" {
            panic!("baseline trailer mismatch");
        }
        let closure = u32::from_le_bytes(data[trailer + 4..trailer + 8].try_into().unwrap());
        if closure != closure_code_bench(row_len as u32, sequence, header_guard) {
            panic!("baseline closure mismatch");
        }
        let slot = slots[channel_id as usize];
        let channel = if slot == u32::MAX {
            let index = channels.len() as u32;
            slots[channel_id as usize] = index;
            channels.push(Vec::new());
            index
        } else {
            slot
        };
        let message_index = messages.len();
        channels[channel as usize].push(message_index);
        messages.push(BaselineMessage {
            channel_id,
            priority,
            state,
            sequence,
            offset: pos as u64,
            payload: &data[pos + 32..pos + row_len - 8],
        });
        pos += row_len;
    }
    Baseline { messages, channels }
}

fn baseline_checksum(out: &Baseline<'_>) -> usize {
    let mut checksum = out.messages.len() ^ out.channels.len().rotate_left(7);
    for message in &out.messages {
        checksum ^= message.channel_id as usize;
        checksum = checksum.rotate_left(5) ^ message.priority as usize;
        checksum = checksum.rotate_left(5) ^ message.state as usize;
        checksum = checksum.rotate_left(5) ^ message.sequence as usize;
        checksum = checksum.rotate_left(5) ^ message.offset as usize;
        checksum = checksum.rotate_left(5) ^ message.payload.len();
        checksum = checksum.rotate_left(5) ^ message.payload.first().copied().unwrap_or(0) as usize;
    }
    for channel in &out.channels {
        checksum = checksum.rotate_left(5) ^ channel.len();
    }
    black_box(checksum)
}

fn checked_checksum(out: &Decoded<'_>) -> usize {
    let mut checksum = out.messages.len() ^ out.channels.len().rotate_left(7);
    for message in &out.messages {
        checksum ^= message.channel_id as usize;
        checksum = checksum.rotate_left(5) ^ message.priority as usize;
        checksum = checksum.rotate_left(5) ^ message.state as u8 as usize;
        checksum = checksum.rotate_left(5) ^ message.sequence as usize;
        checksum = checksum.rotate_left(5) ^ message.offset as usize;
        checksum = checksum.rotate_left(5) ^ message.payload.len();
        checksum = checksum.rotate_left(5) ^ message.payload.first().copied().unwrap_or(0) as usize;
    }
    for channel in &out.channels {
        checksum = checksum.rotate_left(5) ^ channel.id as usize;
        checksum = checksum.rotate_left(5) ^ channel.messages.len();
    }
    black_box(checksum)
}

#[inline(always)]
fn guard32_bench(bytes: &[u8]) -> u32 {
    let mut hash = 0x9e37_79b9u32;
    for chunk in bytes.as_chunks::<4>().0 {
        let word = u32::from_le_bytes(*chunk);
        hash ^= word.wrapping_add(0x85eb_ca6b);
        hash = hash.rotate_left(13).wrapping_mul(0xc2b2_ae35);
    }
    hash ^ (bytes.len() as u32).wrapping_mul(0x27d4_eb2f)
}

#[inline(always)]
fn closure_code_bench(row_len: u32, sequence: u64, header_guard: u32) -> u32 {
    let low = sequence as u32;
    let high = (sequence >> 32) as u32;
    row_len.rotate_left(7)
        ^ low.rotate_left(11)
        ^ high.rotate_left(19)
        ^ header_guard.rotate_left(3)
        ^ 0xa5a5_5a5a
}

fn best_of(mut iterations: usize, mut run: impl FnMut() -> usize) -> Duration {
    let mut best = Duration::MAX;
    while iterations > 0 {
        let started = Instant::now();
        black_box(run());
        let elapsed = started.elapsed();
        if elapsed < best {
            best = elapsed;
        }
        iterations -= 1;
    }
    best
}

fn peak_rss_kib() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    status
        .lines()
        .find_map(|line| {
            let value = line.strip_prefix("VmHWM:")?;
            value.split_whitespace().next()?.parse().ok()
        })
        .unwrap_or(0)
}
