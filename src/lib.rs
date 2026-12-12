//! Audio sample loop table format "ASL1" with joint validation of frame
//! counts, loop start/end points and channel masks.
//!
//! Layout (all integers little-endian):
//!   header:
//!     magic "ASL1"            4 bytes
//!     u32 total_frames        declared frame count of every channel block
//!     u16 channels            number of interlaced channels (1..=32)
//!     u16 sample_rate         informational only
//!     u32 nloops              number of loop records that follow
//!   loop record (24 bytes):
//!     u32 loop_id
//!     u32 start_frame
//!     u32 end_frame           exclusive upper bound
//!     u32 channel_mask        bit c set => loop applies to channel c
//!     u32 play_count          0 means infinite
//!     u32 reserved            must be zero
//!   audio blocks, one per channel, each exactly `total_frames` i16 samples:
//!     for c in 0..channels: total_frames * 2 bytes
//!
//! Joint validation (three-way cross check per loop):
//!   1. frame count: every channel block must cover exactly `total_frames`
//!      samples, so a truncated tail can never leak into the next block;
//!   2. loop points: `start < end <= total_frames`, cross-checked against
//!      the actual decoded block length;
//!   3. channel mask: every set bit must name an existing channel.
//!
//! A loop failing any check is rejected and never reaches the player.
//! Rejected loops render as silence (zero output), healthy loops render
//! the exact source frames (100% frame-for-frame restoration).

pub const MAGIC: &[u8; 4] = b"ASL1";
pub const MAX_CHANNELS: u32 = 32;
pub const RECORD_LEN: usize = 24;

/// One loop table entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LoopRecord {
    pub loop_id: u32,
    pub start_frame: u32,
    pub end_frame: u32,
    pub channel_mask: u32,
    pub play_count: u32,
}

/// Parsed, fully validated container.
#[derive(Clone, Debug)]
pub struct SampleTable {
    pub total_frames: u32,
    pub channels: u16,
    pub sample_rate: u16,
    pub loops: Vec<LoopRecord>,
    /// `frames[channel][frame]`, each channel exactly `total_frames`.
    pub frames: Vec<Vec<i16>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    BadMagic,
    TruncatedHeader,
    TruncatedLoopTable,
    TruncatedAudio,
    BadChannelCount,
    ReservedNonZero,
    /// Frame-count cross check: a channel block is shorter/longer than
    /// the declared `total_frames`.
    FrameCountMismatch,
    /// Loop points cross check failed.
    LoopOutOfBounds { loop_index: usize },
    /// Channel-mask cross check failed.
    BadChannelMask { loop_index: usize },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseError {
    /// Absolute byte offset of the deterministic detection point.
    pub offset: usize,
    pub kind: ErrorKind,
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "offset {}: {:?}", self.offset, self.kind)
    }
}

impl std::error::Error for ParseError {}

fn rd_u16(buf: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([buf[at], buf[at + 1]])
}

fn rd_u32(buf: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([
        buf[at],
        buf[at + 1],
        buf[at + 2],
        buf[at + 3],
    ])
}

/// Encodes a fully populated, valid table into the ASL1 byte stream.
pub fn encode_table(t: &SampleTable) -> Vec<u8> {
    let nch = t.channels as usize;
    assert!(nch >= 1 && nch <= MAX_CHANNELS as usize);
    assert_eq!(t.frames.len(), nch, "one block per channel");
    for block in &t.frames {
        assert_eq!(block.len(), t.total_frames as usize);
    }
    let audio_bytes = nch * t.total_frames as usize * 2;
    let mut out = Vec::with_capacity(16 + t.loops.len() * RECORD_LEN + audio_bytes);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&t.total_frames.to_le_bytes());
    out.extend_from_slice(&t.channels.to_le_bytes());
    out.extend_from_slice(&t.sample_rate.to_le_bytes());
    out.extend_from_slice(&(t.loops.len() as u32).to_le_bytes());
    for l in &t.loops {
        out.extend_from_slice(&l.loop_id.to_le_bytes());
        out.extend_from_slice(&l.start_frame.to_le_bytes());
        out.extend_from_slice(&l.end_frame.to_le_bytes());
        out.extend_from_slice(&l.channel_mask.to_le_bytes());
        out.extend_from_slice(&l.play_count.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
    }
    for block in &t.frames {
        for &s in block {
            out.extend_from_slice(&s.to_le_bytes());
        }
    }
    out
}

fn err(at: usize, kind: ErrorKind) -> ParseError {
    ParseError { offset: at, kind }
}

/// Parses and jointly validates a complete ASL1 stream held in memory.
pub fn parse_table(buf: &[u8]) -> Result<SampleTable, ParseError> {
    let mut cur = std::io::Cursor::new(buf);
    parse_reader(&mut cur)
}

/// Streaming, jointly-validating loader. Only bounded scratch buffers are
/// allocated beyond the decoded channel blocks themselves, so peak memory
/// stays proportional to one chunk plus the output frames.
pub fn parse_reader<R: std::io::Read>(r: &mut R) -> Result<SampleTable, ParseError> {
    let table = parse_reader_structure(r)?;
    audit_loops(&table)?;
    Ok(table)
}

/// Streaming structural loader: validates magic, truncation, frame counts
/// and reserved words, but leaves per-loop semantic auditing to the caller
/// via [`loop_errors`].
fn parse_reader_structure<R: std::io::Read>(
    r: &mut R,
) -> Result<SampleTable, ParseError> {
    let mut head = [0u8; 16];
    read_exact(r, &mut head, 0)?;
    if &head[..4] != MAGIC {
        return Err(err(0, ErrorKind::BadMagic));
    }
    let total_frames = rd_u32(&head, 4);
    let channels = rd_u16(&head, 8);
    let sample_rate = rd_u16(&head, 10);
    let nloops = rd_u32(&head, 12) as usize;
    if channels < 1 || channels as u32 > MAX_CHANNELS {
        return Err(err(8, ErrorKind::BadChannelCount));
    }

    // Loop table: fixed 24-byte records, reserved word must be zero.
    let mut loops = Vec::with_capacity(nloops.min(1 << 20));
    let mut rec = [0u8; RECORD_LEN];
    for i in 0..nloops {
        let at = 16 + i * RECORD_LEN;
        read_record(r, &mut rec, at)?;
        if rd_u32(&rec, 20) != 0 {
            return Err(err(at + 20, ErrorKind::ReservedNonZero));
        }
        loops.push(LoopRecord {
            loop_id: rd_u32(&rec, 0),
            start_frame: rd_u32(&rec, 4),
            end_frame: rd_u32(&rec, 8),
            channel_mask: rd_u32(&rec, 12),
            play_count: rd_u32(&rec, 16),
        });
    }

    // Audio: each channel block must consume exactly total_frames samples.
    // A truncated tail errors out at the precise EOF offset and a block
    // that runs into the next channel's bytes is therefore impossible.
    let nch = channels as usize;
    let want = total_frames as usize;
    let mut frames: Vec<Vec<i16>> = Vec::with_capacity(nch);
    let audio_start = 16 + nloops * RECORD_LEN;
    for c in 0..nch {
        let mut block = Vec::with_capacity(want);
        let block_start = audio_start + c * want * 2;
        read_block(r, &mut block, want, block_start)?;
        frames.push(block);
    }
    // Trailing bytes are illegal: a declared frame count that understates
    // the real stream must not silently smear data across channels.
    let mut one = [0u8; 1];
    match r.read(&mut one) {
        Ok(0) => {}
        Ok(_) => {
            let at = audio_start + nch * want * 2;
            return Err(err(at, ErrorKind::FrameCountMismatch));
        }
        Err(_) => return Err(err(audio_start + nch * want * 2, ErrorKind::TruncatedAudio)),
    }

    Ok(SampleTable {
        total_frames,
        channels,
        sample_rate,
        loops,
        frames,
    })
}

fn read_exact<R: std::io::Read>(
    r: &mut R,
    dst: &mut [u8],
    base: usize,
) -> Result<(), ParseError> {
    r.read_exact(dst)
        .map_err(|_| err(base, ErrorKind::TruncatedHeader))
}

fn read_record<R: std::io::Read>(
    r: &mut R,
    dst: &mut [u8],
    base: usize,
) -> Result<(), ParseError> {
    match r.read_exact(dst) {
        Ok(()) => Ok(()),
        Err(_) => Err(err(base, ErrorKind::TruncatedLoopTable)),
    }
}

fn read_block<R: std::io::Read>(
    r: &mut R,
    block: &mut Vec<i16>,
    want: usize,
    base: usize,
) -> Result<(), ParseError> {
    const CHUNK: usize = 1 << 16;
    let mut bytes = vec![0u8; CHUNK * 2];
    let mut got = 0usize;
    while got < want {
        let need_frames = want - got;
        let take = need_frames.min(CHUNK);
        if r.read_exact(&mut bytes[..take * 2]).is_err() {
            // Detection point: first missing sample of this block.
            return Err(err(base + got * 2, ErrorKind::TruncatedAudio));
        }
        let mut k = 0;
        while k < take * 2 {
            block.push(i16::from_le_bytes([bytes[k], bytes[k + 1]]));
            k += 2;
        }
        got += take;
    }
    Ok(())
}

/// Joint audit of every loop record against frame count and channel
/// layout. Returns one error per offending loop; a healthy table yields
/// an empty vector. Check order per loop is deterministic:
/// frame/loop-point bounds first, channel mask second.
pub fn audit_loops(t: &SampleTable) -> Result<(), ParseError> {
    match loop_errors(t).first() {
        Some(e) => Err(e.clone()),
        None => Ok(()),
    }
}

/// Reports every invalid loop rather than stopping at the first one,
/// enabling deterministic, pinpointed localisation of all bad entries.
pub fn loop_errors(t: &SampleTable) -> Vec<ParseError> {
    let nch = t.channels as u32;
    let legal_mask = if nch >= 32 { u32::MAX } else { (1u32 << nch) - 1 };
    let mut errs = Vec::new();
    for (i, l) in t.loops.iter().enumerate() {
        let rec_at = 16 + i * RECORD_LEN;
        // Cross check 1+2: loop points must fit the decoded frame count.
        if l.start_frame >= l.end_frame || l.end_frame > t.total_frames {
            errs.push(err(rec_at + 4, ErrorKind::LoopOutOfBounds { loop_index: i }));
            continue;
        }
        // Cross check 3: every set bit must name an existing channel.
        if l.channel_mask == 0 || l.channel_mask & !legal_mask != 0 {
            errs.push(err(rec_at + 12, ErrorKind::BadChannelMask { loop_index: i }));
            continue;
        }
    }
    errs
}

/// Result of rendering one loop: one rendered channel block per channel
/// named by the mask; channels outside the mask are `None`.
pub struct LoopPlayback {
    pub loop_id: u32,
    pub valid: bool,
    /// Length equals `channels`; `None` for channels absent from the mask.
    pub channels: Vec<Option<Vec<i16>>>,
}

/// Renders every table loop.
///
/// * A valid loop plays its source segment `play_count.max(1)` times for
///   each masked channel, and every output sample equals the source frame
///   at the wrapped index (100% frame-for-frame restoration).
/// * An invalid loop (out-of-bounds points or bad mask) renders zero
///   samples for every channel: the corrupt entry never reaches the sample
///   source, so it cannot pollute adjacent samples or other channels. The
///   zero buffer follows the record's declared geometry
///   (`(end - start) * play_count.max(1)`, saturated) and is fully zero.
/// * Channels absent from the mask are `None`, guaranteeing that one
///   loop's data can never cross into another channel's output.
pub fn render_loops(t: &SampleTable) -> Vec<LoopPlayback> {
    let bad = loop_errors(t);
    t.loops
        .iter()
        .enumerate()
        .map(|(i, l)| {
            let nch = t.channels as usize;
            if bad.iter().any(|e| matches!(
                e.kind,
                ErrorKind::LoopOutOfBounds { loop_index: k }
                    | ErrorKind::BadChannelMask { loop_index: k }
                if k == i
            )) {
                let zero_len = l
                    .end_frame
                    .saturating_sub(l.start_frame)
                    .saturating_mul(l.play_count.max(1)) as usize;
                return LoopPlayback {
                    loop_id: l.loop_id,
                    valid: false,
                    channels: vec![Some(vec![0i16; zero_len]); nch],
                };
            }
            let mut channels = vec![None; nch];
            let start = l.start_frame as usize;
            let end = l.end_frame as usize;
            let span = end - start;
            let repeats = l.play_count.max(1) as usize;
            let out_len = span * repeats;
            for c in 0..nch {
                if l.channel_mask & (1u32 << c) == 0 {
                    continue;
                }
                let src = &t.frames[c];
                let mut out = vec![0i16; out_len];
                for (pos, slot) in out.iter_mut().enumerate() {
                    *slot = src[start + pos % span];
                }
                channels[c] = Some(out);
            }
            LoopPlayback {
                loop_id: l.loop_id,
                valid: true,
                channels,
            }
        })
        .collect()
}

/// Lenient in-memory entry point used by callers that want the decoded
/// table even when individual loop records are invalid. Structural
/// corruption (magic, truncation, frame counts) is still fatal.
pub fn parse_table_lenient(buf: &[u8]) -> Result<(SampleTable, Vec<ParseError>), ParseError> {
    let table = parse_table_structure(buf)?;
    let errs = loop_errors(&table);
    Ok((table, errs))
}

/// Like `parse_table` but skips the loop audit; used internally by the
/// lenient loader. All frame-count and truncation checks still apply.
pub fn parse_table_structure(buf: &[u8]) -> Result<SampleTable, ParseError> {
    let mut cur = std::io::Cursor::new(buf);
    parse_reader_structure(&mut cur)
}

/// Baseline loader: trusts every declared field and performs none of the
/// three joint cross checks (no loop-point bounds, no mask validation, no
/// trailing-byte frame-count check). Frame truncation is still detected
/// because the audio read itself would fail. Used only by the benchmark
/// to quantify the validation overhead.
pub fn parse_reader_baseline<R: std::io::Read>(
    r: &mut R,
) -> Result<SampleTable, ParseError> {
    let mut head = [0u8; 16];
    read_exact(r, &mut head, 0)?;
    if &head[..4] != MAGIC {
        return Err(err(0, ErrorKind::BadMagic));
    }
    let total_frames = rd_u32(&head, 4);
    let channels = rd_u16(&head, 8);
    let sample_rate = rd_u16(&head, 10);
    let nloops = rd_u32(&head, 12) as usize;
    let mut loops = Vec::with_capacity(nloops.min(1 << 20));
    let mut rec = [0u8; RECORD_LEN];
    for i in 0..nloops {
        read_record(r, &mut rec, 16 + i * RECORD_LEN)?;
        loops.push(LoopRecord {
            loop_id: rd_u32(&rec, 0),
            start_frame: rd_u32(&rec, 4),
            end_frame: rd_u32(&rec, 8),
            channel_mask: rd_u32(&rec, 12),
            play_count: rd_u32(&rec, 16),
        });
    }
    let nch = channels as usize;
    let want = total_frames as usize;
    let mut frames: Vec<Vec<i16>> = Vec::with_capacity(nch);
    let audio_start = 16 + nloops * RECORD_LEN;
    for c in 0..nch {
        let mut block = Vec::with_capacity(want);
        read_block(r, &mut block, want, audio_start + c * want * 2)?;
        frames.push(block);
    }
    Ok(SampleTable {
        total_frames,
        channels,
        sample_rate,
        loops,
        frames,
    })
}
