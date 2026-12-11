use crate::format::{
    ChannelState, DEFAULT_MAX_MESSAGES, HEADER_LEN, Header, MAX_PRIORITY, ROW_HEADER_LEN,
    ROW_MARKER, ROW_TRAILER, ROW_TRAILER_LEN, closure_code, decode_header, guard32,
};
use std::fmt;

const ROW_MARKER_WORD: u32 = u32::from_le_bytes(*ROW_MARKER);
const ROW_TRAILER_WORD: u32 = u32::from_le_bytes(*ROW_TRAILER);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodeOptions {
    pub max_messages: usize,
    pub max_errors: usize,
}

impl Default for DecodeOptions {
    fn default() -> Self {
        Self {
            max_messages: DEFAULT_MAX_MESSAGES,
            max_errors: 65_536,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Channel {
    pub id: u16,
    pub priority: u8,
    pub state: ChannelState,
    pub messages: Vec<usize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Message<'a> {
    pub channel_id: u16,
    pub priority: u8,
    pub state: ChannelState,
    pub sequence: u64,
    pub offset: u64,
    pub payload: &'a [u8],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decoded<'a> {
    pub header: Header,
    pub channels: Vec<Channel>,
    pub messages: Vec<Message<'a>>,
    pub errors: Vec<DecodeError>,
    pub stats: Stats,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub declared_rows: u32,
    pub row_candidates: u64,
    pub accepted_rows: u64,
    pub rejected_rows: u64,
    pub resyncs: u64,
    pub suppressed_errors: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    BadHeader { detail: &'static str },
    Truncated { needed: usize, available: usize },
    BadMarker { found: [u8; 4] },
    BadRowLength { value: u32, available: usize },
    BadRowGuard { expected: u32, actual: u32 },
    PayloadLengthMismatch { row_len: u32, payload_len: u32 },
    BadTrailer { found: [u8; 4] },
    BadClosure { expected: u32, actual: u32 },
    BadChannelId { value: u16, limit: u16 },
    BadPriority { value: u8 },
    BadState { value: u8 },
    BadFlags { value: u8 },
    BadReserved,
    SequenceNotIncreasing { previous: u64, value: u64 },
    MessageAfterTerminal { channel_id: u16 },
    ExtraRowAfterDeclaration,
    MissingRows { declared: u32, accepted: u64 },
    FileLengthMismatch { declared: u64, actual: u64 },
    TooManyMessages { limit: usize },
    AllocationFailed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodeError {
    pub offset: u64,
    pub field_offset: u64,
    pub sequence: Option<u64>,
    pub kind: ErrorKind,
}

impl DecodeError {
    fn at(offset: usize, field_offset: usize, kind: ErrorKind) -> Self {
        Self {
            offset: offset as u64,
            field_offset: field_offset as u64,
            sequence: None,
            kind,
        }
    }

    fn with_sequence(mut self, sequence: u64) -> Self {
        self.sequence = Some(sequence);
        self
    }
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "offset {} (field {}): {:?}",
            self.offset, self.field_offset, self.kind
        )
    }
}

impl std::error::Error for DecodeError {}

#[inline(always)]
fn four_at(bytes: &[u8], offset: usize) -> [u8; 4] {
    bytes[offset..offset + 4].try_into().unwrap()
}

#[inline(always)]
/// Safety: `offset + 4 <= bytes.len()`.
unsafe fn u32_unchecked(bytes: &[u8], offset: usize) -> u32 {
    let ptr = unsafe { bytes.as_ptr().add(offset) }.cast::<u32>();
    u32::from_le(unsafe { ptr.read_unaligned() })
}

#[inline(always)]
/// Safety: `offset + 8 <= bytes.len()`.
unsafe fn u64_unchecked(bytes: &[u8], offset: usize) -> u64 {
    let ptr = unsafe { bytes.as_ptr().add(offset) }.cast::<u64>();
    u64::from_le(unsafe { ptr.read_unaligned() })
}

#[inline(always)]
/// Safety: `start + len <= bytes.len()`.
unsafe fn bytes_unchecked(bytes: &[u8], start: usize, len: usize) -> &[u8] {
    unsafe { bytes.get_unchecked(start..start + len) }
}

#[inline(always)]
fn find_marker(data: &[u8], from: usize, end: usize) -> usize {
    let mut pos = from;
    while pos + 4 <= end {
        if &data[pos..pos + 4] == ROW_MARKER {
            return pos;
        }
        pos += 1;
    }
    end
}

#[inline(always)]
fn push_error(errors: &mut Vec<DecodeError>, stats: &mut Stats, limit: usize, error: DecodeError) {
    if errors.len() < limit {
        errors.push(error);
    } else {
        stats.suppressed_errors += 1;
    }
}

pub fn decode(data: &[u8]) -> Result<Decoded<'_>, DecodeError> {
    decode_with_options(data, DecodeOptions::default())
}

pub fn decode_with_options(
    data: &[u8],
    options: DecodeOptions,
) -> Result<Decoded<'_>, DecodeError> {
    if data.len() < HEADER_LEN {
        return Err(DecodeError::at(
            0,
            data.len(),
            ErrorKind::Truncated {
                needed: HEADER_LEN,
                available: data.len(),
            },
        ));
    }
    let raw: &[u8; HEADER_LEN] = data[..HEADER_LEN].try_into().unwrap();
    let header = decode_header(raw)
        .map_err(|detail| DecodeError::at(0, 0, ErrorKind::BadHeader { detail }))?;
    if header.row_count as usize > options.max_messages {
        return Err(DecodeError::at(
            8,
            8,
            ErrorKind::TooManyMessages {
                limit: options.max_messages,
            },
        ));
    }

    let actual_len = data.len() as u64;
    let body_end = header.file_len.min(actual_len) as usize;
    let mut errors = Vec::new();
    let mut stats = Stats {
        declared_rows: header.row_count,
        ..Stats::default()
    };
    if header.file_len != actual_len {
        push_error(
            &mut errors,
            &mut stats,
            options.max_errors,
            DecodeError::at(
                16,
                16,
                ErrorKind::FileLengthMismatch {
                    declared: header.file_len,
                    actual: actual_len,
                },
            ),
        );
    }

    let body_bytes = body_end.saturating_sub(HEADER_LEN);
    let capacity = (header.row_count as usize)
        .min(options.max_messages)
        .min(body_bytes / 36 + 1);
    let mut messages = Vec::new();
    let mut channels = Vec::new();
    if messages.try_reserve(capacity).is_err()
        || channels
            .try_reserve(capacity.min(header.channel_limit as usize))
            .is_err()
        || errors
            .try_reserve(capacity.min(options.max_errors))
            .is_err()
    {
        return Err(DecodeError::at(0, 0, ErrorKind::AllocationFailed));
    }

    let mut channel_slots = vec![u32::MAX; header.channel_limit as usize + 1];
    let mut terminals = vec![false; header.channel_limit as usize + 1];
    let mut last_sequence = None;
    let mut pos = HEADER_LEN;

    while pos < body_end {
        if stats.accepted_rows >= header.row_count as u64 {
            push_error(
                &mut errors,
                &mut stats,
                options.max_errors,
                DecodeError::at(pos, pos, ErrorKind::ExtraRowAfterDeclaration),
            );
            break;
        }
        let start = pos;
        if body_end - start < ROW_HEADER_LEN {
            stats.rejected_rows += 1;
            push_error(
                &mut errors,
                &mut stats,
                options.max_errors,
                DecodeError::at(
                    start,
                    start,
                    ErrorKind::Truncated {
                        needed: ROW_HEADER_LEN,
                        available: body_end - start,
                    },
                ),
            );
            break;
        }

        let marker_word = unsafe { u32_unchecked(data, start) };
        if marker_word != ROW_MARKER_WORD {
            let found = four_at(data, start);
            stats.rejected_rows += 1;
            stats.resyncs += 1;
            push_error(
                &mut errors,
                &mut stats,
                options.max_errors,
                DecodeError::at(start, start, ErrorKind::BadMarker { found }),
            );
            pos = find_marker(data, start + 1, body_end);
            continue;
        }
        stats.row_candidates += 1;

        let row_len = unsafe { u32_unchecked(data, start + 4) };
        let row_len_usize = row_len as usize;
        if row_len_usize < ROW_HEADER_LEN + ROW_TRAILER_LEN {
            stats.rejected_rows += 1;
            stats.resyncs += 1;
            push_error(
                &mut errors,
                &mut stats,
                options.max_errors,
                DecodeError::at(
                    start,
                    start + 4,
                    ErrorKind::BadRowLength {
                        value: row_len,
                        available: body_end - start,
                    },
                ),
            );
            pos = find_marker(data, start + 1, body_end);
            continue;
        }
        if row_len_usize > body_end - start {
            stats.rejected_rows += 1;
            stats.resyncs += 1;
            push_error(
                &mut errors,
                &mut stats,
                options.max_errors,
                DecodeError::at(
                    start,
                    start + 4,
                    ErrorKind::BadRowLength {
                        value: row_len,
                        available: body_end - start,
                    },
                ),
            );
            pos = find_marker(data, start + 1, body_end);
            continue;
        }
        let end = start + row_len_usize;

        let expected_guard = guard32(unsafe { bytes_unchecked(data, start, 28) });
        let actual_guard = unsafe { u32_unchecked(data, start + 28) };
        if expected_guard != actual_guard {
            stats.rejected_rows += 1;
            stats.resyncs += 1;
            push_error(
                &mut errors,
                &mut stats,
                options.max_errors,
                DecodeError::at(
                    start,
                    start + 28,
                    ErrorKind::BadRowGuard {
                        expected: expected_guard,
                        actual: actual_guard,
                    },
                ),
            );
            pos = find_marker(data, start + 1, body_end);
            continue;
        }

        let payload_len = unsafe { u32_unchecked(data, start + 24) };
        if row_len as usize != ROW_HEADER_LEN + payload_len as usize + ROW_TRAILER_LEN {
            stats.rejected_rows += 1;
            push_error(
                &mut errors,
                &mut stats,
                options.max_errors,
                DecodeError::at(
                    start,
                    start + 24,
                    ErrorKind::PayloadLengthMismatch {
                        row_len,
                        payload_len,
                    },
                ),
            );
            pos = end;
            continue;
        }
        let sequence = unsafe { u64_unchecked(data, start + 16) };
        let trailer_start = end - ROW_TRAILER_LEN;
        let trailer = unsafe { u32_unchecked(data, trailer_start) };
        if trailer != ROW_TRAILER_WORD {
            let found = four_at(data, trailer_start);
            stats.rejected_rows += 1;
            stats.resyncs += 1;
            push_error(
                &mut errors,
                &mut stats,
                options.max_errors,
                DecodeError::at(
                    trailer_start,
                    trailer_start,
                    ErrorKind::BadTrailer { found },
                ),
            );
            pos = find_marker(data, start + 1, body_end);
            continue;
        }
        let actual_closure = unsafe { u32_unchecked(data, end - 4) };
        let expected_closure = closure_code(row_len, sequence, actual_guard);
        if actual_closure != expected_closure {
            stats.rejected_rows += 1;
            stats.resyncs += 1;
            push_error(
                &mut errors,
                &mut stats,
                options.max_errors,
                DecodeError::at(
                    end - 4,
                    end - 4,
                    ErrorKind::BadClosure {
                        expected: expected_closure,
                        actual: actual_closure,
                    },
                ),
            );
            pos = find_marker(data, start + 1, body_end);
            continue;
        }

        let routing = unsafe { u32_unchecked(data, start + 8) };
        let channel_id = routing as u16;
        let priority = (routing >> 16) as u8;
        let state_raw = (routing >> 24) as u8;
        let state = ChannelState::from_raw(state_raw);
        let control = unsafe { u32_unchecked(data, start + 12) };
        let semantic_error = if channel_id == 0 || channel_id > header.channel_limit {
            Some((
                start + 8,
                ErrorKind::BadChannelId {
                    value: channel_id,
                    limit: header.channel_limit,
                },
            ))
        } else if priority > MAX_PRIORITY {
            Some((start + 10, ErrorKind::BadPriority { value: priority }))
        } else if state.is_none() {
            Some((start + 11, ErrorKind::BadState { value: state_raw }))
        } else if control & 0xff != 0 {
            Some((
                start + 12,
                ErrorKind::BadFlags {
                    value: control as u8,
                },
            ))
        } else if control & 0xffff_ff00 != 0 {
            Some((start + 13, ErrorKind::BadReserved))
        } else if matches!(last_sequence, Some(previous) if sequence <= previous) {
            Some((
                start + 16,
                ErrorKind::SequenceNotIncreasing {
                    previous: last_sequence.unwrap(),
                    value: sequence,
                },
            ))
        } else if unsafe { *terminals.get_unchecked(channel_id as usize) } {
            Some((start + 11, ErrorKind::MessageAfterTerminal { channel_id }))
        } else {
            None
        };
        if let Some((field_offset, kind)) = semantic_error {
            stats.rejected_rows += 1;
            push_error(
                &mut errors,
                &mut stats,
                options.max_errors,
                DecodeError::at(start, field_offset, kind).with_sequence(sequence),
            );
            pos = end;
            continue;
        }

        let state = state.unwrap();
        let channel_index = unsafe { *channel_slots.get_unchecked(channel_id as usize) };
        let channel_index = if channel_index == u32::MAX {
            let index = channels.len() as u32;
            channels.push(Channel {
                id: channel_id,
                priority,
                state,
                messages: Vec::new(),
            });
            unsafe {
                *channel_slots.get_unchecked_mut(channel_id as usize) = index;
            }
            index
        } else {
            channel_index
        };
        let message_index = messages.len();
        channels[channel_index as usize].state = state;
        channels[channel_index as usize]
            .messages
            .push(message_index);
        messages.push(Message {
            channel_id,
            priority,
            state,
            sequence,
            offset: start as u64,
            payload: unsafe {
                bytes_unchecked(
                    data,
                    start + ROW_HEADER_LEN,
                    end - ROW_TRAILER_LEN - start - ROW_HEADER_LEN,
                )
            },
        });
        unsafe {
            *terminals.get_unchecked_mut(channel_id as usize) = state == ChannelState::Terminated;
        }
        last_sequence = Some(sequence);
        stats.accepted_rows += 1;
        pos = end;
    }

    if stats.accepted_rows < header.row_count as u64 {
        let accepted = stats.accepted_rows;
        push_error(
            &mut errors,
            &mut stats,
            options.max_errors,
            DecodeError::at(
                pos,
                pos,
                ErrorKind::MissingRows {
                    declared: header.row_count,
                    accepted,
                },
            ),
        );
    }

    Ok(Decoded {
        header,
        channels,
        messages,
        errors,
        stats,
    })
}
