//! Checked decoding for a binary multiplexed channel table.
//!
//! The format and isolation rules are documented in `docs/FORMAT.md`.

mod decode;
mod format;

pub use decode::{
    Channel, DecodeError, DecodeOptions, Decoded, ErrorKind, Message, Stats, decode,
    decode_with_options,
};
pub use format::{
    CHANNEL_STATE_OPEN, CHANNEL_STATE_TERMINATED, ChannelState, DEFAULT_MAX_MESSAGES, EncodeError,
    Encoder, HEADER_LEN, Header, MAX_PRIORITY, ROW_HEADER_LEN, Row, encode,
};
