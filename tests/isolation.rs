mod common;

use common::{put_u32, reseal_header, reseal_row, row_starts};
use muxchan::{ChannelState, ErrorKind, Row, decode, encode};

const PAYLOADS: [&[u8]; 4] = [&[0x10; 7], &[0x20; 9], &[0x30; 11], &[0x40; 13]];

fn table() -> Vec<u8> {
    let rows = [
        row(1, 1, false, PAYLOADS[0]),
        row(2, 2, false, PAYLOADS[1]),
        row(3, 3, false, PAYLOADS[2]),
        row(4, 4, false, PAYLOADS[3]),
    ];
    encode(4, &rows).unwrap()
}

fn row(id: u16, priority: u8, terminated: bool, payload: &'static [u8]) -> Row<'static> {
    Row {
        channel_id: id,
        priority,
        state: if terminated {
            ChannelState::Terminated
        } else {
            ChannelState::Open
        },
        payload,
    }
}

#[derive(Clone, Copy, Debug)]
enum Corruption {
    Marker,
    Priority,
    State,
    ChannelZero,
    Flags,
    Reserved,
    Guard,
    Trailer,
    Closure,
    HugeLength,
    OverlapNext,
    DuplicateSequence,
}

fn corrupt(data: &mut [u8], start: usize, corruption: Corruption) {
    match corruption {
        Corruption::Marker => data[start] ^= 0xff,
        Corruption::Priority => {
            data[start + 10] = 8;
            reseal_row(data, start);
        }
        Corruption::State => {
            data[start + 11] = 9;
            reseal_row(data, start);
        }
        Corruption::ChannelZero => {
            data[start + 8..start + 10].copy_from_slice(&0u16.to_le_bytes());
            reseal_row(data, start);
        }
        Corruption::Flags => {
            data[start + 12] = 1;
            reseal_row(data, start);
        }
        Corruption::Reserved => {
            data[start + 14] = 1;
            reseal_row(data, start);
        }
        Corruption::Guard => data[start + 28] ^= 1,
        Corruption::Trailer => {
            let row_len = u32::from_le_bytes(data[start + 4..start + 8].try_into().unwrap());
            data[start + row_len as usize - 8] ^= 0xff;
        }
        Corruption::Closure => {
            let row_len = u32::from_le_bytes(data[start + 4..start + 8].try_into().unwrap());
            let last = start + row_len as usize - 1;
            data[last] ^= 0xff;
        }
        Corruption::HugeLength => {
            put_u32(data, start + 4, u32::MAX);
        }
        Corruption::OverlapNext => {
            let row_len = u32::from_le_bytes(data[start + 4..start + 8].try_into().unwrap());
            let next = start + row_len as usize;
            let next_len = u32::from_le_bytes(data[next + 4..next + 8].try_into().unwrap());
            let payload_len = u32::from_le_bytes(data[start + 24..start + 28].try_into().unwrap());
            put_u32(data, start + 4, row_len + next_len);
            put_u32(data, start + 24, payload_len + next_len);
            let guard = common::guard32(&data[start..start + 28]);
            put_u32(data, start + 28, guard);
        }
        Corruption::DuplicateSequence => {
            let first_sequence = u64::from_le_bytes(data[48..56].try_into().unwrap());
            data[start + 16..start + 24].copy_from_slice(&first_sequence.to_le_bytes());
            reseal_row(data, start);
        }
    }
}

#[test]
fn every_bad_channel_row_is_isolated_without_losing_health() {
    let cases = [
        (Corruption::Marker, None),
        (Corruption::Priority, Some("priority")),
        (Corruption::State, Some("state")),
        (Corruption::ChannelZero, Some("channel")),
        (Corruption::Flags, Some("flags")),
        (Corruption::Reserved, Some("reserved")),
        (Corruption::Guard, Some("guard")),
        (Corruption::Trailer, Some("trailer")),
        (Corruption::Closure, Some("closure")),
        (Corruption::HugeLength, Some("length")),
        (Corruption::OverlapNext, Some("closure")),
        (Corruption::DuplicateSequence, Some("sequence")),
    ];
    for row_index in 0..PAYLOADS.len() {
        for (case, category) in cases {
            if matches!(case, Corruption::OverlapNext) && row_index + 1 == PAYLOADS.len() {
                continue;
            }
            if matches!(case, Corruption::DuplicateSequence) && row_index == 0 {
                continue;
            }
            let mut data = table();
            let starts = row_starts(&data);
            corrupt(&mut data, starts[row_index], case);
            let decoded = decode(&data).unwrap();
            assert!(
                decoded
                    .errors
                    .iter()
                    .any(
                        |error| category.is_none_or(|name| format!("{:?}", error.kind)
                            .to_lowercase()
                            .contains(name))
                    ),
                "row {} {case:?}: {:?}",
                row_index,
                decoded.errors
            );
            assert_eq!(decoded.stats.rejected_rows, 1, "row {} {case:?}", row_index);
            let expected: Vec<usize> = (0..PAYLOADS.len())
                .filter(|index| *index != row_index)
                .collect();
            assert_eq!(decoded.messages.len(), expected.len());
            assert_eq!(
                decoded
                    .messages
                    .iter()
                    .map(|message| message.channel_id)
                    .collect::<Vec<_>>(),
                expected
                    .iter()
                    .map(|index| *index as u16 + 1)
                    .collect::<Vec<_>>(),
                "row {} {case:?}",
                row_index
            );
            assert_eq!(
                decoded
                    .messages
                    .iter()
                    .map(|message| message.payload)
                    .collect::<Vec<_>>(),
                expected
                    .iter()
                    .map(|index| PAYLOADS[*index])
                    .collect::<Vec<_>>(),
                "row {} {case:?}",
                row_index
            );
            assert!(
                decoded
                    .messages
                    .iter()
                    .all(|message| message.payload != PAYLOADS[row_index]),
                "row {row_index} {case:?}: bad payload leaked"
            );
        }
    }
}

#[test]
fn message_after_termination_is_rejected_but_other_channels_continue() {
    let rows = [
        row(7, 2, false, b"first"),
        row(7, 2, true, b"last"),
        row(9, 1, false, b"other"),
    ];
    let mut data = encode(9, &rows).unwrap();
    let starts = row_starts(&data);
    data[starts[2] + 8..starts[2] + 10].copy_from_slice(&7u16.to_le_bytes());
    reseal_row(&mut data, starts[2]);
    let decoded = decode(&data).unwrap();

    assert_eq!(decoded.messages.len(), 2);
    assert_eq!(decoded.messages[0].payload, b"first");
    assert_eq!(decoded.messages[1].payload, b"last");
    assert_eq!(decoded.channels.len(), 1);
    assert!(decoded.errors.iter().any(|error| matches!(
        error.kind,
        ErrorKind::MessageAfterTerminal { channel_id: 7 }
    )));
}

#[test]
fn fake_marker_inside_payload_does_not_steal_following_messages() {
    let rows = [
        row(1, 0, false, b"noise-MXR1-fake-header-no-length"),
        row(2, 1, false, b"second"),
        row(3, 2, true, b"third"),
    ];
    let mut data = encode(3, &rows).unwrap();
    data[32] ^= 0xff;
    let decoded = decode(&data).unwrap();

    assert_eq!(decoded.messages.len(), 2);
    assert_eq!(decoded.messages[0].channel_id, 2);
    assert_eq!(decoded.messages[0].payload, b"second");
    assert_eq!(decoded.messages[1].channel_id, 3);
    assert_eq!(decoded.messages[1].payload, b"third");
}

#[test]
fn truncation_keeps_all_complete_preceding_messages() {
    let mut data = table();
    data.truncate(data.len() - 11);
    let decoded = decode(&data).unwrap();

    assert_eq!(decoded.messages.len(), 3);
    assert_eq!(decoded.messages[0].payload, PAYLOADS[0]);
    assert_eq!(decoded.messages[1].payload, PAYLOADS[1]);
    assert_eq!(decoded.messages[2].payload, PAYLOADS[2]);
    assert!(
        decoded
            .errors
            .iter()
            .any(|error| matches!(error.kind, ErrorKind::FileLengthMismatch { .. }))
    );
}

#[test]
fn invalid_header_fails_closed() {
    let mut data = table();
    data[0] = 0;
    reseal_header(&mut data);
    assert!(matches!(
        decode(&data),
        Err(error) if matches!(error.kind, ErrorKind::BadHeader { .. })
    ));
    assert!(decode(&data[..31]).is_err());
}
