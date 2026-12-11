mod common;

use muxchan::{ChannelState, Row, decode, encode};

fn spec(id: u16, priority: u8, terminated: bool, payload: &'static [u8]) -> Row<'static> {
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

#[test]
fn healthy_table_restores_exactly() {
    let rows = [
        spec(7, 1, false, b"alpha"),
        spec(2, 7, false, b"beta"),
        spec(7, 1, true, b"omega"),
        spec(9, 0, false, b"tail"),
    ];
    let data = encode(9, &rows).unwrap();
    let decoded = decode(&data).unwrap();

    assert!(decoded.errors.is_empty(), "{:?}", decoded.errors);
    assert_eq!(decoded.messages.len(), rows.len());
    assert_eq!(decoded.channels.len(), 3);
    for (message, row) in decoded.messages.iter().zip(rows.iter()) {
        assert_eq!(message.channel_id, row.channel_id);
        assert_eq!(message.priority, row.priority);
        assert_eq!(message.state, row.state);
        assert_eq!(message.payload, row.payload);
    }
    assert_eq!(decoded.channels[0].id, 7);
    assert_eq!(decoded.channels[0].messages, vec![0, 2]);
    assert_eq!(decoded.channels[0].state, ChannelState::Terminated);
    assert_eq!(decoded.channels[1].id, 2);
    assert_eq!(decoded.channels[1].messages, vec![1]);
    assert_eq!(decoded.channels[2].id, 9);
    assert_eq!(decoded.channels[2].messages, vec![3]);
}

#[test]
fn repeated_channel_number_never_aliases_another_channel() {
    let rows = [
        spec(5, 3, false, b"one"),
        spec(8, 2, false, b"other"),
        spec(5, 3, false, b"two"),
        spec(8, 2, false, b"last-other"),
        spec(5, 3, true, b"three"),
    ];
    let data = encode(8, &rows).unwrap();
    let decoded = decode(&data).unwrap();

    assert!(decoded.errors.is_empty());
    assert_eq!(decoded.channels.len(), 2);
    assert_eq!(decoded.channels[0].id, 5);
    assert_eq!(decoded.channels[0].messages, vec![0, 2, 4]);
    assert_eq!(decoded.channels[1].id, 8);
    assert_eq!(decoded.channels[1].messages, vec![1, 3]);
    assert_eq!(decoded.messages[2].payload, b"two");
    assert_eq!(decoded.messages[3].payload, b"last-other");
}

#[test]
fn randomized_healthy_tables_round_trip() {
    let mut seed = 0x4d59_5df4_d0f3_3173u64;
    for _case in 0..200 {
        let row_count = (next(&mut seed) % 48 + 1) as usize;
        let mut payloads = Vec::with_capacity(row_count);
        for _ in 0..row_count {
            let len = (next(&mut seed) % 40) as usize;
            let mut payload = vec![0u8; len];
            for byte in &mut payload {
                *byte = next(&mut seed) as u8;
            }
            payloads.push(payload);
        }
        let mut live: Vec<u16> = (1..=12).collect();
        let mut rows = Vec::with_capacity(row_count);
        for payload in &payloads {
            if live.is_empty() {
                break;
            }
            let live_index = (next(&mut seed) as usize) % live.len();
            let id = live[live_index];
            let priority = (next(&mut seed) % 8) as u8;
            let terminated = live.len() > 1 && next(&mut seed).is_multiple_of(5);
            if terminated {
                live.swap_remove(live_index);
            }
            rows.push(Row {
                channel_id: id,
                priority,
                state: if terminated {
                    ChannelState::Terminated
                } else {
                    ChannelState::Open
                },
                payload,
            });
        }
        let data = encode(12, &rows).unwrap();
        let decoded = decode(&data).unwrap();
        assert!(
            decoded.errors.is_empty(),
            "case {_case}: {:?}",
            decoded.errors
        );
        assert_eq!(decoded.messages.len(), rows.len());
        for (message, row) in decoded.messages.iter().zip(rows.iter()) {
            assert_eq!(message.channel_id, row.channel_id);
            assert_eq!(message.priority, row.priority);
            assert_eq!(message.state, row.state);
            assert_eq!(message.payload, row.payload);
        }
    }
}

fn next(seed: &mut u64) -> u64 {
    *seed = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *seed
}
