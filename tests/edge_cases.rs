use asl1::*;

fn table_with(channels: u16, frames: u32, loops: Vec<LoopRecord>) -> SampleTable {
    let blocks = (0..channels as usize)
        .map(|c| (0..frames as usize).map(|f| (c * 1000 + f) as i16).collect())
        .collect();
    SampleTable {
        total_frames: frames,
        channels,
        sample_rate: 48000,
        loops,
        frames: blocks,
    }
}

#[test]
fn loop_touching_last_frame_is_valid_and_restored() {
    let loops = vec![LoopRecord {
        loop_id: 1,
        start_frame: 15,
        end_frame: 32,
        channel_mask: 0b101,
        play_count: 1,
    }];
    let t = table_with(3, 32, loops);
    let bytes = encode_table(&t);
    let got = parse_table(&bytes).unwrap();
    let rendered = render_loops(&got);
    assert!(rendered[0].valid);
    let out = rendered[0].channels[2].as_ref().unwrap();
    assert_eq!(out.len(), 17);
    for (pos, &v) in out.iter().enumerate() {
        assert_eq!(v, t.frames[2][15 + pos]);
    }
    assert!(rendered[0].channels[1].is_none());
}

#[test]
fn full_32_channel_mask_is_legal() {
    let loops = vec![LoopRecord {
        loop_id: 1,
        start_frame: 0,
        end_frame: 4,
        channel_mask: u32::MAX,
        play_count: 1,
    }];
    let t = table_with(32, 8, loops);
    let bytes = encode_table(&t);
    let got = parse_table(&bytes).unwrap();
    let rendered = render_loops(&got);
    assert!(rendered[0].valid);
    for c in 0..32 {
        assert!(rendered[0].channels[c].is_some());
    }

    // 33 channels exceed the format cap: forge the header field directly.
    let mut bad = encode_table(&t);
    bad[8..10].copy_from_slice(&33u16.to_le_bytes());
    assert_eq!(
        parse_table(&bad).unwrap_err().kind,
        ErrorKind::BadChannelCount
    );
    // Zero channels are likewise rejected.
    bad[8..10].copy_from_slice(&0u16.to_le_bytes());
    assert_eq!(
        parse_table(&bad).unwrap_err().kind,
        ErrorKind::BadChannelCount
    );
}

#[test]
fn zero_span_invalid_loop_emits_empty_zero_buffers() {
    let loops = vec![
        LoopRecord {
            loop_id: 1,
            start_frame: 0,
            end_frame: 0,
            channel_mask: 0b1,
            play_count: 2,
        },
        LoopRecord {
            loop_id: 2,
            start_frame: 5,
            end_frame: 6,
            channel_mask: 0b1,
            play_count: 2,
        },
    ];
    let t = table_with(2, 16, loops);
    let bytes = encode_table(&t);
    let (table, errs) = parse_table_lenient(&bytes).unwrap();
    assert_eq!(errs.len(), 1);
    assert!(matches!(
        errs[0].kind,
        ErrorKind::LoopOutOfBounds { loop_index: 0 }
    ));
    let rendered = render_loops(&table);
    assert!(!rendered[0].valid);
    for ch in &rendered[0].channels {
        assert!(ch.as_ref().unwrap().is_empty());
    }
    // The healthy second loop still renders exact frames.
    assert!(rendered[1].valid);
    let out = rendered[1].channels[0].as_ref().unwrap();
    assert_eq!(out, &[t.frames[0][5], t.frames[0][5]]);
}

#[test]
fn repeated_playback_wraps_around_segment() {
    let loops = vec![LoopRecord {
        loop_id: 1,
        start_frame: 2,
        end_frame: 5,
        channel_mask: 0b1,
        play_count: 4,
    }];
    let t = table_with(1, 8, loops);
    let bytes = encode_table(&t);
    let got = parse_table(&bytes).unwrap();
    let out = render_loops(&got)[0].channels[0].take().unwrap();
    let mut expect = Vec::with_capacity(12);
    for _ in 0..4 {
        for f in 2..5 {
            expect.push(t.frames[0][f]);
        }
    }
    assert_eq!(out.len(), 12);
    for (pos, &v) in out.iter().enumerate() {
        assert_eq!(v, t.frames[0][2 + pos % 3]);
    }
    assert_eq!(out, expect);
}
