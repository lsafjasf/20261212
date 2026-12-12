use asl1::*;

const CHANNELS: u16 = 4;
const FRAMES: u32 = 2048;

fn build(loops: Vec<LoopRecord>) -> SampleTable {
    let frames = (0..CHANNELS as usize)
        .map(|c| {
            (0..FRAMES as usize)
                .map(|f| (((f * 13 + c * 7919) % 19000) as i32 - 9500) as i16)
                .collect::<Vec<i16>>()
        })
        .collect();
    SampleTable {
        total_frames: FRAMES,
        channels: CHANNELS,
        sample_rate: 44100,
        loops,
        frames,
    }
}

fn patch_record(bytes: &mut [u8], loop_index: usize, field: usize, value: u32) {
    let at = 16 + loop_index * RECORD_LEN + field;
    bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
}

#[test]
fn bad_channel_masks_are_pinpointed_at_100_percent() {
    let loops = vec![
        LoopRecord {
            loop_id: 1,
            start_frame: 0,
            end_frame: 10,
            channel_mask: 0b0001,
            play_count: 1,
        },
        LoopRecord {
            loop_id: 2,
            start_frame: 0,
            end_frame: 10,
            channel_mask: 0b10000,
            play_count: 1,
        },
        LoopRecord {
            loop_id: 3,
            start_frame: 0,
            end_frame: 10,
            channel_mask: 0,
            play_count: 1,
        },
        LoopRecord {
            loop_id: 4,
            start_frame: 0,
            end_frame: 10,
            channel_mask: 0b1011,
            play_count: 1,
        },
    ];
    let mut bytes = encode_table(&build(loops));

    // Record 1 has a bit beyond the 4-channel layout, record 2 has no bit.
    let (table, errs) =
        parse_table_lenient(&bytes).expect("frame structure is still parseable");
    assert_eq!(errs.len(), 2, "every bad mask localised, good ones kept");
    let bad_idx: Vec<usize> = errs
        .iter()
        .map(|e| match e.kind {
            ErrorKind::BadChannelMask { loop_index } => loop_index,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(bad_idx, vec![1, 2]);
    for e in &errs {
        let i = match e.kind {
            ErrorKind::BadChannelMask { loop_index } => loop_index,
            _ => unreachable!(),
        };
        assert_eq!(e.offset, 16 + i * RECORD_LEN + 12);
    }

    // Strict loader refuses with the first pinpointed mask error.
    let fatal = parse_table(&bytes).expect_err("mask outside layout is fatal");
    assert!(matches!(fatal.kind, ErrorKind::BadChannelMask { loop_index: 1 }));

    // Every corrupt loop renders silence on every channel; no healthy
    // channel's frames are touched.
    let rendered = render_loops(&table);
    for (i, pb) in rendered.iter().enumerate() {
        if bad_idx.contains(&i) {
            assert!(!pb.valid);
            assert_eq!(pb.channels.len(), CHANNELS as usize);
            for ch in &pb.channels {
                let v = ch.as_ref().expect("invalid loops emit explicit zero buffers");
                assert!(v.iter().all(|&x| x == 0), "invalid loop output must be zero");
            }
        } else {
            assert!(pb.valid);
        }
    }

    // Determinism: identical stream always yields identical offsets.
    let (_, errs2) = parse_table_lenient(&bytes).unwrap();
    assert_eq!(
        errs.iter().map(|e| e.offset).collect::<Vec<_>>(),
        errs2.iter().map(|e| e.offset).collect::<Vec<_>>()
    );

    // Corrupting a record field changes exactly that record's verdict.
    patch_record(&mut bytes, 0, 12, 1u32 << 31);
    let (_, errs3) = parse_table_lenient(&bytes).unwrap();
    let idx3: Vec<usize> = errs3
        .iter()
        .filter_map(|e| match e.kind {
            ErrorKind::BadChannelMask { loop_index } => Some(loop_index),
            _ => None,
        })
        .collect();
    assert_eq!(idx3, vec![0, 1, 2]);
}

#[test]
fn truncated_tail_and_frame_count_cannot_cross_channels() {
    let loops = vec![LoopRecord {
        loop_id: 1,
        start_frame: 0,
        end_frame: 16,
        channel_mask: 0b1111,
        play_count: 1,
    }];
    let bytes = encode_table(&build(loops));

    // Drop the final sample of the last channel block.
    let cut = &bytes[..bytes.len() - 2];
    let e = parse_table(cut).expect_err("truncated tail must be rejected");
    assert_eq!(e.kind, ErrorKind::TruncatedAudio);
    let audio_start = 16 + RECORD_LEN;
    assert_eq!(
        e.offset,
        audio_start + (CHANNELS as usize - 1) * FRAMES as usize * 2
    );

    // Cut inside an early block: detection point is the first missing
    // sample of that block, before any cross-channel smear can happen.
    let mid = audio_start + FRAMES as usize * 2 + 37 * 2;
    let e2 = parse_table(&bytes[..mid]).expect_err("mid-stream truncation");
    assert_eq!(e2.kind, ErrorKind::TruncatedAudio);
    assert_eq!(e2.offset, audio_start + FRAMES as usize * 2);

    // A header-declared frame count smaller than the real audio is also
    // caught via the trailing-byte frame-count cross check.
    let mut shrunken = bytes.clone();
    shrunken[4..8].copy_from_slice(&(FRAMES - 1).to_le_bytes());
    let e3 = parse_table(&shrunken).expect_err("frame count mismatch");
    assert_eq!(e3.kind, ErrorKind::FrameCountMismatch);

    // Bad magic and truncated headers.
    let mut bad_magic = bytes.clone();
    bad_magic[0] = b'X';
    assert_eq!(parse_table(&bad_magic).unwrap_err().kind, ErrorKind::BadMagic);
    assert_eq!(
        parse_table(&bytes[..10]).unwrap_err().kind,
        ErrorKind::TruncatedHeader
    );
    assert_eq!(
        parse_table(&bytes[..16 + 4]).unwrap_err().kind,
        ErrorKind::TruncatedLoopTable
    );
}

#[test]
fn channel_isolation_holds_under_partial_masks() {
    let loops = vec![
        LoopRecord {
            loop_id: 1,
            start_frame: 10,
            end_frame: 20,
            channel_mask: 0b0001,
            play_count: 4,
        },
        LoopRecord {
            loop_id: 2,
            start_frame: 10,
            end_frame: 20,
            channel_mask: 0b1000,
            play_count: 4,
        },
    ];
    let table = build(loops);
    let bytes = encode_table(&table);
    let got = parse_table(&bytes).unwrap();
    let rendered = render_loops(&got);

    let pb0 = &rendered[0];
    assert!(pb0.channels[0].is_some());
    for c in 1..4 {
        assert!(pb0.channels[c].is_none(), "channel {c} must not be touched");
    }
    let pb1 = &rendered[1];
    assert!(pb1.channels[3].is_some());
    for c in 0..3 {
        assert!(pb1.channels[c].is_none());
    }
    // The rendered channel-0 data never contains another channel's values.
    let out = pb0.channels[0].as_ref().unwrap();
    for (pos, &v) in out.iter().enumerate() {
        let expect = table.frames[0][10 + pos % 10];
        assert_eq!(v, expect);
    }
    // Distinct source channels have distinct samples, proving no bleed.
    for pos in 0..10 {
        let v0 = table.frames[0][10 + pos];
        for other in 1..CHANNELS as usize {
            assert_ne!(v0, table.frames[other][10 + pos]);
        }
    }
}

#[test]
fn reserved_word_and_infinite_play_count_rules() {
    let loops = vec![LoopRecord {
        loop_id: 7,
        start_frame: 0,
        end_frame: 8,
        channel_mask: 0b0011,
        play_count: 0,
    }];
    let mut bytes = encode_table(&build(loops));

    // play_count 0 means infinite in the format; the player bounds it to
    // one pass rather than looping forever.
    let table = parse_table(&bytes).unwrap();
    let rendered = render_loops(&table);
    assert!(rendered[0].valid);
    let out = rendered[0].channels[0].as_ref().unwrap();
    assert_eq!(out.len(), 8);

    // A nonzero reserved word is a structural error at its exact offset.
    let at = 16 + 20;
    bytes[at..at + 4].copy_from_slice(&42u32.to_le_bytes());
    let e = parse_table(&bytes).unwrap_err();
    assert_eq!(e.kind, ErrorKind::ReservedNonZero);
    assert_eq!(e.offset, at);
}
