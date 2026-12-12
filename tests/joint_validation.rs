use asl1::*;

const CHANNELS: u16 = 4;
const FRAMES: u32 = 4096;

fn sample(c: usize, f: usize) -> i16 {
    ((f as i32 * 7 + c as i32 * 1009) % 20000 - 10000) as i16
}

fn block(c: usize, frames: u32) -> Vec<i16> {
    (0..frames as usize).map(|f| sample(c, f)).collect()
}

fn healthy_loops() -> Vec<LoopRecord> {
    vec![
        LoopRecord {
            loop_id: 1,
            start_frame: 0,
            end_frame: 128,
            channel_mask: 0b0001,
            play_count: 3,
        },
        LoopRecord {
            loop_id: 2,
            start_frame: 100,
            end_frame: 200,
            channel_mask: 0b0110,
            play_count: 2,
        },
        LoopRecord {
            loop_id: 3,
            start_frame: 1000,
            end_frame: FRAMES,
            channel_mask: 0b1111,
            play_count: 1,
        },
    ]
}

fn build(loops: Vec<LoopRecord>) -> SampleTable {
    SampleTable {
        total_frames: FRAMES,
        channels: CHANNELS,
        sample_rate: 48000,
        loops,
        frames: (0..CHANNELS as usize).map(|c| block(c, FRAMES)).collect(),
    }
}

fn all_zero(v: &[i16]) -> bool {
    v.iter().all(|&x| x == 0)
}

#[test]
fn healthy_loops_fully_restored_frame_by_frame() {
    let t = build(healthy_loops());
    let bytes = encode_table(&t);
    let got = parse_table(&bytes).expect("healthy table must parse");
    assert_eq!(got.loops, t.loops);
    assert_eq!(got.frames.len(), CHANNELS as usize);
    for c in 0..CHANNELS as usize {
        assert_eq!(got.frames[c].len(), FRAMES as usize);
        for f in 0..FRAMES as usize {
            assert_eq!(got.frames[c][f], sample(c, f), "frame drift at {c}:{f}");
        }
    }

    let rendered = render_loops(&got);
    assert_eq!(rendered.len(), t.loops.len());
    for (pb, l) in rendered.iter().zip(t.loops.iter()) {
        assert!(pb.valid, "loop {} must be valid", l.loop_id);
        let span = (l.end_frame - l.start_frame) as usize;
        let repeats = l.play_count as usize;
        for c in 0..CHANNELS as usize {
            if l.channel_mask & (1 << c) == 0 {
                assert!(pb.channels[c].is_none(), "unmasked channel must stay empty");
                continue;
            }
            let out = pb.channels[c].as_ref().expect("masked channel rendered");
            assert_eq!(out.len(), span * repeats);
            for (pos, &v) in out.iter().enumerate() {
                let src_f = l.start_frame as usize + pos % span;
                assert_eq!(v, sample(c, src_f), "loop sample mismatch");
            }
        }
    }
}

#[test]
fn out_of_bounds_loops_render_zero_and_never_pollute() {
    let mut loops = healthy_loops();
    loops.push(LoopRecord {
        loop_id: 9,
        start_frame: 100,
        end_frame: FRAMES + 50,
        channel_mask: 0b0001,
        play_count: 2,
    });
    loops.push(LoopRecord {
        loop_id: 10,
        start_frame: 300,
        end_frame: 300,
        channel_mask: 0b0010,
        play_count: 2,
    });
    let bytes = encode_table(&build(loops));

    // Strict loader rejects the whole table at the first bad record.
    let e = parse_table(&bytes).expect_err("OOB loops must be rejected");
    assert!(matches!(e.kind, ErrorKind::LoopOutOfBounds { .. }));

    // Lenient loader keeps healthy data; the bad loops render silence.
    let (table, errs) = parse_table_lenient(&bytes).expect("structure is intact");
    let oob: Vec<usize> = errs
        .iter()
        .filter_map(|e| match e.kind {
            ErrorKind::LoopOutOfBounds { loop_index } => Some(loop_index),
            _ => None,
        })
        .collect();
    assert_eq!(oob, vec![3, 4]);

    let rendered = render_loops(&table);
    for (i, pb) in rendered.iter().enumerate() {
        if oob.contains(&i) {
            assert!(!pb.valid);
            for ch in &pb.channels {
                match ch {
                    None => {}
                    Some(v) => assert!(all_zero(v), "rejected loop must emit only zeros"),
                }
            }
        } else {
            assert!(pb.valid, "healthy loop must survive");
        }
    }
}
