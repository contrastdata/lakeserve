#![expect(clippy::unwrap_used)]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::frame::{self, FrameHeader, KIND_ARROW_IPC};
use super::*;
use crate::fs::LocalFs;
use crate::testing::{Op, SimFs, World};

fn payload(sequence: u64, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (sequence as usize * 31 + i) as u8)
        .collect()
}

/// Writes one group of frames whose payloads have the given lengths.
fn write(journal: &mut Journal, lens: &[usize], sync: bool) -> Vec<FrameRef> {
    let first = journal.next_sequence();
    let payloads: Vec<Vec<u8>> = lens
        .iter()
        .enumerate()
        .map(|(i, &len)| payload(first + i as u64, len))
        .collect();
    let frames: Vec<(&[u8], u32)> = payloads.iter().map(|p| (p.as_slice(), 1)).collect();
    journal.write_group(&frames, sync).unwrap()
}

fn sim() -> (SimFs, Arc<dyn FileSystem>, PathBuf) {
    let fs = SimFs::new(World::new(), 7);
    (fs.clone(), Arc::new(fs), PathBuf::from("/ingest/t"))
}

fn sequences(frames: &[FrameRef]) -> Vec<u64> {
    frames.iter().map(|frame| frame.sequence).collect()
}

/// Checks that every frame reads back as the payload its sequence was written with.
fn assert_payloads(fs: &dyn FileSystem, dir: &Path, frames: &[FrameRef]) {
    for frame in frames {
        assert_eq!(
            read_payload(fs, dir, frame).unwrap(),
            payload(frame.sequence, frame.payload_len as usize),
            "sequence {}",
            frame.sequence
        );
    }
}

#[test]
fn frames_survive_a_reopen_on_local_files() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("ingest").join("t");
    let fs: Arc<dyn FileSystem> = Arc::new(LocalFs);
    // A frame of 100 payload bytes takes 136: two fit a segment of 300.
    let (mut journal, recovery) = Journal::open(Arc::clone(&fs), dir.clone(), 300, 0).unwrap();
    assert_eq!(recovery, Recovery::default());
    assert_eq!(journal.next_sequence(), 1);
    let mut written = Vec::new();
    for _ in 0..5 {
        written.extend(write(&mut journal, &[100, 100], true));
    }
    assert_eq!(sequences(&written), (1..=10).collect::<Vec<_>>());
    assert_eq!(journal.segment_count(), 5);
    assert_eq!(journal.bytes(), 10 * 136);
    assert_eq!(journal.synced_through(), 10);
    assert!(!journal.is_dirty());
    assert_payloads(fs.as_ref(), &dir, &written);
    drop(journal);

    let (journal, recovery) = Journal::open(Arc::clone(&fs), dir.clone(), 300, 0).unwrap();
    assert_eq!(recovery.frames, written);
    assert_eq!(
        (recovery.truncated_bytes, recovery.deleted_segments),
        (0, 0)
    );
    assert_eq!(journal.next_sequence(), 11);
    drop(journal);

    // Segments 1-2 and 3-4 are wholly committed at 5: they go, unread.
    let (journal, recovery) = Journal::open(Arc::clone(&fs), dir.clone(), 300, 5).unwrap();
    assert_eq!(sequences(&recovery.frames), [6, 7, 8, 9, 10]);
    assert_eq!(recovery.deleted_segments, 2);
    assert_eq!(journal.segment_count(), 3);
    assert_payloads(fs.as_ref(), &dir, &recovery.frames);
    let names: Vec<String> = {
        let mut names: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    };
    assert_eq!(
        names,
        [
            "00000000000000000005.seg",
            "00000000000000000007.seg",
            "00000000000000000009.seg"
        ]
    );
}

#[test]
fn a_torn_tail_is_cut_on_local_files() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("t");
    let fs: Arc<dyn FileSystem> = Arc::new(LocalFs);
    let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 1 << 20, 0).unwrap();
    let written = write(&mut journal, &[50, 60, 70], true);
    drop(journal);
    let path = segment_path(&dir, 1);
    let whole = std::fs::read(&path).unwrap();
    std::fs::write(&path, &whole[..whole.len() - 10]).unwrap();

    let (mut journal, recovery) = Journal::open(Arc::clone(&fs), dir.clone(), 1 << 20, 0).unwrap();
    assert_eq!(recovery.frames, written[..2]);
    assert_eq!(recovery.truncated_bytes, (HEADER_LEN + 70 - 10) as u64);
    assert_eq!(std::fs::metadata(&path).unwrap().len(), written[2].offset);
    // The sequence of the torn frame is given again.
    assert_eq!(sequences(&write(&mut journal, &[5], true)), [3]);
    drop(journal);
    let (_, recovery) = Journal::open(fs, dir, 1 << 20, 0).unwrap();
    assert_eq!(sequences(&recovery.frames), [1, 2, 3]);
    assert_eq!(recovery.truncated_bytes, 0);
}

#[test]
fn a_frame_larger_than_a_segment_has_one_to_itself() {
    let (_, fs, dir) = sim();
    let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 200, 0).unwrap();
    let written = write(&mut journal, &[10, 500, 10, 10], true);
    assert_eq!(
        written
            .iter()
            .map(|f| (f.segment, f.offset))
            .collect::<Vec<_>>(),
        [(1, 0), (2, 0), (3, 0), (3, 46)]
    );
    assert_payloads(fs.as_ref(), &dir, &written);
    let (_, recovery) = Journal::open(fs, dir, 200, 0).unwrap();
    assert_eq!(recovery.frames, written);
}

#[test]
fn trim_deletes_the_segments_that_are_wholly_committed() {
    let (sim, fs, dir) = sim();
    let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 300, 0).unwrap();
    for _ in 0..3 {
        write(&mut journal, &[100, 100], true);
    }
    assert!(!journal.has_trimmable(1));
    assert_eq!(journal.trim(1).unwrap(), 0);
    assert!(journal.has_trimmable(2));
    assert_eq!(journal.trim(3).unwrap(), 1);
    assert_eq!(journal.segment_count(), 2);
    // The open segment stays, also when all of it is committed.
    assert_eq!(journal.trim(6).unwrap(), 1);
    assert_eq!(journal.segment_count(), 1);
    assert_eq!(sim.files(&dir).len(), 1);
    assert_eq!(journal.bytes(), 2 * 136);
    assert_eq!(sequences(&write(&mut journal, &[100], true)), [7]);
    assert_eq!(journal.segment_count(), 2);
    let counters = journal.take_counters();
    assert_eq!(
        (counters.segments_created, counters.segments_deleted),
        (4, 2)
    );
}

/// A journal of three segments of two frames and a last one of three, every frame its own
/// synced group. Returns the frames and the files.
fn small_journal(
    fs: &Arc<dyn FileSystem>,
    sim: &SimFs,
    dir: &Path,
) -> (Vec<FrameRef>, Vec<(PathBuf, Vec<u8>)>) {
    // Frames of 46 to 51 bytes go two to a segment of 130, the last three of 37 to 39 together.
    let (mut journal, _) = Journal::open(Arc::clone(fs), dir.to_path_buf(), 130, 0).unwrap();
    let mut written = Vec::new();
    for len in [10, 11, 12, 13, 14, 15] {
        written.extend(write(&mut journal, &[len], true));
    }
    for len in [1, 2, 3] {
        written.extend(write(&mut journal, &[len], true));
    }
    let files = sim.files(dir);
    assert_eq!(files.len(), 4, "{:?}", written);
    assert_eq!(files[3].1.len(), 3 * HEADER_LEN + 6);
    (written, files)
}

fn restore(sim: &SimFs, files: &[(PathBuf, Vec<u8>)]) {
    for (path, data) in files {
        sim.set_file(path, data.clone());
    }
}

#[test]
fn a_flipped_bit_at_any_offset_is_refused_or_cut_as_a_torn_tail() {
    let (sim, fs, dir) = sim();
    let (written, files) = small_journal(&fs, &sim, &dir);
    let last_frame = written[8];
    let mut refused = 0;
    let mut cut = 0;
    for (index, (path, data)) in files.iter().enumerate() {
        for at in 0..data.len() {
            restore(&sim, &files);
            let mut damaged = data.clone();
            damaged[at] ^= 1 << (at % 8);
            sim.set_file(path, damaged.clone());
            let in_last_frame = index == 3 && at as u64 >= last_frame.offset;
            match Journal::open(Arc::clone(&fs), dir.clone(), 130, 0) {
                Ok((_, recovery)) => {
                    assert!(in_last_frame, "segment {index} byte {at} was accepted");
                    assert_eq!(recovery.frames, written[..8]);
                    assert_eq!(recovery.truncated_bytes, last_frame.stored_bytes());
                    assert_eq!(sim.files(&dir)[3].1.len() as u64, last_frame.offset);
                    assert_payloads(fs.as_ref(), &dir, &recovery.frames);
                    cut += 1;
                }
                Err(JournalError::Corrupt { path: reported, .. }) => {
                    assert!(!in_last_frame, "segment {index} byte {at} was refused");
                    assert_eq!(&reported, path);
                    let now = sim.files(&dir);
                    assert_eq!(now[index].1, damaged, "a refusal changed the segment");
                    assert_eq!(now.len(), 4);
                    refused += 1;
                }
                Err(other) => unreachable!("segment {index} byte {at}: {other}"),
            }
        }
    }
    assert_eq!(cut, last_frame.stored_bytes());
    assert_eq!(
        refused + cut,
        files.iter().map(|(_, data)| data.len() as u64).sum::<u64>()
    );
}

#[test]
fn a_cut_at_any_offset_loses_only_the_frames_it_reaches() {
    let (sim, fs, dir) = sim();
    let (written, files) = small_journal(&fs, &sim, &dir);
    for (index, (path, data)) in files.iter().enumerate() {
        for len in 0..data.len() {
            restore(&sim, &files);
            sim.set_file(path, data[..len].to_vec());
            let opened = Journal::open(Arc::clone(&fs), dir.clone(), 130, 0);
            if index < 3 {
                // A segment before the last was synced whole: a shorter one is damage.
                assert!(
                    matches!(opened, Err(JournalError::Corrupt { .. })),
                    "segment {index} cut to {len}"
                );
                continue;
            }
            let (mut journal, recovery) = opened.unwrap();
            let whole: Vec<FrameRef> = written
                .iter()
                .copied()
                .filter(|f| f.segment < 7 || f.offset + f.stored_bytes() <= len as u64)
                .collect();
            assert_eq!(recovery.frames, whole, "cut to {len}");
            let kept = whole.last().map_or(0, |f| {
                if f.segment == 7 {
                    f.offset + f.stored_bytes()
                } else {
                    0
                }
            });
            assert_eq!(recovery.truncated_bytes, len as u64 - kept);
            assert_eq!(sim.files(&dir)[3].1.len() as u64, kept);
            let next = whole.last().map_or(1, |f| f.sequence + 1);
            assert_eq!(sequences(&write(&mut journal, &[4], true)), [next]);
        }
    }
}

#[test]
fn damage_within_the_last_group_is_a_torn_write_even_when_later_frames_of_it_survived() {
    let (sim, fs, dir) = sim();
    let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 1 << 20, 0).unwrap();
    let synced = write(&mut journal, &[20, 20], true);
    // One group: none of its frames records a sync of another.
    let group = write(&mut journal, &[20, 20, 20], true);
    drop(journal);
    let path = segment_path(&dir, 1);
    let whole = sim.read(&path).unwrap();
    let mut damaged = whole.clone();
    let at = group[0].offset as usize;
    damaged[at + HEADER_LEN..at + HEADER_LEN + 20].fill(0);
    sim.set_file(&path, damaged);
    let (_, recovery) = Journal::open(Arc::clone(&fs), dir.clone(), 1 << 20, 0).unwrap();
    assert_eq!(recovery.frames, synced);
    assert_eq!(recovery.truncated_bytes, 3 * 56);
    assert_eq!(recovery.discarded_frames, 2);

    // The same damage one group earlier is before frames written after its sync: refused.
    let mut damaged = whole;
    damaged[synced[1].offset as usize + HEADER_LEN] ^= 1;
    sim.set_file(&path, damaged);
    let error = Journal::open(fs, dir, 1 << 20, 0).err().unwrap();
    assert!(
        error
            .to_string()
            .contains("was written when sequence 2 was already synced"),
        "{error}"
    );
}

#[test]
fn a_journal_that_starts_above_the_committed_sequence_is_refused() {
    let (sim, fs, dir) = sim();
    let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 300, 0).unwrap();
    for _ in 0..3 {
        write(&mut journal, &[100, 100], true);
    }
    journal.trim(4).unwrap();
    drop(journal);
    let before = sim.files(&dir);
    let error = Journal::open(Arc::clone(&fs), dir.clone(), 300, 2)
        .err()
        .unwrap();
    assert!(
        matches!(
            error,
            JournalError::Behind {
                first: 5,
                committed: 2,
                ..
            }
        ),
        "{error}"
    );
    assert_eq!(sim.files(&dir), before);
    assert!(Journal::open(fs, dir, 300, 4).is_ok());
}

#[test]
fn a_journal_below_the_committed_sequence_restarts_above_it() {
    let (sim, fs, dir) = sim();
    let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 300, 0).unwrap();
    write(&mut journal, &[100, 100, 100], true);
    drop(journal);
    let (mut journal, recovery) = Journal::open(Arc::clone(&fs), dir.clone(), 300, 10).unwrap();
    assert!(recovery.frames.is_empty());
    assert_eq!(recovery.deleted_segments, 2);
    assert!(sim.files(&dir).is_empty());
    assert_eq!(
        (journal.next_sequence(), journal.synced_through()),
        (11, 10)
    );
    assert_eq!(sequences(&write(&mut journal, &[10], true)), [11]);
    drop(journal);
    let (journal, recovery) = Journal::open(Arc::clone(&fs), dir.clone(), 300, 10).unwrap();
    assert_eq!(sequences(&recovery.frames), [11]);
    drop(journal);
    // Committed exactly through the last frame: the journal goes on in its segment.
    let (mut journal, recovery) = Journal::open(fs, dir.clone(), 300, 11).unwrap();
    assert!(recovery.frames.is_empty());
    assert_eq!(recovery.deleted_segments, 0);
    assert_eq!(sequences(&write(&mut journal, &[10], true)), [12]);
    assert_eq!(sim.files(&dir).len(), 1);
}

#[test]
fn a_missing_segment_in_the_middle_is_refused() {
    let (sim, fs, dir) = sim();
    let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 300, 0).unwrap();
    for _ in 0..3 {
        write(&mut journal, &[100, 100], true);
    }
    drop(journal);
    fs.remove_file(&segment_path(&dir, 3)).unwrap();
    fs.sync_dir(&dir).unwrap();
    let before = sim.files(&dir);
    let error = Journal::open(fs, dir.clone(), 300, 0).err().unwrap();
    assert!(
        error.to_string().contains("a segment is missing"),
        "{error}"
    );
    assert_eq!(sim.files(&dir), before);
}

#[test]
fn a_frame_of_a_later_format_is_refused_and_left_alone() {
    let (sim, fs, dir) = sim();
    let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 1 << 20, 0).unwrap();
    write(&mut journal, &[10], true);
    drop(journal);
    let path = segment_path(&dir, 1);
    let mut data = sim.read(&path).unwrap();
    let body = b"from the future";
    let header = FrameHeader {
        kind: KIND_ARROW_IPC,
        payload_len: body.len() as u32,
        rows: 1,
        sequence: 2,
        synced_through: 1,
    };
    let mut bytes = frame::encode_header(&header, body).to_vec();
    bytes[4] = 2;
    let mut crc = crc32fast::Hasher::new();
    crc.update(&bytes[..HEADER_LEN - 4]);
    crc.update(body);
    bytes[HEADER_LEN - 4..].copy_from_slice(&crc.finalize().to_le_bytes());
    data.extend(bytes);
    data.extend_from_slice(body);
    sim.set_file(&path, data.clone());
    let error = Journal::open(fs, dir, 1 << 20, 0).err().unwrap();
    assert!(matches!(error, JournalError::Unsupported { .. }), "{error}");
    assert_eq!(sim.read(&path).unwrap(), data);
}

#[test]
fn a_failed_write_is_cut_off_by_the_repair() {
    let (sim, fs, dir) = sim();
    let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 1 << 20, 0).unwrap();
    let kept = write(&mut journal, &[30, 30], true);
    let end = journal.bytes();
    sim.fail_next(Op::Write, 1);
    let payload = payload(3, 30);
    assert!(journal.write_group(&[(&payload, 1)], true).is_err());
    assert!(journal.is_poisoned());
    assert!(matches!(
        journal.write_group(&[(&payload, 1)], true),
        Err(JournalError::Poisoned(_))
    ));
    assert!(matches!(journal.sync(), Err(JournalError::Poisoned(_))));
    journal.repair().unwrap();
    assert!(!journal.is_poisoned());
    assert_eq!((journal.next_sequence(), journal.bytes()), (3, end));
    assert_eq!(sim.files(&dir)[0].1.len() as u64, end);
    let again = write(&mut journal, &[30], true);
    assert_eq!(sequences(&again), [3]);
    drop(journal);
    let (_, recovery) = Journal::open(Arc::clone(&fs), dir.clone(), 1 << 20, 0).unwrap();
    assert_eq!(recovery.frames, [kept, again].concat());
    assert_payloads(fs.as_ref(), &dir, &recovery.frames);
}

#[test]
fn a_failed_sync_leaves_none_of_its_group() {
    let (sim, fs, dir) = sim();
    let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 1 << 20, 0).unwrap();
    write(&mut journal, &[30], true);
    let end = journal.bytes();
    sim.fail_next(Op::Sync, 1);
    let payload = payload(2, 30);
    assert!(
        journal
            .write_group(&[(&payload, 1), (&payload, 1)], true)
            .is_err()
    );
    assert!(sim.files(&dir)[0].1.len() as u64 > end);
    assert_eq!(journal.synced_through(), 1);
    journal.repair().unwrap();
    assert_eq!(sim.files(&dir)[0].1.len() as u64, end);
    assert_eq!(sequences(&write(&mut journal, &[30], true)), [2]);
    assert_eq!(journal.synced_through(), 2);
}

#[test]
fn a_failed_rotation_leaves_no_segment_behind() {
    for op in [Op::Create, Op::SyncDir, Op::Write, Op::Sync] {
        let (sim, fs, dir) = sim();
        let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 100, 0).unwrap();
        let first = write(&mut journal, &[50], true);
        let before = sim.files(&dir);
        sim.fail_next(op, 1);
        // The first frame fits the open segment, the second needs a new one.
        let payload = payload(2, 20);
        let failed = journal.write_group(&[(&payload, 1), (&payload, 1), (&payload, 1)], true);
        assert!(failed.is_err(), "{op:?}");
        journal.repair().unwrap();
        assert_eq!(sim.files(&dir), before, "{op:?}");
        assert_eq!((journal.next_sequence(), journal.segment_count()), (2, 1));
        let again = write(&mut journal, &[20, 20, 20], true);
        assert_eq!(sequences(&again), [2, 3, 4]);
        drop(journal);
        let (_, recovery) = Journal::open(Arc::clone(&fs), dir.clone(), 100, 0).unwrap();
        assert_eq!(recovery.frames, [first, again].concat(), "{op:?}");
    }
}

#[test]
fn a_repair_that_fails_is_tried_again() {
    let (sim, fs, dir) = sim();
    let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 1 << 20, 0).unwrap();
    write(&mut journal, &[30], true);
    sim.fail_next(Op::Sync, 1);
    sim.fail_next(Op::Truncate, 1);
    let payload = payload(2, 30);
    assert!(journal.write_group(&[(&payload, 1)], true).is_err());
    assert!(journal.repair().is_err());
    assert!(journal.is_poisoned());
    journal.repair().unwrap();
    assert_eq!(sequences(&write(&mut journal, &[30], true)), [2]);
    assert_eq!(sim.files(&dir)[0].1.len(), 2 * 66);
}

#[test]
fn a_frame_damaged_after_the_journal_opened_does_not_read_back() {
    let (sim, fs, dir) = sim();
    let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 1 << 20, 0).unwrap();
    let written = write(&mut journal, &[30, 30], true);
    let path = segment_path(&dir, 1);
    let mut data = sim.read(&path).unwrap();
    data[HEADER_LEN + 3] ^= 0x10;
    sim.set_file(&path, data);
    assert!(matches!(
        read_payload(fs.as_ref(), &dir, &written[0]),
        Err(JournalError::Corrupt { .. })
    ));
    assert_eq!(
        read_payload(fs.as_ref(), &dir, &written[1]).unwrap(),
        payload(2, 30)
    );
    let wrong = FrameRef {
        sequence: 9,
        ..written[1]
    };
    assert!(read_payload(fs.as_ref(), &dir, &wrong).is_err());
}

#[test]
fn what_was_written_without_a_sync_is_synced_when_the_journal_opens() {
    let (sim, fs, dir) = sim();
    let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 1 << 20, 0).unwrap();
    let written = write(&mut journal, &[30, 30], false);
    assert!(journal.is_dirty());
    assert_eq!(journal.synced_through(), 0);
    drop(journal);
    sim.kill();
    let (journal, recovery) = Journal::open(Arc::clone(&fs), dir.clone(), 1 << 20, 0).unwrap();
    assert_eq!(recovery.frames, written);
    assert_eq!(journal.synced_through(), 2);
    drop(journal);
    sim.power_loss();
    let (_, recovery) = Journal::open(fs, dir, 1 << 20, 0).unwrap();
    assert_eq!(recovery.frames, written);
}

#[test]
fn a_segment_whose_name_was_never_synced_is_named_before_it_is_used() {
    for seed in 0..40 {
        let sim = SimFs::new(World::new(), seed);
        let fs: Arc<dyn FileSystem> = Arc::new(sim.clone());
        let dir = PathBuf::from("/ingest/t");
        fs.create_dir_all(&dir).unwrap();
        // A crash between the creation of a segment and the sync of its directory left this.
        drop(fs.open_append(&segment_path(&dir, 1), true).unwrap());
        sim.kill();
        let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 1 << 20, 0).unwrap();
        let written = write(&mut journal, &[30], true);
        drop(journal);
        sim.power_loss();
        let (_, recovery) = Journal::open(fs, dir, 1 << 20, 0).unwrap();
        assert_eq!(recovery.frames, written, "seed {seed}");
    }
}

#[test]
fn a_power_loss_keeps_every_synced_frame_and_a_prefix_of_the_rest() {
    for seed in 0..200 {
        let world = World::new();
        let sim = SimFs::new(world, seed);
        let fs: Arc<dyn FileSystem> = Arc::new(sim.clone());
        let dir = PathBuf::from("/ingest/t");
        let (mut journal, _) = Journal::open(Arc::clone(&fs), dir.clone(), 150, 0).unwrap();
        let synced = (seed % 7) as usize;
        let unsynced = (seed % 5) as usize;
        for _ in 0..synced {
            write(&mut journal, &[20], true);
        }
        if unsynced > 0 {
            write(&mut journal, &vec![20; unsynced], false);
        }
        drop(journal);
        sim.power_loss();
        let (_, recovery) = Journal::open(Arc::clone(&fs), dir.clone(), 150, 0)
            .unwrap_or_else(|error| unreachable!("seed {seed}: {error}"));
        let recovered = recovery.frames.len();
        assert!(
            (synced..=synced + unsynced).contains(&recovered),
            "seed {seed}: {recovered} frames of {synced} synced and {unsynced} more"
        );
        assert_eq!(
            sequences(&recovery.frames),
            (1..=recovered as u64).collect::<Vec<_>>()
        );
        assert_payloads(fs.as_ref(), &dir, &recovery.frames);
    }
}
