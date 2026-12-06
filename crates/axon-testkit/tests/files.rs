//! The three `Files` agree: `OsFiles`, `MemoryFiles` and the World's `Disk` hold the same after the same writes, and
//! `crashes` goes through every end of a crash inside a write.
use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::path::Path;

use axon::files::{Address, Entry, FileOp, Files, Log, LogConfig, Lsn, MemoryFiles, OsFiles};
use axon_testkit::world::Disk;
use axon_testkit::{FaultyFiles, check_seeds, crash_points, crashed, crashes, crashes_with_writes, seeds};
use bytes::Bytes;
use common::{NAMES, contents, now, writes_over};

mod common;

type Seen = (Vec<(String, u64)>, Vec<Result<Vec<u8>, ErrorKind>>);

/// What a store sees of the files: the names and lengths listed, and each name's bytes or `NotFound`, whole and in
/// ranges that start and end inside it and past it.
async fn seen(files: &dyn Files) -> Seen {
    let mut listed = files.list().await.expect("listed");
    listed.sort();
    let mut read = Vec::new();
    for name in NAMES {
        read.push(files.read(name).await.map_err(|e| e.kind()));
        for (offset, len) in [(0, 0), (0, 2), (1, 1), (2, 9), (9, 1)] {
            read.push(files.read_range(name, offset, len).await.map_err(|e| e.kind()));
        }
    }
    (listed, read)
}

/// Applies `writes` to each of the files, from empty, and compares what each shows with what `OsFiles` does.
fn agree(dir: &Path, case: &str, writes: &[Vec<FileOp>]) {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_time().start_paused(true).build().unwrap();
    // A directory of a disk whose other files it never shows.
    let machine = Disk::default();
    machine.append("a", b"other").unwrap();
    let stores: [(&str, Box<dyn Files>); 4] = [
        ("os", Box::new(OsFiles::new(dir))),
        ("memory", Box::new(MemoryFiles::new())),
        ("disk", Box::new(Disk::default())),
        ("a disk's directory", Box::new(machine.dir("store").dir("x"))),
    ];
    for (i, ops) in writes.iter().enumerate() {
        let mut views = Vec::new();
        for (what, files) in &stores {
            let applied = runtime.block_on(async { files.apply(ops.clone()).await });
            applied.unwrap_or_else(|e| panic!("{case} {what}: {e}"));
            views.push((what, runtime.block_on(seen(files.as_ref()))));
        }
        for (what, view) in &views[1..] {
            assert_eq!(view, &views[0].1, "{case}, write {i}, {what} against os: {writes:?}");
        }
    }
    assert_eq!(machine.read("a").as_deref(), Some(&b"other"[..]), "{case}");
}

#[test]
fn os_memory_and_world_files_agree_after_the_same_writes() {
    use FileOp::{Append, Remove, Replace, Truncate, Write};
    let fixed = [
        vec![vec![
            Append("a".into(), "0000".into()),
            Write("a".into(), 1, "xy".into()),
            Append("a".into(), "12".into()),
            Write("a".into(), 4, "ab".into()),
        ]],
        vec![vec![Append("a".into(), "12".into()), Remove("a".into()), Append("a".into(), "3".into())]],
        vec![vec![Append("a".into(), "12345".into()), Truncate("a".into(), 2), Truncate("a".into(), 4)]],
        vec![vec![Append("a".into(), "1".into())], vec![Remove("a".into())]],
        vec![vec![Append("a".into(), "12".into()), Replace("a".into(), "345".into()), Append("a".into(), "6".into())]],
        vec![
            vec![Replace("b".into(), "1".into())],
            vec![Append("b".into(), "2".into()), Replace("b".into(), "".into())],
        ],
    ];
    let root = std::env::temp_dir().join(format!("axon-files-agree-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    for (case, writes) in fixed.iter().enumerate() {
        agree(&root.join(format!("fixed-{case}")), &format!("case {case}"), writes);
    }
    let random = |seed: u64| agree(&root.join(seed.to_string()), &format!("seed {seed}"), &writes_over(seed));
    assert_eq!(check_seeds(seeds(0..200), random), Ok(()));
    std::fs::remove_dir_all(&root).unwrap();
}

fn append(name: &str, data: &'static [u8]) -> FileOp {
    FileOp::Append(name.into(), Bytes::from_static(data))
}

/// A crash inside a write ends in each way `Files` allows, and in no other: the ops before one that is not an append
/// land whole, and the appends before that op too, synced first; of the appends after it, each file keeps its first
/// bytes, from none to all, whatever the other files keep, and a file the write creates may not be there; a `Replace`
/// lands whole or not at all.
#[test]
fn a_crash_inside_a_write_ends_in_every_way_files_allow() {
    let files = MemoryFiles::new();
    now(files.apply(vec![
        append("a", b"0"),
        append("c", b"c"),
        FileOp::Replace("d".into(), Bytes::from_static(b"old")),
    ]));
    let held = contents(&files);
    let write = vec![
        append("a", b"12"),
        append("b", b"x"),
        append("a", b"3"),
        FileOp::Remove("c".into()),
        append("b", b"yz"),
        FileOp::Replace("d".into(), Bytes::from_static(b"new")),
    ];
    let file = |name: &str, data: &[u8]| (name.to_owned(), data.to_vec());
    let mut expected = BTreeSet::new();
    for a in 0..=3 {
        let a = file("a", &b"0123"[..1 + a]);
        expected.insert(vec![a.clone(), file("c", b"c"), file("d", b"old")]);
        for b in 0..=1 {
            expected.insert(vec![a.clone(), file("b", &b"x"[..b]), file("c", b"c"), file("d", b"old")]);
        }
    }
    for b in 0..=2 {
        expected.insert(vec![file("a", b"0123"), file("b", &b"xyz"[..1 + b]), file("d", b"old")]);
    }
    expected.insert(vec![file("a", b"0123"), file("b", b"xyz"), file("d", b"new")]);

    // a and b before the removal, each untouched or 0..=len bytes kept: 5 * 3; b after it, 4; the replacement, 1.
    assert_eq!(crash_points(&write), 5 * 3 + 4 + 1);
    let ends: BTreeSet<_> = crashes(&files, &write).map(|(_, copy)| contents(&copy)).collect();
    assert_eq!(ends, expected);
    assert_eq!(crashed(&write, 20), crashed(&write, 0), "n wraps");
    assert_eq!(contents(&files), held, "the files crashed are copies");
}

#[tokio::test]
async fn faulty_files_injects_write_sync_capacity_and_async_stall_faults() {
    let (faulty, mem) = FaultyFiles::memory();
    let files: std::sync::Arc<dyn Files> = std::sync::Arc::new(faulty.clone());

    // 1. Pre-write failure does not mutate inner store.
    faulty.fail_next_write(ErrorKind::BrokenPipe);
    let err = files.apply(vec![append("x", b"abc")]).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::BrokenPipe);
    assert!(mem.read("x").await.is_err());

    // 2. Post-write sync failure mutates inner store then returns error.
    faulty.fail_next_sync(ErrorKind::Interrupted);
    let err = files.apply(vec![append("x", b"abc")]).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Interrupted);
    assert_eq!(mem.read("x").await.unwrap(), b"abc");

    // 3. Capacity limit refuses with StorageFull without mutating inner store.
    faulty.set_capacity(Some(5));
    let err = files.apply(vec![append("x", b"def")]).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::StorageFull);
    assert_eq!(mem.read("x").await.unwrap(), b"abc");
    faulty.set_capacity(None);
    files.apply(vec![append("x", b"def")]).await.unwrap();
    assert_eq!(mem.read("x").await.unwrap(), b"abcdef");

    // 4. Async stall gate holds writes until unstalled.
    faulty.stall_writes(true);
    let f2 = files.clone();
    let stalled_task = tokio::spawn(async move { f2.apply(vec![append("y", b"1")]).await });
    axon_testkit::eventually("write hits stall gate", || async { faulty.stalled_writes() == 1 }).await;
    assert!(mem.read("y").await.is_err());
    faulty.stall_writes(false);
    stalled_task.await.unwrap().unwrap();
    assert_eq!(mem.read("y").await.unwrap(), b"1");
    assert_eq!(faulty.stalled_writes(), 0);
}

#[tokio::test]
async fn crashes_with_writes_proves_log_meta_truncate_and_reader_crash_safety() {
    // Capture exact FileOps emitted by a preallocated Log (which uses FileOp::Write overwrites!).
    #[derive(Clone)]
    struct Capture {
        inner: MemoryFiles,
        ops: std::sync::Arc<std::sync::Mutex<Vec<Vec<FileOp>>>>,
    }
    impl Files for Capture {
        fn list(&self) -> axon::files::FileFuture<Vec<(String, u64)>> {
            self.inner.list()
        }
        fn read(&self, name: &str) -> axon::files::FileFuture<Vec<u8>> {
            self.inner.read(name)
        }
        fn read_range(&self, name: &str, offset: u64, len: usize) -> axon::files::FileFuture<Vec<u8>> {
            self.inner.read_range(name, offset, len)
        }
        fn apply(&self, ops: Vec<FileOp>) -> axon::files::FileFuture<()> {
            self.ops.lock().unwrap().push(ops.clone());
            self.inner.apply(ops)
        }
    }

    let largest = 35 + 65_535 + 1024;
    let cfg = LogConfig {
        name: "log".into(),
        segment_bytes: 64 + largest as u64,
        preallocate: true,
        fill_ahead: 4096,
        max_record: 1024,
        max_unwritten_bytes: 4 * largest,
        max_write_bytes: largest,
        max_bytes: 1 << 30,
        max_keys: 1024,
    };

    let mem = MemoryFiles::new();
    let captured = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let cap = Capture { inner: mem.clone(), ops: captured.clone() };
    let mut log = Log::open(std::sync::Arc::new(cap), cfg.clone()).await.unwrap();

    // Batch 1 (durable base): put_meta("term", "1") + records (1,1), (1,2), (1,3).
    log.put_meta(b"term", Bytes::from_static(b"1")).unwrap();
    log.append(b"k", 1, Bytes::from_static(b"r1")).unwrap();
    log.append(b"k", 1, Bytes::from_static(b"r2")).unwrap();
    log.append(b"k", 1, Bytes::from_static(b"r3")).unwrap();
    while let Some(w) = log.take_write(1_000) {
        w.await.unwrap();
        log.written(Ok(()));
    }
    let durable_before = log.durable();

    // Snapshot durable base before Batch 2.
    let base = MemoryFiles::new();
    for (name, _) in mem.list().await.unwrap() {
        let data = mem.read(&name).await.unwrap();
        base.apply(vec![FileOp::Replace(name, data.into())]).await.unwrap();
    }

    // Batch 2 (overwrites preallocated zeros via FileOp::Write!):
    // truncate_after (1,1) + put_meta("term", "2") + append (2,1).
    captured.lock().unwrap().clear();
    log.truncate_after(b"k", Address { epoch: 1, seq: 1 }).unwrap();
    log.put_meta(b"term", Bytes::from_static(b"2")).unwrap();
    log.append(b"k", 2, Bytes::from_static(b"r2-new")).unwrap();
    while let Some(w) = log.take_write(2_000) {
        w.await.unwrap();
        log.written(Ok(()));
    }
    let batch2_ops: Vec<FileOp> = captured.lock().unwrap().iter().flatten().cloned().collect();
    assert!(
        batch2_ops.iter().any(|op| matches!(op, FileOp::Write(..))),
        "preallocated log must emit FileOp::Write overwrites: {batch2_ops:?}"
    );

    // Exhaustively test torn overwrites across prefix + tail-first crash states!
    let states = crashes_with_writes(&base, &batch2_ops, 128);
    assert!(states.len() >= 16 && states.len() <= 128);
    for (crash_id, crashed_files) in states {
        let reopened = Log::open(std::sync::Arc::new(crashed_files), cfg.clone())
            .await
            .unwrap_or_else(|e| panic!("crash state {crash_id} failed to open: {e}"));
        assert!(reopened.durable() >= durable_before, "crash state {crash_id} lost durable LSN");

        let reader = reopened.reader();
        let page = reader.read_page(b"k", Address::default(), Lsn(u64::MAX), usize::MAX).await.unwrap();
        assert_eq!(page.durable, reopened.durable());

        // Every crash state must be a valid exact prefix of Batch 2:
        // 0 frames: term="1", [r1, r2, r3]
        // 1 frame (truncate): term="1", [r1]
        // 2 frames (truncate + meta): term="2", [r1]
        // 3 frames (truncate + meta + r2-new): term="2", [r1, r2-new]
        let term = reopened.meta(b"term");
        assert_eq!(reader.meta(b"term"), term);
        let r1 = Entry::Record { at: Address { epoch: 1, seq: 1 }, body: Bytes::from_static(b"r1") };
        let r2 = Entry::Record { at: Address { epoch: 1, seq: 2 }, body: Bytes::from_static(b"r2") };
        let r3 = Entry::Record { at: Address { epoch: 1, seq: 3 }, body: Bytes::from_static(b"r3") };
        let r2_new = Entry::Record { at: Address { epoch: 2, seq: 1 }, body: Bytes::from_static(b"r2-new") };
        let valid = match term.as_deref() {
            Some(b"1") => page.entries == [r1.clone(), r2, r3] || page.entries == [r1],
            Some(b"2") => page.entries == [r1.clone()] || page.entries == [r1, r2_new],
            _ => false,
        };
        assert!(valid, "crash state {crash_id} produced invalid state: term={term:?}, entries={:?}", page.entries);
    }
}
